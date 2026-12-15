using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.InMemory;

// One active native delivery and its settlement. A receive loop owns its slots and reuses them for later messages.
internal sealed class InMemoryDeliverySlot(InMemoryEndpoint endpoint, string partitionId)
{
    private Disposition _settlement;
    private DateTimeOffset? _settlementRedeliveryAt;
    private ReadOnlyMemory<KeyValuePair<string, WireString>> _redeliveryHeaders;
    private Exception? _loggedSettlementError;
    private TimeSpan _retryDelay;
    private long _retryStarted;

    internal InMemoryMessage? Message
    {
        get; private set;
    }

    internal string PartitionId => partitionId;

    internal int Attempt
    {
        get; private set;
    } = 1;

    internal ReadOnlyMemory<KeyValuePair<string, WireString>> RedeliveryHeaders =>
        _redeliveryHeaders.IsEmpty ? Message!.RedeliveryHeaders : _redeliveryHeaders;

    // True once the callback settled this delivery through InMemoryDelivery.
    internal bool IsSettled
    {
        get; private set;
    }

    internal DispositionKind SettlementKind => IsSettled ? _settlement.Kind : DispositionKind.Unset;

    internal bool HasRetryDelay => _retryDelay > TimeSpan.Zero;

    internal void Take(InMemoryMessage message)
    {
        Message = message;
        Attempt = message.QueueAttempt;
    }

    internal InMemoryDelivery Begin()
    {
        IsSettled = false;
        return new(this, Message!);
    }

    internal void EndProcessing()
    {
        _loggedSettlementError = null;
    }

    // Keeps an unsettled delivery for the next run.
    internal void Abandon()
    {
        Attempt++;
    }

    internal void Settle(Disposition disposition)
    {
        using var activity = endpoint.SettlementTracing?.Start(disposition, PartitionId, Message);

        try
        {
            if (Message is null || IsSettled)
            {
                throw new InvalidOperationException("This native delivery is not active or has already been settled.");
            }

            _settlementRedeliveryAt = endpoint.ValidateSettlement(disposition);
            _settlement = disposition;
            IsSettled = true;
        }
        catch (Exception error)
        {
            if (endpoint.SettlementTracing?.Fail(activity, error, Message) == true)
            {
                _loggedSettlementError = error;
            }

            throw;
        }
    }

    internal bool TryConsumeLoggedSettlementError(Exception error)
    {
        if (!ReferenceEquals(_loggedSettlementError, error))
        {
            return false;
        }

        _loggedSettlementError = null;
        return true;
    }

    // Fixes the outcome without applying it. A settlement made through InMemoryDelivery wins.
    internal DispositionKind Resolve(Disposition disposition)
    {
        if (!IsSettled)
        {
            if (disposition.Kind == DispositionKind.SettledByHandler)
            {
                throw new InvalidOperationException("SettledByHandler requires successful native settlement through InMemoryDelivery.");
            }

            _settlementRedeliveryAt = endpoint.ValidateSettlement(disposition);
            _settlement = disposition;
        }

        return _settlement.Kind;
    }

    // Applies the resolved outcome. The slot keeps its message only for an ordered redelivery.
    internal ValueTask ApplyAsync(CancellationToken abort)
    {
        var message = Message!;

        if (_settlement.Kind == DispositionKind.Redeliver)
        {
            return RedeliverAsync(message, abort);
        }

        if (_settlement.Kind == DispositionKind.DeadLetter)
        {
            var delivery = new InMemoryDelivery(this, message);
            endpoint.DeadLetters.Writer.TryWrite(new(delivery, _settlement.DeadLetter));
            endpoint.Observer?.DeadLettered(delivery, _settlement.DeadLetter, endpoint.ReceiveEndpoint);
        }

        Complete();
        return default;
    }

    internal void Complete()
    {
        var message = Message!;
        Message = null;
        _redeliveryHeaders = default;
        Attempt = 1;
        endpoint.Release(message);
    }

    private ValueTask RedeliverAsync(InMemoryMessage message, CancellationToken abort)
    {
        if (!_settlement.Headers.IsEmpty)
        {
            _redeliveryHeaders = _settlement.Headers;
        }

        Attempt++;

        if (!endpoint.IsUnorderedQueue)
        {
            // Keep the ordered partition head until its monotonic redelivery deadline.
            _retryDelay = _settlement.Delay;

            if (_retryDelay > TimeSpan.Zero)
            {
                _retryStarted = endpoint.Clock.GetTimestamp();
            }

            return default;
        }

        message.RedeliveryHeaders = RedeliveryHeaders;
        _redeliveryHeaders = default;
        message.QueueAttempt = Attempt;
        message.DeliverAt = _settlementRedeliveryAt ?? endpoint.Clock.GetUtcNow();

        if (!IsSettled)
        {
            return EnqueueAsync(message, abort);
        }

        endpoint.EnqueueNativeRedelivery(message);
        Message = null;
        return default;
    }

    private async ValueTask EnqueueAsync(InMemoryMessage message, CancellationToken abort)
    {
        await endpoint.EnqueueAsync(message, abort).ConfigureAwait(false);
        Message = null;
    }

    internal async Task WaitForRetryAsync(CancellationToken stop)
    {
        while (_retryDelay > TimeSpan.Zero)
        {
            var clock = endpoint.Clock;
            var remaining = _retryDelay - clock.GetElapsedTime(_retryStarted);

            if (remaining <= TimeSpan.Zero)
            {
                _retryDelay = TimeSpan.Zero;
                break;
            }

            var delay = InMemoryTimer.Limit(clock, remaining);

            if (delay.Ticks % TimeSpan.TicksPerMillisecond != 0)
            {
                // Task.Delay truncates fractional milliseconds before it calls the custom provider.
                await InMemoryTimer.WaitAsync(clock, delay, stop).ConfigureAwait(false);
                continue;
            }

            await Task.Delay(delay, clock, stop).ConfigureAwait(false);
        }
    }

    internal void Dispose()
    {
        if (Message is { } message)
        {
            Message = null;
            endpoint.Release(message);
        }

        _redeliveryHeaders = default;
        _loggedSettlementError = null;
    }
}

internal static class InMemoryTimer
{
    // Callers check their deadline after each wait, so a capped wait cannot end it early.
    internal static TimeSpan Limit(TimeProvider clock, TimeSpan remaining)
    {
        var delay = remaining > TimeSpan.FromDays(1) ? TimeSpan.FromDays(1) : remaining;

        // Round up so a fractional remainder cannot become a synchronous busy loop.
        return clock == TimeProvider.System ? TimeSpan.FromMilliseconds(Math.Ceiling(delay.TotalMilliseconds)) : delay;
    }

    internal static async Task WaitAsync(TimeProvider clock, TimeSpan delay, CancellationToken stop)
    {
        stop.ThrowIfCancellationRequested();
        using var timer = Start(clock, delay, out var elapsed);
        await elapsed.WaitAsync(stop).ConfigureAwait(false);
    }

    // Returns when the delay has passed or the signal completes. The caller checks which one it was.
    internal static async Task WaitAsync(TimeProvider clock, TimeSpan delay, Task signal)
    {
        using var timer = Start(clock, delay, out var elapsed);
        await Task.WhenAny(elapsed, signal).ConfigureAwait(false);
    }

    private static ITimer Start(TimeProvider clock, TimeSpan delay, out Task elapsed)
    {
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        elapsed = completion.Task;

        using (ExecutionContext.IsFlowSuppressed() ? default : ExecutionContext.SuppressFlow())
        {
            return clock.CreateTimer(static state => ((TaskCompletionSource)state!).TrySetResult(),
                completion, delay, Timeout.InfiniteTimeSpan);
        }
    }
}
