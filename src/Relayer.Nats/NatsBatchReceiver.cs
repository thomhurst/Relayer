using System.Diagnostics;
using System.Runtime.CompilerServices;
using NATS.Client.Core;
using NATS.Client.JetStream;

namespace Relayer.Nats;

// Fills one pull loop's batches with native fetches.
internal sealed class NatsBatchReceiver : IDisposable
{
    // How long a stop waits for the rest of a batch that the server is already sending. Messages that arrive later return
    // after AckWait, because native fetches discard what they receive after cancellation.
    private static readonly TimeSpan s_stopLimit = TimeSpan.FromSeconds(1);
    // Native waits last at least one second, so an empty one that ends sooner means that no server answered it.
    private static readonly TimeSpan s_unanswered = TimeSpan.FromMilliseconds(500);
    private const int MaxRetrySeconds = 15;

    private readonly INatsJSConsumer _consumer;
    private readonly NatsBatchRequests _requests;
    private readonly NatsDelivery[] _deliveries;
    private readonly CancellationTokenSource _fetch = new();
    private readonly CancellationToken _pull;
    private readonly CancellationTokenRegistration _stop;
    private int _count;
    private int _unanswered;
    // Whether the current fetch already has messages or ends by itself at once.
    private bool _collecting;

    internal NatsBatchReceiver(INatsJSConsumer consumer, NatsBatchRequests requests, CancellationToken pull)
    {
        _consumer = consumer;
        _requests = requests;
        _deliveries = new NatsDelivery[requests.Size];
        _pull = pull;
        _stop = pull.UnsafeRegister(static state => ((NatsBatchReceiver)state!).Stop(), this);
    }

    internal ReadOnlyMemory<NatsDelivery> Deliveries => _deliveries.AsMemory(0, _count);

    private void Stop()
    {
        if (Volatile.Read(ref _collecting))
        {
            _fetch.CancelAfter(s_stopLimit);
        }
        else
        {
            _fetch.Cancel();
        }
    }

    // Returns the number of messages in Deliveries, which is zero when the wait ended or the consumer is stopping.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> ReceiveAsync()
    {
        try
        {
            await (_requests.Wait == TimeSpan.Zero ? ReceiveReadyAsync() : ReceiveUntilExpiredAsync()).ConfigureAwait(false);
        }
        catch (Exception error) when (error is NatsTimeoutException || (error is OperationCanceledException && _pull.IsCancellationRequested))
        {
            // The connection dropped or the consumer stopped during a native call. Process what arrived before that.
            // The next call waits for the native reconnect. A connection that failed permanently throws another error.
        }
        finally
        {
            Volatile.Write(ref _collecting, false);
        }

        return _count;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ReceiveUntilExpiredAsync()
    {
        var started = Stopwatch.GetTimestamp();
        await ReadAsync(_consumer.FetchAsync(_requests.Batch, NatsRawSerializer<ReadOnlyMemory<byte>>.Default, _fetch.Token)).ConfigureAwait(false);
        await ObserveAnswerAsync(started).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ReceiveReadyAsync()
    {
        Volatile.Write(ref _collecting, true);
        await ReadAsync(_consumer.FetchNoWaitAsync(_requests.Batch, NatsRawSerializer<ReadOnlyMemory<byte>>.Default, _fetch.Token)).ConfigureAwait(false);

        if (_count != 0)
        {
            _unanswered = 0;
            return;
        }

        Volatile.Write(ref _collecting, false);

        if (_pull.IsCancellationRequested)
        {
            return;
        }

        // Nothing is ready, so let the server hold a request instead of polling it.
        var started = Stopwatch.GetTimestamp();

        if (await _consumer.NextAsync(NatsRawSerializer<ReadOnlyMemory<byte>>.Default, _requests.First, _fetch.Token).ConfigureAwait(false) is { } first)
        {
            Add(first);
            await ReadAsync(_consumer.FetchNoWaitAsync(_requests.Rest, NatsRawSerializer<ReadOnlyMemory<byte>>.Default, _fetch.Token)).ConfigureAwait(false);
        }

        await ObserveAnswerAsync(started).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ReadAsync(IAsyncEnumerable<INatsJSMsg<ReadOnlyMemory<byte>>> messages)
    {
        await foreach (var message in messages.ConfigureAwait(false))
        {
            Add(message);
        }
    }

    private void Add(INatsJSMsg<ReadOnlyMemory<byte>> message)
    {
        message.EnsureSuccess();
        _deliveries[_count++] = new(message, _consumer);
        Volatile.Write(ref _collecting, true);
    }

    // A native fetch ends at once and without an error when no server answers for the consumer (503), for example while a
    // server restarts or after the consumer was deleted. Native ConsumeAsync retries that slowly and then gives up, so do the same.
    private ValueTask ObserveAnswerAsync(long started)
    {
        if (_count != 0 || Stopwatch.GetElapsedTime(started) >= s_unanswered)
        {
            _unanswered = 0;
            return default;
        }

        if (_pull.IsCancellationRequested)
        {
            return default;
        }

        _unanswered++;

        if (_requests.MaxConsecutive503Errors > 0 && _unanswered >= _requests.MaxConsecutive503Errors)
        {
            throw new NatsJSException($"The JetStream consumer did not answer {_unanswered} consecutive fetches. It was probably deleted.");
        }

        var delay = TimeSpan.FromSeconds(Math.Min(1 << Math.Min(_unanswered - 1, 4), MaxRetrySeconds));
        return new(Task.Delay(delay, _fetch.Token));
    }

    // Releases the processed messages while the next fetch waits.
    internal void Clear()
    {
        Array.Clear(_deliveries, 0, _count);
        _count = 0;
    }

    public void Dispose()
    {
        _stop.Dispose();
        _fetch.Dispose();
    }
}
