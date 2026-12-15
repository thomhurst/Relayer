using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.InMemory;

// The batch pipeline's ProcessBatchAsync. It must settle every delivery natively before it succeeds.
internal delegate ValueTask InMemoryBatchReceiveDelegate(ReadOnlyMemory<InMemoryDelivery> deliveries,
    Memory<Disposition> dispositions, CancellationToken cancellationToken);

internal delegate BatchReceiveExecutor<InMemoryDelivery> InMemoryBatchExecutorFactory(BatchReceiveDelegate<InMemoryDelivery> singleReceive);

// The core executor accumulates each batch. This loop only supplies single deliveries and applies their settlements.
internal sealed class InMemoryBatchReceiver : InMemoryReceiver
{
    private readonly InMemoryEndpoint _endpoint;
    private readonly InMemoryReadState _reader;
    private readonly InMemoryBatchReceiveDelegate _receive;
    private readonly BatchReceiveExecutor<InMemoryDelivery> _executor;
    private readonly InMemoryDeliverySlot[] _slots;
    private readonly InMemoryDelivery[] _deliveries;
    private readonly Disposition[] _dispositions;

    // A channel wait that outlived its batch deadline. The next wait reuses it, so none is abandoned.
    private Task<bool>? _ready;

    // The first _held slots own messages in delivery order. The executor has received the first _offered of them.
    private int _held;
    private int _offered;
    private long _highest = -1;

    internal InMemoryBatchReceiver(InMemoryEndpoint endpoint, InMemoryReadState reader, InMemoryBatchReceiveDelegate receive,
        InMemoryBatchExecutorFactory createExecutor, string? group, int partition)
        : base(group, partition)
    {
        _endpoint = endpoint;
        _reader = reader;
        _receive = receive;
        _executor = createExecutor(ReceiveAsync);
        _slots = new InMemoryDeliverySlot[_executor.MaximumSize];
        _deliveries = new InMemoryDelivery[_slots.Length];
        _dispositions = new Disposition[_slots.Length];

        for (var i = 0; i < _slots.Length; i++)
        {
            _slots[i] = new(endpoint, PartitionId);
        }
    }

    internal override async Task RunAsync(CancellationToken stop, CancellationToken abort)
    {
        using var registration = _reader.RegisterStop(stop);

        try
        {
            while (!stop.IsCancellationRequested)
            {
                // Ordered redeliveries hold their partition, so wait for all of them before taking later messages.
                for (var i = 0; i < _held; i++)
                {
                    if (_slots[i].HasRetryDelay)
                    {
                        await _slots[i].WaitForRetryAsync(stop).ConfigureAwait(false);
                    }
                }

                _offered = 0;
                var count = await _executor.ReceiveAsync(_deliveries, stop).ConfigureAwait(false);
                await ProcessAsync(count, abort).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested || abort.IsCancellationRequested)
        {
        }
    }

    private ValueTask<int> ReceiveAsync(Memory<InMemoryDelivery> destination, TimeSpan maximumWait, CancellationToken stop)
    {
        if (_offered < _held || TryTake(stop))
        {
            return new(Offer(destination));
        }

        // Nothing has started the batch deadline yet, so an empty batch waits for its first message without polling.
        if (_offered == 0)
        {
            return WaitForFirstAsync(destination, stop);
        }

        return maximumWait == TimeSpan.Zero ? new(0) : WaitForNextAsync(destination, maximumWait, stop);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> WaitForFirstAsync(Memory<InMemoryDelivery> destination, CancellationToken stop)
    {
        do
        {
            if (_ready is { } ready)
            {
                await ready.ConfigureAwait(false);
                _ready = null;
            }
            else
            {
                await _reader.WaitToReadAsync().ConfigureAwait(false);
            }

            stop.ThrowIfCancellationRequested();
        }
        while (!TryTake(stop));

        return Offer(destination);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> WaitForNextAsync(Memory<InMemoryDelivery> destination, TimeSpan maximumWait, CancellationToken stop)
    {
        var clock = _endpoint.Clock;
        var started = clock.GetTimestamp();

        do
        {
            var remaining = maximumWait - clock.GetElapsedTime(started);

            if (remaining <= TimeSpan.Zero)
            {
                return 0;
            }

            var ready = _ready ??= _reader.WaitToReadAsync().AsTask();

            if (!ready.IsCompleted)
            {
                await InMemoryTimer.WaitAsync(clock, InMemoryTimer.Limit(clock, remaining), ready).ConfigureAwait(false);
            }

            if (ready.IsCompleted)
            {
                _ready = null;
            }

            stop.ThrowIfCancellationRequested();
        }
        while (!TryTake(stop));

        return Offer(destination);
    }

    private bool TryTake(CancellationToken stop)
    {
        while (_reader.TryRead(out var message))
        {
            if (!_reader.IsWakeup(message, stop))
            {
                _slots[_held++].Take(message);
                return true;
            }

            stop.ThrowIfCancellationRequested();
        }

        return false;
    }

    private int Offer(Memory<InMemoryDelivery> destination)
    {
        destination.Span[0] = _slots[_offered++].Begin();
        return 1;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ProcessAsync(int count, CancellationToken abort)
    {
        Exception? receiveError = null;

        try
        {
            await _receive(_deliveries.AsMemory(0, count), _dispositions.AsMemory(0, count), abort).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            // Deliveries that already settled keep their outcome. The others stay here for a restart.
            receiveError = error;
        }

        for (var i = 0; i < count; i++)
        {
            var slot = _slots[i];
            slot.EndProcessing();

            if (!slot.IsSettled)
            {
                slot.Abandon();
                receiveError ??= new InvalidOperationException("SettledByHandler requires successful native settlement through InMemoryDelivery.");
            }
        }

        // Release ends the harness's idle tracking, so publish the position first.
        Commit(count);

        try
        {
            for (var i = 0; i < count; i++)
            {
                if (_slots[i].IsSettled)
                {
                    await _slots[i].ApplyAsync(abort).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            KeepHeldInOrder();
        }

        if (receiveError is not null)
        {
            ExceptionDispatchInfo.Throw(receiveError);
        }
    }

    // A later message can complete before a redelivered one, so stop at the first message that is still outstanding.
    private void Commit(int count)
    {
        var outstanding = -1L;

        for (var i = 0; i < _held; i++)
        {
            var slot = _slots[i];
            var position = slot.Message!.Position;

            if (i < count && slot.SettlementKind is DispositionKind.Complete or DispositionKind.DeadLetter)
            {
                _highest = Math.Max(_highest, position);
            }
            else if (outstanding < 0)
            {
                outstanding = position;
            }
        }

        CommittedPosition = outstanding < 0 ? _highest : outstanding - 1;
    }

    private void KeepHeldInOrder()
    {
        var held = 0;

        for (var i = 0; i < _held; i++)
        {
            if (_slots[i].Message is not null)
            {
                (_slots[held], _slots[i]) = (_slots[i], _slots[held]);
                held++;
            }
        }

        _held = held;
    }

    internal override void Dispose()
    {
        foreach (var slot in _slots)
        {
            slot.Dispose();
        }
    }
}
