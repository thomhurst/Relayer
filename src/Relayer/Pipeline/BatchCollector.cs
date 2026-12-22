using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace Relayer.Pipeline;

// Collects the single deliveries of native callbacks into batches for the workers of one consumer, through a BatchReceiveExecutor.
// Lives from one consumer start to the next stop.
internal sealed class BatchCollector<T>
{
    private readonly TimeProvider _clock;
    private readonly Action<T> _unhandled;
    private readonly CancellationTokenSource _stop = new();
    private readonly Channel<T> _received;
    private readonly ChannelWait<T> _wait;
    private readonly BatchReceiveExecutor<T> _executor;

    // One worker collects at a time, so that each batch holds consecutive deliveries.
    private readonly SemaphoreSlim _collecting = new(1, 1);
    private readonly TaskCompletionSource _returned = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _collected;
    private int _stopped;
    private volatile bool _returning;
    private volatile bool _singleDeliveries;

    // The transport limits the outstanding deliveries, which bounds the queue. After a stop, unhandled receives each
    // delivery that no worker got, one at a time. It must not throw.
    internal BatchCollector(TimeProvider clock, Func<BatchReceiveDelegate<T>, BatchReceiveExecutor<T>> createExecutor, Action<T> unhandled)
    {
        _clock = clock;
        _unhandled = unhandled;
        _received = Channel.CreateUnbounded<T>(new()
        {
            SingleReader = true,
            AllowSynchronousContinuations = false,
        });
        _wait = new(_received.Reader, clock);
        _executor = createExecutor(ReceiveAsync);
    }

    internal int MaximumSize => _executor.MaximumSize;

    internal bool IsStopped => _stop.IsCancellationRequested;

    // Ends each batch after one delivery, for a transport that delivers only one until it is settled.
    internal bool SingleDeliveries
    {
        get
        {
            return _singleDeliveries;
        }
        set
        {
            _singleDeliveries = value;
        }
    }

    // Completes after a stop, when unhandled has received every delivery that no worker got.
    internal Task Returned => _returned.Task;

    // Returns false after a stop. The caller then keeps the delivery.
    internal bool TryAdd(in T delivery)
    {
        return _received.Writer.TryWrite(delivery);
    }

    // Runs the workers, which must end after a stop. Call once.
    internal async Task RunAsync(int count, Func<Task> worker)
    {
        var workers = new Task[count];

        for (var i = 0; i < workers.Length; i++)
        {
            workers[i] = Task.Run(() =>
            {
                // The activity that started the consumer is unrelated to the messages it will receive.
                Activity.Current = null;
                return worker();
            });
        }

        await Task.WhenAll(workers).ConfigureAwait(false);
        _wait.Dispose();
    }

    internal void Stop()
    {
        if (Interlocked.Exchange(ref _stopped, 1) != 0)
        {
            return;
        }

        _stop.Cancel();
        // Ends the wait of the collecting worker.
        _received.Writer.TryComplete();
        _ = ReturnQueuedAsync();
    }

    // Passes every delivery that no worker got to unhandled, including those of the batch that is filling. The collector
    // stays usable. Call this one at a time, after the transport has stopped delivering.
    internal async Task ReturnWaitingAsync()
    {
        _returning = true;
        _wait.Interrupt();
        await _collecting.WaitAsync(CancellationToken.None).ConfigureAwait(false);

        try
        {
            while (_received.Reader.TryRead(out var delivery))
            {
                _unhandled(delivery);
            }
        }
        finally
        {
            _returning = false;
            _collecting.Release();
        }
    }

    // Every worker can be busy, so the queue is emptied here instead of by the next collection.
    private async Task ReturnQueuedAsync()
    {
        await _collecting.WaitAsync(CancellationToken.None).ConfigureAwait(false);

        try
        {
            while (_received.Reader.TryRead(out var delivery))
            {
                _unhandled(delivery);
            }

            _returned.TrySetResult();
        }
        catch (Exception error)
        {
            _returned.TrySetException(error);
        }
        finally
        {
            _collecting.Release();
        }
    }

    // Returns zero when the collector stops or ReturnWaitingAsync runs. The deliveries collected so far then go to unhandled.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> CollectAsync(T[] deliveries)
    {
        // Needs no cancellation token: a stop ends the current collection, and each waiting worker then ends in turn.
        await _collecting.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        _collected = 0;

        try
        {
            var count = await _executor.ReceiveAsync(deliveries, _stop.Token).ConfigureAwait(false);

            if (!_returning)
            {
                return count;
            }

            LeaveCollected(deliveries);
            return 0;
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
            LeaveCollected(deliveries);
            return 0;
        }
        finally
        {
            _collecting.Release();
        }
    }

    private void LeaveCollected(T[] deliveries)
    {
        for (var i = 0; i < _collected; i++)
        {
            _unhandled(deliveries[i]);
        }
    }

    private ValueTask<int> ReceiveAsync(Memory<T> destination, TimeSpan maximumWait, CancellationToken stop)
    {
        // Zero ends the batch.
        if (_returning || _singleDeliveries && _collected != 0)
        {
            return new(0);
        }

        if (_received.Reader.TryRead(out destination.Span[0]!))
        {
            _collected++;
            return new(1);
        }

        // Nothing has started the batch deadline yet, so an empty batch waits for its first message without polling.
        if (_collected == 0)
        {
            maximumWait = Timeout.InfiniteTimeSpan;
        }

        return maximumWait == TimeSpan.Zero ? new(0) : WaitAsync(destination, maximumWait, stop);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> WaitAsync(Memory<T> destination, TimeSpan maximumWait, CancellationToken stop)
    {
        var started = _clock.GetTimestamp();
        var remaining = maximumWait;

        do
        {
            if (maximumWait != Timeout.InfiniteTimeSpan)
            {
                remaining = maximumWait - _clock.GetElapsedTime(started);

                if (remaining <= TimeSpan.Zero)
                {
                    return 0;
                }
            }

            var pending = _wait.WaitAsync(remaining);

            // ReturnWaitingAsync sets the flag before it interrupts, so one side always sees the other.
            if (_returning)
            {
                _wait.Interrupt();
            }

            await pending.ConfigureAwait(false);
            stop.ThrowIfCancellationRequested();

            if (_returning)
            {
                return 0;
            }
        }
        while (!_received.Reader.TryRead(out destination.Span[0]!));

        _collected++;
        return 1;
    }
}
