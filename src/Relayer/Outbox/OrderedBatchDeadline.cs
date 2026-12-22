using System.Runtime.CompilerServices;

namespace Relayer;

// A stop cancels only Send, so the worker can still record the messages that the broker accepted before it stopped.
// The batch time limit cancels both tokens, and rolls back work that is not committed by then.
internal readonly record struct OrderedBatchCancellation(CancellationToken Send, CancellationToken Batch)
{
    // Batch is always cancelled before Send when the time limit expires.
    internal bool StopRequested => Send.IsCancellationRequested && !Batch.IsCancellationRequested;

    // One token means that its cancellation abandons the whole batch.
    public static implicit operator OrderedBatchCancellation(CancellationToken cancellationToken)
    {
        return new(cancellationToken, cancellationToken);
    }
}

// Reused by successive batches of one slot. Start and ResetAsync allocate nothing unless a batch was cancelled.
internal sealed class OrderedBatchDeadline : IDisposable
{
    private readonly CancellationToken _stopping;
    private readonly CancellationToken _turn;
    private CancellationTokenSource _batch;
    private CancellationTokenSource _send;
    private CancellationTokenRegistration _expiry;

    // The optional turn token ends the batch itself. It must not be cancelled by a stop.
    internal OrderedBatchDeadline(CancellationToken stoppingToken, CancellationToken turnToken = default)
    {
        _stopping = stoppingToken;
        _turn = turnToken;
        _batch = CancellationTokenSource.CreateLinkedTokenSource(turnToken);
        _send = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
    }

    internal OrderedBatchCancellation Start(TimeSpan timeout, Action<CancellationTokenSource, TimeSpan>? scheduleTimeout)
    {
        OrderedLaneWorker.ScheduleTimeout(_batch, timeout, scheduleTimeout);
        _expiry = _batch.Token.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), _send);
        return new(_send.Token, _batch.Token);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask ResetAsync()
    {
        _batch.CancelAfter(Timeout.InfiniteTimeSpan);
        // Waits for an expiry callback that is running, so that it cannot cancel the next batch or a disposed source.
        await _expiry.DisposeAsync().ConfigureAwait(false);
        _expiry = default;

        if (!_batch.TryReset())
        {
            _batch.Dispose();
            _batch = CancellationTokenSource.CreateLinkedTokenSource(_turn);
        }

        if (!_send.TryReset())
        {
            _send.Dispose();
            _send = CancellationTokenSource.CreateLinkedTokenSource(_stopping);
        }
    }

    public void Dispose()
    {
        _expiry.Dispose();
        _batch.Dispose();
        _send.Dispose();
    }
}
