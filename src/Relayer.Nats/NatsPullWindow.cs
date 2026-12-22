namespace Relayer.Nats;

// The pulls of one consumer between two pauses of its circuit. Cancelling it ends them, and Ended reports when no
// native fetch is left. It has no timer or linked token, so it needs no disposal.
internal sealed class NatsPullWindow
{
    private readonly CancellationTokenSource _cancel = new();
    private readonly TaskCompletionSource _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _fetches;

    internal CancellationToken Token => _cancel.Token;

    internal Task Ended => _ended.Task;

    // Every fetch that enters must leave. Returns false when no new fetch may start.
    internal bool TryEnter()
    {
        Interlocked.Increment(ref _fetches);

        if (!_cancel.IsCancellationRequested)
        {
            return true;
        }

        Leave();
        return false;
    }

    internal void Leave()
    {
        if (Interlocked.Decrement(ref _fetches) == 0 && _cancel.IsCancellationRequested)
        {
            _ended.TrySetResult();
        }
    }

    internal void Cancel()
    {
        _cancel.Cancel();

        if (Volatile.Read(ref _fetches) == 0)
        {
            _ended.TrySetResult();
        }
    }

    // For a stop of the consumer, which waits for the pull loops themselves.
    internal Task CancelAsync()
    {
        return _cancel.CancelAsync();
    }
}
