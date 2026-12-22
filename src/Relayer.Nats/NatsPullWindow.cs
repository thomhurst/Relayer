namespace Relayer.Nats;

// The pulls of one consumer between two pauses of its circuit. Cancelling it ends them, and Ended reports when none is
// left. A pull is one fetch of a batch consumer, or a whole ConsumeAsync enumeration. It has no timer or linked token, so
// it needs no disposal.
internal sealed class NatsPullWindow
{
    private readonly CancellationTokenSource _cancel = new();
    private readonly TaskCompletionSource _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _pulls;

    internal CancellationToken Token => _cancel.Token;

    internal Task Ended => _ended.Task;

    // Every pull that enters must leave. Returns false when no new pull may start.
    internal bool TryEnter()
    {
        Interlocked.Increment(ref _pulls);

        if (!_cancel.IsCancellationRequested)
        {
            return true;
        }

        Leave();
        return false;
    }

    internal void Leave()
    {
        if (Interlocked.Decrement(ref _pulls) == 0 && _cancel.IsCancellationRequested)
        {
            _ended.TrySetResult();
        }
    }

    internal void Cancel()
    {
        _cancel.Cancel();

        if (Volatile.Read(ref _pulls) == 0)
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
