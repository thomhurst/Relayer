using System.Runtime.CompilerServices;
using System.Threading.Channels;
using System.Threading.Tasks.Sources;
using Relayer.InMemory;

namespace Relayer.Pipeline;

// Waits for a readable channel or a time limit, for a BatchReceiveExecutor that reads a channel. One receive loop at a time
// owns it and reuses its timer, signal and callbacks, so a batch that fills one message at a time creates no timer or task
// for each arrival. The channel must not allow synchronous continuations.
internal sealed class ChannelWait<T> : IValueTaskSource, IDisposable
{
    private readonly ChannelReader<T> _reader;
    private readonly TimeProvider _clock;
    private readonly Action _channelReady;
    private ManualResetValueTaskSourceCore<bool> _signal;
    private ConfiguredValueTaskAwaitable<bool>.ConfiguredValueTaskAwaiter _channel;
    private ITimer? _timer;
    private int _waiting;

    // A channel wait outlives a time limit that passes first. The next wait reuses it, so none is abandoned.
    private bool _watching;

    internal ChannelWait(ChannelReader<T> reader, TimeProvider clock)
    {
        _reader = reader;
        _clock = clock;
        _channelReady = ChannelReady;
    }

    // Can return early. The caller tries to read, then checks its own deadline.
    internal ValueTask WaitAsync(TimeSpan limit)
    {
        _signal.Reset();

        // Publish the wait before reading _watching. ChannelReady clears _watching before it signals,
        // so either this call sees the finished channel wait or ChannelReady sees this wait.
        Interlocked.Exchange(ref _waiting, 1);

        if (!Volatile.Read(ref _watching))
        {
            _channel = _reader.WaitToReadAsync().ConfigureAwait(false).GetAwaiter();

            if (_channel.IsCompleted)
            {
                _channel.GetResult();
                Signal(runAsynchronously: false);
                return new(this, _signal.Version);
            }

            _watching = true;
            _channel.UnsafeOnCompleted(_channelReady);
        }

        if (limit != Timeout.InfiniteTimeSpan)
        {
            (_timer ??= CreateTimer()).Change(InMemoryTimer.Limit(_clock, limit), Timeout.InfiniteTimeSpan);
        }

        return new(this, _signal.Version);
    }

    // Ends the current wait early. Any thread can call this.
    internal void Interrupt()
    {
        Signal(runAsynchronously: true);
    }

    private ITimer CreateTimer()
    {
        using (ExecutionContext.IsFlowSuppressed() ? default : ExecutionContext.SuppressFlow())
        {
            // The receive loop must not run on the timer's callback.
            return _clock.CreateTimer(static state => ((ChannelWait<T>)state!).Signal(runAsynchronously: true), this,
                Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        }
    }

    // The channel already runs this on the thread pool, so the receive loop can continue here.
    private void ChannelReady()
    {
        _channel.GetResult();
        Volatile.Write(ref _watching, false);
        Signal(runAsynchronously: false);
    }

    // The timer of an earlier wait can signal a later one. That wait then returns early.
    private void Signal(bool runAsynchronously)
    {
        if (Interlocked.Exchange(ref _waiting, 0) == 1)
        {
            _signal.RunContinuationsAsynchronously = runAsynchronously;
            _signal.SetResult(true);
        }
    }

    void IValueTaskSource.GetResult(short token)
    {
        _signal.GetResult(token);
    }

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token)
    {
        return _signal.GetStatus(token);
    }

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        _signal.OnCompleted(continuation, state, token, flags);
    }

    public void Dispose()
    {
        _timer?.Dispose();
    }
}
