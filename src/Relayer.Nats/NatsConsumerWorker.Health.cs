using Relayer.Transports;

namespace Relayer.Nats;

// Optional liveness state. The health package enables it before the consumer starts.
internal sealed partial class NatsConsumerWorker
{
    // One entry per pull loop: the UTC ticks when its current message arrived, or zero while it waits for one.
    // Null without the health package.
    private long[]? _active;
    private TimeProvider? _clock;
    private Task[]? _loops;

    internal IConsumerDefinition? Declaration
    {
        get; private set;
    }

    internal void TrackHealth(IConsumerDefinition declaration, TimeProvider? clock = null)
    {
        Declaration = declaration;
        _clock = clock ?? TimeProvider.System;
        _active = new long[concurrency];
    }

    // Null means that the consumer is not running.
    internal (bool IsIdle, DateTimeOffset LastProgressAt)? GetHealthState()
    {
        if (_active is not { } active || Volatile.Read(ref _loops) is not { } loops)
        {
            return null;
        }

        // A stop cancels the pull before the loops end.
        var stopped = Volatile.Read(ref _pull) is not { IsCancellationRequested: false };

        foreach (var loop in loops)
        {
            if (loop.IsFaulted)
            {
                throw new InvalidOperationException($"NATS consumer '{stream}/{name}' stopped after a native receive failure. Restart the host after correcting it.", loop.Exception);
            }

            // One ended loop leaves the consumer below its configured concurrency.
            stopped |= loop.IsCompleted;
        }

        if (stopped)
        {
            return null;
        }

        var oldest = long.MaxValue;

        foreach (ref var slot in active.AsSpan())
        {
            var startedAt = Volatile.Read(ref slot);

            if (startedAt != 0)
            {
                oldest = Math.Min(oldest, startedAt);
            }
        }

        return oldest == long.MaxValue ? (true, _clock!.GetUtcNow()) : (false, new DateTimeOffset(oldest, TimeSpan.Zero));
    }
}
