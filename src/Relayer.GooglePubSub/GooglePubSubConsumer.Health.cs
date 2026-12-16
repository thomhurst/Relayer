using Relayer.Transports;

namespace Relayer.GooglePubSub;

internal sealed partial class GooglePubSubConsumer
{
    // Activation time of each running handler. Null unless the optional health package is registered.
    private long[]? _active;
    private TimeProvider _healthClock = TimeProvider.System;

    internal IConsumerDefinition? Declaration
    {
        get; init;
    }

    internal void EnableHealthTracking(int concurrency, TimeProvider clock)
    {
        _healthClock = clock;
        _active = new long[concurrency];
    }

    /// <summary>Reads the oldest running handler, or idle. Null when the subscriber is not running.</summary>
    internal (bool IsIdle, DateTimeOffset LastProgressAt)? GetHealthState()
    {
        var completion = Completion;

        if (completion.Exception is { } failure)
        {
            throw new InvalidOperationException("Pub/Sub subscriber stopped. Recreate the host after correcting the native client failure.", failure.InnerException);
        }

        // With a circuit breaker, Completion also spans each pause, so a paused consumer reports as idle.
        if (_active is not { } active || completion.IsCompleted || Volatile.Read(ref _stopping))
        {
            return null;
        }

        var oldest = long.MaxValue;

        foreach (ref var slot in active.AsSpan())
        {
            var activated = Volatile.Read(ref slot);

            if (activated != 0)
            {
                oldest = Math.Min(oldest, activated);
            }
        }

        return oldest == long.MaxValue ? (true, _healthClock.GetUtcNow()) : (false, new DateTimeOffset(oldest, TimeSpan.Zero));
    }
}
