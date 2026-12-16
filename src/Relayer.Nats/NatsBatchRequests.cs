using NATS.Client.JetStream;
using Relayer.Transports;

namespace Relayer.Nats;

// The native pull requests of one batch consumer, created and validated once at startup.
internal sealed class NatsBatchRequests
{
    // Native requests reject a longer heartbeat, which the client derives from waits above one minute.
    private static readonly TimeSpan s_maxHeartbeat = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan s_minWait = TimeSpan.FromSeconds(1);

    internal required int Size
    {
        get; init;
    }

    internal required TimeSpan Wait
    {
        get; init;
    }

    // Fetches a whole batch. With a wait of zero, the server answers at once with the messages that are ready.
    internal required NatsJSFetchOpts Batch
    {
        get; init;
    }

    // Only used with a wait of zero: waits for a message when none is ready, then fetches the others that became ready.
    internal required NatsJSNextOpts First
    {
        get; init;
    }

    internal required NatsJSFetchOpts Rest
    {
        get; init;
    }

    internal required int MaxConsecutive503Errors
    {
        get; init;
    }

    internal static NatsBatchRequests? Create(ConsumerDefinition<NatsConsumerOptions> consumer)
    {
        if (consumer.BatchSize == 1)
        {
            return null;
        }

        var settings = consumer.Options.Settings;
        var wait = consumer.BatchWait;

        if (wait != TimeSpan.Zero && wait < s_minWait)
        {
            throw new NotSupportedException($"NATS consumer '{consumer.Source}': use a batch wait of at least 1 second, or TimeSpan.Zero to process the messages that are ready. The NATS client rejects shorter waits.");
        }

        if (settings is { MaxBytes: not null } or { ThresholdMsgs: not null } or { ThresholdBytes: not null } ||
            (settings.MaxMsgs is { } size && size != 1 && size != consumer.BatchSize) ||
            (wait != TimeSpan.Zero && settings.Expires is { } expires && expires != wait))
        {
            throw new NotSupportedException($"NATS consumer '{consumer.Source}': remove MaxMsgs, MaxBytes, Expires, ThresholdMsgs and ThresholdBytes from Settings. Batch(maxSize, maxWait) sets the native size and wait.");
        }

        if (wait != TimeSpan.Zero && settings.IdleHeartbeat is { } heartbeat && heartbeat > wait / 2)
        {
            throw new NotSupportedException($"NATS consumer '{consumer.Source}': set Settings.IdleHeartbeat to at most half of the batch wait, or remove it. The server rejects longer heartbeats.");
        }

        if (consumer.Options.CircuitBreaker is not null)
        {
            throw new NotSupportedException($"NATS consumer '{consumer.Source}': remove CircuitBreaker or use IHandler<TMessage> without Batch. The circuit breaker measures and holds single messages.");
        }

        var batch = new NatsJSFetchOpts
        {
            MaxMsgs = consumer.BatchSize,
            NotificationHandler = settings.NotificationHandler,
            PriorityGroup = settings.PriorityGroup,
            Expires = wait,
            IdleHeartbeat = settings.IdleHeartbeat ?? (wait / 2 > s_maxHeartbeat ? s_maxHeartbeat : null),
        };

        if (wait == TimeSpan.Zero)
        {
            // The server answers these at once. The native client still uses both values when a connection drops in between:
            // it stops waiting soon after Expires, and repeats the request as one that waits that long.
            batch = batch with
            {
                Expires = s_minWait,
                IdleHeartbeat = TimeSpan.Zero
            };
        }

        return new()
        {
            Size = consumer.BatchSize,
            Wait = wait,
            Batch = batch,
            Rest = batch with
            {
                MaxMsgs = consumer.BatchSize - 1
            },
            First = new()
            {
                Expires = settings.Expires,
                IdleHeartbeat = settings.IdleHeartbeat,
                NotificationHandler = settings.NotificationHandler,
                PriorityGroup = settings.PriorityGroup,
            },
            MaxConsecutive503Errors = settings.MaxConsecutive503Errors,
        };
    }
}
