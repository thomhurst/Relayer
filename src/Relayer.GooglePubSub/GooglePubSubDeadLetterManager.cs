using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Relayer.Transports;

namespace Relayer.GooglePubSub;

// Pub/Sub can only read a topic by pulling from a subscription, which hides the messages from other receivers.
// Every operation holds one bounded batch and returns what it does not acknowledge.
internal sealed class GooglePubSubDeadLetterManager : IDeadLetterManager
{
    private static readonly TimeSpan s_hold = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan s_receiveLimit = TimeSpan.FromSeconds(30);
    private static readonly CallSettings s_pullLimit = CallSettings.FromExpiration(Google.Api.Gax.Expiration.FromTimeout(TimeSpan.FromSeconds(3)));

    private readonly GooglePubSubTransport _transport;
    private readonly TimeProvider _time;
    private readonly Dictionary<string, string> _sources = new(StringComparer.Ordinal);
    private readonly IReadOnlyList<DeadLetterSource> _listed;

    internal GooglePubSubDeadLetterManager(GooglePubSubTransport transport, IReadOnlyList<IConsumerDefinition> consumers, TimeProvider? time = null)
    {
        _transport = transport;
        _time = time ?? TimeProvider.System;

        foreach (var consumer in consumers)
        {
            AddSource(transport.TopicFor(consumer.Source), consumer.Failure.DeadLetterEndpoint!);
        }

        _listed = Array.AsReadOnly(_sources.Select(item => new DeadLetterSource(item.Key, item.Value)).ToArray());
    }

    private void AddSource(string destination, string deadLetterTopic)
    {
        if (destination == deadLetterTopic)
        {
            throw new InvalidOperationException($"Pub/Sub topic '{destination}' is both the source and the dead-letter topic of a consumer, so a redriven message would return as a dead letter. Configure a separate dead-letter topic to manage its dead letters.");
        }

        var subscriptions = _transport.SubscriptionsOn(deadLetterTopic).ToArray();

        if (subscriptions.Length == 0)
        {
            return;
        }

        if (subscriptions.Length > 1)
        {
            throw new InvalidOperationException($"Pub/Sub dead-letter topic '{deadLetterTopic}' has several declared subscriptions, and each holds its own copy of every message: {string.Join(", ", subscriptions.Select(item => $"'{item.Key}'"))}. Declare one subscription for dead-letter management.");
        }

        var (source, subscription) = subscriptions[0];

        if (subscription.EnableMessageOrdering)
        {
            throw new InvalidOperationException($"Pub/Sub dead-letter subscription '{source}' enables message ordering. Pub/Sub then delivers acknowledged messages again when an earlier message with the same ordering key returns, so a redriven message would stay a dead letter. Declare a dead-letter subscription without EnableMessageOrdering; redrive still keeps ordering keys.");
        }

        if (_sources.TryGetValue(source, out var existing) && existing != destination)
        {
            throw new InvalidOperationException($"Pub/Sub dead-letter topic '{deadLetterTopic}' has multiple redrive destinations. Configure a distinct dead-letter topic for each source topic.");
        }

        _sources[source] = destination;
    }

    public IReadOnlyList<DeadLetterSource> List()
    {
        return _listed;
    }

    public async ValueTask<DeadLetterPage> PeekAsync(string source, int maxMessages = 20, string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        GetDestination(source, maxMessages);

        if (cursor is not null)
        {
            throw new ArgumentException("Pub/Sub subscriptions have no read position to continue from. Omit the cursor; every peek pulls the messages that are available.", nameof(cursor));
        }

        var batch = Open(source);
        await using var lifetime = batch.ConfigureAwait(false);
        await batch.ReceiveAsync(maxMessages, cancellationToken).ConfigureAwait(false);
        var messages = batch.Held.Select(held => Snapshot(held.Message)).ToArray();
        await batch.ReleaseAsync().ConfigureAwait(false);
        return new(Array.AsReadOnly(messages), null);
    }

    public async ValueTask<int> RedriveAsync(string source, Func<DeadLetterMessage, bool>? filter = null,
        int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        var destination = TopicName.Parse(GetDestination(source, maxMessages));
        var batch = Open(source);
        await using var lifetime = batch.ConfigureAwait(false);
        // Receive the whole batch first. A redriven message that fails again at once can then not be examined twice.
        await batch.ReceiveAsync(maxMessages, cancellationToken).ConfigureAwait(false);
        var changed = 0;

        foreach (var held in batch.Held.ToArray())
        {
            cancellationToken.ThrowIfCancellationRequested();
            var selected = filter is null || filter(Snapshot(held.Message));
            // Also for a message that is not selected, so that a slow filter does not lose the messages that still wait.
            var isHeld = await batch.KeepAsync(cancellationToken).ConfigureAwait(false);

            if (!selected)
            {
                continue;
            }

            if (!isHeld)
            {
                throw new InvalidOperationException($"The redrive ran longer than the {(int)s_hold.TotalSeconds} seconds for which Pub/Sub holds a dead-letter message. The messages that were not redriven yet are available again.");
            }

            await _transport.PublisherApi.PublishAsync(destination, [CreateRedrive(held.Message)], cancellationToken).ConfigureAwait(false);
            await batch.AcknowledgeAsync(held).ConfigureAwait(false);
            changed++;
        }

        await batch.ReleaseAsync().ConfigureAwait(false);
        return changed;
    }

    public async ValueTask<int> PurgeAsync(string source, int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        GetDestination(source, maxMessages);
        var batch = Open(source);
        await using var lifetime = batch.ConfigureAwait(false);
        var removed = 0;

        while (removed < maxMessages && await batch.PullAsync(maxMessages - removed, cancellationToken).ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            removed += await batch.AcknowledgeAllAsync().ConfigureAwait(false);
        }

        return removed;
    }

    private string GetDestination(string source, int maxMessages)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxMessages, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxMessages, 100);
        ArgumentNullException.ThrowIfNull(source);
        return _sources.TryGetValue(source, out var destination) ? destination
            : throw new ArgumentException($"Unknown Pub/Sub dead-letter subscription '{source}'. Declare a subscription on the consumer's dead-letter topic in Subscriptions, and use List() to find configured subscriptions.", nameof(source));
    }

    private Batch Open(string source)
    {
        return new(_transport.SubscriberApi, source, _time);
    }

    private static DeadLetterMessage Snapshot(PubsubMessage message)
    {
        var result = new DeadLetterMessage
        {
            MessageId = message.MessageId,
            Body = message.Data.Memory
        };
        result.Features.Set(message);
        return result;
    }

    private static PubsubMessage CreateRedrive(PubsubMessage message)
    {
        var redrive = new PubsubMessage
        {
            Data = message.Data,
            OrderingKey = message.OrderingKey
        };

        foreach (var attribute in message.Attributes)
        {
            if (!GooglePubSubHostedService.IsServiceAttribute(attribute.Key))
            {
                redrive.Attributes.Add(attribute.Key, attribute.Value);
            }
        }

        return redrive;
    }

    private sealed class Batch(SubscriberServiceApiClient client, string subscription, TimeProvider time) : IAsyncDisposable
    {
        private readonly long _openedAt = time.GetTimestamp();
        private long _heldAt;

        internal List<ReceivedMessage> Held
        {
            get;
        } = [];

        internal async ValueTask ReceiveAsync(int maxMessages, CancellationToken cancellationToken)
        {
            while (Held.Count < maxMessages &&
                await PullAsync(maxMessages - Held.Count, cancellationToken).ConfigureAwait(false))
            {
            }
        }

        // Returns false when the subscription has no further message to offer, or the time limit has passed.
        internal async ValueTask<bool> PullAsync(int maxMessages, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (time.GetElapsedTime(_openedAt) >= s_receiveLimit)
            {
                return false;
            }

            var response = await PullCoreAsync(maxMessages).ConfigureAwait(false);

            if (response.ReceivedMessages.Count == 0)
            {
                return false;
            }

            var added = false;

            foreach (var message in response.ReceivedMessages)
            {
                // Pub/Sub can deliver a held message again. Its newest acknowledgement ID is the reliable one.
                var duplicate = Held.FindIndex(held => held.Message.MessageId == message.Message.MessageId);

                if (duplicate >= 0)
                {
                    Held[duplicate] = message;
                    continue;
                }

                Held.Add(message);
                added = true;
            }

            // The subscription's own deadline can be as short as ten seconds. Extend it for the complete batch.
            _heldAt = time.GetTimestamp();
            await ExtendAsync(cancellationToken).ConfigureAwait(false);
            return added;
        }

        // Not cancelled by the caller: Pub/Sub could hide messages whose acknowledgement IDs never arrive.
        private async ValueTask<PullResponse> PullCoreAsync(int maxMessages)
        {
            var request = new PullRequest
            {
                Subscription = subscription,
                MaxMessages = maxMessages
            };

            try
            {
                return await client.PullAsync(request, s_pullLimit).ConfigureAwait(false);
            }
            catch (RpcException error) when (error.StatusCode == StatusCode.DeadlineExceeded)
            {
                // Pub/Sub waits for a message, so an empty subscription normally ends this way.
                if (Held.Count != 0)
                {
                    return new();
                }
            }

            // A service that does not answer ends the same way. Ask for an immediate answer,
            // so that an outage fails instead of looking like an empty subscription.
#pragma warning disable CS0612, CS0618 // Discouraged for receiving, because it can miss messages. The pull above has already waited for them.
            request.ReturnImmediately = true;
#pragma warning restore CS0612, CS0618
            return await client.PullAsync(request, CancellationToken.None).ConfigureAwait(false);
        }

        // Returns false when the hold has ended. Pub/Sub can accept an extension that comes too late,
        // although another receiver already has the message, so only the clock can tell.
        internal async ValueTask<bool> KeepAsync(CancellationToken cancellationToken)
        {
            var elapsed = time.GetElapsedTime(_heldAt);

            if (elapsed >= s_hold)
            {
                return false;
            }

            if (elapsed >= s_hold / 2)
            {
                await ExtendAsync(cancellationToken).ConfigureAwait(false);
            }

            return true;
        }

        private async ValueTask ExtendAsync(CancellationToken cancellationToken)
        {
            // Taken before the request, so Pub/Sub holds the messages at least until s_hold has elapsed.
            var heldAt = time.GetTimestamp();
            await client.ModifyAckDeadlineAsync(subscription, Held.Select(held => held.AckId), (int)s_hold.TotalSeconds, cancellationToken).ConfigureAwait(false);
            _heldAt = heldAt;
        }

        // Never cancelled: Pub/Sub has already accepted the new message.
        internal async ValueTask AcknowledgeAsync(ReceivedMessage message)
        {
            await client.AcknowledgeAsync(subscription, [message.AckId], CancellationToken.None).ConfigureAwait(false);
            Held.Remove(message);
        }

        internal async ValueTask<int> AcknowledgeAllAsync()
        {
            await client.AcknowledgeAsync(subscription, Held.Select(held => held.AckId), CancellationToken.None).ConfigureAwait(false);
            var count = Held.Count;
            Held.Clear();
            return count;
        }

        internal async ValueTask ReleaseAsync()
        {
            var pending = Held.Select(held => held.AckId).ToArray();
            Held.Clear();

            // After the hold, Pub/Sub has already made the messages available.
            if (pending.Length == 0 || time.GetElapsedTime(_heldAt) >= s_hold)
            {
                return;
            }

            try
            {
                await client.ModifyAckDeadlineAsync(subscription, pending, 0, CancellationToken.None).ConfigureAwait(false);
            }
            catch (RpcException error)
            {
                throw new InvalidOperationException($"Pub/Sub did not confirm the return of the dead-letter messages. They are available again within {(int)s_hold.TotalSeconds} seconds.", error);
            }
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await ReleaseAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Keep the original failure. The messages are available again when their hold ends.
            }
        }
    }
}
