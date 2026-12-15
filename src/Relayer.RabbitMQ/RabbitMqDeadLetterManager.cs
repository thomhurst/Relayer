using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

// AMQP 0-9-1 cannot read a queue without taking its messages. Every operation holds one bounded batch
// unacknowledged on its own channel, so it sees each message once and the broker returns what it does not settle.
internal sealed class RabbitMqDeadLetterManager : IDeadLetterManager
{
    private readonly RabbitMqNativeTransport _transport;
    private readonly Dictionary<string, string> _sources = new(StringComparer.Ordinal);
    private readonly SortedSet<string> _unresolved = new(StringComparer.Ordinal);
    private readonly IReadOnlyList<DeadLetterSource> _listed;

    internal RabbitMqDeadLetterManager(RabbitMqNativeTransport transport, IReadOnlyList<IConsumerDefinition> consumers)
    {
        _transport = transport;

        foreach (var consumer in consumers)
        {
            var endpoint = consumer.Failure.DeadLetterEndpoint ?? RabbitMqConsumer.DefaultDeadLetterEndpoint(consumer.Source);
            var queues = FindQueues(endpoint, transport.Options.Bindings);

            if (queues.Length == 0)
            {
                _unresolved.Add(endpoint);
            }

            foreach (var queue in queues)
            {
                if (_sources.TryGetValue(queue, out var destination) && destination != consumer.Source)
                {
                    throw new InvalidOperationException($"RabbitMQ dead-letter queue '{queue}' has multiple redrive destinations. Configure a distinct dead-letter queue for each source.");
                }

                _sources[queue] = consumer.Source;
            }
        }

        _listed = Array.AsReadOnly(_sources.Select(item => new DeadLetterSource(item.Key, item.Value)).ToArray());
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
            throw new ArgumentException("RabbitMQ queues have no read position to continue from. Omit the cursor; every peek starts at the head of the queue.", nameof(cursor));
        }

        var batch = await OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var lifetime = batch.ConfigureAwait(false);
        await batch.ReceiveAsync(source, maxMessages, cancellationToken).ConfigureAwait(false);
        var messages = new DeadLetterMessage[batch.Messages.Count];

        for (var i = 0; i < messages.Length; i++)
        {
            messages[i] = Snapshot(batch.Messages[i]);
        }

        await batch.CompleteAsync().ConfigureAwait(false);
        return new(Array.AsReadOnly(messages), null);
    }

    public async ValueTask<int> RedriveAsync(string source, Func<DeadLetterMessage, bool>? filter = null,
        int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        var destination = GetDestination(source, maxMessages);
        var batch = await OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var lifetime = batch.ConfigureAwait(false);
        // Receive the whole batch first. A redriven message that fails again at once can then not be examined twice.
        await batch.ReceiveAsync(source, maxMessages, cancellationToken).ConfigureAwait(false);
        IChannel? publisher = null;
        var changed = 0;

        try
        {
            foreach (var message in batch.Messages)
            {
                cancellationToken.ThrowIfCancellationRequested();

                if (filter is not null && !filter(Snapshot(message)))
                {
                    continue;
                }

                batch.ThrowIfInterrupted();
                // A failed publish can close its channel. A separate one keeps the batch able to return its messages.
                publisher ??= await _transport.Connection.CreateChannelAsync(_transport.Options.PublisherChannelOptions, cancellationToken).ConfigureAwait(false);
                // Confirmation tracking completes this call only after the broker confirms, and throws for a nack or an unroutable message.
                await publisher.BasicPublishAsync("", destination, mandatory: true, CopyProperties(message.BasicProperties), message.Body, cancellationToken).ConfigureAwait(false);
                await batch.AcknowledgeAsync(message).ConfigureAwait(false);
                changed++;
            }

            await batch.CompleteAsync().ConfigureAwait(false);
            return changed;
        }
        finally
        {
            if (publisher is not null)
            {
                await publisher.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    public async ValueTask<int> PurgeAsync(string source, int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        GetDestination(source, maxMessages);
        var batch = await OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var lifetime = batch.ConfigureAwait(false);
        await batch.ReceiveAsync(source, maxMessages, cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();

        foreach (var message in batch.Messages)
        {
            await batch.AcknowledgeAsync(message).ConfigureAwait(false);
        }

        await batch.CompleteAsync().ConfigureAwait(false);
        return batch.Messages.Count;
    }

    // The default exchange routes to the queue named by the key. For a named exchange, only a declared binding names the queue.
    private static string[] FindQueues(string endpoint, IEnumerable<RabbitMqBinding> bindings)
    {
        var (exchange, routingKey) = RabbitMqSendEndpoint.ParseDestination(endpoint);

        if (exchange.Length == 0)
        {
            return [routingKey];
        }

        return bindings.Where(binding => binding.Exchange == exchange && binding.RoutingKey == routingKey)
            .Select(binding => binding.Queue).Distinct(StringComparer.Ordinal).ToArray();
    }

    private string GetDestination(string source, int maxMessages)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxMessages, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxMessages, 100);
        ArgumentNullException.ThrowIfNull(source);

        if (_sources.TryGetValue(source, out var destination))
        {
            return destination;
        }

        var error = $"Unknown RabbitMQ dead-letter queue '{source}'. Use List() to find configured queues.";

        if (_unresolved.Count != 0)
        {
            error += $" The queue behind these dead-letter endpoints is unknown: '{string.Join("', '", _unresolved)}'. Set DeadLetterEndpoint to ':queue-name', or add the binding with the same exchange and routing key to RabbitMqTransportOptions.Bindings.";
        }

        throw new ArgumentException(error, nameof(source));
    }

    private async ValueTask<Batch> OpenAsync(CancellationToken cancellationToken)
    {
        return new(await _transport.Connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false));
    }

    private static DeadLetterMessage Snapshot(BasicGetResult message)
    {
        var result = new DeadLetterMessage
        {
            MessageId = MessageId(message.BasicProperties),
            Body = message.Body
        };
        result.Features.Set(message);
        return result;
    }

    // Relayer sends carry their ID in the CloudEvents header and leave the native property to the application.
    private static string? MessageId(IReadOnlyBasicProperties properties)
    {
        if (properties.IsMessageIdPresent())
        {
            return properties.MessageId;
        }

        return properties.Headers?.TryGetValue("cloudEvents:id", out var id) == true && id is byte[] utf8
            ? Encoding.UTF8.GetString(utf8) : null;
    }

    private static BasicProperties CopyProperties(IReadOnlyBasicProperties original)
    {
        var headers = new RabbitMqHeaders();

        if (original.Headers is { } originalHeaders)
        {
            foreach (var header in originalHeaders)
            {
                // CC and BCC are routing instructions: they would send copies to other queues, and the broker would
                // confirm a message that never reached a missing source queue. The counts belong to the dead-letter queue.
                if (header.Key is not ("CC" or "BCC" or "x-delivery-count" or "x-acquired-count"))
                {
                    headers[header.Key] = header.Value;
                }
            }
        }

        // Keep the original creation context when the native client traces the publish.
        headers.PreserveContext = null;
        return new(original)
        {
            Headers = headers
        };
    }

    private sealed class Batch : IAsyncDisposable
    {
        private readonly IChannel _channel;
        private readonly HashSet<ulong> _unsettled = [];
        private volatile bool _interrupted;

        internal Batch(IChannel channel)
        {
            _channel = channel;
            channel.ChannelShutdownAsync += OnShutdown;
        }

        internal List<BasicGetResult> Messages
        {
            get;
        } = [];

        internal async ValueTask ReceiveAsync(string queue, int maxMessages, CancellationToken cancellationToken)
        {
            while (Messages.Count < maxMessages &&
                await _channel.BasicGetAsync(queue, autoAck: false, cancellationToken).ConfigureAwait(false) is { } message)
            {
                Messages.Add(message);
                _unsettled.Add(message.DeliveryTag);
            }
        }

        // Never cancelled: the caller has already published or chosen to delete this message.
        internal async ValueTask AcknowledgeAsync(BasicGetResult message)
        {
            await _channel.BasicAckAsync(message.DeliveryTag, multiple: false, CancellationToken.None).ConfigureAwait(false);
            _unsettled.Remove(message.DeliveryTag);
        }

        // The native client recovers a closed channel and then ignores its old delivery tags without an error.
        internal void ThrowIfInterrupted()
        {
            if (_interrupted)
            {
                throw new InvalidOperationException("The RabbitMQ channel closed during dead-letter maintenance. The broker returned every message that it had not settled; inspect the queue before you repeat the operation.");
            }
        }

        // Returns the rest and waits until the broker has processed every settlement on this channel.
        internal async ValueTask CompleteAsync()
        {
            await RequeueAsync().ConfigureAwait(false);
            ThrowIfInterrupted();
            _channel.ChannelShutdownAsync -= OnShutdown;
            await _channel.CloseAsync().ConfigureAwait(false);
        }

        // Closing the channel also returns the messages, but RabbitMQ 4.3 and later count only that
        // toward a quorum queue's delivery limit, not an explicit nack.
        private async ValueTask RequeueAsync()
        {
            if (_unsettled.Count == 0)
            {
                return;
            }

            // Multiple covers every unsettled tag up to this one. The client ignores the AMQP shorthand of tag 0.
            await _channel.BasicNackAsync(_unsettled.Max(), multiple: true, requeue: true, CancellationToken.None).ConfigureAwait(false);
            _unsettled.Clear();
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await RequeueAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Keep the original failure. The broker returns unsettled messages when the channel closes.
            }

            await _channel.DisposeAsync().ConfigureAwait(false);
        }

        private Task OnShutdown(object sender, ShutdownEventArgs args)
        {
            _interrupted = true;
            return Task.CompletedTask;
        }
    }
}
