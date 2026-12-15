using System.Collections.Frozen;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Amazon;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Microsoft.Extensions.Logging;
using Relayer.Transports;

namespace Relayer.AmazonSqs;

internal sealed class SnsSendTransport : ITransport, ITransportSendTracing
{
    private const string MaximumMessageSizeAttribute = "MaximumMessageSize";
    private const int DefaultMaximumMessageBytes = 262_144;

    private readonly IAmazonSimpleNotificationService _client;
    private readonly bool _ownsClient;
    private readonly FrozenDictionary<string, Endpoint> _endpoints;
    private readonly AmazonSnsTransportOptions _options;
    private readonly SlotPool<SnsSendState> _singles = new(pageSize: 32, capacity: 256);
    private readonly SnsOperationPool _operations = new();
    private readonly Lock _topicCacheLock = new();
    private SqsSendTransport? _queues;
    private int _disposed;

    internal static void ValidateDeclarations(string name, AmazonSnsTransportOptions options, IEnumerable<string> destinations)
    {
        ArgumentNullException.ThrowIfNull(options.Sns);
        var names = new HashSet<string>(StringComparer.Ordinal);

        foreach (var topic in options.Topics)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(topic.Name);

            if (!names.Add(topic.Name))
            {
                throw new InvalidOperationException($"SNS transport '{name}': duplicate topic '{topic.Name}'.");
            }

            var fifo = topic.Name.EndsWith(".fifo", StringComparison.Ordinal);
            var declaresFifo = topic.Attributes?.TryGetValue("FifoTopic", out var value) == true && value == "true";

            if (fifo != declaresFifo)
            {
                throw new InvalidOperationException($"SNS topic '{topic.Name}': .fifo and FifoTopic=true must agree.");
            }
        }

        foreach (var destination in destinations)
        {
            if (!names.Contains(destination))
            {
                throw new InvalidOperationException($"SNS destination '{destination}' needs a native CreateTopicRequest declaration.");
            }
        }

        var subscriptionAttributes = new Dictionary<(string TopicArn, string QueueArn), Dictionary<string, string>>();

        foreach (var subscription in options.Subscriptions)
        {
            if (subscription.Protocol != "sqs" || string.IsNullOrWhiteSpace(subscription.TopicArn) ||
                string.IsNullOrWhiteSpace(subscription.Endpoint) || subscription.Attributes is not { } attributes ||
                attributes.GetValueOrDefault("RawMessageDelivery") != "true")
            {
                throw new InvalidOperationException("SNS subscriptions require explicit topic/queue ARNs, Protocol=sqs and RawMessageDelivery=true to preserve CloudEvents attributes.");
            }

            var identity = (subscription.TopicArn, subscription.Endpoint);

            if (subscriptionAttributes.TryGetValue(identity, out var existing))
            {
                if (existing.Count != attributes.Count || existing.Any(attribute =>
                    !attributes.TryGetValue(attribute.Key, out var value) || !AttributeEquals(attribute.Key, attribute.Value, value)))
                {
                    throw new InvalidOperationException($"SNS subscription '{identity.TopicArn}' to '{identity.Endpoint}' has conflicting attribute declarations. Declare one set of attributes for this subscription.");
                }
            }
            else
            {
                subscriptionAttributes.Add(identity, attributes);
            }
        }

        SqsSendTransport.ValidateDeclarations(name, options.QueueTopology, []);
    }

    internal SnsSendTransport(string name, IAmazonSimpleNotificationService client, bool ownsClient, AmazonSnsTransportOptions options,
        MessageTracing? tracing = null, ILoggerFactory? logging = null, IReadOnlyDictionary<string, string>? identityHeaders = null)
    {
        Name = name;
        _client = client;
        _ownsClient = ownsClient;
        _options = options;
        // Capability validation runs before topic ARNs are resolved, so match the declared topic names.
        var topicsWithUnorderedSubscribers = new HashSet<string>(StringComparer.Ordinal);

        foreach (var subscription in options.Subscriptions)
        {
            if (subscription.Protocol == "sqs" &&
                Arn.TryParse(subscription.TopicArn, out var topicArn) && topicArn.Service == "sns" &&
                (!Arn.TryParse(subscription.Endpoint, out var queueArn) || queueArn.Service != "sqs" ||
                 !queueArn.Resource.EndsWith(".fifo", StringComparison.Ordinal)))
            {
                topicsWithUnorderedSubscribers.Add(topicArn.Resource);
            }
        }

        var server = tracing is null ? default : AwsServerEndpoint.Resolve(client, client.DetermineServiceOperationEndpoint, new PublishRequest());
        var endpoints = new Dictionary<string, Endpoint>(StringComparer.Ordinal);

        foreach (var declaration in options.Topics)
        {
            var fifo = declaration.Name.EndsWith(".fifo", StringComparison.Ordinal);
            var orderedByKey = fifo && !topicsWithUnorderedSubscribers.Contains(declaration.Name);
            var endpoint = new Endpoint(declaration, identityHeaders?.GetValueOrDefault(declaration.Name) ?? "ce_id", fifo, orderedByKey);

            if (tracing is not null)
            {
                endpoint.Tracing = new(tracing, new()
                {
                    System = "aws.sns",
                    Destination = declaration.Name,
                    ServerAddress = server.Address,
                    ServerPort = server.Port
                },
                    SendCoreAsync, SendBatchCoreAsync, logging?.CreateLogger<SnsSendTransport>());
            }

            endpoints.Add(declaration.Name, endpoint);
        }

        _endpoints = endpoints.ToFrozenDictionary(StringComparer.Ordinal);
    }

    public string Name
    {
        get;
    }

    private Endpoint GetEndpoint(string destination)
    {
        return _endpoints.TryGetValue(destination, out var endpoint) ? endpoint
                : throw new InvalidOperationException($"SNS transport '{Name}': undeclared topic '{destination}'.");
    }

    public TransportCapabilities GetCapabilities(string endpoint)
    {
        return GetEndpoint(endpoint).Capabilities;
    }

    public SendTracing? GetSendTracing(string destination)
    {
        return GetEndpoint(destination).Tracing;
    }

    public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        return GetEndpoint(message.Destination).Tracing is { } tracing ? tracing.SendAsync(message, cancellationToken) : SendCoreAsync(message, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendCoreAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        Check(cancellationToken);
        var endpoint = GetEndpoint(message.Destination);
        var topic = GetResolvedTopic(endpoint);
        var arn = topic.Arn;
        ValidateMessage(message, endpoint);
        var state = _singles.TryRent() ?? new SnsSendState("0");
        var activity = message.SendActivity;
        Enrich(activity, arn, null);

        try
        {
            var size = state.Prepare(message, arn, endpoint.Fifo, endpoint.IdentityHeader);
            ValidateSize(endpoint, size, topic.MaximumMessageBytes);
            cancellationToken.ThrowIfCancellationRequested();

            endpoint.Tracing?.RecordNativeSend();
            var duration = endpoint.Tracing?.StartNativeSend() ?? default;
            var failed = true;

            try
            {
                var response = await _client.PublishAsync(state.Request, cancellationToken).ConfigureAwait(false);
                failed = false;
                Enrich(activity, arn, response.ResponseMetadata?.RequestId);
            }
            finally
            {
                duration.Complete(failed);
            }
        }
        catch (AmazonSimpleNotificationServiceException error)
        {
            Enrich(activity, arn, error.RequestId);
            throw;
        }
        finally
        {
            state.Clear();
            _singles.TryReturn(state);
        }
    }

    public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        try
        {
            Check(cancellationToken);

            if (messages.IsEmpty)
            {
                return default;
            }

            var end = AwsBatch.GroupEnd(messages.Span, 0);
            return end == messages.Length
                ? SendGroupAsync(messages, cancellationToken)
                : SendGroupsAsync(messages, end, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }
        catch (Exception error)
        {
            return ValueTask.FromException(error);
        }
    }

    private ValueTask SendGroupAsync(ReadOnlyMemory<OutgoingMessage> group, CancellationToken cancellationToken)
    {
        var tracing = GetEndpoint(group.Span[0].Destination).Tracing;
        return tracing is null ? SendBatchCoreAsync(group, cancellationToken) : tracing.SendBatchAsync(group, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendGroupsAsync(ReadOnlyMemory<OutgoingMessage> messages, int end, CancellationToken cancellationToken)
    {
        var start = 0;

        while (true)
        {
            try
            {
                await SendGroupAsync(messages.Slice(start, end - start), cancellationToken).ConfigureAwait(false);
            }
            catch (AmazonSnsBatchException error)
            {
                error.GroupOffset = start;
                throw;
            }

            if (end == messages.Length)
            {
                return;
            }

            start = end;
            end = AwsBatch.GroupEnd(messages.Span, start);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendBatchCoreAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        Check(cancellationToken);

        if (messages.IsEmpty)
        {
            return;
        }

        var endpoint = GetEndpoint(messages.Span[0].Destination);
        var topic = GetResolvedTopic(endpoint);
        var arn = topic.Arn;
        var maximumMessageBytes = topic.MaximumMessageBytes;
        var activity = messages.Span[0].SendActivity;
        var state = _operations.Rent();
        var count = 0;
        var bytes = 0;
        var batchStart = 0;
        state.Batch.TopicArn = arn;

        try
        {
            var i = 0;

            while (true)
            {
                var size = 0;

                while (i < messages.Length)
                {
                    Check(cancellationToken);
                    ValidateMessage(messages.Span[i], endpoint);

                    if (count == 10)
                    {
                        break;
                    }

                    var pending = state.Messages[count];
                    state.Used = count + 1;
                    size = pending.Prepare(messages.Span[i], arn, endpoint.Fifo, endpoint.IdentityHeader);
                    ValidateSize(endpoint, size, maximumMessageBytes);

                    if (count > 0 && bytes + size > maximumMessageBytes)
                    {
                        break;
                    }

                    state.AddEntry(count++);
                    bytes += size;
                    i++;
                }

                Enrich(activity, state.Batch.TopicArn, null);
                cancellationToken.ThrowIfCancellationRequested();

                endpoint.Tracing?.RecordNativeSend(state.Batch.PublishBatchRequestEntries.Count);
                var duration = endpoint.Tracing?.StartNativeSend() ?? default;
                var failed = true;

                try
                {
                    var response = await _client.PublishBatchAsync(state.Batch, cancellationToken).ConfigureAwait(false);
                    Enrich(activity, state.Batch.TopicArn, response.ResponseMetadata?.RequestId);

                    if (response.Failed is { Count: > 0 })
                    {
                        throw new AmazonSnsBatchException(response, batchStart);
                    }

                    failed = false;
                }
                catch (AmazonSimpleNotificationServiceException error)
                {
                    Enrich(activity, state.Batch.TopicArn, error.RequestId);
                    throw;
                }
                finally
                {
                    duration.Complete(failed);
                }

                if (i == messages.Length)
                {
                    return;
                }

                for (var j = 0; j < count; j++)
                {
                    state.Messages[j].Clear();
                }

                state.Batch.PublishBatchRequestEntries.Clear();
                batchStart = i;
                bytes = 0;

                if (state.Used > count)
                {
                    // Carry the prepared entry across a byte boundary without repeating its callback.
                    (state.Messages[0], state.Messages[count]) = (state.Messages[count], state.Messages[0]);
                    state.AddEntry(0);
                    bytes = size;
                    i++;
                    count = 1;
                }
                else
                {
                    count = 0;
                }

                state.Used = count;
            }
        }
        finally
        {
            _operations.Return(state);
        }
    }

    private static void Enrich(Activity? activity, string arn, string? requestId)
    {
        activity?.SetTag("aws.sns.topic.arn", arn);

        if (requestId is not null)
        {
            activity?.SetTag("aws.request_id", requestId);
        }
    }

    private ResolvedTopic GetResolvedTopic(Endpoint endpoint)
    {
        return endpoint.Topic ?? throw new InvalidOperationException($"SNS transport '{Name}': start the host or apply topology before sending.");
    }

    private static void ValidateMessage(OutgoingMessage message, Endpoint endpoint)
    {
        if (message.IsTombstone)
        {
            throw new NotSupportedException("SNS does not support tombstones.");
        }

        if (message.OrderingKey is not null && !endpoint.Fifo)
        {
            throw new NotSupportedException("SNS ordering keys require a FIFO topic.");
        }
    }

    private static void ValidateSize(Endpoint endpoint, int size, int maximumMessageBytes)
    {
        if (size > maximumMessageBytes)
        {
            throw new InvalidOperationException($"SNS message for '{endpoint.Declaration.Name}' exceeds {maximumMessageBytes} bytes including attributes.");
        }
    }

    private void Check(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        Check(cancellationToken);
        var topicArns = await ResolveTopicsAsync(cancellationToken).ConfigureAwait(false);
        var topics = new Dictionary<Endpoint, ResolvedTopic>(_endpoints.Count);

        foreach (var endpoint in _endpoints.Values)
        {
            if (!topicArns.TryGetValue(endpoint, out var arn))
            {
                throw new InvalidOperationException($"Missing SNS topic '{endpoint.Declaration.Name}'. Provision topology explicitly before sending.");
            }

            var actual = await _client.GetTopicAttributesAsync(arn, cancellationToken).ConfigureAwait(false);
            topics.Add(endpoint, endpoint.Resolve(arn, actual.Attributes));
        }

        UpdateTopicCache(topics, cancellationToken);
    }

    private async Task<Dictionary<Endpoint, string>> ResolveTopicsAsync(CancellationToken cancellationToken)
    {
        // Native pagination is null-safe in SDK v4, unlike FindTopicAsync (aws/aws-sdk-net#4586).
        var topicArns = new Dictionary<Endpoint, string>(_endpoints.Count);
        var topics = _client.Paginators.ListTopics(new ListTopicsRequest()).Topics;

        await foreach (var topic in topics.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            var name = topic.TopicArn[(topic.TopicArn.LastIndexOf(':') + 1)..];

            if (_endpoints.TryGetValue(name, out var endpoint))
            {
                topicArns[endpoint] = topic.TopicArn;
            }
        }

        return topicArns;
    }

    public async ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
    {
        Check(cancellationToken);

        if (mode == TopologyMode.None)
        {
            return new([]);
        }

        if (mode is not (TopologyMode.Validate or TopologyMode.Provision))
        {
            throw new ArgumentOutOfRangeException(nameof(mode));
        }

        var differences = new List<string>();

        if (_options.QueueTopology.Queues.Count != 0)
        {
            if (_queues is null)
            {
                var options = _options.QueueTopology;
                var client = options.SqsClient ?? new AmazonSQSClient(options.Sqs);
                _queues = new(Name, client, options.SqsClient is null, options);
            }

            differences.AddRange((await _queues.ApplyTopologyAsync(mode, cancellationToken).ConfigureAwait(false)).Differences);
        }

        var topicArns = await ResolveTopicsAsync(cancellationToken).ConfigureAwait(false);
        var topics = new Dictionary<Endpoint, ResolvedTopic>(_endpoints.Count);

        foreach (var endpoint in _endpoints.Values)
        {
            if (!topicArns.TryGetValue(endpoint, out var arn))
            {
                if (mode == TopologyMode.Validate)
                {
                    differences.Add($"Missing SNS topic '{endpoint.Declaration.Name}'. Provision it explicitly.");
                    continue;
                }

                arn = (await _client.CreateTopicAsync(endpoint.Declaration, cancellationToken).ConfigureAwait(false)).TopicArn;
            }

            var actual = await _client.GetTopicAttributesAsync(arn, cancellationToken).ConfigureAwait(false);
            var resolved = endpoint.Resolve(arn, actual.Attributes);
            CompareAttributes(endpoint.Declaration.Attributes, actual.Attributes,
                $"SNS topic '{endpoint.Declaration.Name}'", differences, resolved.MaximumMessageBytes);
            topics.Add(endpoint, resolved);

            if (endpoint.Declaration.Tags is { Count: > 0 } tags)
            {
                var actualTags = await _client.ListTagsForResourceAsync(new ListTagsForResourceRequest { ResourceArn = arn }, cancellationToken).ConfigureAwait(false);

                foreach (var tag in tags)
                {
                    if (actualTags.Tags?.Any(value => value.Key == tag.Key && value.Value == tag.Value) != true)
                    {
                        differences.Add($"SNS topic '{endpoint.Declaration.Name}': tag '{tag.Key}' differs. Reconcile through infrastructure configuration.");
                    }
                }
            }
        }

        foreach (var declaration in _options.Subscriptions)
        {
            Subscription? found = null;

            try
            {
                var subscriptions = _client.Paginators.ListSubscriptionsByTopic(new ListSubscriptionsByTopicRequest { TopicArn = declaration.TopicArn }).Subscriptions;

                await foreach (var subscription in subscriptions.WithCancellation(cancellationToken).ConfigureAwait(false))
                {
                    if (subscription.Protocol == declaration.Protocol && subscription.Endpoint == declaration.Endpoint)
                    {
                        found = subscription;
                        break;
                    }
                }
            }
            catch (NotFoundException)
            {
            }

            string? arn = found?.SubscriptionArn;

            if (arn is null)
            {
                if (mode == TopologyMode.Validate)
                {
                    differences.Add($"Missing SNS subscription '{declaration.TopicArn}' to '{declaration.Endpoint}'.");
                    continue;
                }

                arn = (await _client.SubscribeAsync(declaration, cancellationToken).ConfigureAwait(false)).SubscriptionArn;
            }

            if (string.IsNullOrWhiteSpace(arn) || arn == "pending confirmation" || arn == "PendingConfirmation")
            {
                differences.Add($"SNS subscription '{declaration.Endpoint}' requires confirmation.");
                continue;
            }

            var attributes = await _client.GetSubscriptionAttributesAsync(new GetSubscriptionAttributesRequest { SubscriptionArn = arn }, cancellationToken).ConfigureAwait(false);
            CompareAttributes(declaration.Attributes, attributes.Attributes, $"SNS subscription '{declaration.TopicArn}' to '{declaration.Endpoint}'", differences);
        }

        var report = new TopologyReport(differences);
        UpdateTopicCache(topics, cancellationToken);
        return report;
    }

    private void UpdateTopicCache(Dictionary<Endpoint, ResolvedTopic> topics, CancellationToken cancellationToken)
    {
        lock (_topicCacheLock)
        {
            cancellationToken.ThrowIfCancellationRequested();

            foreach (var endpoint in _endpoints.Values)
            {
                endpoint.Topic = topics.GetValueOrDefault(endpoint);
            }
        }
    }

    private static void CompareAttributes(Dictionary<string, string>? expected, Dictionary<string, string>? actual,
        string description, List<string> differences, int? actualMaximumMessageBytes = null)
    {
        if (expected is null)
        {
            return;
        }

        foreach (var attribute in expected)
        {
            string? detail = null;

            if (attribute.Key == MaximumMessageSizeAttribute && actualMaximumMessageBytes is { } maximum)
            {
                if (int.TryParse(attribute.Value, NumberStyles.None, CultureInfo.InvariantCulture, out int declared) && declared == maximum)
                {
                    continue;
                }

                detail = $" (expected '{attribute.Value}', observed '{maximum.ToString(CultureInfo.InvariantCulture)}')";
            }
            else if (actual?.TryGetValue(attribute.Key, out var value) == true && AttributeEquals(attribute.Key, attribute.Value, value))
            {
                continue;
            }

            differences.Add($"{description}: {attribute.Key} differs{detail}. Relayer never modifies or deletes existing topology; reconcile through infrastructure configuration.");
        }
    }

    private static bool AttributeEquals(string name, string expected, string actual)
    {
        if (expected == actual)
        {
            return true;
        }

        if (name is not ("Policy" or "DeliveryPolicy" or "FilterPolicy" or "RedrivePolicy" or "DataProtectionPolicy"))
        {
            return false;
        }

        using var left = JsonDocument.Parse(expected);
        using var right = JsonDocument.Parse(actual);
        return name == "FilterPolicy"
            ? SnsFilterPolicy.AreEquivalent(left.RootElement, right.RootElement)
            : JsonElement.DeepEquals(left.RootElement, right.RootElement);
    }

    private static int ReadMaximumMessageBytes(string topicName, Dictionary<string, string>? attributes)
    {
        if (attributes?.TryGetValue(MaximumMessageSizeAttribute, out var value) != true)
        {
            return DefaultMaximumMessageBytes;
        }

        if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var maximum) ||
            maximum is < 1024 or > 1_048_576)
        {
            throw new InvalidOperationException($"SNS topic '{topicName}': MaximumMessageSize '{value}' must be an integer from 1024 to 1048576 bytes.");
        }

        return maximum;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_queues is not null)
        {
            await _queues.DisposeAsync().ConfigureAwait(false);
        }

        if (_ownsClient)
        {
            _client.Dispose();
        }
    }

    private sealed record ResolvedTopic(string Arn, int MaximumMessageBytes, TransportCapabilities Capabilities);

    private sealed class Endpoint(CreateTopicRequest declaration, string identityHeader, bool fifo, bool orderedByKey)
    {
        private volatile ResolvedTopic? _topic;
        private readonly TransportCapabilities _declaredCapabilities = new()
        {
            OrderedByKey = orderedByKey,
            MaxBatchSize = 10,
            MaxMessageBytes = ReadMaximumMessageBytes(declaration.Name, declaration.Attributes)
        };

        internal CreateTopicRequest Declaration
        {
            get;
        } = declaration;

        internal bool Fifo
        {
            get;
        } = fifo;

        internal string IdentityHeader
        {
            get;
        } = identityHeader;

        internal ResolvedTopic? Topic
        {
            get
            {
                return _topic;
            }
            set
            {
                _topic = value;
            }
        }

        internal TransportCapabilities Capabilities => Topic?.Capabilities ?? _declaredCapabilities;

        internal SendTracing? Tracing
        {
            get; set;
        }

        internal ResolvedTopic Resolve(string arn, Dictionary<string, string>? attributes)
        {
            var maximum = ReadMaximumMessageBytes(Declaration.Name, attributes);
            var capabilities = _declaredCapabilities with
            {
                MaxMessageBytes = maximum
            };
            return new(arn, maximum, capabilities);
        }
    }
}
