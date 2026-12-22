using System.Buffers;
using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading.Tasks.Sources;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.GooglePubSub;

internal sealed class GooglePubSubTransport : ITransport, ITransportSendTracing, IGooglePubSubClients
{
    private readonly GooglePubSubTransportOptions _options;
    private readonly FrozenDictionary<string, Endpoint> _topics;
    private readonly FrozenDictionary<string, Subscription> _subscriptions;
    private readonly MessageTracing _tracing;
    private readonly bool _publisherOrderingEnabled;
    private bool _disposed;

    internal List<GooglePubSubConsumer> Consumers
    {
        get;
    } = [];

    internal bool HealthTracking
    {
        get; set;
    }

    internal IList<TopicName> DeclaredTopics => _options.Topics;

    internal IEnumerable<string> DeclaredSubscriptions => _subscriptions.Keys;

    internal GooglePubSubTransport(string name, GooglePubSubTransportOptions options, TransportDefinition definition, HandlerRegistry handlers, MessageTracing tracing)
    {
        Name = name;
        _tracing = tracing;

        if (options.Publisher is null || options.Subscriber is null)
        {
            throw new InvalidOperationException($"Pub/Sub transport '{name}': supply prepared native Publisher and Subscriber API clients. Clients and their channels remain caller-owned.");
        }

        ArgumentNullException.ThrowIfNull(options.PublisherSettings);
        _options = new()
        {
            Publisher = options.Publisher,
            Subscriber = options.Subscriber,
            PublisherSettings = options.PublisherSettings.Clone()
        };
        _publisherOrderingEnabled = _options.PublisherSettings.EnableMessageOrdering;

        foreach (var topic in options.Topics)
        {
            _options.Topics.Add(topic);
        }

        var subscriptions = new Dictionary<string, Subscription>(options.Subscriptions.Count, StringComparer.Ordinal);

        for (var i = 0; i < options.Subscriptions.Count; i++)
        {
            var subscription = options.Subscriptions[i];

            if (!SubscriptionName.TryParse(subscription.Name, out var subscriptionName))
            {
                throw new ArgumentException($"Pub/Sub transport '{name}': Subscriptions[{i}].Name is '{subscription.Name}'. Use 'projects/{{project}}/subscriptions/{{subscription}}'.");
            }

            subscriptions.Add(subscriptionName.ToString(), subscription.Clone());
        }

        _subscriptions = subscriptions.ToFrozenDictionary(StringComparer.Ordinal);
        var topicsWithUnorderedSubscriptions = _subscriptions.Values
            .Where(static subscription => !subscription.EnableMessageOrdering)
            .Select(static subscription => subscription.Topic)
            .ToHashSet(StringComparer.Ordinal);
        var topics = new Dictionary<string, Endpoint>(StringComparer.Ordinal);

        foreach (var topic in options.Topics)
        {
            var destination = topic.ToString();

            if (topics.ContainsKey(destination))
            {
                throw new InvalidOperationException($"Pub/Sub transport '{name}': duplicate topic '{destination}'.");
            }

            topics.Add(destination, new(this, topic, destination, new()
            {
                OrderedByKey = _publisherOrderingEnabled && !topicsWithUnorderedSubscriptions.Contains(destination),
                MaxBatchSize = 1000,
                MaxMessageBytes = 10_000_000
            }));
        }

        _topics = topics.ToFrozenDictionary(StringComparer.Ordinal);

        foreach (var subscription in _subscriptions.Values)
        {
            GetEndpoint(subscription.Topic);
            GooglePubSubTopology.ValidateDeclaration(subscription);
        }

        foreach (var route in definition.Routes)
        {
            GetEndpoint(route.Destination);
        }

        foreach (var declaration in definition.Consumers)
        {
            var consumer = (ConsumerDefinition<GooglePubSubConsumerOptions>)declaration;
            ArgumentNullException.ThrowIfNull(consumer.Options.Settings);
            ArgumentNullException.ThrowIfNull(consumer.Failure);
            consumer.Options.CircuitBreaker?.Validate();
            var subscription = GetSubscription(consumer.Source);

            if (consumer.SelectBatchHandler(handlers, "Pub/Sub", "Batch(maxSize, maxWait)", "a separate subscription") is not null)
            {
                ValidateBatch(consumer);
            }
            else if (consumer.Concurrency < 1 || consumer.Options.Settings.FlowControlSettings?.MaxOutstandingElementCount != consumer.Concurrency)
            {
                throw new InvalidOperationException($"Pub/Sub consumer '{consumer.Source}': set native Settings.FlowControlSettings.MaxOutstandingElementCount equal to Concurrency({consumer.Concurrency}). Native flow control owns the concurrency bound.");
            }

            if (consumer.Failure.RedeliveryDelays.Length != 0)
            {
                throw new NotSupportedException($"Pub/Sub consumer '{consumer.Source}': Nack cannot persist updated failure attributes. Use in-process RetryDelays and a DeadLetterEndpoint topic; durable redelivery is not supported.");
            }

            string? deadLetterEndpoint = consumer.Failure.DeadLetterEndpoint;

            if (string.IsNullOrWhiteSpace(deadLetterEndpoint))
            {
                throw new InvalidOperationException($"Pub/Sub consumer '{consumer.Source}': set Failure.DeadLetterEndpoint to a declared topic. Native DeadLetterPolicy cannot dead-letter on demand with error metadata.");
            }

            GetEndpoint(deadLetterEndpoint);

            if (subscription.Filter.Length == 0 && subscription.Topic == deadLetterEndpoint)
            {
                throw new InvalidOperationException($"Pub/Sub consumer '{consumer.Source}': the unfiltered subscription receives every message published to '{deadLetterEndpoint}', including its own dead-letter copies. Set Failure.DeadLetterEndpoint to a separate dead-letter topic.");
            }

            // Incoming keys can originate outside Relayer, even on unordered subscriptions.
            // Failure copies preserve them, and the native publisher rejects keys unless enabled.
            if (!_publisherOrderingEnabled)
            {
                throw new InvalidOperationException($"Pub/Sub consumer '{consumer.Source}': set PublisherSettings.EnableMessageOrdering = true so dead-letter copies can preserve incoming ordering keys.");
            }
        }
    }

    private static void ValidateBatch(ConsumerDefinition<GooglePubSubConsumerOptions> consumer)
    {
        if (consumer.Options.CircuitBreaker is not null)
        {
            throw new NotSupportedException($"Pub/Sub consumer '{consumer.Source}': remove CircuitBreaker or use IHandler<TMessage> without Batch. The circuit breaker measures and holds single messages.");
        }

        var required = (long)consumer.BatchSize * consumer.Concurrency;

        // Pooled state for every message is allocated at startup.
        if (required > int.MaxValue)
        {
            throw new InvalidOperationException($"Pub/Sub consumer '{consumer.Source}': lower the batch size or Concurrency until their product is at most {int.MaxValue}.");
        }

        if (consumer.Options.Settings.FlowControlSettings?.MaxOutstandingElementCount != required)
        {
            throw new InvalidOperationException($"Pub/Sub consumer '{consumer.Source}': set native Settings.FlowControlSettings.MaxOutstandingElementCount to {required}, the batch size {consumer.BatchSize} times Concurrency({consumer.Concurrency}). The native client holds no more messages than that, so a smaller value could never fill the batches.");
        }
    }

    public string Name
    {
        get;
    }

    public PublisherServiceApiClient PublisherApi => _options.Publisher!;

    public SubscriberServiceApiClient SubscriberApi => _options.Subscriber!;

    public PublisherClient PublisherFor(string topic)
    {
        return GetEndpoint(topic).Publisher;
    }

    private Endpoint GetEndpoint(string name)
    {
        return _topics.TryGetValue(name, out var endpoint) ? endpoint
                : throw new InvalidOperationException($"Pub/Sub transport '{Name}': undeclared topic '{name}'. Use its fully qualified projects/.../topics/... name and declare it in Topics.");
    }

    internal string TopicFor(string source)
    {
        return GetSubscription(source).Topic;
    }

    internal IEnumerable<KeyValuePair<string, Subscription>> SubscriptionsOn(string topic)
    {
        return _subscriptions.Where(item => item.Value.Topic == topic);
    }

    private Subscription GetSubscription(string source)
    {
        return _subscriptions.TryGetValue(source, out var subscription) ? subscription
                : throw new InvalidOperationException($"Pub/Sub transport '{Name}': undeclared subscription '{source}'. Declare it in Subscriptions using its fully qualified name.");
    }

    public TransportCapabilities GetCapabilities(string endpoint)
    {
        return _subscriptions.TryGetValue(endpoint, out var subscription)
                ? new()
                {
                    OrderedByKey = subscription.EnableMessageOrdering,
                    MaxMessageBytes = 10_000_000
                }
                : GetEndpoint(endpoint).Capabilities;
    }

    public SendTracing? GetSendTracing(string destination)
    {
        return GetEndpoint(destination).Tracing;
    }

    public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return GooglePubSubTopology.ApplyAsync(_options, _subscriptions.Values, mode, cancellationToken);
    }

    public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        return GetEndpoint(message.Destination).Tracing.SendAsync(message, cancellationToken);
    }

    public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (messages.IsEmpty)
        {
            return default;
        }

        var destination = messages.Span[0].Destination;

        for (var i = 1; i < messages.Length; i++)
        {
            if (messages.Span[i].Destination != destination)
            {
                return SendMixedAsync(messages, cancellationToken);
            }
        }

        return GetEndpoint(destination).Tracing.SendBatchAsync(messages, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendMixedAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        var runs = ArrayPool<DestinationRun>.Shared.Rent(messages.Length);
        var runCount = 0;
        Exception? admissionFailure = null;

        try
        {
            // Resolve every run before admitting any publish, including later undeclared topics.
            for (var i = 0; i < messages.Length; i++)
            {
                var message = messages.Span[i];
                ValidateMessage(message, cancellationToken);

                if (i == 0 || messages.Span[i - 1].Destination != message.Destination)
                {
                    runs[runCount++] = new()
                    {
                        Endpoint = GetEndpoint(message.Destination)
                    };
                }

                runs[runCount - 1].Length++;
            }

            var count = 0;

            try
            {
                // A topic may need messages from later runs to reach its native batch threshold.
                var start = 0;

                for (var i = 0; i < runCount; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var length = runs[i].Length;
                    var operation = runs[i].Endpoint.Tracing.SendBatchAsync(messages.Slice(start, length), cancellationToken);

                    if (operation.IsCompleted)
                    {
                        await operation.ConfigureAwait(false);
                    }
                    else
                    {
                        runs[count++].Pending = operation;
                    }

                    start += length;
                }
            }
            catch (Exception error)
            {
                admissionFailure = error;
            }

            // Await all started runs before the caller can reuse borrowed message storage.
            Exception? failure = null;

            for (var i = 0; i < count; i++)
            {
                try
                {
                    await runs[i].Pending.ConfigureAwait(false);
                }
                catch (Exception error)
                {
                    failure ??= error;
                }
            }

            if ((failure ?? admissionFailure) is { } firstFailure)
            {
                ExceptionDispatchInfo.Capture(firstFailure).Throw();
            }
        }
        finally
        {
            ArrayPool<DestinationRun>.Shared.Return(runs, clearArray: true);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendBatchCoreAsync(Endpoint endpoint, ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        for (var i = 0; i < messages.Length; i++)
        {
            ValidateMessage(messages.Span[i], cancellationToken);
        }

        var attempted = 0;
        var pending = ArrayPool<SendState>.Shared.Rent(messages.Length);
        var count = 0;
        Exception? failure = null;

        try
        {
            try
            {
                for (; count < messages.Length; count++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var state = endpoint.Rent();
                    pending[count] = state;

                    try
                    {
                        state.Prepare(messages.Span[count]);
                        cancellationToken.ThrowIfCancellationRequested();
                        attempted++;
                        state.Pending = endpoint.Publisher.PublishAsync(state.Message);
                    }
                    catch
                    {
                        count++;
                        throw;
                    }
                }
            }
            catch (Exception error)
            {
                failure = error;
            }

            if (attempted > 0)
            {
                try
                {
                    endpoint.Tracing.RecordNativeSend(attempted);
                }
                catch (Exception error)
                {
                    failure ??= error;
                }
            }

            // Drain every admitted native send, including when a later callback throws.
            for (var i = 0; i < count; i++)
            {
                if (pending[i].Pending is not { } task)
                {
                    continue;
                }

                try
                {
                    await task.ConfigureAwait(false);
                }
                catch (Exception error)
                {
                    failure ??= error;
                }
            }

            if (failure is not null)
            {
                ExceptionDispatchInfo.Capture(failure).Throw();
            }

            cancellationToken.ThrowIfCancellationRequested();
        }
        finally
        {
            for (var i = 0; i < count; i++)
            {
                endpoint.Return(pending[i]);
            }

            ArrayPool<SendState>.Shared.Return(pending, clearArray: true);
        }
    }

    private void ValidateMessage(OutgoingMessage message, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        token.ThrowIfCancellationRequested();

        if (message.IsTombstone || message.DeliverAt is not null)
        {
            throw new NotSupportedException("Pub/Sub has no native tombstones or per-message scheduled sends. Use the durable outbox for scheduling.");
        }

        // Native publishing can preserve keys on dead-letter copies even when delivery is unordered.
        if (message.OrderingKey is not null && !_publisherOrderingEnabled)
        {
            throw new InvalidOperationException("Pub/Sub publishing with an ordering key requires PublisherSettings.EnableMessageOrdering = true.");
        }
    }

    internal GooglePubSubConsumer CreateConsumer(ConsumerDefinition<GooglePubSubConsumerOptions> declaration)
    {
        var source = declaration.Source;
        var prepared = declaration.Options.Settings.Clone();
        return new(() => Create(prepared), _tracing, TopicFor(source), this, source)
        {
            Declaration = declaration,
            CreateProbe = CreateProbeSettings(prepared) is { } probe ? () => Create(probe) : null,
            DisposeTimeout = prepared.DisposeTimeout ?? SubscriberClient.DefaultDisposeTimeout,
        };

        SubscriberClient Create(SubscriberClient.Settings native)
        {
            return new SubscriberClientImpl(SubscriptionName.Parse(source), [_options.Subscriber!], native, static () => Task.CompletedTask);
        }
    }

    // A probe takes one message, so a failed probe returns only that message. Legacy flow control does not limit
    // what the service sends. Null when the configured settings already take one message at a time.
    private static SubscriberClient.Settings? CreateProbeSettings(SubscriberClient.Settings settings)
    {
        if (settings is { UseLegacyFlowControl: false, FlowControlSettings.MaxOutstandingElementCount: 1 })
        {
            return null;
        }

        var probe = settings.Clone();
        probe.FlowControlSettings = new(1, settings.FlowControlSettings?.MaxOutstandingByteCount);
        probe.UseLegacyFlowControl = false;
        return probe;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        var startedCount = 0;

        try
        {
            for (; startedCount < Consumers.Count; startedCount++)
            {
                Consumers[startedCount].Start();
            }
        }
        catch (Exception startError) when (startedCount > 0)
        {
            try
            {
                // Await rollback even if the startup token has since been canceled.
                await StopConsumersAsync(Consumers.Take(startedCount), CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception stopError)
            {
                throw new AggregateException("Pub/Sub startup and subscriber rollback both failed.", startError, stopError);
            }

            throw;
        }
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return StopConsumersAsync(Consumers, cancellationToken);
    }

    private static async Task StopConsumersAsync(IEnumerable<GooglePubSubConsumer> consumers, CancellationToken cancellationToken)
    {
        var stopTasks = consumers.Select(worker => worker.StopAsync(cancellationToken)).ToArray();
        List<Exception>? errors = null;

        foreach (var stop in stopTasks)
        {
            try
            {
                await stop.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                (errors ??= []).Add(error);
            }
        }

        if (errors is not null)
        {
            throw new AggregateException(errors);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        List<Exception>? errors = null;

        foreach (var worker in Consumers)
        {
            try
            {
                await worker.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception error)
            {
                (errors ??= []).Add(error);
            }
        }

        foreach (var endpoint in _topics.Values)
        {
            try
            {
                await endpoint.Publisher.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception error)
            {
                (errors ??= []).Add(error);
            }
        }

        if (errors is not null)
        {
            throw new AggregateException(errors);
        }
    }

    private struct DestinationRun
    {
        internal Endpoint Endpoint;
        internal int Length;
        internal ValueTask Pending;
    }

    private sealed class Endpoint
    {
        private readonly GooglePubSubPool<SendState> _states;
        private readonly GooglePubSubTransport _transport;

        internal Endpoint(GooglePubSubTransport transport, TopicName topic, string destination, TransportCapabilities capabilities)
        {
            _transport = transport;
            _states = new(() => new(this));
            Capabilities = capabilities;
            Tracing = new(transport._tracing, new()
            {
                System = "gcp_pubsub",
                Destination = destination
            }, SendAsync, SendBatchAsync, headerNames: new("ce-"));
            var publisherApi = new GooglePubSubPublishTelemetry(transport._options.Publisher!, Tracing);
            Publisher = new PublisherClientImpl(topic, [publisherApi], transport._options.PublisherSettings.Clone(), static () => Task.CompletedTask);
        }

        internal PublisherClient Publisher
        {
            get;
        }

        internal TransportCapabilities Capabilities
        {
            get;
        }

        internal SendTracing Tracing
        {
            get;
        }

        private ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token)
        {
            return _transport.SendBatchCoreAsync(this, messages, token);
        }

        private ValueTask SendAsync(OutgoingMessage message, CancellationToken token)
        {
            _transport.ValidateMessage(message, token);
            var state = Rent();

            try
            {
                state.Prepare(message);
                token.ThrowIfCancellationRequested();
                Tracing.RecordNativeSend();
                // PublishAsync borrows the body until completion and has no cancellation parameter.
                return state.Track(Publisher.PublishAsync(state.Message), token);
            }
            catch
            {
                Return(state);
                throw;
            }
        }

        internal SendState Rent()
        {
            return _states.Rent();
        }

        internal void Return(SendState state)
        {
            state.Message.Data = ByteString.Empty;
            state.ResetAttributes();
            state.Message.OrderingKey = "";
            state.Message.MessageId = "";
            state.Message.PublishTime = null;
            state.Pending = null;
            _states.Return(state);
        }
    }

    private sealed class SendState : IValueTaskSource
    {
        private const int MaxKeys = 16;
        private readonly Endpoint _endpoint;
        private readonly Action _complete;
        private ManualResetValueTaskSourceCore<bool> _completion;
        private CancellationToken _token;
        private AttributeKeys _keys;
        private int _keyCount;

        [InlineArray(MaxKeys)]
        private struct AttributeKeys
        {
            private string _first;
        }

        internal SendState(Endpoint endpoint)
        {
            _endpoint = endpoint;
            _complete = Complete;
        }

        internal readonly PubsubMessage Message = new();
        internal Task<string>? Pending;

        internal ValueTask Track(Task<string> publish, CancellationToken token)
        {
            if (publish.IsCompleted)
            {
                publish.GetAwaiter().GetResult();
                token.ThrowIfCancellationRequested();
                _endpoint.Return(this);
                return default;
            }

            Pending = publish;
            _token = token;
            var version = _completion.Version;
            publish.ConfigureAwait(false).GetAwaiter().UnsafeOnCompleted(_complete);
            return new(this, version);
        }

        private void Complete()
        {
            try
            {
                Pending!.GetAwaiter().GetResult();
                _token.ThrowIfCancellationRequested();
            }
            catch (Exception error)
            {
                _completion.SetException(error);
                return;
            }

            // The continuation can immediately rent this state again.
            _completion.SetResult(true);
        }

        public void GetResult(short token)
        {
            if (_completion.GetStatus(token) == ValueTaskSourceStatus.Pending)
            {
                throw new InvalidOperationException("The Pub/Sub publication has not completed.");
            }

            try
            {
                _completion.GetResult(token);
            }
            finally
            {
                _token = default;
                _completion.Reset();
                _endpoint.Return(this);
            }
        }

        public ValueTaskSourceStatus GetStatus(short token)
        {
            return _completion.GetStatus(token);
        }

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        {
            _completion.OnCompleted(continuation, state, token, flags);
        }

        internal void ResetAttributes()
        {
            // MapField updates existing nodes in place. Release values while retaining only keys.
            for (var i = 0; i < _keyCount; i++)
            {
                Message.Attributes[_keys[i]] = "";
            }

            // Restoring the known keys exposes even a same-count replacement by a custom publisher.
            if (Message.Attributes.Count != _keyCount || _keyCount == 0)
            {
                Message.Attributes.Clear();
                _keys = default;
                _keyCount = 0;
            }
        }

        private bool Matches(ReadOnlySpan<KeyValuePair<string, WireString>> headers)
        {
            if (headers.Length != _keyCount)
            {
                return false;
            }

            for (var i = 0; i < headers.Length; i++)
            {
                if (headers[i].Key != _keys[i])
                {
                    return false;
                }
            }

            return true;
        }

        internal void Prepare(OutgoingMessage outgoing)
        {
            Message.Data = UnsafeByteOperations.UnsafeWrap(outgoing.Body);
            Message.OrderingKey = outgoing.OrderingKey?.ToString() ?? "";
            var headers = outgoing.Headers.Span;
            var reuse = _keyCount > 0 && Matches(headers);

            if (_keyCount > 0 && !reuse)
            {
                Message.Attributes.Clear();
                _keys = default;
            }

            // A failed preparation or native callback can leave an arbitrary set of attributes.
            _keyCount = 0;
            var failure = false;

            foreach (var header in headers)
            {
                if (header.Key == FailureHeaders.History)
                {
                    GooglePubSubFailureHeaders.Write(Message, header.Value.ToString());
                    failure = true;
                }
                else
                {
                    Message.Attributes[header.Key] = header.Value.ToString();
                }
            }

            outgoing.ApplyNative(Message);

            if (failure)
            {
                GooglePubSubFailureHeaders.Validate(Message);
            }
            else if (!outgoing.HasNativeConfigurators && headers.Length <= MaxKeys && headers.Length == Message.Attributes.Count)
            {
                if (!reuse)
                {
                    for (var i = 0; i < headers.Length; i++)
                    {
                        _keys[i] = headers[i].Key;
                    }
                }

                _keyCount = headers.Length;
            }
        }
    }
}
