using System.Buffers;
using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using Dekaf;
using Dekaf.Producer;
using Dekaf.Serialization;
using Microsoft.Extensions.Logging;
using Relayer.Transports;

namespace Relayer.Kafka;

internal sealed partial class KafkaProducerTransport : ITransport, ITransportSendTracing
{
    private readonly IKafkaProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?> _producer;
    private readonly FrozenDictionary<string, SendEndpoint> _endpoints;
    private readonly KafkaSendPool _operations = new();
    private readonly KafkaTransportOptions? _options;
    private readonly MessageTracing? _tracing;
    private readonly ILoggerFactory? _loggerFactory;
    private volatile bool _producerInitialized;
    private bool _disposed;

    internal List<KafkaConsumer> Consumers
    {
        get;
    } = [];
    private static readonly TransportCapabilities s_capabilities = new()
    {
        OrderedByKey = true,
        Tombstones = true,
        MaxBatchSize = int.MaxValue,
        ConsumptionModel = ConsumptionModel.Log,
    };

    internal KafkaProducerTransport(string name, IKafkaProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?> producer,
        IEnumerable<string> destinations, MessageTracing? tracing = null, ILoggerFactory? loggerFactory = null,
        KafkaTransportOptions? options = null,
        IKafkaProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>? failureCopyProducer = null)
    {
        Name = name;
        _options = options;
        _tracing = tracing;
        _loggerFactory = loggerFactory;
        _producer = producer;
        var endpoints = new Dictionary<string, SendEndpoint>(StringComparer.Ordinal);

        foreach (var destination in destinations)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(destination);

            if (!endpoints.ContainsKey(destination))
            {
                endpoints.Add(destination, new SendEndpoint(this, destination));
            }
        }

        _endpoints = endpoints.ToFrozenDictionary(StringComparer.Ordinal);

        if (failureCopyProducer is not null)
        {
            FailureCopyTransport = WithProducer(failureCopyProducer);
        }
    }

    public string Name
    {
        get;
    }

    internal IKafkaProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?> Producer => _producer;

    internal KafkaProducerTransport? FailureCopyTransport
    {
        get;
    }

    // A transport with the same name, topics and send telemetry over another native producer.
    internal KafkaProducerTransport WithProducer(IKafkaProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?> producer)
    {
        return new(Name, producer, _endpoints.Keys, _tracing, _loggerFactory, _options);
    }

    // The transport's native producer configuration, shared by the transactional producers of exactly-once consumers.
    internal static ProducerBuilder<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?> CreateProducerBuilder(
        KafkaTransportOptions options, ILoggerFactory loggerFactory)
    {
        var native = new ProducerBuilder<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>()
            .WithBootstrapServers(options.BootstrapServers.ToArray())
            .WithKeySerializer(new KafkaKeySerializer())
            .WithValueSerializer(new KafkaValueSerializer())
            .WithLoggerFactory(loggerFactory);
        options.ConfigureProducer?.Invoke(native);
        return native;
    }

    public TransportCapabilities GetCapabilities(string endpoint)
    {
        Endpoint(endpoint);
        return s_capabilities;
    }

    public SendTracing? GetSendTracing(string destination)
    {
        return Endpoint(destination).Tracing;
    }

    private SendEndpoint Endpoint(string destination)
    {
        return _endpoints.TryGetValue(destination, out var endpoint) ? endpoint
                : throw new InvalidOperationException($"Kafka transport '{Name}': undeclared topic '{destination}'. Declare a send route first.");
    }

    // Bind tracing callbacks once so even calls through a cached SendTracing reuse the topic.
    private sealed class SendEndpoint
    {
        private readonly KafkaProducerTransport _transport;

        internal ITopicProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?> Topic
        {
            get;
        }

        internal SendTracing? Tracing
        {
            get;
        }

        internal SendEndpoint(KafkaProducerTransport transport, string destination)
        {
            _transport = transport;
            Topic = transport._producer.ForTopic(destination);

            if (transport._tracing is { } tracing)
            {
                Tracing = new(tracing, new()
                {
                    System = "kafka",
                    Destination = destination,
                    ClientId = (transport._producer as IProducerConfigurationInfo)?.ClientId,
                },
                    SendCoreAsync, SendBatchCoreAsync, transport._loggerFactory?.CreateLogger<KafkaProducerTransport>());
            }
        }

        internal ValueTask SendAsync(OutgoingMessage message, CancellationToken token)
        {
            return Tracing is null ? SendCoreAsync(message, token) : Tracing.SendAsync(message, token);
        }

        internal ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token)
        {
            return Tracing is null ? SendBatchCoreAsync(messages, token) : Tracing.SendBatchAsync(messages, token);
        }

        private ValueTask SendCoreAsync(OutgoingMessage message, CancellationToken token)
        {
            return _transport.SendCoreAsync(this, message, token);
        }

        private ValueTask SendBatchCoreAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token)
        {
            return _transport.SendBatchCoreAsync(this, messages, token);
        }
    }

    public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
    {
        return KafkaTopology.ApplyAsync(Name, _options, _endpoints.Keys, mode, cancellationToken);
    }

    public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        return Endpoint(message.Destination).SendAsync(message, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendCoreAsync(SendEndpoint endpoint, OutgoingMessage message, CancellationToken cancellationToken)
    {
        Validate(message, cancellationToken);
        var tracing = endpoint.Tracing;
        var operation = _operations.Rent(1);

        try
        {
            operation.States[0].Prepare(message);
            var state = operation.States[0];
            cancellationToken.ThrowIfCancellationRequested();

            tracing?.RecordNativeSend();
            var duration = tracing?.StartNativeSend() ?? default;
            var failed = true;

            try
            {
                if (state.Record is { } record)
                {
                    await _producer.ProduceAsync(record, cancellationToken).ConfigureAwait(false);
                }
                else if (state.Tombstone)
                {
                    await endpoint.Topic.ProduceAsync(state.Key, null, state.Headers, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await _producer.ProduceAsync(message.Destination, state.Key, (message.Body, state.Headers), cancellationToken).ConfigureAwait(false);
                }

                failed = false;
            }
            finally
            {
                duration.Complete(failed);
            }
        }
        finally
        {
            _operations.Return(operation);
        }
    }

    public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        if (messages.IsEmpty)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return cancellationToken.IsCancellationRequested ? ValueTask.FromCanceled(cancellationToken) : default;
        }

        var destination = messages.Span[0].Destination;

        for (var i = 1; i < messages.Length; i++)
        {
            if (messages.Span[i].Destination != destination)
            {
                return SendMixedBatchAsync(messages, cancellationToken);
            }
        }

        return Endpoint(destination).SendBatchAsync(messages, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendBatchCoreAsync(SendEndpoint endpoint, ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (messages.IsEmpty)
        {
            return;
        }

        for (var i = 0; i < messages.Length; i++)
        {
            Validate(messages.Span[i], cancellationToken);
        }

        var operation = _operations.Rent(messages.Length);

        try
        {
            var needsIndividualSends = false;

            for (var i = 0; i < messages.Length; i++)
            {
                operation.States[i].Prepare(messages.Span[i]);
                needsIndividualSends |= operation.States[i].Tombstone || operation.States[i].Record is not null;
                operation.Messages.Add((operation.States[i].Key, (messages.Span[i].Body, operation.States[i].Headers)));
            }
            // The tuple batch overload cannot carry null-value headers or record overrides.
            // Admit these batches through native sends and drain every admitted operation
            // before returning borrowed storage, including after cancellation or failure.
            if (needsIndividualSends)
            {
                await SendIndividualBatchAsync(endpoint, messages, operation, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                var tracing = endpoint.Tracing;
                cancellationToken.ThrowIfCancellationRequested();

                tracing?.RecordNativeSend(messages.Length);
                var duration = tracing?.StartNativeSend() ?? default;
                var failed = true;

                try
                {
                    await _producer.ProduceAllAsync(messages.Span[0].Destination, operation.Messages, cancellationToken).ConfigureAwait(false);
                    failed = false;
                }
                finally
                {
                    duration.Complete(failed);
                }
            }
        }
        finally
        {
            _operations.Return(operation);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendIndividualBatchAsync(SendEndpoint endpoint, ReadOnlyMemory<OutgoingMessage> messages, KafkaSendOperation operation, CancellationToken token)
    {
        operation.EnsurePending(messages.Length);
        var tracing = endpoint.Tracing;
        var count = 0;
        System.Runtime.ExceptionServices.ExceptionDispatchInfo? failure = null;

        try
        {
            for (; count < messages.Length; count++)
            {
                var message = messages.Span[count];
                var state = operation.States[count];
                token.ThrowIfCancellationRequested();

                tracing?.RecordNativeSend();
                operation.Pending[count] = ProduceAsync(endpoint, message, state, token);
            }
        }
        catch (Exception error)
        {
            failure = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error);
        }

        for (var i = 0; i < count; i++)
        {
            try
            {
                await operation.Pending[i].ConfigureAwait(false);
            }
            catch (Exception error)
            {
                failure ??= System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error);
            }
        }

        failure?.Throw();
    }

    private ValueTask<RecordMetadata> ProduceAsync(SendEndpoint endpoint, OutgoingMessage message, KafkaSendState state, CancellationToken token)
    {
        var duration = endpoint.Tracing?.StartNativeSend() ?? default;

        try
        {
            // Preserve synchronous admission failures: stop admitting and drain earlier calls.
            var pending = state.Record is { } record
                ? _producer.ProduceAsync(record, token)
                : state.Tombstone
                ? endpoint.Topic.ProduceAsync(state.Key, null, state.Headers, token)
                : _producer.ProduceAsync(message.Destination, state.Key, (message.Body, state.Headers), token);
            return duration.IsEnabled ? state.TrackSend(pending, duration) : pending;
        }
        catch
        {
            duration.Complete(failed: true);
            throw;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendMixedBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        var pool = ArrayPool<(SendEndpoint Endpoint, ValueTask Pending)>.Shared;
        var sends = pool.Rent(messages.Length);

        try
        {
            // Resolve the whole batch before the first send. Each topic keeps its own tracing scope.
            for (var i = 0; i < messages.Length; i++)
            {
                var message = messages.Span[i];
                Validate(message, cancellationToken);
                sends[i].Endpoint = Endpoint(message.Destination);
            }

            var count = 0;
            System.Runtime.ExceptionServices.ExceptionDispatchInfo? failure = null;

            try
            {
                for (var i = 0; i < messages.Length; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var pending = sends[i].Endpoint.SendAsync(messages.Span[i], cancellationToken);

                    if (pending.IsCompleted)
                    {
                        await pending.ConfigureAwait(false);
                    }
                    else
                    {
                        sends[count++].Pending = pending;
                    }
                }
            }
            catch (Exception error)
            {
                failure = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error);
            }

            for (var i = 0; i < count; i++)
            {
                try
                {
                    await sends[i].Pending.ConfigureAwait(false);
                }
                catch (Exception error)
                {
                    failure ??= System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error);
                }
            }

            failure?.Throw();
        }
        finally
        {
            pool.Return(sends, clearArray: true);
        }
    }

    private void Validate(OutgoingMessage message, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (message.DeliverAt is not null)
        {
            throw new NotSupportedException("Kafka has no native scheduled send. Use a durable scheduler before dispatch.");
        }
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        try
        {
            await InitializeProducerAsync(cancellationToken).ConfigureAwait(false);

            foreach (var consumer in Consumers)
            {
                await consumer.StartAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch
        {
            await DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await StopConsumersAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await FlushAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    internal async ValueTask InitializeProducerAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        await _producer.InitializeAsync(cancellationToken).ConfigureAwait(false);
        _producerInitialized = true;

        if (FailureCopyTransport is { } copies)
        {
            await copies.InitializeProducerAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    // Starts the consumers after the host started the producer. A partial start stops the consumers it started,
    // leaving sending available.
    internal async Task StartConsumersAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        try
        {
            foreach (var consumer in Consumers)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await consumer.StartAsync(cancellationToken).ConfigureAwait(false);
            }
            // A cancellation that raced the last start (host shutdown) must not leave it running.
            cancellationToken.ThrowIfCancellationRequested();
        }
        catch
        {
            var rollback = StopConsumersAsync(CancellationToken.None);

            try
            {
                await rollback.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                // The start failure is the one to report, so log this one.
                if (_loggerFactory?.CreateLogger<KafkaProducerTransport>() is { } logger)
                {
                    // Awaiting the task rethrows only the first consumer's error.
                    StartupRollbackFailed(logger, rollback.Exception ?? error, Name);
                }
            }

            throw;
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Kafka transport {Transport} failed to stop consumers after a startup failure.")]
    private static partial void StartupRollbackFailed(ILogger logger, Exception exception, string transport);

    // Signal every receiver before awaiting any failure or a slow batch drain.
    internal Task StopConsumersAsync(CancellationToken cancellationToken)
    {
        return Task.WhenAll(Consumers.Select(consumer => consumer.StopAsync(cancellationToken)));
    }

    internal Task FlushAsync(CancellationToken cancellationToken)
    {
        // Dekaf requires initialization before flushing. The failure-copy producer can still be initializing
        // when the main producer is ready, so each transport checks its own producer.
        var flush = _producerInitialized ? _producer.FlushAsync(cancellationToken).AsTask() : Task.CompletedTask;
        return FailureCopyTransport is { } copies ? Task.WhenAll(flush, copies.FlushAsync(cancellationToken)) : flush;
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        try
        {
            foreach (var consumer in Consumers)
            {
                await consumer.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            try
            {
                await _producer.DisposeAsync().ConfigureAwait(false);
            }
            finally
            {
                if (FailureCopyTransport is { } copies)
                {
                    await copies.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }
}
