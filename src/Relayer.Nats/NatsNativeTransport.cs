using System.Buffers;
using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Relayer.Transports;

namespace Relayer.Nats;

internal sealed partial class NatsNativeTransport : ITransport, ITransportSendTracing
{
    private readonly NatsOpts _options;
    private readonly NatsJSOpts? _jetStreamOptions;
    private readonly NatsJSPubOpts? _publishOptions;
    private readonly NatsTopology _topology;
    // Only startup, topology and shutdown use this gate.
    private readonly SemaphoreSlim _lifecycle = new(1, 1);
    private NatsConnection? _connection;
    private NatsJSContext? _context;
    private bool _disposed;
    private bool _started;
    private bool _stopping;
    private const int PublishWindow = 64;
    private static readonly TransportCapabilities s_capabilities = new() { MaxBatchSize = PublishWindow };
    private readonly FrozenDictionary<string, Endpoint> _endpoints;
    private readonly FrozenSet<(string Stream, string Name)> _declaredConsumers;
    private readonly MessageTracing _tracing;
    private readonly ILogger<NatsNativeTransport>? _logger;
    private readonly ILogger<NatsConsumerWorker>? _consumerLogger;

    internal List<NatsConsumerWorker> Consumers
    {
        get;
    } = [];

    internal NatsConnection? Connection => _connection;

    internal NatsJSContext Context => _context ?? throw new InvalidOperationException("Start the NATS transport before using it.");

    internal NatsJSPubOpts? PublishOptions => _publishOptions;

    // Set by the optional health package before the host registers its consumers.
    internal bool HealthTracking
    {
        get; set;
    }

    // The configured connection name. The server's numeric client ID changes on every reconnect.
    internal string? ClientId => _options.Name;

    internal NatsServerEndpoint Server
    {
        get;
    }

    internal NatsNativeTransport(string name, NatsTransportOptions options, TransportDefinition definition, MessageTracing tracing, ILoggerFactory? logging = null)
    {
        Name = name;
        _tracing = tracing;
        _logger = logging?.CreateLogger<NatsNativeTransport>();
        _consumerLogger = logging?.CreateLogger<NatsConsumerWorker>();
        ArgumentNullException.ThrowIfNull(options.ConnectionOptions);
        _options = options.ConnectionOptions;
        Server = NatsServerEndpoint.From(_options);
        _jetStreamOptions = options.JetStreamOptions;
        _publishOptions = options.PublishOptions;
        _topology = new(options);
        _declaredConsumers = options.Consumers.Select(consumer => (consumer.Stream, consumer.Name)).ToFrozenSet();
        var destinations = new HashSet<string>(StringComparer.Ordinal);

        foreach (var route in definition.Routes)
        {
            destinations.Add(route.Destination);
        }

        foreach (var declaration in definition.Consumers)
        {
            var consumer = (ConsumerDefinition<NatsConsumerOptions>)declaration;

            if (!_declaredConsumers.Contains((consumer.Options.Stream, consumer.Source)))
            {
                throw new InvalidOperationException($"NATS consumer '{consumer.Source}': declare '{consumer.Options.Stream}/{consumer.Source}' in NatsTransportOptions.Consumers and set consumer.Options.Stream.");
            }

            ArgumentNullException.ThrowIfNull(consumer.Options.Settings);
            consumer.Options.CircuitBreaker?.Validate();

            if (!consumer.Options.Settings.DrainOnCancel)
            {
                throw new NotSupportedException($"NATS consumer '{consumer.Source}': use native Settings.DrainOnCancel = true.");
            }

            // Rejects batch settings that the native client cannot honor, before any request.
            _ = NatsBatchRequests.Create(consumer);

            ArgumentNullException.ThrowIfNull(consumer.Failure);

            if (consumer.Failure.RedeliveryDelays.Length != 0)
            {
                throw new NotSupportedException($"NATS consumer '{consumer.Source}': NAK cannot persist failure headers. Use RetryDelays and a DeadLetterEndpoint subject.");
            }

            if (string.IsNullOrWhiteSpace(consumer.Failure.DeadLetterEndpoint))
            {
                throw new InvalidOperationException($"NATS consumer '{consumer.Source}': configure Failure.DeadLetterEndpoint to a subject captured by a JetStream stream. The copy is confirmed before ACK.");
            }

            destinations.Add(consumer.Failure.DeadLetterEndpoint);
        }

        _endpoints = destinations.ToFrozenDictionary(destination => destination,
            destination => new Endpoint(new(tracing, new()
            {
                System = "nats",
                Destination = destination,
                ClientId = ClientId,
                ServerAddress = Server.Address,
                ServerPort = Server.Port
            }, SendCoreAsync, SendBatchCoreAsync, headerNames: new("ce-")), _options.CaseSensitiveHeaders), StringComparer.Ordinal);

        foreach (var destination in destinations)
        {
            ValidateSubject(destination);
        }
    }

    public string Name
    {
        get;
    }

    public TransportCapabilities GetCapabilities(string endpoint)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
        return s_capabilities;
    }

    public async ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
    {
        if (!Enum.IsDefined(mode))
        {
            throw new ArgumentOutOfRangeException(nameof(mode));
        }

        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (mode == TopologyMode.None)
            {
                return new([]);
            }

            EnsureConnection();

            try
            {
                return await _topology.ApplyAsync(_context!, mode, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                // Native initial connect has no cancellation token. Closing our connection also cancels that work.
                if (!_started)
                {
                    await CloseAsync().ConfigureAwait(false);
                }

                throw;
            }
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (_started && !_stopping)
            {
                return;
            }

            if (_stopping)
            {
                // A bounded stop may return before native drain completes. Finish that
                // lifecycle before replacing the connection and starting fresh pull loops.
                await StopConsumersAsync(cancellationToken, afterStop: true).ConfigureAwait(false);
                await CloseAsync().ConfigureAwait(false);
            }

            EnsureConnection();

            try
            {
                await _connection!.PingAsync(cancellationToken).ConfigureAwait(false);

                foreach (var consumer in Consumers)
                {
                    await consumer.StartAsync(_context!, cancellationToken).ConfigureAwait(false);
                }

                _started = true;
            }
            catch
            {
                await RollBackStartupAsync().ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    // Logs its own errors, so that the caller can rethrow the startup error.
    private async ValueTask RollBackStartupAsync()
    {
        var errors = await DrainConsumersAsync(CancellationToken.None).ConfigureAwait(false);

        try
        {
            await CloseAsync().ConfigureAwait(false);
        }
        catch (Exception error)
        {
            (errors ??= []).Add(error);
        }

        if (errors is not null && _logger is { } logger)
        {
            StartupRollbackFailed(logger, errors.Count == 1 ? errors[0] : new AggregateException(errors), Name);
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "NATS transport '{Transport}' could not stop all consumers or close its connection after startup failed.")]
    private static partial void StartupRollbackFailed(ILogger logger, Exception exception, string transport);

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return StopAsync(cancellationToken, closeConnection: true);
    }

    internal async Task StopAsync(CancellationToken cancellationToken, bool closeConnection)
    {
        // An expired deadline bounds waiting, but still allows shutdown to begin if the gate is free.
        if (!_lifecycle.Wait(0))
        {
            await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            _stopping = true;

            try
            {
                await StopConsumersAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                if (closeConnection)
                {
                    await CloseIfDrainedAsync().ConfigureAwait(false);
                }
            }
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    internal async Task CloseAfterDrainAsync(CancellationToken cancellationToken)
    {
        // Close a drained connection even when the host deadline expired. Bound any wait for the gate.
        if (!_lifecycle.Wait(0))
        {
            await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            await CloseIfDrainedAsync().ConfigureAwait(false);
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    private ValueTask CloseIfDrainedAsync()
    {
        return _stopping && Consumers.All(consumer => consumer.Completion.IsCompleted)
            ? CloseAsync()
            : ValueTask.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        await _lifecycle.WaitAsync().ConfigureAwait(false);

        try
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            try
            {
                await StopConsumersAsync(CancellationToken.None, afterStop: true).ConfigureAwait(false);
            }
            finally
            {
                foreach (var consumer in Consumers)
                {
                    consumer.DisposeCircuit();
                }

                await CloseAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    private async Task StopConsumersAsync(CancellationToken token, bool afterStop = false)
    {
        if (await DrainConsumersAsync(token, afterStop).ConfigureAwait(false) is { } errors)
        {
            ExceptionDispatchInfo.Capture(errors[0]).Throw();
        }
    }

    // Returns the error of every consumer that failed to stop, or null.
    private async Task<List<Exception>?> DrainConsumersAsync(CancellationToken token, bool afterStop = false)
    {
        var stops = new Task[Consumers.Count];

        // Signal every native pull loop before waiting for any worker's drain.
        for (var i = 0; i < stops.Length; i++)
        {
            stops[i] = Consumers[i].StopAsync(token);
        }

        List<Exception>? errors = null;

        for (var i = 0; i < stops.Length; i++)
        {
            var consumer = Consumers[i];

            try
            {
                await stops[i].ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (afterStop && consumer.Completion.IsCanceled && !token.IsCancellationRequested)
            {
                // The previous stop canceled processing; its completed cancellation is
                // expected. Native faults and cancellation of this call still propagate.
            }
            catch (Exception error)
            {
                (errors ??= []).Add(error);
            }
        }

        return errors;
    }

    private void EnsureConnection()
    {
        if (_connection is not null)
        {
            return;
        }

        _connection = new(_options);
        _context = _jetStreamOptions is null ? new(_connection) : new(_connection, _jetStreamOptions);
    }

    private async ValueTask CloseAsync()
    {
        var connection = _connection;
        _connection = null;
        _context = null;
        _started = false;
        _stopping = false;

        if (connection is not null)
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }
    }

    internal NatsConsumerWorker CreateConsumer(string stream, string name, NatsJSConsumeOpts settings, int concurrency, string? deadLetterSubject = null)
    {
        if (!_declaredConsumers.Contains((stream, name)))
        {
            throw new InvalidOperationException($"Undeclared NATS consumer '{stream}/{name}'.");
        }

        return new(stream, name, settings, concurrency, _tracing, _consumerLogger, deadLetterSubject, ClientId, Server);
    }

    public SendTracing? GetSendTracing(string destination)
    {
        return EndpointFor(destination).Tracing;
    }

    private Endpoint EndpointFor(string destination)
    {
        return _endpoints.TryGetValue(destination, out var endpoint) ? endpoint
                : throw new InvalidOperationException($"NATS transport '{Name}': declare a Send route for subject '{destination}' (or configure it as a consumer's DeadLetterEndpoint).");
    }

    public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        return EndpointFor(message.Destination).Tracing.SendAsync(message, cancellationToken);
    }

    private ValueTask SendCoreAsync(OutgoingMessage message, CancellationToken token)
    {
        return SendCoreAsync(EndpointFor(message.Destination), message, token);
    }

    private ValueTask SendCoreAsync(Endpoint endpoint, OutgoingMessage message, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        token.ThrowIfCancellationRequested();

        if (message.OrderingKey is not null || message.DeliverAt is not null || message.IsTombstone)
        {
            throw new NotSupportedException("NATS JetStream does not implement portable keyed ordering, scheduled sends or tombstones. Use native subjects and the durable outbox for scheduling.");
        }

        var context = _context ?? throw new InvalidOperationException("Start the NATS transport before sending.");
        var operation = endpoint.Rent();
        var headers = operation.Headers;

        try
        {
            headers.Prepare(message);
            token.ThrowIfCancellationRequested();
            endpoint.Tracing.RecordNativeSend();
            return operation.Publish(context, message, _publishOptions, token, endpoint.Tracing.StartNativeSend());
        }
        catch
        {
            headers.Reset();
            endpoint.Return(operation);
            throw;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        token.ThrowIfCancellationRequested();

        if (!messages.IsEmpty && HasSingleSubject(messages.Span))
        {
            await EndpointFor(messages.Span[0].Destination).Tracing.SendBatchAsync(messages, token).ConfigureAwait(false);
            return;
        }

        for (var i = 0; i < messages.Length; i++)
        {
            await SendAsync(messages.Span[i], token).ConfigureAwait(false);
        }
    }

    private static bool HasSingleSubject(ReadOnlySpan<OutgoingMessage> messages)
    {
        var subject = messages[0].Destination;

        foreach (var message in messages[1..])
        {
            if (!string.Equals(message.Destination, subject, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendBatchCoreAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token)
    {
        if (messages.IsEmpty)
        {
            return;
        }

        var endpoint = EndpointFor(messages.Span[0].Destination);
        var pending = ArrayPool<ValueTask>.Shared.Rent(Math.Min(messages.Length, PublishWindow));

        try
        {
            while (!messages.IsEmpty)
            {
                var size = Math.Min(messages.Length, PublishWindow);
                var started = 0;
                Exception? failure = null;

                try
                {
                    // Keep PublishAsync's native retries and request mode. PublishConcurrentAsync
                    // bypasses both in NATS.Net 3.4.1.
                    for (; started < size; started++)
                    {
                        pending[started] = SendCoreAsync(endpoint, messages.Span[started], token);
                    }
                }
                catch (Exception error)
                {
                    failure = error;
                }

                // Even a throwing native callback cannot release another send's borrowed memory.
                for (var i = 0; i < started; i++)
                {
                    try
                    {
                        await pending[i].ConfigureAwait(false);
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

                messages = messages[size..];
            }
        }
        finally
        {
            ArrayPool<ValueTask>.Shared.Return(pending, clearArray: true);
        }
    }

    internal static void ValidateSubject(string subject)
    {
        if (string.IsNullOrWhiteSpace(subject) || subject.AsSpan().ContainsAny("*> \t\r\n") ||
            subject[0] == '.' || subject[^1] == '.' || subject.Contains("..", StringComparison.Ordinal))
        {
            throw new ArgumentException($"NATS publish subject '{subject}' must contain nonempty tokens without whitespace or wildcards.");
        }
    }

    internal sealed class Endpoint
    {
        private readonly SlotPool<NatsSendOperation> _operations = new(capacity: PublishWindow);
        private readonly bool _caseSensitive;

        internal Endpoint(SendTracing tracing, bool caseSensitive)
        {
            Tracing = tracing;
            _caseSensitive = caseSensitive;
        }

        internal SendTracing Tracing
        {
            get;
        }

        internal NatsSendOperation Rent()
        {
            return _operations.TryRent() ?? new(this, _caseSensitive);
        }

        internal void Return(NatsSendOperation operation)
        {
            _operations.TryReturn(operation);
        }
    }
}
