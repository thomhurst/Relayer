using System.Collections.Frozen;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

internal sealed partial class RabbitMqNativeTransport : ITransportSendTracing, ITransportCapabilityInitializer
{
    private readonly FrozenDictionary<string, RabbitMqSendEndpoint> _endpoints;
    private readonly RabbitMqTransportOptions _options;
    private readonly int _publisherCount;
    private readonly CreateChannelOptions _publisherChannelOptions;
    private Channel<RabbitMqPublisher>? _publishers;
    private bool _initialized;
    private readonly RabbitMqSendPool _operations = new();
    private readonly ILogger? _logger;

    internal RabbitMqNativeTransport(string name, RabbitMqTransportOptions options,
        IEnumerable<string> destinations, MessageTracing? tracing = null, RelayerInstrumentation? instrumentation = null,
        ILogger? logger = null)
    {
        Name = name;
        _logger = logger;
        ArgumentNullException.ThrowIfNull(options.ConnectionFactory);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.PublisherCount, 1);
        ArgumentNullException.ThrowIfNull(options.PublisherChannelOptions);

        if (!options.PublisherChannelOptions.PublisherConfirmationsEnabled ||
            !options.PublisherChannelOptions.PublisherConfirmationTrackingEnabled)
        {
            throw new ArgumentException("RabbitMQ publisher channels require native publisher confirmations and confirmation tracking.");
        }

        _factory = options.ConnectionFactory;
        _topology = new(options);
        _options = options;
        _publisherCount = options.PublisherCount;
        _publisherChannelOptions = options.PublisherChannelOptions;

        foreach (var declaration in options.DelayedExchanges.Values)
        {
            ArgumentNullException.ThrowIfNull(declaration);
            ArgumentException.ThrowIfNullOrWhiteSpace(declaration.Name);

            if (declaration.Type != "x-delayed-message")
            {
                throw new ArgumentException("RabbitMQ DelayedExchanges declarations must use Type = 'x-delayed-message'.");
            }
        }

        var endpoints = new Dictionary<string, RabbitMqSendEndpoint>(StringComparer.Ordinal);

        foreach (var destination in destinations)
        {
            if (!endpoints.ContainsKey(destination))
            {
                endpoints.Add(destination, new(destination, _factory, tracing, instrumentation, SendCoreAsync, SendBatchCoreAsync));
            }
        }

        _endpoints = endpoints.ToFrozenDictionary(StringComparer.Ordinal);
    }

    public SendTracing? GetSendTracing(string destination)
    {
        return Endpoint(destination).Tracing;
    }

    private RabbitMqSendEndpoint Endpoint(string destination)
    {
        return _endpoints.TryGetValue(destination, out var endpoint)
                ? endpoint : throw new InvalidOperationException($"RabbitMQ transport '{Name}': undeclared destination '{destination}'. Declare a send route first.");
    }

    public async ValueTask InitializeCapabilitiesAsync(TopologyMode mode, CancellationToken cancellationToken)
    {
        if (!Enum.IsDefined(mode))
        {
            throw new ArgumentOutOfRangeException(nameof(mode));
        }

        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (_initialized)
            {
                return;
            }

            _connection ??= await _factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);

            foreach (var endpoint in _endpoints.Values)
            {
                await endpoint.InitializeAsync(_connection, _options, mode, cancellationToken).ConfigureAwait(false);
            }

            _initialized = true;
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        var endpoint = Endpoint(message.Destination);

        if (endpoint.TraceEnabled)
        {
            return endpoint.Tracing!.SendAsync(message, cancellationToken);
        }

        return SendCoreAsync(endpoint, message, cancellationToken);
    }

    private ValueTask SendCoreAsync(RabbitMqSendEndpoint endpoint, OutgoingMessage message, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (message.IsTombstone)
        {
            throw new NotSupportedException("RabbitMQ does not support native tombstones.");
        }

        if (message.OrderingKey is not null)
        {
            throw new NotSupportedException("RabbitMQ publishing does not provide ordering by key.");
        }

        var publishers = Volatile.Read(ref _publishers) ?? throw new InvalidOperationException("Start the RabbitMQ transport before sending.");
        var connection = _connection ?? throw new InvalidOperationException("Start the RabbitMQ transport before sending.");
        return _operations.Rent().Start(this, endpoint, message, connection, publishers, cancellationToken);
    }

    internal async ValueTask ReplacePublisherChannelAsync(RabbitMqPublisher publisher, IConnection connection, CancellationToken token)
    {
        await publisher.Channel.DisposeAsync().ConfigureAwait(false);

        try
        {
            publisher.Channel = await connection.CreateChannelAsync(_publisherChannelOptions, token).ConfigureAwait(false);
        }
        catch (OperationInterruptedException error) when (_factory.AutomaticRecoveryEnabled &&
            error.ShutdownReason is { Initiator: ShutdownInitiator.Peer, ReplyCode: Constants.ChannelError, ClassId: 60, MethodId: 40 })
        {
            // A basic.publish serialized across channel.close-ok can close the entire connection
            // (rabbitmq-dotnet-client#2102). Only channel creation is safe to repeat.
            await WaitForPublisherRecoveryAsync(connection, token).ConfigureAwait(false);
            publisher.Channel = await connection.CreateChannelAsync(_publisherChannelOptions, token).ConfigureAwait(false);
        }
    }

    private async Task WaitForPublisherRecoveryAsync(IConnection connection, CancellationToken token)
    {
        var recovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.RecoverySucceededAsync += OnRecovery;

        try
        {
            // Recovery may have completed between the failed open and event registration.
            if (!connection.IsOpen)
            {
                await recovered.Task.WaitAsync(_factory.NetworkRecoveryInterval + _factory.ContinuationTimeout, token).ConfigureAwait(false);
            }
        }
        finally
        {
            connection.RecoverySucceededAsync -= OnRecovery;
        }

        Task OnRecovery(object sender, AsyncEventArgs args)
        {
            recovered.TrySetResult();
            return Task.CompletedTask;
        }
    }

    public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        // Native confirmation tracking admits multiple publishes on one exclusively leased channel.
        return messages.IsEmpty ? ValueTask.CompletedTask : StartBatch(messages, cancellationToken, traceMessages: true);
    }

    private ValueTask StartBatch(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token, bool traceMessages)
    {
        var publishers = Volatile.Read(ref _publishers) ?? throw new InvalidOperationException("Start the RabbitMQ transport before sending.");
        var connection = _connection ?? throw new InvalidOperationException("Start the RabbitMQ transport before sending.");
        return _operations.Rent().StartBatch(this, messages, connection, publishers, token, traceMessages);
    }

    internal ValueTask SendBatchItemAsync(OutgoingMessage message, RabbitMqBatchSlot slot,
        ref RabbitMqSendEndpoint? endpoint, CancellationToken token, bool trace)
    {
        if (endpoint is null || endpoint.Destination != message.Destination)
        {
            endpoint = Endpoint(message.Destination);
        }

        if (message.IsTombstone)
        {
            throw new NotSupportedException("RabbitMQ does not support native tombstones.");
        }

        if (message.OrderingKey is not null)
        {
            throw new NotSupportedException("RabbitMQ publishing does not provide ordering by key.");
        }

        return slot.Send(endpoint, message, token, trace);
    }

    private ValueTask SendBatchCoreAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        return messages.IsEmpty ? ValueTask.CompletedTask : StartBatch(messages, cancellationToken, traceMessages: false);
    }
}
