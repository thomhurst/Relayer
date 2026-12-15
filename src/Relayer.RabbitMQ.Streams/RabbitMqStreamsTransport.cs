using System.Collections.Frozen;
using System.Net;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using Relayer.Transports;

namespace Relayer.RabbitMQ.Streams;

internal sealed class RabbitMqStreamsTransport : ITransport, ITransportSendTracing
{
    private readonly StreamSystemConfig _configuration;
    private readonly ILogger<StreamSystem>? _logger;
    private readonly RabbitMqStream[] _streams;
    private readonly RabbitMqSuperStream[] _superStreams;
    private readonly FrozenDictionary<string, RabbitMqStreamProducer> _producers;
    private readonly MessageTracing _tracing;
    // Serializes lifecycle and topology only. Sends never take it.
    private readonly SemaphoreSlim _lifecycle = new(1, 1);
    private StreamSystem? _system;
    private bool _disposed;
    private static readonly TransportCapabilities s_capabilities = new()
    {
        ConsumptionModel = ConsumptionModel.Log,
        OrderedByKey = true,
        MaxBatchSize = RabbitMqStreamProducer.PublishWindow,
    };

    internal RabbitMqStreamsTransport(string name, RabbitMqStreamsOptions options, TransportDefinition definition,
        MessageTracing tracing, ILoggerFactory? logging = null)
    {
        Name = name;
        _logger = logging?.CreateLogger<StreamSystem>();
        _tracing = tracing;
        ArgumentNullException.ThrowIfNull(options.Configuration);
        _configuration = options.Configuration;
        _streams = options.Streams.ToArray();
        _superStreams = options.SuperStreams.ToArray();
        var names = new HashSet<string>(StringComparer.Ordinal);

        foreach (var stream in _streams)
        {
            ArgumentNullException.ThrowIfNull(stream);
            ArgumentException.ThrowIfNullOrWhiteSpace(stream.Name);

            if (!names.Add(stream.Name))
            {
                throw new ArgumentException($"Duplicate RabbitMQ stream '{stream.Name}'.");
            }

            if (stream.Configuration is { } config && config.Name != stream.Name)
            {
                throw new ArgumentException($"RabbitMQ stream '{stream.Name}': native StreamSpec.Name must match the declaration.");
            }
        }

        names.Clear();

        foreach (var superStream in _superStreams)
        {
            ArgumentNullException.ThrowIfNull(superStream);
            ArgumentException.ThrowIfNullOrWhiteSpace(superStream.Name);

            if (!names.Add(superStream.Name))
            {
                throw new ArgumentException($"Duplicate RabbitMQ Streams topology declaration '{superStream.Name}'.");
            }

            if (superStream.Configuration is { } config && config.Name != superStream.Name)
            {
                throw new ArgumentException($"RabbitMQ super stream '{superStream.Name}': native SuperStreamSpec.Name must match the declaration.");
            }
        }

        var destinations = new HashSet<string>(definition.Routes.Select(route => route.Destination), StringComparer.Ordinal);
        var references = new HashSet<(string, string)>();

        foreach (var declaration in definition.Consumers)
        {
            var consumer = (ConsumerDefinition<RabbitMqStreamsConsumerOptions>)declaration;
            RabbitMqStreamConsumer.Validate(consumer);

            if (!references.Add((consumer.Source, consumer.Options.Reference!)))
            {
                throw new InvalidOperationException($"RabbitMQ Streams consumer '{consumer.Source}': Reference '{consumer.Options.Reference}' is already used for this stream. Two consumers would overwrite each other's offset.");
            }

            destinations.Add(RabbitMqStreamConsumer.GetDeadLetterStream(consumer));
        }

        _producers = destinations.ToFrozenDictionary(destination => destination, destination => new RabbitMqStreamProducer(destination,
            CreateEndpoint(destination, reference: null), tracing, options.ConfigureProducer, logging?.CreateLogger<Producer>()), StringComparer.Ordinal);
    }

    internal List<RabbitMqStreamConsumer> Consumers
    {
        get;
    } = [];

    internal MessagingEndpoint CreateEndpoint(string stream, string? reference)
    {
        // Several endpoints are alternatives, so none of them identifies the broker that a message used.
        var server = _configuration.Endpoints is [var only] ? only : null;
        return new()
        {
            System = "rabbitmq",
            Destination = stream,
            ConsumerGroup = reference,
            ServerAddress = server switch
            {
                DnsEndPoint dns => dns.Host,
                IPEndPoint ip => ip.Address.ToString(),
                _ => null,
            },
            ServerPort = server switch
            {
                DnsEndPoint dns => dns.Port,
                IPEndPoint ip => ip.Port,
                _ => null,
            },
        };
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

            if (mode == TopologyMode.None || (_streams.Length == 0 && _superStreams.Length == 0))
            {
                return new([]);
            }

            await ConnectAsync(cancellationToken).ConfigureAwait(false);
            var system = _system!;
            var differences = new List<string>();

            if (mode == TopologyMode.Provision)
            {
                await ProvisionStreamsAsync(system, differences, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await ValidateStreamsAsync(system, mode, differences, cancellationToken).ConfigureAwait(false);
            }

            foreach (var superStream in _superStreams)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await ApplySuperStreamTopologyAsync(system, superStream, mode, differences, cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
            }

            if (mode == TopologyMode.Provision)
            {
                // Name-only stream declarations can refer to partitions created by a super stream above.
                await ValidateStreamsAsync(system, mode, differences, cancellationToken).ConfigureAwait(false);
            }

            return new(differences);
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    private async Task ProvisionStreamsAsync(StreamSystem system, List<string> differences, CancellationToken cancellationToken)
    {
        foreach (var stream in _streams)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (stream.Configuration is not { } config)
            {
                continue;
            }

            try
            {
                await system.CreateStream(config).ConfigureAwait(false);
            }
            catch (CreateStreamException error)
            {
                differences.Add($"Stream '{stream.Name}': {error.Message}. Reconcile native settings externally; Relayer never updates or deletes streams.");
            }

            cancellationToken.ThrowIfCancellationRequested();
        }
    }

    private async Task ValidateStreamsAsync(StreamSystem system, TopologyMode mode, List<string> differences,
        CancellationToken cancellationToken)
    {
        foreach (var stream in _streams)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (mode == TopologyMode.Provision && stream.Configuration is not null)
            {
                continue;
            }

            if (!await system.StreamExists(stream.Name).ConfigureAwait(false))
            {
                differences.Add($"Stream '{stream.Name}' does not exist. Supply native Configuration and select TopologyMode.Provision, or create it externally.");
            }
            else if (stream.Configuration is not null)
            {
                differences.Add($"Stream '{stream.Name}' exists, but read-only configuration equivalence checks are unavailable. Use a name-only declaration for existence validation or Provision for native create-only equivalence checks.");
            }

            cancellationToken.ThrowIfCancellationRequested();
        }
    }

    private static async Task ApplySuperStreamTopologyAsync(StreamSystem system, RabbitMqSuperStream declaration,
        TopologyMode mode, List<string> differences, CancellationToken cancellationToken)
    {
        var name = declaration.Name;

        if (mode == TopologyMode.Provision && declaration.Configuration is { } config)
        {
            try
            {
                await system.CreateSuperStream(config).ConfigureAwait(false);
            }
            catch (CreateStreamException error)
            {
                differences.Add($"Super stream '{name}': {error.Message}. Reconcile native settings externally; Relayer never updates or deletes super streams.");
                return;
            }
            catch (ArgumentException error)
            {
                differences.Add($"Super stream '{name}': {error.Message}. Correct the native configuration and retry.");
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
        }

        // The native existence check also accepts an exchange with zero stream partitions.
        var exists = await system.SuperStreamExists(name).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();

        if (!exists || (await system.QueryPartition(name).ConfigureAwait(false)).Length == 0)
        {
            differences.Add($"Super stream '{name}' has no native partitions. Supply native Configuration and select TopologyMode.Provision, or provision the partitions and bindings externally.");
        }
        else if (mode == TopologyMode.Validate && declaration.Configuration is not null)
        {
            differences.Add($"Super stream '{name}' exists, but read-only configuration equivalence checks are unavailable. Use a name-only declaration and verify native settings externally.");
        }
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            await OpenAsync(cancellationToken).ConfigureAwait(false);

            try
            {
                await StartConsumersCoreAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                await CloseAsync(CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    /// <summary>Connects and opens every producer. The host starts consumers separately.</summary>
    internal async Task InitializeAsync(CancellationToken cancellationToken)
    {
        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            await OpenAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    private async Task OpenAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        try
        {
            await ConnectAsync(cancellationToken).ConfigureAwait(false);
            // Native ServerProperties recovers an observed disconnect before returning cached metadata.
            await _system!.ServerProperties().ConfigureAwait(false);

            foreach (var producer in _producers.Values)
            {
                cancellationToken.ThrowIfCancellationRequested();

                if (!producer.IsOpen)
                {
                    await producer.OpenAsync(_system, await RabbitMqStreamEndpoint.ResolveAsync(_system, producer.Destination).ConfigureAwait(false)).ConfigureAwait(false);
                }
            }

            cancellationToken.ThrowIfCancellationRequested();
        }
        catch
        {
            try
            {
                await StopConsumersCoreAsync(CancellationToken.None).ConfigureAwait(false);
            }
            finally
            {
                await CloseAsync(CancellationToken.None).ConfigureAwait(false);
            }

            throw;
        }
    }

    private async Task ConnectAsync(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();

        if (_system is not null)
        {
            return;
        }

        _system = await RabbitMqStreamEndpoint.CreateDetachedAsync(() => StreamSystem.Create(_configuration, _logger)).ConfigureAwait(false);

        // Native operations have no CancellationToken. Drain them before releasing ownership;
        // never abandon a pending connect that could later leak an owned connection.
        if (token.IsCancellationRequested)
        {
            await CloseAsync(CancellationToken.None).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
        }
    }

    internal async Task StartConsumersAsync(CancellationToken cancellationToken)
    {
        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            await StartConsumersCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    private async Task StartConsumersCoreAsync(CancellationToken token)
    {
        var system = _system ?? throw new InvalidOperationException($"RabbitMQ Streams transport '{Name}': connect before starting consumers.");

        try
        {
            var starting = new List<(RabbitMqStreamConsumer Consumer, RabbitMqStreamEndpoint Source)>();

            foreach (var consumer in Consumers)
            {
                if (!consumer.IsRunning)
                {
                    token.ThrowIfCancellationRequested();
                    starting.Add((consumer, await RabbitMqStreamEndpoint.ResolveAsync(system, consumer.Source).ConfigureAwait(false)));
                }
            }

            // Check every source before any consumer can receive a message or store an offset.
            RejectSharedOffsets(starting);

            foreach (var (consumer, source) in starting)
            {
                // Every declared consumer has an open dead-letter producer here.
                var deadLetterPartitions = _producers.GetValueOrDefault(consumer.DeadLetterStream)?.Partitions ?? [];
                await consumer.StartAsync(system, source, deadLetterPartitions, token).ConfigureAwait(false);
            }

            // The last native creation can outlast the cancellation, and a host stop may already have given up on this start.
            token.ThrowIfCancellationRequested();
        }
        catch
        {
            // A cancelled start also cancels its handlers. Draining them without a deadline could block shutdown.
            await StopConsumersCoreAsync(token).ConfigureAwait(false);
            throw;
        }
    }

    // The broker keys an offset by reference and partition. Source names can differ while a super stream contains the other stream.
    private static void RejectSharedOffsets(List<(RabbitMqStreamConsumer Consumer, RabbitMqStreamEndpoint Source)> starting)
    {
        var owners = new Dictionary<(string Reference, string Partition), string>();

        foreach (var (consumer, source) in starting)
        {
            foreach (var partition in source.Partitions)
            {
                if (!owners.TryAdd((consumer.Reference, partition), consumer.Source))
                {
                    throw new InvalidOperationException($"RabbitMQ Streams consumer '{consumer.Source}': Reference '{consumer.Reference}' is already used by consumer '{owners[(consumer.Reference, partition)]}' for partition '{partition}'. Two consumers would overwrite each other's offset. Give each consumer its own Reference.");
                }
            }
        }
    }

    internal async Task StopConsumersAsync(CancellationToken cancellationToken)
    {
        // Reach the consumers even if an earlier hosted service used the shutdown budget.
        if (!_lifecycle.Wait(0))
        {
            await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            await StopConsumersCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    private async Task StopConsumersCoreAsync(CancellationToken token)
    {
        // Every consumer refuses new messages before any of them waits for its drain.
        await Task.WhenAll(Consumers.Select(consumer => consumer.StopAsync(token)).ToArray()).ConfigureAwait(false);
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return StopAsync(stopConsumers: true, cancellationToken);
    }

    /// <summary>Closes the producers and the connection after the host has stopped the consumers.</summary>
    internal Task CloseAfterStopAsync(CancellationToken cancellationToken)
    {
        return StopAsync(stopConsumers: false, cancellationToken);
    }

    private async Task StopAsync(bool stopConsumers, CancellationToken cancellationToken)
    {
        // Close an idle system even if an earlier hosted service used the shutdown budget.
        if (!_lifecycle.Wait(0))
        {
            await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            try
            {
                if (stopConsumers)
                {
                    await StopConsumersCoreAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            finally
            {
                await CloseAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            _lifecycle.Release();
        }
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
                await StopConsumersCoreAsync(CancellationToken.None).ConfigureAwait(false);
            }
            finally
            {
                await CloseAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    private async Task CloseAsync(CancellationToken token)
    {
        var system = _system;
        _system = null;

        if (system is null)
        {
            return;
        }

        // Closing a producer or consumer unregisters it through the system, so close the system last.
        var producers = await Task.WhenAll(_producers.Values.Select(producer => producer.CloseAsync(token)).ToArray()).ConfigureAwait(false);
        var pending = Task.WhenAll([.. producers, .. Consumers.Select(consumer => consumer.NativeClose)]);

        try
        {
            await pending.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // A close waits for a reconnection in progress, which can reopen the locator. Close it again afterward.
            _ = CloseAgainAsync(system, pending);
        }

        try
        {
            await system.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The client completes its socket reader from two threads, and the loser can throw before it closes the socket
            // (rabbitmq/rabbitmq-stream-dotnet-client#514). A second close skips the completed reader and closes the socket.
            await system.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static async Task CloseAgainAsync(StreamSystem system, Task pending)
    {
        await pending.ConfigureAwait(false);

        try
        {
            await system.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The stop that started this close has already returned; the native client logs its own failures.
        }
    }

    public SendTracing? GetSendTracing(string destination)
    {
        return ProducerFor(destination).Tracing;
    }

    private RabbitMqStreamProducer ProducerFor(string destination)
    {
        return _producers.TryGetValue(destination, out var producer) ? producer
            : throw new InvalidOperationException($"RabbitMQ Streams transport '{Name}': declare a Send route for stream '{destination}' (or configure it as a consumer's DeadLetterEndpoint).");
    }

    public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        return ProducerFor(message.Destination).Tracing.SendAsync(message, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        if (!messages.IsEmpty && HasSingleDestination(messages.Span))
        {
            await ProducerFor(messages.Span[0].Destination).Tracing.SendBatchAsync(messages, cancellationToken).ConfigureAwait(false);
            return;
        }

        for (var i = 0; i < messages.Length; i++)
        {
            await SendAsync(messages.Span[i], cancellationToken).ConfigureAwait(false);
        }
    }

    private static bool HasSingleDestination(ReadOnlySpan<OutgoingMessage> messages)
    {
        var destination = messages[0].Destination;

        foreach (var message in messages[1..])
        {
            if (!string.Equals(message.Destination, destination, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    internal RabbitMqStreamConsumer CreateConsumer(ConsumerDefinition<RabbitMqStreamsConsumerOptions> declaration,
        Func<RabbitMqStreamDelivery, CancellationToken, ValueTask<Disposition>> receive, TimeProvider? clock = null, ILoggerFactory? logging = null)
    {
        return new(declaration, receive, _tracing, CreateEndpoint(declaration.Source, declaration.Options.Reference), clock, logging);
    }
}
