using System.Collections.Concurrent;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.RabbitMQ.Streams.Tests;

public class RabbitMqStreamsConformanceTests
{
    [Test]
    [MatrixDataSource]
    public async Task Streams_pass_or_explicitly_skip_unsupported_capability(
        [Matrix(TransportConformanceCase.SendReceiveSettle, TransportConformanceCase.Retry, TransportConformanceCase.DeadLetter,
            TransportConformanceCase.Delay, TransportConformanceCase.RedeliveryDelay, TransportConformanceCase.OrderingByKey,
            TransportConformanceCase.TracePropagation, TransportConformanceCase.CreationContextCopies, TransportConformanceCase.Reconnect,
            TransportConformanceCase.SendDuringOutage, TransportConformanceCase.CleanShutdown)] TransportConformanceCase scenario,
        [Matrix(false, true)] bool superStream)
    {
        // An outage needs its own broker. Every other case shares the session's.
        var outage = scenario is TransportConformanceCase.Reconnect or TransportConformanceCase.SendDuringOutage;
        var suite = new TransportConformanceSuite<RabbitMqStreamDelivery, RabbitMqStreamBinding>(
            (tracing, token) => RabbitMqStreamsFixture.CreateAsync(tracing, superStream, outage, token), TimeSpan.FromMinutes(2));
        var result = await suite.RunAsync(scenario);
        await Assert.That(result.Skipped).IsEqualTo(scenario is TransportConformanceCase.Retry or TransportConformanceCase.DeadLetter
            or TransportConformanceCase.Delay or TransportConformanceCase.RedeliveryDelay);
    }
}

internal sealed class RabbitMqStreamsFixture : ITransportConformanceFixture<RabbitMqStreamDelivery>, ITransportShutdownConformanceFixture
{
    internal const string Reference = "conformance";
    private readonly TopologyTests.Broker _broker;
    private readonly bool _ownsBroker;
    private readonly bool _superStream;
    private readonly ServiceProvider _provider;
    private readonly ConcurrentDictionary<string, ulong> _completed = new(StringComparer.Ordinal);

    private TaskCompletionSource _producerDown = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private TaskCompletionSource _producerRecovered = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal RabbitMqStreamsTransport Adapter
    {
        get;
    }

    public ITransport Transport => Adapter;

    public string Destination
    {
        get;
    } = TestContext.Current!.Isolation.GetIsolatedName("orders_" + Guid.NewGuid().ToString("N")[..8]);

    public string MessagingSystem => "rabbitmq";

    public string SettlementOperation => "store_offset";

    public HeaderNames HeaderNames
    {
        get;
    } = new("cloudEvents:");

    public TimeSpan? OutageSendTimeout => TimeSpan.FromSeconds(5);

    public ConformanceLogCapture Logs
    {
        get;
    } = new();

    public bool IsExpectedOutageFailure(Exception error)
    {
        return error is RabbitMqStreamsPublishException or AlreadyClosedException or SocketException or TimeoutException;
    }

    private RabbitMqStreamsFixture(TopologyTests.Broker broker, MessageTracing tracing, bool superStream, bool ownsBroker)
    {
        _broker = broker;
        _ownsBroker = ownsBroker;
        _superStream = superStream;
        var services = new ServiceCollection();
        services.AddLogging(builder => builder.AddProvider(Logs).AddSimpleConsole().SetMinimumLevel(LogLevel.Debug));
        services.AddRelayer(builder => builder.RabbitMQStreams("conformance", transport =>
        {
            transport.Options.Configure(options =>
            {
                options.Configuration = broker.Configuration();
                options.ConfigureProducer = ObserveProducer;

                if (superStream)
                {
                    options.SuperStreams.Add(new(Destination)
                    {
                        Configuration = new PartitionsSuperStreamSpec(Destination, 2)
                    });
                }
                else
                {
                    options.Streams.Add(new(Destination)
                    {
                        Configuration = new(Destination)
                    });
                }
            });
            transport.Send<ConfigurationTests.Sample>(Destination);
        }));
        services.AddSingleton(tracing);
        _provider = services.BuildServiceProvider();
        Adapter = (RabbitMqStreamsTransport)_provider.GetRequiredService<ITransport>();
    }

    internal static async ValueTask<ITransportConformanceFixture<RabbitMqStreamDelivery>> CreateAsync(MessageTracing tracing,
        bool superStream, bool ownsBroker, CancellationToken token)
    {
        var broker = ownsBroker ? await TopologyTests.Broker.StartAsync(token) : await RabbitMqStreamsTestBroker.Current.WaitAsync(token);
        var fixture = new RabbitMqStreamsFixture(broker, tracing, superStream, ownsBroker);

        try
        {
            var report = await fixture.Adapter.ApplyTopologyAsync(TopologyMode.Provision, token);

            if (report.Differences.Count != 0)
            {
                throw new InvalidOperationException(string.Join("; ", report.Differences));
            }

            return fixture;
        }
        catch
        {
            await fixture.DisposeAsync();
            throw;
        }
    }

    public void RegisterConsumer(Func<RabbitMqStreamDelivery, CancellationToken, ValueTask<Disposition>> receive)
    {
        var options = new RabbitMqStreamsConsumerOptions
        {
            Reference = Reference
        };
        var declaration = new ConsumerDefinition<RabbitMqStreamsConsumerOptions>(Destination, options, [], _superStream ? 2 : 1, 1, TimeSpan.Zero);
        Adapter.Consumers.Add(Adapter.CreateConsumer(declaration, async (delivery, token) =>
        {
            var disposition = await receive(delivery, token);
            _completed[delivery.Stream] = delivery.Context.Offset;
            return disposition;
        }, logging: _provider.GetRequiredService<ILoggerFactory>()));
    }

    // The consumer stores completed offsets in the background and on stop, outside processing spans.
    public ValueTask SettleAsync(RabbitMqStreamDelivery incoming, Disposition disposition, CancellationToken cancellationToken)
    {
        if (disposition.Kind != DispositionKind.Complete)
        {
            throw new NotSupportedException("RabbitMQ Streams has no native retry or dead-letter settlement.");
        }

        return default;
    }

    public ValueTask<ConformanceDeadLetter> ReadDeadLetterAsync(CancellationToken cancellationToken)
    {
        throw new NotSupportedException();
    }

    private ProducerConfig ObserveProducer(ProducerConfig config)
    {
        _producerDown = new(TaskCreationOptions.RunContinuationsAsynchronously);
        _producerRecovered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        config.StatusChanged += status =>
        {
            if (status.To == ReliableEntityStatus.Reconnection)
            {
                _producerDown.TrySetResult();
            }
            else if (_producerDown.Task.IsCompleted && status.To is ReliableEntityStatus.Open or ReliableEntityStatus.Closed)
            {
                _producerRecovered.TrySetResult();
            }
        };
        return config;
    }

    public async Task DisconnectAsync(CancellationToken cancellationToken)
    {
        await _broker.CommandAsync(["rabbitmqctl", "stop_app"], cancellationToken);
        await _producerDown.Task.WaitAsync(cancellationToken);
    }

    public async Task ReconnectAsync(CancellationToken cancellationToken)
    {
        await _broker.CommandAsync(["rabbitmqctl", "start_app"], cancellationToken);
        // The command returns before the broker elects stream leaders.
        await using var system = await StreamSystem.Create(_broker.Configuration());
        string[] streams = _superStream ? [Destination + "-0", Destination + "-1"] : [Destination];

        foreach (var stream in streams)
        {
            while (!await HasLeaderAsync(system, stream))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken);
            }
        }

        // The native client drops a message sent before its producer has recovered and reports a timeout later.
        await _producerRecovered.Task.WaitAsync(cancellationToken);
    }

    private static async Task<bool> HasLeaderAsync(StreamSystem system, string stream)
    {
        try
        {
            return await system.StreamExists(stream) && (await system.StreamInfo(stream)).Leader.Host is { Length: > 0 };
        }
        catch (Exception error) when (error is GenericProtocolException or LeaderNotFoundException)
        {
            return false;
        }
    }

    public ValueTask VerifyShutdownAsync(CancellationToken cancellationToken)
    {
        return VerifySettlementAsync(cancellationToken);
    }

    public async ValueTask VerifySettlementAsync(CancellationToken cancellationToken)
    {
        await Assert.That(_completed.IsEmpty).IsFalse();
        await using var system = await StreamSystem.Create(_broker.Configuration());

        foreach (var (stream, offset) in _completed)
        {
            await Assert.That(await system.TryQueryOffset(Reference, stream)).IsEqualTo(offset);
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _provider.DisposeAsync();
        }
        finally
        {
            if (_ownsBroker)
            {
                await _broker.DisposeAsync();
            }
        }
    }
}
