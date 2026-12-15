using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Relayer.HealthChecks;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Nats.Tests;

public sealed class NatsHealthTests
{
    private static readonly TimeSpan s_stallTimeout = TimeSpan.FromSeconds(30);

    [Test]
    public async Task Providers_use_the_exact_transport_name_and_report_unavailable_before_startup()
    {
        var fixture = new Fixture(new()
        {
            Url = "nats://does-not-exist.invalid:4222"
        });
        using var host = fixture.Host();

        await Assert.That(host.Services.GetKeyedServices<ITransportHealthProbe>("nats").Count()).IsEqualTo(1);
        await Assert.That(host.Services.GetKeyedServices<IConsumerHealthProvider>("nats").Count()).IsEqualTo(1);
        await Assert.That(host.Services.GetKeyedService<ITransportHealthProbe>("NATS")).IsNull();
        await Assert.That(host.Services.GetKeyedService<IConsumerHealthProvider>("NATS")).IsNull();
        await Assert.That((await fixture.CheckAsync(host, "relayer.transport", default)).Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That((await fixture.CheckAsync(host, "relayer.consumer", default)).Status).IsEqualTo(HealthStatus.Unhealthy);
    }

    [Test]
    public async Task Registration_keeps_providers_that_the_application_registered()
    {
        var custom = new CustomProvider();
        var services = new ServiceCollection();
        services.AddKeyedSingleton<ITransportHealthProbe>("nats", custom);
        services.AddKeyedSingleton<IConsumerHealthProvider>("nats", custom);
        services.AddRelayerNatsHealthProviders("nats");
        await using var provider = services.BuildServiceProvider();

        await Assert.That(provider.GetRequiredKeyedService<ITransportHealthProbe>("nats")).IsSameReferenceAs(custom);
        await Assert.That(provider.GetRequiredKeyedService<IConsumerHealthProvider>("nats")).IsSameReferenceAs(custom);
    }

    [Test]
    public async Task Transport_package_has_no_health_dependency()
    {
        var references = typeof(NatsNativeTransport).Assembly.GetReferencedAssemblies().Select(reference => reference.Name!);
        await Assert.That(references.Where(name => name.Contains("HealthChecks", StringComparison.Ordinal))).IsEmpty();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Consumer_reports_the_oldest_active_message_until_it_completes_and_is_unavailable_after_a_stop(bool useHarness)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(concurrency: 2, useHarness: useHarness);
        await host.StartAsync(token);
        await Assert.That((await fixture.CheckAsync(host, "relayer.transport", token)).Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That((await fixture.StateAsync(host, token))!.Value.IsIdle).IsTrue();

        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var startedAt = fixture.Clock.Now;
        fixture.Control.Gate = first.Task;
        await fixture.PublishAsync(1, token);
        await fixture.Control.Values.Reader.ReadAsync(token);

        fixture.Clock.Now += s_stallTimeout / 2;
        fixture.Control.Gate = second.Task;
        await fixture.PublishAsync(2, token);
        await fixture.Control.Values.Reader.ReadAsync(token);

        // The second message started later, but the first one has waited longest.
        await Assert.That((await fixture.StateAsync(host, token))!.Value).IsEqualTo(new ConsumerHealthState(false, startedAt));
        await Assert.That((await fixture.CheckAsync(host, "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Healthy);

        // Completing the newer message does not hide the stalled one.
        second.SetResult();
        await fixture.WaitForAcknowledgementPendingAsync(1, token);
        fixture.Clock.Now += s_stallTimeout / 2;
        await Assert.That((await fixture.StateAsync(host, token))!.Value).IsEqualTo(new ConsumerHealthState(false, startedAt));
        var stalled = await fixture.CheckAsync(host, "relayer.consumer", token);
        await Assert.That(stalled.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(stalled.Description!).Contains("no progress");

        first.SetResult();
        await fixture.WaitForIdleAsync(host, token);
        await Assert.That((await fixture.CheckAsync(host, "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Healthy);

        await host.StopAsync(token);
        await Assert.That(await fixture.StateAsync(host, token)).IsNull();
        await Assert.That((await fixture.CheckAsync(host, "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That((await fixture.CheckAsync(host, "relayer.transport", token)).Status).IsEqualTo(HealthStatus.Unhealthy);
    }

    [Test]
    public async Task Server_restart_is_unhealthy_until_the_native_client_reconnects()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        // This test takes the server offline.
        await using var broker = await NatsTopologyTests.Broker.StartAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host();
        await host.StartAsync(token);
        await Assert.That((await fixture.CheckAsync(host, "relayer.transport", token)).Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That((await fixture.CheckAsync(host, "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Healthy);

        await broker.SetConnectedAsync(false, token);
        await fixture.WaitForAsync(host, "relayer.transport", HealthStatus.Unhealthy, token);
        await Assert.That((await fixture.CheckAsync(host, "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Unhealthy);

        await broker.SetConnectedAsync(true, token);
        await fixture.WaitForAsync(host, "relayer.transport", HealthStatus.Healthy, token);
        await fixture.WaitForAsync(host, "relayer.consumer", HealthStatus.Healthy, token);

        await fixture.PublishAsync(1, token);
        await Assert.That(await fixture.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await host.StopAsync(token);
    }

    [Test]
    public async Task Open_circuit_reports_the_paused_consumer_as_idle()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(circuit: new()
        {
            MinimumThroughput = 1,
            BreakDuration = TimeSpan.FromHours(1)
        });
        fixture.Control.Failing = true;
        await host.StartAsync(token);
        await fixture.PublishAsync(1, token);
        await fixture.Control.Values.Reader.ReadAsync(token);

        await fixture.WaitForIdleAsync(host, token);
        await fixture.WaitForPullsAsync(0, token);

        // The pause can last longer than the stall timeout.
        fixture.Clock.Now += s_stallTimeout * 2;
        await Assert.That((await fixture.CheckAsync(host, "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That(fixture.Control.Values.Reader.TryRead(out _)).IsFalse();
        await host.StopAsync(token);
    }

    [Test]
    public async Task Failed_native_receive_is_unhealthy_with_the_native_error()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(concurrency: 2);
        await host.StartAsync(token);
        await Assert.That((await fixture.CheckAsync(host, "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Healthy);

        // The server reports a deleted consumer only to pulls that are already waiting.
        await fixture.WaitForPullsAsync(2, token);
        await fixture.DeleteConsumerAsync(token);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        await Assert.That(() => transport.Consumers.Single().Completion.WaitAsync(token)).Throws<NatsJSProtocolException>();

        var report = await fixture.CheckAsync(host, "relayer.consumer", token);
        await Assert.That(report.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(report.Exception!.Message).Contains($"{fixture.Stream}/worker");
        await Assert.That(report.Exception.GetBaseException()).IsTypeOf<NatsJSProtocolException>();

        // The stop reports the same failure, so that disposing the host does not.
        await Assert.That(() => transport.StopAsync(token)).Throws<NatsJSProtocolException>();
    }

    [Test]
    public async Task Health_tracking_allocates_nothing_per_message()
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var untracked = Worker();
        var tracked = Worker();
        using var host = new Fixture(new()).Host();
        tracked.TrackHealth(host.Services.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers.Single());

        // Each run completes synchronously, so this thread makes every allocation.
        Measure(untracked);
        Measure(tracked);
        var baseline = Measure(untracked);
        await Assert.That(Measure(tracked)).IsEqualTo(baseline);

        NatsConsumerWorker Worker()
        {
            return new("events", "worker", new(), 1, tracing)
            {
                Receive = static (_, _) => new(Disposition.SettledByHandler)
            };
        }

        static long Measure(NatsConsumerWorker worker)
        {
            var consumer = new BufferedConsumer(count: 2000);
            var before = GC.GetAllocatedBytesForCurrentThread();
            worker.ReceiveAsync(consumer, new(), loop: 0, probe: false, default, default).GetAwaiter().GetResult();
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }

    [Message("nats.health.work")]
    public sealed record Work(int Value);

    public sealed class Handler(Control control) : IHandler<Work>
    {
        public async ValueTask HandleAsync(Work message, MessageContext context, CancellationToken cancellationToken)
        {
            var gate = control.Gate;
            control.Values.Writer.TryWrite(message.Value);

            if (control.Failing)
            {
                throw new TimeoutException("dependency unavailable");
            }

            await gate.WaitAsync(cancellationToken);
        }
    }

    public sealed class Control
    {
        private volatile bool _failing;
        private volatile Task _gate = Task.CompletedTask;

        internal bool Failing
        {
            get
            {
                return _failing;
            }
            set
            {
                _failing = value;
            }
        }

        internal Task Gate
        {
            get
            {
                return _gate;
            }
            set
            {
                _gate = value;
            }
        }

        internal Channel<int> Values
        {
            get;
        } = Channel.CreateUnbounded<int>();
    }

    private sealed class Fixture(NatsOpts options)
    {
        private readonly string _subject = TestContext.Current!.Isolation.GetIsolatedName("health_orders");
        private readonly string _dead = TestContext.Current!.Isolation.GetIsolatedName("health_dead");
        private NatsJSContext? _jetStream;

        internal string Stream
        {
            get;
        } = TestContext.Current!.Isolation.GetIsolatedName("health");

        internal Control Control
        {
            get;
        } = new();

        internal Clock Clock
        {
            get;
        } = new();

        // The returned connection stays usable for the whole test. It is separate from the consumer's connection.
        internal async Task<NatsConnection> ProvisionAsync(CancellationToken token)
        {
            var native = new NatsConnection(options);
            _jetStream = new(native);
            await _jetStream.CreateStreamAsync(new(Stream, [_subject]), token);
            await _jetStream.CreateStreamAsync(new(_dead, [_dead]), token);
            await _jetStream.CreateConsumerAsync(Stream, new("worker"), token);
            return native;
        }

        internal IHost Host(int concurrency = 1, ConsumerCircuitOptions? circuit = null, bool useHarness = false)
        {
            var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();
            builder.Services.Configure<HostOptions>(host => host.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore);
            builder.Services.AddSingleton(Control);
            builder.Services.AddSingleton<TimeProvider>(Clock);
            builder.Services.AddRelayerNatsHealthProviders("nats");
            builder.Services.AddRelayerNatsHealthProviders("nats");
            builder.Services.AddRelayerHealthChecks(new RelayerHealthCheckOptions
            {
                ConsumerStallTimeout = s_stallTimeout
            });
            builder.Services.AddRelayer(relayer =>
            {
                relayer.AddMessageTypesFromThisAssembly();
                relayer.UseJsonSerializer(NatsHealthJson.Default);
                relayer.Nats("nats", nats =>
                {
                    nats.TopologyMode = TopologyMode.None;
                    nats.Options.Configure(transport =>
                    {
                        transport.ConnectionOptions = options;
                        transport.Consumers.Add(new(Stream, "worker"));
                    });
                    nats.Consume("worker", consumer =>
                    {
                        consumer.Handler<Handler>();
                        consumer.Concurrency(concurrency);
                        consumer.Options.Stream = Stream;
                        consumer.Options.CircuitBreaker = circuit;
                        consumer.Failures(new()
                        {
                            RetryDelays = [],
                            DeadLetterEndpoint = _dead
                        });
                    });
                });
            });

            if (useHarness)
            {
                builder.Services.AddRelayerHarness();
            }

            return builder.Build();
        }

        internal async Task PublishAsync(int value, CancellationToken token)
        {
            var headers = new NatsHeaders
            {
                ["ce-specversion"] = "1.0",
                ["ce-id"] = Guid.NewGuid().ToString("N"),
                ["ce-source"] = "tests",
                ["ce-type"] = "nats.health.work;v=1",
                ["content-type"] = "application/json"
            };
            (await _jetStream!.PublishAsync(_subject, $$"""{"Value":{{value}}}""", NatsUtf8PrimitivesSerializer<string>.Default, headers: headers, cancellationToken: token))
                .EnsureSuccess();
        }

        internal async Task DeleteConsumerAsync(CancellationToken token)
        {
            await _jetStream!.DeleteConsumerAsync(Stream, "worker", token);
        }

        internal async Task<ConsumerInfo> ConsumerAsync(CancellationToken token)
        {
            return (await _jetStream!.GetConsumerAsync(Stream, "worker", token)).Info;
        }

        internal async Task WaitForPullsAsync(int count, CancellationToken token)
        {
            while ((await ConsumerAsync(token)).NumWaiting != count)
            {
                await Task.Delay(10, token);
            }
        }

        internal async Task WaitForAcknowledgementPendingAsync(int count, CancellationToken token)
        {
            while ((await ConsumerAsync(token)).NumAckPending != count)
            {
                await Task.Delay(10, token);
            }
        }

        internal async Task<ConsumerHealthState?> StateAsync(IHost host, CancellationToken token)
        {
            var declaration = host.Services.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers.Single();
            return await host.Services.GetRequiredKeyedService<IConsumerHealthProvider>("nats").GetStateAsync(declaration, token);
        }

        internal async Task WaitForIdleAsync(IHost host, CancellationToken token)
        {
            while (await StateAsync(host, token) is not { IsIdle: true })
            {
                await Task.Delay(10, token);
            }
        }

        internal async Task<HealthReportEntry> CheckAsync(IHost host, string check, CancellationToken token)
        {
            var report = await host.Services.GetRequiredService<HealthCheckService>().CheckHealthAsync(item => item.Name == check, token);
            return report.Entries[check];
        }

        internal async Task WaitForAsync(IHost host, string check, HealthStatus status, CancellationToken token)
        {
            while ((await CheckAsync(host, check, token)).Status != status)
            {
                await Task.Delay(10, token);
            }
        }
    }

    private sealed class Clock : TimeProvider
    {
        private long _ticks = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks;

        internal DateTimeOffset Now
        {
            get
            {
                return new(Volatile.Read(ref _ticks), TimeSpan.Zero);
            }
            set
            {
                Volatile.Write(ref _ticks, value.UtcTicks);
            }
        }

        public override DateTimeOffset GetUtcNow()
        {
            return Now;
        }
    }

    private sealed class CustomProvider : ITransportHealthProbe, IConsumerHealthProvider
    {
        public ValueTask<HealthCheckResult> CheckAsync(CancellationToken cancellationToken)
        {
            return new(HealthCheckResult.Healthy());
        }

        public ValueTask<ConsumerHealthState?> GetStateAsync(IConsumerDefinition consumer, CancellationToken cancellationToken)
        {
            return new((ConsumerHealthState?)null);
        }
    }

    private sealed class BufferedConsumer(int count) : INatsJSConsumer
    {
        private readonly NatsSettlementAllocationTests.NativeCompletion _message = new();

        public ConsumerInfo Info => throw new NotSupportedException();

        public async IAsyncEnumerable<INatsJSMsg<T>> ConsumeAsync<T>(INatsDeserialize<T>? serializer = null, NatsJSConsumeOpts? opts = null,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;

            for (var i = 0; i < count; i++)
            {
                yield return (INatsJSMsg<T>)(object)_message;
            }
        }

        public ValueTask<INatsJSMsg<T>?> NextAsync<T>(INatsDeserialize<T>? serializer = null, NatsJSNextOpts? opts = null, CancellationToken cancellationToken = default)
        {
            throw new NotSupportedException();
        }

        public IAsyncEnumerable<INatsJSMsg<T>> FetchAsync<T>(NatsJSFetchOpts opts, INatsDeserialize<T>? serializer = null, CancellationToken cancellationToken = default)
        {
            throw new NotSupportedException();
        }

        public IAsyncEnumerable<INatsJSMsg<T>> FetchNoWaitAsync<T>(NatsJSFetchOpts opts, INatsDeserialize<T>? serializer = null, CancellationToken cancellationToken = default)
        {
            throw new NotSupportedException();
        }

        public ValueTask RefreshAsync(CancellationToken cancellationToken = default)
        {
            throw new NotSupportedException();
        }

        public ValueTask UnpinAsync(string group, CancellationToken cancellationToken = default)
        {
            throw new NotSupportedException();
        }

        public ValueTask<ConsumerResetResponse> ResetAsync(ulong seq = 0, CancellationToken cancellationToken = default)
        {
            throw new NotSupportedException();
        }
    }
}

[JsonSerializable(typeof(NatsHealthTests.Work))]
internal partial class NatsHealthJson : JsonSerializerContext;
