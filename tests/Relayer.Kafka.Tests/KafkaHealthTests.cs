using Dekaf;
using Dekaf.Admin;
using Dekaf.Consumer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.HealthChecks;
using Relayer.Tests;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Kafka.Tests;

public class KafkaHealthTests
{
    [Test]
    public async Task Oldest_active_worker_wins_over_idle_and_progressing_workers_of_exact_declaration()
    {
        var services = new ServiceCollection();
        services.AddRelayer(builder => builder.Kafka("events", kafka =>
        {
            kafka.Consume("orders", consumer =>
            {
                consumer.Options.Group = "one";
                consumer.Handler<KafkaHealthHandler>();
            });
            kafka.Consume("orders", consumer =>
            {
                consumer.Options.Group = "two";
                consumer.Handler<KafkaHealthHandler>();
            });
        }));
        await using var provider = services.BuildServiceProvider();
        var consumers = provider.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers;
        var clock = new KafkaHealthClock();
        var health = new KafkaConsumerHealth(clock);
        await Assert.That(health.GetState(consumers[0])).IsNull();
        var stalled = health.CreateWorker();
        var busy = health.CreateWorker();
        var idle = health.CreateWorker();
        var sibling = health.CreateWorker();
        health.Register(consumers[0], stalled);
        health.Register(consumers[0], busy);
        health.Register(consumers[0], idle);
        health.Register(consumers[1], sibling);
        await Assert.That(health.GetState(consumers[0])).IsNull();
        // Each worker reads its native monitor's oldest buffered or in-flight record; null means idle.
        var activation = clock.GetUtcNow();
        DateTimeOffset? stalledOldest = activation, busyOldest = null;
        stalled.Start(() => stalledOldest);
        clock.Advance(TimeSpan.FromMinutes(10));
        busyOldest = clock.GetUtcNow();
        busy.Start(() => busyOldest);
        idle.Start(static () => null);
        sibling.Start(static () => null);
        await Assert.That(health.GetState(consumers[0])!.Value.IsIdle).IsFalse();
        await Assert.That(health.GetState(consumers[0])!.Value.LastProgressAt).IsEqualTo(activation);
        await Assert.That(health.GetState(consumers[1])!.Value.IsIdle).IsTrue();
        stalledOldest = null;
        await Assert.That(health.GetState(consumers[0])!.Value.LastProgressAt).IsEqualTo(clock.GetUtcNow());
        busyOldest = null;
        await Assert.That(health.GetState(consumers[0])!.Value.IsIdle).IsTrue();
        busy.Unavailable();
        await Assert.That(health.GetState(consumers[0])).IsNull();
    }

    [Test]
    public async Task Named_registration_is_idempotent_case_sensitive_and_preserves_custom_adapters()
    {
        var services = new ServiceCollection();
        var custom = new CustomKafkaHealth();
        services.AddKeyedSingleton<ITransportHealthProbe>("events", custom);
        services.AddKeyedSingleton<IConsumerHealthProvider>("events", custom);
        services.AddRelayerKafkaHealthProviders("events");
        services.AddRelayerKafkaHealthProviders("events");
        services.AddRelayerKafkaHealthProviders("Events");
        await using var provider = services.BuildServiceProvider();
        await Assert.That(provider.GetRequiredKeyedService<ITransportHealthProbe>("events")).IsSameReferenceAs(custom);
        await Assert.That(provider.GetRequiredKeyedService<IConsumerHealthProvider>("events")).IsSameReferenceAs(custom);
        await Assert.That(provider.GetKeyedServices<IConsumerHealthProvider>("events").Count()).IsEqualTo(1);
        await Assert.That(provider.GetRequiredKeyedService<IConsumerHealthProvider>("Events")).IsNotSameReferenceAs(custom);
        await Assert.That(provider.GetKeyedService<IConsumerHealthProvider>("EVENTS")).IsNull();
    }

    [Test]
    public async Task Connectivity_adapter_rejects_a_mismatched_transport_name_before_creating_a_client()
    {
        var services = new ServiceCollection();
        services.AddRelayer(builder => builder.Kafka("events", _ =>
        {
        }));
        services.AddRelayerKafkaHealthProviders("Events");
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetRequiredKeyedService<ITransportHealthProbe>("Events"))
            .Throws<InvalidOperationException>().WithMessageContaining("exact case-sensitive transport name");
    }

    [Test]
    public async Task Healthy_idle_stalled_stopped_and_disconnected_states_use_native_Kafka_and_receiver_state()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await using var fixture = (KafkaFixture)await KafkaFixture.CreateAsync(tracing, token);
        // Dekaf's monitor stamps record arrival with the system clock, so liveness uses it too.
        var control = new KafkaHealthControl();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.SetMinimumLevel(LogLevel.Debug).AddSimpleConsole(options =>
        {
            options.SingleLine = true;
            options.TimestampFormat = "HH:mm:ss.fff ";
        });
        builder.Services.AddSingleton(control);
        var adminConfigured = 0;
        builder.Services.AddRelayerKafkaHealthProviders("events", native =>
        {
            Interlocked.Increment(ref adminConfigured);
            native.WithClientId("relayer-health-test").WithConnectionTimeout(TimeSpan.FromSeconds(1));
        });
        builder.Services.AddRelayerHealthChecks(new RelayerHealthCheckOptions { ConsumerStallTimeout = TimeSpan.FromSeconds(15) });
        // Bound each native probe independently of the overall test deadline. ConnectionTimeout
        // bounds one connection attempt, not the admin operation's retries while disconnected.
        builder.Services.Configure<HealthCheckServiceOptions>(options =>
            options.Registrations.Single(check => check.Name == "relayer.transport").Timeout = TimeSpan.FromSeconds(5));
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(KafkaReceiveJson.Default);
            relayer.Kafka("events", kafka =>
            {
                kafka.TopologyMode = TopologyMode.None;
                kafka.Options.Configure(options =>
                {
                    options.BootstrapServers.Add(fixture.Bootstrap);
                    options.ConfigureConsumer = native => native.WithAutoOffsetReset(AutoOffsetReset.Earliest);
                });
                kafka.Consume(fixture.Destination, consumer =>
                {
                    consumer.Options.Group = fixture.Destination;
                    consumer.Handler<KafkaHealthHandler>();
                });
                // An idle declaration on the same source must not mask the active one.
                kafka.Consume(fixture.Destination, consumer =>
                {
                    consumer.Options.Group = fixture.Destination + ".idle";
                    consumer.Handler<KafkaHealthIdleHandler>();
                });
            });
        });
        using var host = builder.Build();
        var checks = host.Services.GetRequiredService<HealthCheckService>();
        var beforeStart = await checks.CheckHealthAsync(check => check.Name == "relayer.consumer", token);
        await Assert.That(beforeStart.Status).IsEqualTo(HealthStatus.Unhealthy);
        await host.StartAsync(token);

        try
        {
            await Assert.That((await checks.CheckHealthAsync(check => check.Name == "relayer.transport", token)).Status).IsEqualTo(HealthStatus.Healthy);
            await Assert.That(adminConfigured).IsEqualTo(1);
            // Idle receivers stay healthy regardless of elapsed time.
            await Task.Delay(TimeSpan.FromSeconds(16), token);
            await Assert.That((await checks.CheckHealthAsync(check => check.Name == "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Healthy);

            await using (var admin = new AdminClientBuilder().WithBootstrapServers(fixture.Bootstrap).Build())
            {
                var offsets = await admin.ListOffsetsAsync([new() { TopicPartition = new(fixture.Destination, 0), Spec = OffsetSpec.Latest }], cancellationToken: token);
                await Assert.That(offsets[new(fixture.Destination, 0)].Offset).IsEqualTo(0L);
            }

            await fixture.Transport.StartAsync(token);
            await fixture.Transport.SendAsync(new(fixture.Destination, "{\"Number\":1}"u8.ToArray(),
                new KeyValuePair<string, WireString>[] { new("ce_id", new("health")), new("ce_type", new("tests.kafka.receive;v=1")) }), token);
            await control.Entered.Task.WaitAsync(token);
            await control.IdleHandled.Task.WaitAsync(token);
            var consumers = host.Services.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers;
            var adapter = host.Services.GetRequiredKeyedService<IConsumerHealthProvider>("events");
            await WaitForIdleAsync(adapter, consumers[1], token);
            await Assert.That((await checks.CheckHealthAsync(check => check.Name == "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Healthy);
            HealthReport stalled;

            while ((stalled = await checks.CheckHealthAsync(check => check.Name == "relayer.consumer", token)).Status != HealthStatus.Unhealthy)
            {
                await Task.Delay(100, token);
            }

            await Assert.That(stalled.Status).IsEqualTo(HealthStatus.Unhealthy);
            var details = stalled.Entries["relayer.consumer"].Data;
            await Assert.That(((HealthCheckResult)details[$"events/0:{fixture.Destination}"]).Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(((HealthCheckResult)details[$"events/1:{fixture.Destination}"]).Status).IsEqualTo(HealthStatus.Healthy);
            control.Release.TrySetResult();
            await WaitForIdleAsync(adapter, consumers[0], token);
            await Assert.That((await checks.CheckHealthAsync(check => check.Name == "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Healthy);
            await Assert.That(async () => await adapter.GetStateAsync(consumers[0], new CancellationToken(true))).Throws<OperationCanceledException>();
        }
        finally
        {
            control.Release.TrySetResult();
            await host.StopAsync(token);
        }

        await Assert.That((await checks.CheckHealthAsync(check => check.Name == "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Unhealthy);
        var probe = host.Services.GetRequiredKeyedService<ITransportHealthProbe>("events");
        await Assert.That(async () => await probe.CheckAsync(new CancellationToken(true))).Throws<OperationCanceledException>();
        await fixture.DisconnectAsync(token);
        var disconnected = await checks.CheckHealthAsync(check => check.Name == "relayer.transport", token);
        await Assert.That(disconnected.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(disconnected.Entries["relayer.transport"].Exception).IsNotNull();
        await fixture.ReconnectAsync(token);
        var recovered = await checks.CheckHealthAsync(check => check.Name == "relayer.transport", token);
        await Assert.That(recovered.Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That(adminConfigured).IsEqualTo(1);
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Consumer_health_recovers_when_the_same_host_retries_failed_composition(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await broker.Started.WaitAsync(token);
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var topic = TestContext.Current!.Isolation.GetIsolatedName("health-retry").ToLowerInvariant();
        await using var fixture = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, topic, token);
        var control = new KafkaHealthControl();
        control.Release.SetResult();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(control);
        builder.Services.AddRelayerKafkaHealthProviders("events");
        var failComposition = true;
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(KafkaReceiveJson.Default);
            relayer.Kafka("events", kafka =>
            {
                kafka.TopologyMode = TopologyMode.None;
                kafka.Options.Configure(options =>
                {
                    options.BootstrapServers.Add(broker.Bootstrap);
                    options.ConfigureConsumer = native => native.WithAutoOffsetReset(AutoOffsetReset.Earliest);
                });
                kafka.Consume(topic, consumer =>
                {
                    consumer.Options.Group = topic + ".one";
                    consumer.Handler<KafkaHealthHandler>();
                });
                kafka.Consume(topic, consumer =>
                {
                    consumer.Options.Group = topic + ".two";
                    consumer.Handler<KafkaHealthIdleHandler>();
                    consumer.ConfigurePipeline(_ =>
                    {
                        if (failComposition)
                        {
                            failComposition = false;
                            throw new InvalidOperationException("Composition failed on the second consumer.");
                        }
                    });
                });
            });
        });
        using var host = builder.Build();
        var declarations = host.Services.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers;
        var receivers = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers;
        var adapter = host.Services.GetRequiredKeyedService<IConsumerHealthProvider>("events");
        await Assert.That(() => host.StartAsync(token)).Throws<InvalidOperationException>()
            .WithMessageContaining("Composition failed on the second consumer.");
        await Assert.That(receivers.Count).IsEqualTo(0);
        await host.StartAsync(token);

        try
        {
            await fixture.Transport.StartAsync(token);
            await fixture.Transport.SendAsync(new(topic, "{\"Number\":1}"u8.ToArray(),
                new KeyValuePair<string, WireString>[] { new("ce_id", new("health-retry")), new("ce_type", new("tests.kafka.receive;v=1")) }), token);
            await Task.WhenAll(control.Entered.Task, control.IdleHandled.Task).WaitAsync(token);

            await Assert.That(receivers.Count).IsEqualTo(2);
            await Assert.That(await adapter.GetStateAsync(declarations[1], token)).IsNotNull();
            await Assert.That(await adapter.GetStateAsync(declarations[0], token)).IsNotNull();
        }
        finally
        {
            await host.StopAsync(token);
        }
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Failed_receiver_disposal_after_failed_composition_is_logged_and_keeps_the_startup_error(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await broker.Started.WaitAsync(token);
        var topic = TestContext.Current!.Isolation.GetIsolatedName("cleanup-failure").ToLowerInvariant();
        var startupError = new InvalidOperationException("Composition failed on the last consumer.");
        using var logs = new FirstDisposalFailure();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders().AddProvider(logs);
        builder.Services.AddSingleton(new KafkaHealthControl());
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(KafkaReceiveJson.Default);
            relayer.Kafka("events", kafka =>
            {
                kafka.TopologyMode = TopologyMode.None;
                kafka.Options.Configure(options => options.BootstrapServers.Add(broker.Bootstrap));
                kafka.Consume(topic, consumer =>
                {
                    consumer.Options.Group = topic + ".one";
                    consumer.Handler<KafkaHealthHandler>();
                });
                kafka.Consume(topic, consumer =>
                {
                    consumer.Options.Group = topic + ".two";
                    consumer.Handler<KafkaHealthHandler>();
                });
                kafka.Consume(topic, consumer =>
                {
                    consumer.Options.Group = topic + ".three";
                    consumer.Handler<KafkaHealthHandler>();
                    consumer.ConfigurePipeline(_ => throw startupError);
                });
            });
        });
        using var host = builder.Build();

        var thrown = await Assert.That(() => host.StartAsync(token)).Throws<InvalidOperationException>();
        await Assert.That(thrown).IsSameReferenceAs(startupError);

        // Dekaf logs LogConsumerDisposed once for each disposed consumer.
        var entries = logs.Entries.Take("LogConsumerDisposed", "LogCompositionCleanupFailed");
        await Assert.That(entries.Select(static entry => entry.Event!)).IsEquivalentTo(
            ["LogConsumerDisposed", "LogCompositionCleanupFailed", "LogConsumerDisposed", "LogConsumerDisposed"],
            CollectionOrdering.Matching);
        var failure = entries[1];
        await Assert.That(failure.Level).IsEqualTo(LogLevel.Warning);
        await Assert.That(failure.Message).Contains($"for {topic} in group {topic}.one after");
        // The logger factory wraps an exception that a provider throws.
        await Assert.That(failure.Exception?.InnerException).IsSameReferenceAs(logs.Error);
    }

    private static async Task WaitForIdleAsync(IConsumerHealthProvider adapter, IConsumerDefinition consumer, CancellationToken token)
    {
        while ((await adapter.GetStateAsync(consumer, token)) is not { IsIdle: true })
        {
            await Task.Delay(10, token);
        }
    }

    // Dekaf writes its last disposal log after it has released the consumer. A provider that throws there
    // makes the native disposal fail without a test hook and without leaking the consumer.
    private sealed class FirstDisposalFailure : ILoggerProvider, ILogger
    {
        private int _failed;

        internal LogCapture Entries
        {
            get;
        } = new();

        internal IOException Error
        {
            get;
        } = new("disposal failed");

        public ILogger CreateLogger(string categoryName)
        {
            return this;
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull
        {
            return null;
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return true;
        }

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            Entries.Log(logLevel, eventId, state, exception, formatter);

            if (eventId.Name == "LogConsumerDisposed" && Interlocked.Exchange(ref _failed, 1) == 0)
            {
                throw Error;
            }
        }

        public void Dispose()
        {
            Entries.Dispose();
        }
    }

    private sealed class CustomKafkaHealth : ITransportHealthProbe, IConsumerHealthProvider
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
}

internal sealed class KafkaHealthClock : TimeProvider
{
    private long _ticks = new DateTimeOffset(2026, 11, 1, 0, 0, 0, TimeSpan.Zero).Ticks;

    public override DateTimeOffset GetUtcNow()
    {
        return new(Volatile.Read(ref _ticks), TimeSpan.Zero);
    }

    internal void Advance(TimeSpan duration)
    {
        Interlocked.Add(ref _ticks, duration.Ticks);
    }
}

public sealed class KafkaHealthControl
{
    internal TaskCompletionSource Entered
    {
        get;
    } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal TaskCompletionSource Release
    {
        get;
    } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal TaskCompletionSource IdleHandled
    {
        get;
    } = new(TaskCreationOptions.RunContinuationsAsynchronously);
}

public sealed class KafkaHealthHandler(KafkaHealthControl control) : IHandler<KafkaReceiveMessage>
{
    public async ValueTask HandleAsync(KafkaReceiveMessage message, MessageContext context, CancellationToken cancellationToken)
    {
        control.Entered.TrySetResult();
        await control.Release.Task.WaitAsync(cancellationToken);
    }
}

public sealed class KafkaHealthIdleHandler(KafkaHealthControl control) : IHandler<KafkaReceiveMessage>
{
    public ValueTask HandleAsync(KafkaReceiveMessage message, MessageContext context, CancellationToken cancellationToken)
    {
        control.IdleHandled.TrySetResult();
        return default;
    }
}
