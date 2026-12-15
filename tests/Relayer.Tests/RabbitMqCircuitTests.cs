using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using Relayer.HealthChecks;
using Relayer.RabbitMQ;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Tests;

public sealed class RabbitMqCircuitTests
{
    private static readonly ConsumerCircuitOptions s_firstFailureOpens = new()
    {
        MinimumThroughput = 1
    };

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Open_circuit_keeps_messages_in_the_queue_until_a_probe_succeeds(bool quorum)
    {
        const int Count = 5;
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var clock = new ConsumerCircuitTests.Clock();
        var available = false;
        var deliveryCounts = new ConcurrentQueue<long>();
        var control = new RabbitMqReceiveControl
        {
            Handle = _ => Volatile.Read(ref available) ? default : ValueTask.FromException(new TimeoutException("dependency unavailable")),
            NativeCallback = context => deliveryCounts.Enqueue(
                context.RabbitMQ().Message.BasicProperties.Headers!.TryGetValue("x-delivery-count", out var count) ? Convert.ToInt64(count) : 0),
        };
        using var host = Host(broker.Factory(), control, clock, prefetch: Count, quorum: quorum);
        var states = new ConcurrentQueue<int>();
        using var listener = ListenForStates(host, states);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        // Fill the queue first, so the first subscription prefetches every message before it fails.
        await channel.QueueDeclareAsync("orders", true, false, false,
            quorum ? new Dictionary<string, object?> { ["x-queue-type"] = "quorum" } : null, cancellationToken: token);
        await host.Services.GetRequiredService<ITransport>().ApplyTopologyAsync(TopologyMode.Provision, token);

        for (var value = 1; value <= Count; value++)
        {
            await channel.BasicPublishAsync("", "orders", true, Properties(), Payload(value), token);
        }

        // A publish returns before the queue has the message.
        await WaitForQueueAsync(channel, messages: Count, consumers: 0, token);
        await host.StartAsync(token);

        // The failure that opens the circuit, then two failed probes.
        for (var attempt = 0; attempt < 3; attempt++)
        {
            var failed = await control.Values.Reader.ReadAsync(token);

            if (!quorum)
            {
                await Assert.That(failed).IsEqualTo(1);
            }

            await WaitForQueueAsync(channel, messages: Count, consumers: 0, token);
            await Assert.That(control.Values.Reader.TryRead(out _)).IsFalse();
            var health = await host.Services.GetRequiredService<HealthCheckService>()
                .CheckHealthAsync(registration => registration.Name == "relayer.consumer", token);
            await Assert.That(health.Status).IsEqualTo(HealthStatus.Healthy);

            if (attempt == 2)
            {
                Volatile.Write(ref available, true);
            }

            clock.Recovery.Fire();
        }

        var handled = new List<int>();

        while (handled.Count < Count)
        {
            handled.Add(await control.Values.Reader.ReadAsync(token));
        }

        // A classic queue keeps the order. A quorum queue puts a returned message behind the others that were returned.
        await Assert.That(handled).IsEquivalentTo(Enumerable.Range(1, Count), quorum ? CollectionOrdering.Any : CollectionOrdering.Matching);
        await WaitForQueueAsync(channel, messages: 0, consumers: 1, token);
        await host.StopAsync(token);
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders.dead-letter", token)).MessageCount).IsEqualTo(0u);
        await Assert.That(states.ToArray()).IsEquivalentTo(new[] { 0, 1, 2, 1, 2, 1, 2, 0 }, CollectionOrdering.Matching);

        if (quorum)
        {
            // Opening returned every prefetched message once. Each failed probe returned only its own message,
            // so probes do not use up the broker's delivery limit for the messages behind them.
            // After the successful probe, the broker can assign one more message to that subscription before the
            // cancel takes effect. It then returns the message itself and counts the return.
            await Assert.That(deliveryCounts.TakeLast(Count).Sum()).IsBetween(Count + 2, Count + 3);
        }
    }

    [Test]
    public async Task Pause_does_not_wait_for_a_running_handler_and_stop_drains_it()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var clock = new ConsumerCircuitTests.Clock();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var control = new RabbitMqReceiveControl
        {
            Handle = value => value == 1 ? new(release.Task) : ValueTask.FromException(new TimeoutException("dependency unavailable"))
        };
        using var host = Host(broker.Factory(), control, clock, concurrency: 2);
        await host.StartAsync(token);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.BasicPublishAsync("", "orders", true, Properties(), Payload(1), token);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await channel.BasicPublishAsync("", "orders", true, Properties(), Payload(2), token);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(2);
        await WaitForQueueAsync(channel, messages: 1, consumers: 0, token);

        var stop = host.StopAsync(token);
        // A probe offered during shutdown must not subscribe again.
        clock.Recovery.Fire();
        await Assert.That(stop.IsCompleted).IsFalse();
        release.SetResult();
        await stop;
        // The running handler completed its message. The failed message is still in the queue.
        await WaitForQueueAsync(channel, messages: 1, consumers: 0, token);
        await Assert.That(control.Values.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Consumer_restarted_with_an_open_circuit_stays_paused_until_the_break_ends()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var clock = new ConsumerCircuitTests.Clock();
        var calls = 0;
        var control = new RabbitMqReceiveControl
        {
            Handle = _ => Interlocked.Increment(ref calls) == 1 ? ValueTask.FromException(new TimeoutException("dependency unavailable")) : default
        };
        using var host = Host(broker.Factory(), control, clock);
        await host.StartAsync(token);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.BasicPublishAsync("", "orders", true, Properties(), Payload(1), token);
        await control.Values.Reader.ReadAsync(token);
        await WaitForQueueAsync(channel, messages: 1, consumers: 0, token);

        var consumers = host.Services.GetRequiredKeyedService<IConsumerControl>("rabbit");
        await consumers.StopAsync(token);
        await consumers.StartAsync(token);
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).ConsumerCount).IsEqualTo(0u);
        clock.Recovery.Fire();
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await WaitForQueueAsync(channel, messages: 0, consumers: 1, token);
        await host.StopAsync(token);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Connection_recovery_keeps_the_pause_and_resumes_one_consumer(bool breakEndsDuringOutage)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token, dedicated: true);
        var factory = broker.Factory();
        factory.NetworkRecoveryInterval = TimeSpan.FromMilliseconds(100);
        var clock = new ConsumerCircuitTests.Clock();
        var calls = 0;
        var control = new RabbitMqReceiveControl
        {
            Handle = _ => Interlocked.Increment(ref calls) == 1 ? ValueTask.FromException(new TimeoutException("dependency unavailable")) : default
        };
        using var host = Host(factory, control, clock);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        await using var connection = await factory.CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await transport.SendAsync(new("orders", Payload(1), RabbitMqReceiveTests.Headers()), token);
        await control.Values.Reader.ReadAsync(token);
        await WaitForQueueAsync(channel, messages: 1, consumers: 0, token);

        await broker.CommandAsync(["rabbitmqctl", "stop_app"], token);
        await WaitAsync(() => Task.FromResult(!transport.IsConnected), token);

        if (breakEndsDuringOutage)
        {
            clock.Recovery.Fire();
        }

        await broker.CommandAsync(["rabbitmqctl", "start_app"], token);
        await WaitAsync(() => Task.FromResult(transport.IsConnected && connection.IsOpen && channel.IsOpen), token);

        if (!breakEndsDuringOutage)
        {
            // Health reads the consumer's own channel, so native recovery has restored it.
            await WaitAsync(() => Task.FromResult(transport.Consumers.Single().GetHealthState()?.IsIdle == true), token);
            await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).ConsumerCount).IsEqualTo(0u);
            clock.Recovery.Fire();
        }

        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await WaitForQueueAsync(channel, messages: 0, consumers: 1, token);
        await Assert.That(transport.Consumers.Single().Completion.IsCompleted).IsFalse();
        await host.StopAsync(token);
    }

    [Test]
    public async Task Queue_deleted_during_the_break_stops_the_host_with_the_native_cause()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var clock = new ConsumerCircuitTests.Clock();
        var control = new RabbitMqReceiveControl
        {
            Handle = _ => ValueTask.FromException(new TimeoutException("dependency unavailable"))
        };
        using var host = Host(broker.Factory(), control, clock);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.BasicPublishAsync("", "orders", true, Properties(), Payload(1), token);
        await control.Values.Reader.ReadAsync(token);
        await WaitForQueueAsync(channel, messages: 1, consumers: 0, token);
        await channel.QueueDeleteAsync("orders", false, false, cancellationToken: token);
        clock.Recovery.Fire();

        var failure = await Assert.That(async () => await transport.Consumers.Single().Completion.WaitAsync(token)).Throws<InvalidOperationException>();
        await Assert.That(failure!.Message).Contains("orders");
        await Assert.That(failure.InnerException!.Message).Contains("NOT_FOUND");
        var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
        await WaitAsync(() => Task.FromResult(stopping.IsCancellationRequested), token);
    }

    [Test]
    public async Task Permanent_failures_dead_letter_without_opening_the_circuit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var control = new RabbitMqReceiveControl();
        using var host = Host(broker.Factory(), control, new ConsumerCircuitTests.Clock());
        await host.StartAsync(token);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.BasicPublishAsync("", "orders", true, Properties(), "bad-json"u8.ToArray(), token);
        await channel.BasicPublishAsync("", "orders", true, Properties(), Payload(2), token);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(2);
        await host.StopAsync(token);
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders.dead-letter", token)).MessageCount).IsEqualTo(1u);
    }

    private static IHost Host(ConnectionFactory factory, RabbitMqReceiveControl control, TimeProvider clock,
        int concurrency = 1, ushort? prefetch = null, bool quorum = false)
    {
        return RabbitMqReceiveTests.Host(factory, control, clock: clock, concurrency: concurrency, ordersFailure: FailureOptions.None,
            ordersCircuit: s_firstFailureOpens, ordersPrefetch: prefetch, ordersQuorum: quorum);
    }

    private static MeterListener ListenForStates(IHost host, ConcurrentQueue<int> states)
    {
        var instrumentation = host.Services.GetRequiredService<RelayerInstrumentation>();
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (ReferenceEquals(instrument, instrumentation.CircuitState))
                {
                    meterListener.EnableMeasurementEvents(instrument);
                }
            }
        };
        listener.SetMeasurementEventCallback<int>((_, state, _, _) => states.Enqueue(state));
        listener.Start();
        return listener;
    }

    private static BasicProperties Properties()
    {
        return new()
        {
            Persistent = true,
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>
            {
                ["cloudEvents:id"] = "circuit-test"u8.ToArray(),
                ["cloudEvents:type"] = "rabbit.receive;v=1"u8.ToArray(),
            },
        };
    }

    private static byte[] Payload(int value)
    {
        return System.Text.Encoding.UTF8.GetBytes($$"""{"Value":{{value}}}""");
    }

    private static Task WaitForQueueAsync(IChannel channel, uint messages, uint consumers, CancellationToken token)
    {
        return WaitAsync(async () =>
        {
            var queue = await channel.QueueDeclarePassiveAsync("orders", token);
            return queue.MessageCount == messages && queue.ConsumerCount == consumers;
        }, token);
    }

    private static async Task WaitAsync(Func<Task<bool>> condition, CancellationToken token)
    {
        while (!await condition())
        {
            await Task.Delay(10, token);
        }
    }
}
