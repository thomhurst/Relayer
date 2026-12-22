using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Relayer.HealthChecks;
using Relayer.Pipeline;
using Relayer.RabbitMQ;
using Relayer.Transports;

namespace Relayer.Tests;

// The broker closes a consumer's channel but keeps its connection open.
public class RabbitMqChannelClosedTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Broker_channel_close_fails_the_consumer_and_its_health(bool handlerRunning)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        IChannel? channel = null;
        var control = new RabbitMqReceiveControl
        {
            Handle = _ => handlerRunning ? new(finish.Task) : default,
            NativeCallback = context => channel = context.RabbitMQ().Channel
        };
        using var host = RabbitMqReceiveTests.Host(broker.Factory(), control);
        // Keep the host running after the failure, so that stopping the consumer cannot change its health.
        host.Services.GetRequiredService<IOptions<HostOptions>>().Value.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore;
        await host.StartAsync(token);

        try
        {
            var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
            var consumer = transport.Consumers.Single();
            await ReceiveAsync(transport, control, 1, token);

            if (!handlerRunning)
            {
                await WaitForIdleAsync(consumer, token);
            }

            var probe = host.Services.GetRequiredKeyedService<ITransportHealthProbe>("rabbit");
            await Assert.That((await probe.CheckAsync(token)).Status).IsEqualTo(HealthStatus.Healthy);
            await AcknowledgeUnknownDeliveryAsync(channel!, token);

            await AssertChannelFailureAsync(consumer, "unknown delivery tag", token);
            await Assert.That(transport.IsConnected).IsTrue();
            var health = await probe.CheckAsync(token);
            await Assert.That(health.Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(health.Description!).Contains("orders");
            await Assert.That(() => consumer.GetHealthState()).Throws<InvalidOperationException>();
        }
        finally
        {
            finish.TrySetResult();
        }
    }

    [Test]
    public async Task Broker_channel_close_stops_the_host()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        IChannel? channel = null;
        var control = new RabbitMqReceiveControl { NativeCallback = context => channel = context.RabbitMQ().Channel };
        using var host = RabbitMqReceiveTests.Host(broker.Factory(), control);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        await ReceiveAsync(transport, control, 1, token);
        await WaitForIdleAsync(transport.Consumers.Single(), token);
        await AcknowledgeUnknownDeliveryAsync(channel!, token);

        var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
        await WaitAsync(() => stopping.IsCancellationRequested, token);
    }

    [Test]
    public async Task Broker_channel_close_fails_a_consumer_that_its_circuit_paused()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        IChannel? channel = null;
        var control = new RabbitMqReceiveControl
        {
            Handle = _ => ValueTask.FromException(new TimeoutException("dependency unavailable")),
            NativeCallback = context => channel = context.RabbitMQ().Channel
        };
        var circuit = new ConsumerCircuitOptions
        {
            FailureRatio = 1,
            MinimumThroughput = 1
        };
        using var host = RabbitMqReceiveTests.Host(broker.Factory(), control, clock: new ConsumerCircuitTests.Clock(), ordersFailure: FailureOptions.None, ordersCircuit: circuit);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        var consumer = transport.Consumers.Single();
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var inspection = await connection.CreateChannelAsync(cancellationToken: token);
        await ReceiveAsync(transport, control, 1, token);

        // The pause returns the message and cancels the consumer.
        var queue = await inspection.QueueDeclarePassiveAsync("orders", token);

        while (queue.ConsumerCount != 0 || queue.MessageCount != 1)
        {
            await Task.Delay(10, token);
            queue = await inspection.QueueDeclarePassiveAsync("orders", token);
        }

        await Assert.That(consumer.Completion.IsCompleted).IsFalse();
        await AcknowledgeUnknownDeliveryAsync(channel!, token);
        await AssertChannelFailureAsync(consumer, "unknown delivery tag", token);
    }

    [Test]
    public async Task Channel_closed_during_connection_recovery_is_retried_and_a_later_close_fails_the_consumer()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        // Leaves time for the other consumer to take the queue before the first recovery attempt.
        factory.NetworkRecoveryInterval = TimeSpan.FromSeconds(3);
        IChannel? channel = null;
        var control = new RabbitMqReceiveControl { NativeCallback = context => channel = context.RabbitMQ().Channel };
        using var host = RabbitMqReceiveTests.Host(factory, control);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        var consumer = transport.Consumers.Single();
        await ReceiveAsync(transport, control, 1, token);
        await WaitForIdleAsync(consumer, token);
        var refused = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.Connection.ConnectionRecoveryErrorAsync += (_, args) =>
        {
            refused.TrySetResult(args.Exception);
            return Task.CompletedTask;
        };

        await broker.CommandAsync(["rabbitmqctl", "close_all_connections", "--vhost", broker.VirtualHost, "test"], token);

        await using (await ConsumeExclusivelyAsync(broker.Factory(), token))
        {
            // The broker closes the restored channel with 403, because another consumer has exclusive use of the queue.
            var error = await refused.Task.WaitAsync(token);
            await Assert.That(error.ToString()).Contains("exclusive use");
            await Assert.That(consumer.Completion.IsCompleted).IsFalse();
        }

        await WaitForIdleAsync(consumer, token);
        await WaitAsync(() => transport.IsConnected, token);
        await ReceiveAsync(transport, control, 2, token);
        await Assert.That(consumer.Completion.IsCompleted).IsFalse();

        await AcknowledgeUnknownDeliveryAsync(channel!, token);
        await AssertChannelFailureAsync(consumer, "unknown delivery tag", token);
    }

    [Test]
    public async Task Consumer_restarted_through_its_control_keeps_running_and_still_reports_a_channel_close()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        IChannel? channel = null;
        var received = new RabbitMqReceiveControl { NativeCallback = context => channel = context.RabbitMQ().Channel };
        using var host = RabbitMqReceiveTests.Host(broker.Factory(), received);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        var consumer = transport.Consumers.Single();
        var probe = host.Services.GetRequiredKeyedService<ITransportHealthProbe>("rabbit");
        var control = host.Services.GetRequiredKeyedService<IConsumerControl>("rabbit");

        await control.StopAsync(token);
        await Assert.That(consumer.Completion.IsCompletedSuccessfully).IsTrue();
        await Assert.That((await probe.CheckAsync(token)).Status).IsEqualTo(HealthStatus.Healthy);
        await control.StartAsync(token);
        await ReceiveAsync(transport, received, 1, token);
        await WaitForIdleAsync(consumer, token);
        await Assert.That(consumer.Completion.IsCompleted).IsFalse();

        await AcknowledgeUnknownDeliveryAsync(channel!, token);
        await AssertChannelFailureAsync(consumer, "unknown delivery tag", token);
    }

    private static async Task<IConnection> ConsumeExclusivelyAsync(ConnectionFactory factory, CancellationToken token)
    {
        var connection = await factory.CreateConnectionAsync(token);

        while (true)
        {
            var channel = await connection.CreateChannelAsync(cancellationToken: token);

            try
            {
                await channel.BasicConsumeAsync("orders", false, "", false, true, null, new AsyncEventingBasicConsumer(channel), token);
                return connection;
            }
            catch (OperationInterruptedException)
            {
                // The broker has not removed the closed connection's consumer yet.
                await channel.DisposeAsync();
                await Task.Delay(10, token);
            }
        }
    }

    // The broker closes the channel with 406 PRECONDITION_FAILED.
    private static ValueTask AcknowledgeUnknownDeliveryAsync(IChannel channel, CancellationToken token)
    {
        return channel.BasicAckAsync(ulong.MaxValue, false, token);
    }

    internal static async Task AssertChannelFailureAsync(RabbitMqConsumer consumer, string cause, CancellationToken token)
    {
        var failure = await Assert.That(async () => await consumer.Completion.WaitAsync(TimeSpan.FromSeconds(30), token)).Throws<InvalidOperationException>();
        await Assert.That(failure!.Message).Contains("orders");
        await Assert.That(failure.InnerException).IsTypeOf<AlreadyClosedException>();
        await Assert.That(failure.InnerException!.Message).Contains(cause);
    }

    private static async Task ReceiveAsync(RabbitMqNativeTransport transport, RabbitMqReceiveControl control, int value, CancellationToken token)
    {
        await transport.SendAsync(new("orders", System.Text.Encoding.UTF8.GetBytes($$"""{"Value":{{value}}}"""), RabbitMqReceiveTests.Headers()), token);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(value);
    }

    private static Task WaitForIdleAsync(RabbitMqConsumer consumer, CancellationToken token)
    {
        return WaitAsync(() => consumer.GetHealthState()?.IsIdle == true, token);
    }

    private static async Task WaitAsync(Func<bool> condition, CancellationToken token)
    {
        while (!condition())
        {
            await Task.Delay(10, token);
        }
    }
}
