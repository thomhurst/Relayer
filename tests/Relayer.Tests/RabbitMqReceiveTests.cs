using System.Diagnostics;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Relayer.HealthChecks;
using Relayer.Pipeline;
using Relayer.RabbitMQ;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Tests;

public class RabbitMqReceiveTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Default_failure_policy_retries_before_native_ack_or_dead_letter_copy(bool recover)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var attempts = 0;
        var control = new RabbitMqReceiveControl
        {
            Handle = _ => Interlocked.Increment(ref attempts) == 4 && recover
                ? default : ValueTask.FromException(new TimeoutException("dependency unavailable"))
        };
        using var host = Host(broker.Factory(), control);
        await host.StartAsync(token);
        await host.Services.GetRequiredService<ITransport>().SendAsync(
            new("orders", "{\"Value\":42}"u8.ToArray(), Headers()), token);

        for (var i = 0; i < 4; i++)
        {
            await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(42);
        }

        await host.StopAsync(token);
        await Assert.That(attempts).IsEqualTo(4);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(0u);
        var dead = await channel.BasicGetAsync("orders.dead-letter", true, token);

        if (recover)
        {
            await Assert.That(dead).IsNull();
        }
        else
        {
            await Assert.That(dead).IsNotNull();
            var count = (byte[])dead!.BasicProperties.Headers![FailureHeaders.Attempts]!;
            await Assert.That(System.Text.Encoding.UTF8.GetString(count)).IsEqualTo("4");
        }
    }

    [Test]
    public async Task Hosted_consumer_rejects_a_dead_letter_route_back_to_its_queue()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        await using var connection = await factory.CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        using var host = Host(factory, new(), ordersFailure: new()
        {
            RetryDelays = [],
            DeadLetterEndpoint = ":orders"
        });
        await Assert.That(async () => await host.StartAsync(token)).Throws<InvalidOperationException>()
            .WithMessageContaining("DeadLetterEndpoint ':orders' routes to the source queue");
    }

    [Test]
    public async Task Poison_copies_are_confirmed_before_ack_and_healthy_messages_continue()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var control = new RabbitMqReceiveControl();
        var factory = broker.Factory();
        factory.ClientProvidedName = "billing-api";
        using var host = Host(factory, control);
        var source = host.Services.GetRequiredService<MessageTracing>().Source;
        var spans = new System.Collections.Concurrent.ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = candidate => ReferenceEquals(candidate, source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        await host.StartAsync(token);
        var transport = host.Services.GetRequiredService<ITransport>();
        var options = new SendOptions().RabbitMQ(properties =>
        {
            properties.CorrelationId = "request-id";
            properties.ReplyTo = "native-replies";
        });
        await transport.SendAsync(new("orders", "bad-json"u8.ToArray(), Headers(), options: options), token);
        await transport.SendAsync(new("orders", "{\"Value\":42}"u8.ToArray(), Headers()), token);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(42);
        await host.StopAsync(token);
        var copy = spans.Single(span => span.OperationName == "send :orders.dead-letter");
        var failed = spans.Single(span => span.OperationName == "process orders" && span.Status == ActivityStatusCode.Error);
        await Assert.That(copy.Status).IsEqualTo(ActivityStatusCode.Unset);
        await Assert.That(copy.ParentSpanId).IsEqualTo(failed.SpanId);
        await Assert.That(copy.Links.Single().Context.SpanId.ToString()).IsEqualTo("0123456789abcdef");
        var acks = spans.Where(span => span.OperationName == "ack orders").ToArray();
        await Assert.That(acks.Length).IsEqualTo(2);
        await Assert.That(acks.Count(span => span.ParentSpanId == failed.SpanId)).IsEqualTo(1);
        // Two sends, two deliveries, the dead-letter copy and two acknowledgements.
        await Assert.That(spans.Count).IsEqualTo(7);
        await Assert.That(spans.All(span => Equals(span.GetTagItem("messaging.client.id"), "billing-api"))).IsTrue();
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        var poison = (await channel.BasicGetAsync("orders.dead-letter", true, token))!;
        await Assert.That(System.Text.Encoding.UTF8.GetString(poison.Body.Span)).IsEqualTo("bad-json");
        await Assert.That(poison.BasicProperties.Headers!.ContainsKey(FailureHeaders.History)).IsTrue();
        await Assert.That(poison.BasicProperties.Headers.ContainsKey("traceparent")).IsTrue();
        await Assert.That(poison.BasicProperties.CorrelationId).IsEqualTo("request-id");
        await Assert.That(poison.BasicProperties.ReplyTo).IsEqualTo("native-replies");
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(0u);
    }

    [Test]
    public async Task Failed_poison_copy_leaves_original_available_for_native_redelivery()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var control = new RabbitMqReceiveControl();
        using var host = Host(broker.Factory(), control, declareDeadLetter: false);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        await transport.SendAsync(new("orders", "bad-json"u8.ToArray(), Headers()), token);
        var consumer = transport.Consumers.Single();
        var health = host.Services.GetRequiredService<HealthCheckService>();
        await WaitAsync(async () => (await health.CheckHealthAsync(registration => registration.Name == "relayer.consumer", token)).Status == HealthStatus.Unhealthy, token);
        await Assert.That(consumer.Completion.IsCompleted).IsFalse();
        await Assert.That(host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping.IsCancellationRequested).IsFalse();
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        // Repair the destination while the original remains owned by the live consumer.
        await channel.QueueDeclareAsync("orders.dead-letter", true, false, false, cancellationToken: token);
        BasicGetResult? poison;

        while ((poison = await channel.BasicGetAsync("orders.dead-letter", true, token)) is null)
        {
            await Task.Delay(10, token);
        }

        await Assert.That(System.Text.Encoding.UTF8.GetString(poison.Body.Span)).IsEqualTo("bad-json");
        await transport.SendAsync(new("orders", "{\"Value\":42}"u8.ToArray(), Headers()), token);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(42);
        await WaitAsync(async () => (await health.CheckHealthAsync(registration => registration.Name == "relayer.consumer", token)).Status == HealthStatus.Healthy, token);
        await Assert.That(consumer.Completion.IsCompleted).IsFalse();
        await host.StopAsync(token);
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(0u);
    }

    [Test]
    public async Task Failure_after_manual_ack_does_not_settle_twice_or_close_the_channel()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        MessageContext? current = null;
        var control = new RabbitMqReceiveControl
        {
            NativeCallback = context => current = context,
            Handle = async value =>
            {
                if (value != 1)
                {
                    return;
                }

                var native = current!.Features.GetRequired<NativeMessage<RabbitMqDelivery>>();
                await native.Message.Channel.BasicAckAsync(native.Message.Message.DeliveryTag, false, token);
                native.Disposition = Disposition.SettledByHandler;
                throw new InvalidOperationException("Failure after successful native ack.");
            },
        };
        using var host = Host(broker.Factory(), control);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        var consumer = transport.Consumers.Single();
        await transport.SendAsync(new("orders", "{\"Value\":1}"u8.ToArray(), Headers()), token);
        await control.Values.Reader.ReadAsync(token);
        var health = host.Services.GetRequiredService<HealthCheckService>();
        await WaitAsync(async () => (await health.CheckHealthAsync(registration => registration.Name == "relayer.consumer", token)).Status == HealthStatus.Unhealthy, token);
        await transport.SendAsync(new("orders", "{\"Value\":2}"u8.ToArray(), Headers()), token);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(2);
        await WaitAsync(async () => (await health.CheckHealthAsync(registration => registration.Name == "relayer.consumer", token)).Status == HealthStatus.Healthy, token);
        await Assert.That(consumer.Completion.IsCompleted).IsFalse();
        await host.StopAsync(token);
    }

    [Test]
    public async Task Concurrent_success_does_not_hide_a_delivery_in_failure_backoff()
    {
        using var logs = new LogCapture();
        var failure = new InvalidOperationException("copy failed");
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync("backoff", false, false, false, cancellationToken: token);
        using var tracing = new MessageTracing(Microsoft.Extensions.Options.Options.Create(new TracingOptions()), []);
        await using var transport = new RabbitMqNativeTransport("backoff", new() { ConnectionFactory = broker.Factory() }, ["backoff"], tracing) { HealthTracking = true };
        var clock = new BackoffClock();
        var options = new RabbitMqConsumerOptions { ChannelOptions = new(false, false, consumerDispatchConcurrency: 2), PrefetchCount = 2 };
        var declaration = new ConsumerDefinition<RabbitMqConsumerOptions>("backoff", options, [], 2, 1, TimeSpan.Zero);
        var calls = 0;
        var succeeded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var redelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishRedelivery = new TaskCompletionSource<Disposition>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = new RabbitMqConsumer(declaration, options, (_, _) =>
        {
            var call = Interlocked.Increment(ref calls);

            if (call == 1)
            {
                throw failure;
            }

            if (call == 3)
            {
                redelivered.TrySetResult();
                return new(finishRedelivery.Task);
            }

            succeeded.TrySetResult();
            return new(Disposition.Complete);
        }, tracing, clock, logger: logs);
        transport.Consumers.Add(consumer);
        await transport.StartAsync(token);
        await transport.SendAsync(new("backoff", "first"u8.ToArray(), Headers()), token);
        var timer = await clock.Timers.Reader.ReadAsync(token);

        try
        {
            await transport.SendAsync(new("backoff", "second"u8.ToArray(), Headers()), token);
            await succeeded.Task.WaitAsync(token);
            // Drain the successful callback, while the failed callback's timer remains held.
            await WaitAsync(() => Task.FromResult(consumer.ActiveCallbackCount == 1), token);
            await Assert.That(() => consumer.GetHealthState()).Throws<InvalidOperationException>();
        }
        finally
        {
            timer.Fire();
        }

        try
        {
            await redelivered.Task.WaitAsync(token);
            // Hold redelivery pending until the original nack callback has drained. The second
            // delivery already succeeded during backoff, so only the active delivery remains.
            await WaitAsync(() => Task.FromResult(consumer.ActiveCallbackCount == 1), token);
            await Assert.That(consumer.GetHealthState()!.Value.IsIdle).IsFalse();
        }
        finally
        {
            finishRedelivery.TrySetResult(Disposition.Complete);
        }

        await WaitAsync(() => Task.FromResult(consumer.GetHealthState()?.IsIdle == true), token);
        await Assert.That(consumer.Completion.IsCompleted).IsFalse();
        await transport.StopAsync(token);
        // Checked last: a failure while the backoff timer is held would leave the consumer unable to stop.
        var entry = await logs.NextAsync("ProcessingFailed", token);
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Exception).IsSameReferenceAs(failure);
        await Assert.That(entry.Message).IsEqualTo("RabbitMQ processing failed for backoff.");
    }

    private sealed class BackoffClock : TimeProvider
    {
        internal Channel<BackoffTimer> Timers
        {
            get;
        } = Channel.CreateUnbounded<BackoffTimer>();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new BackoffTimer(callback, state);
            Timers.Writer.TryWrite(timer);
            return timer;
        }
    }

    private sealed class BackoffTimer(TimerCallback callback, object? state) : ITimer
    {
        internal void Fire()
        {
            callback(state);
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            return true;
        }

        public void Dispose()
        {
        }

        public ValueTask DisposeAsync()
        {
            return default;
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Optional_health_tracks_oldest_active_callback_and_stop_drains_before_closing_channel(bool useHarness)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var clock = new RabbitMqClock();
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var control = new RabbitMqReceiveControl { Handle = value => new(value == 1 ? first.Task : second.Task) };
        var host = Host(broker.Factory(), control, clock: clock, concurrency: 2, useHarness: useHarness);
        await using var hostLifetime = (IAsyncDisposable)host;
        var probe = host.Services.GetRequiredKeyedService<ITransportHealthProbe>("rabbit");
        await Assert.That((await probe.CheckAsync(token)).Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(host.Services.GetKeyedService<ITransportHealthProbe>("other")).IsNull();
        await host.StartAsync(token);
        var definition = host.Services.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers.Single();
        var health = host.Services.GetRequiredKeyedService<IConsumerHealthProvider>("rabbit");
        await Assert.That((await probe.CheckAsync(token)).Status).IsEqualTo(HealthStatus.Healthy);
        await WaitAsync(async () => (await health.GetStateAsync(definition, token))?.IsIdle == true, token);
        var transport = host.Services.GetRequiredService<ITransport>();
        await transport.SendAsync(new("orders", "{\"Value\":1}"u8.ToArray(), Headers()), token);
        await control.Values.Reader.ReadAsync(token);
        var oldest = clock.GetUtcNow();
        clock.Advance(TimeSpan.FromMinutes(1));
        await transport.SendAsync(new("orders", "{\"Value\":2}"u8.ToArray(), Headers()), token);
        await control.Values.Reader.ReadAsync(token);
        var state = (await health.GetStateAsync(definition, token))!.Value;
        await Assert.That(state.IsIdle).IsFalse();
        await Assert.That(state.LastProgressAt).IsEqualTo(oldest);
        var liveness = await host.Services.GetRequiredService<HealthCheckService>().CheckHealthAsync(registration => registration.Name == "relayer.consumer", token);
        await Assert.That(liveness.Status).IsEqualTo(HealthStatus.Unhealthy);
        second.TrySetResult();
        await WaitAsync(async () => (await health.GetStateAsync(definition, token))?.LastProgressAt == oldest, token);
        var stop = host.StopAsync(token);
        await Assert.That(stop.IsCompleted).IsFalse();
        first.TrySetResult();
        await stop;
        await Assert.That((await probe.CheckAsync(token)).Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(await health.GetStateAsync(definition, token)).IsNull();
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(0u);
    }

    [Test]
    public async Task Shutdown_cancels_later_queue_while_first_handler_drains()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        var releaseAudit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var control = new RabbitMqReceiveControl { Handle = value => value == 1 ? new(releaseAudit.Task) : default };
        using var host = Host(factory, control, secondConsumer: true);
        await host.StartAsync(token);
        await using var connection = await factory.CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true), token);
        var properties = new BasicProperties
        {
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>
            {
                ["cloudEvents:id"] = "shutdown-test"u8.ToArray(),
                ["cloudEvents:type"] = "rabbit.receive;v=1"u8.ToArray(),
            },
        };
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).ConsumerCount).IsEqualTo(1u);
        Task? stopping = null;

        try
        {
            await channel.BasicPublishAsync("", "audit", true, properties, "{\"Value\":1}"u8.ToArray(), token);
            await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(1);

            stopping = host.StopAsync(token);
            using var cancelDeadline = CancellationTokenSource.CreateLinkedTokenSource(token);
            cancelDeadline.CancelAfter(TimeSpan.FromSeconds(10));
            await WaitAsync(async () =>
                (await channel.QueueDeclarePassiveAsync("orders", cancelDeadline.Token)).ConsumerCount == 0,
                cancelDeadline.Token);
            await Assert.That(stopping.IsCompleted).IsFalse();

            await channel.BasicPublishAsync("", "orders", true, properties, "{\"Value\":2}"u8.ToArray(), token);
            await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(1u);
        }
        finally
        {
            releaseAudit.TrySetResult();
            await (stopping ?? host.StopAsync(token));
        }

        await Assert.That((await channel.QueueDeclarePassiveAsync("audit", token)).MessageCount).IsEqualTo(0u);
        await Assert.That(control.Values.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Process_samplers_see_queue_destination_and_ack_spans_have_delivery_attributes()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var control = new RabbitMqReceiveControl();
        using var host = Host(broker.Factory(), control);
        var tracing = host.Services.GetRequiredService<MessageTracing>();
        var sampler = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var ack = new TaskCompletionSource<Activity>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
            {
                if (options.Name.StartsWith("process "))
                {
                    sampler.TrySetResult(options.Tags?.First(tag => tag.Key == "messaging.destination.name").Value as string);
                }

                return ActivitySamplingResult.AllDataAndRecorded;
            },
            ActivityStopped = activity =>
            {
                if (activity.OperationName.StartsWith("ack "))
                {
                    ack.TrySetResult(activity);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        await host.StartAsync(token);
        await host.Services.GetRequiredService<ITransport>().SendAsync(new("orders", "{\"Value\":42}"u8.ToArray(), Headers()), token);
        await Assert.That(await sampler.Task.WaitAsync(token)).IsEqualTo("orders");
        var settled = await ack.Task.WaitAsync(token);
        await Assert.That(settled.OperationName).IsEqualTo("ack orders");
        await Assert.That(settled.GetTagItem("messaging.rabbitmq.destination.routing_key")).IsEqualTo("orders");
        await Assert.That(settled.GetTagItem("messaging.rabbitmq.message.delivery_tag")).IsNotNull();
        await host.StopAsync(token);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Wildcard_deliveries_share_queue_tracing_with_recording_enabled_or_disabled(bool recorded)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        using var host = Host(broker.Factory(), new());
        var tracing = host.Services.GetRequiredService<MessageTracing>();
        var spans = Channel.CreateUnbounded<Activity>();
        var samples = 0;
        var invalidSamplerInput = false;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
            {
                if (options.Name is "process orders" or "ack orders")
                {
                    Interlocked.Increment(ref samples);

                    foreach (var tag in options.Tags!)
                    {
                        if (tag.Key == "messaging.destination.name" && !Equals(tag.Value, "orders"))
                        {
                            invalidSamplerInput = true;
                        }

                        if (tag.Key == "messaging.rabbitmq.destination.routing_key")
                        {
                            invalidSamplerInput = true;
                        }
                    }
                }
                else
                {
                    invalidSamplerInput = true;
                }

                return recorded ? ActivitySamplingResult.AllDataAndRecorded : ActivitySamplingResult.None;
            },
            ActivityStopped = activity => spans.Writer.TryWrite(activity),
        };
        ActivitySource.AddActivityListener(listener);
        // TUnit also listens globally. Dispose only this provider's source to exercise the
        // no-listener path without changing any process-wide listener configuration.
        if (!recorded)
        {
            tracing.Source.Dispose();
        }

        await host.StartAsync(token);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(new(true, true), token);
        await channel.ExchangeDeclareAsync("events", "topic", cancellationToken: token);
        await channel.QueueBindAsync("orders", "events", "order.#", cancellationToken: token);
        var properties = new BasicProperties
        {
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>
            {
                ["cloudEvents:id"] = "wildcard",
                ["cloudEvents:type"] = "rabbit.receive;v=1"
            }
        };
        const int Count = 512;

        for (var i = 0; i < Count; i++)
        {
            await channel.BasicPublishAsync("events", "order." + i, true, properties, "{\"Value\":42}"u8.ToArray(), token);
        }
        // A passive declare on the publisher channel does not order consumer acknowledgements.
        // Wait for all handler callbacks, then stop drains the native settlements.
        var control = host.Services.GetRequiredService<RabbitMqReceiveControl>();

        for (var i = 0; i < Count; i++)
        {
            await control.Values.Reader.ReadAsync(token);
        }

        await host.StopAsync(token);
        await Assert.That(samples).IsEqualTo(recorded ? Count * 2 : 0);
        await Assert.That(invalidSamplerInput).IsFalse();

        if (!recorded)
        {
            await Assert.That(spans.Reader.TryRead(out _)).IsFalse();
            return;
        }

        var processKeys = new HashSet<string>();
        var ackKeys = new HashSet<string>();

        while (spans.Reader.TryRead(out var span))
        {
            await Assert.That(span.GetTagItem("messaging.destination.name")).IsEqualTo("orders");
            await Assert.That(span.GetTagItem("messaging.rabbitmq.message.delivery_tag")).IsNotNull();
            await Assert.That(span.GetTagItem("messaging.client.id")).IsNull();
            var keys = span.OperationName == "process orders" ? processKeys : ackKeys;
            await Assert.That(span.GetTagItem("messaging.operation.type")).IsEqualTo(span.OperationName == "process orders" ? "process" : "settle");
            keys.Add((string)span.GetTagItem("messaging.rabbitmq.destination.routing_key")!);
        }

        await Assert.That(processKeys.Count).IsEqualTo(Count);
        await Assert.That(ackKeys.SetEquals(processKeys)).IsTrue();
    }

    [Test]
    public async Task Native_nack_requeues_once_then_routes_to_configured_DLX_without_rewriting_the_body()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync("native.dead", true, false, false, cancellationToken: token);
        await channel.QueueDeclareAsync("native.source", true, false, false,
            new Dictionary<string, object?> { ["x-dead-letter-exchange"] = "", ["x-dead-letter-routing-key"] = "native.dead" }, cancellationToken: token);
        using var tracing = new MessageTracing(Microsoft.Extensions.Options.Options.Create(new TracingOptions()), []);
        var nacks = Channel.CreateUnbounded<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if (activity.OperationName.StartsWith("nack "))
                {
                    nacks.Writer.TryWrite(activity);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        await using var transport = new RabbitMqNativeTransport("native", new()
        {
            ConnectionFactory = broker.Factory()
        }, ["native.source"], tracing);
        var options = new RabbitMqConsumerOptions();
        var declaration = new ConsumerDefinition<RabbitMqConsumerOptions>("native.source", options, [], 1, 1, TimeSpan.Zero);
        var attempts = 0;
        var requeued = false;
        transport.Consumers.Add(new(declaration, options, (delivery, _) =>
        {
            requeued |= delivery.Message.Redelivered;
            return new(++attempts == 1 ? Disposition.Redeliver(TimeSpan.Zero) : Disposition.DeadLettered(new("native poison")));
        }, tracing));
        await transport.StartAsync(token);
        await transport.SendAsync(new("native.source", "unchanged"u8.ToArray(), Headers()), token);
        await nacks.Reader.ReadAsync(token);
        var dead = await nacks.Reader.ReadAsync(token);
        await Assert.That(dead.OperationName).IsEqualTo("nack native.source");
        await Assert.That(dead.GetTagItem("messaging.rabbitmq.message.delivery_tag")).IsNotNull();
        await transport.StopAsync(token);
        BasicGetResult? result;

        while ((result = await channel.BasicGetAsync("native.dead", true, token)) is null)
        {
            await Task.Delay(10, token);
        }

        await Assert.That(System.Text.Encoding.UTF8.GetString(result.Body.Span)).IsEqualTo("unchanged");
        await Assert.That(requeued).IsTrue();
        await Assert.That(attempts).IsEqualTo(2);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task In_flight_ack_failure_respects_native_automatic_recovery(bool automaticRecovery)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        string stage = "starting the broker";

        try
        {
            await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token, dedicated: true);
            var factory = broker.Factory();
            factory.AutomaticRecoveryEnabled = automaticRecovery;
            factory.NetworkRecoveryInterval = TimeSpan.FromMilliseconds(100);
            var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var channelClosed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var failedAck = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
            var attempts = 0;
            var control = new RabbitMqReceiveControl
            {
                Handle = _ => Interlocked.Increment(ref attempts) == 1 ? new(finish.Task) : default,
                NativeCallback = context =>
                {
                    var channel = context.RabbitMQ().Channel;
                    channel.ChannelShutdownAsync += (_, _) =>
                    {
                        channelClosed.TrySetResult();
                        return Task.CompletedTask;
                    };
                    // Observe the real native exception after Relayer's callback exception handler runs.
                    channel.CallbackExceptionAsync += (_, args) =>
                    {
                        failedAck.TrySetResult(args.Exception);
                        return Task.CompletedTask;
                    };
                },
            };
            using var host = Host(factory, control);
            stage = "starting the host";
            await host.StartAsync(token);
            var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
            var consumer = transport.Consumers.Single();
            var probe = host.Services.GetRequiredKeyedService<ITransportHealthProbe>("rabbit");

            try
            {
                stage = "publishing the first message";
                await transport.SendAsync(new("orders", "{\"Value\":1}"u8.ToArray(), Headers()), token);
                stage = "waiting for the first delivery";
                await control.Values.Reader.ReadAsync(token);
                stage = "stopping the broker application";
                await broker.CommandAsync(["rabbitmqctl", "stop_app"], token);
                stage = "waiting for the connection health probe to report unhealthy";
                await WaitAsync(async () => (await probe.CheckAsync(token)).Status == HealthStatus.Unhealthy, token);
                // Connection health can change before the native client closes the delivery channel.
                stage = "waiting for the delivery channel to shut down";
                await channelClosed.Task.WaitAsync(token);
            }
            finally
            {
                finish.TrySetResult();
            }

            stage = "waiting for the native acknowledgment failure callback";
            await Assert.That(await failedAck.Task.WaitAsync(token)).IsTypeOf<AlreadyClosedException>();

            if (!automaticRecovery)
            {
                await Assert.That(consumer.Completion.IsFaulted).IsTrue();
                stage = "stopping the host after the consumer fault";
#if NET11_0_OR_GREATER
                // Hosting 11 propagates the observed background-service fault from StopAsync.
                AlreadyClosedException? shutdownError = null;

                try
                {
                    await host.StopAsync(token);
                }
                catch (AlreadyClosedException error)
                {
                    shutdownError = error;
                }

                await Assert.That(shutdownError).IsNotNull();
#else
                await host.StopAsync(token);
#endif
                return;
            }

            await Assert.That(consumer.Completion.IsCompleted).IsFalse();
            await Assert.That(host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping.IsCancellationRequested).IsFalse();
            stage = "restarting the broker application";
            await broker.CommandAsync(["rabbitmqctl", "start_app"], token);
            stage = "waiting for redelivery after recovery";
            await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
            stage = "waiting for the recovered consumer to become idle";
            await WaitAsync(() => Task.FromResult(consumer.GetHealthState()?.IsIdle == true), token);
            await Assert.That(consumer.Completion.IsCompleted).IsFalse();
            stage = "stopping the host after recovery";
            await host.StopAsync(token);
        }
        catch (OperationCanceledException error) when (token.IsCancellationRequested)
        {
            throw new TimeoutException($"RabbitMQ recovery test exceeded its deadline while {stage} (automaticRecovery: {automaticRecovery}).", error);
        }
    }

    [Test]
    [Arguments(false, true)]
    [Arguments(true, false)]
    public async Task Normal_stop_without_native_subscription_recovery_completes_successfully(bool automaticRecovery, bool topologyRecovery)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        factory.AutomaticRecoveryEnabled = automaticRecovery;
        factory.TopologyRecoveryEnabled = topologyRecovery;
        using var host = Host(factory, new());
        await host.StartAsync(token);
        var consumer = ((RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>()).Consumers.Single();
        await host.StopAsync(token);
        await Assert.That(consumer.Completion.IsCompletedSuccessfully).IsTrue();
    }

    [Test]
    public async Task Idle_connection_shutdown_faults_the_host_when_topology_recovery_is_disabled()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token, dedicated: true);
        var factory = broker.Factory();
        factory.AutomaticRecoveryEnabled = true;
        factory.TopologyRecoveryEnabled = false;
        var control = new RabbitMqReceiveControl();
        using var host = Host(factory, control);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        var consumer = transport.Consumers.Single();

        await transport.SendAsync(new("orders", "{\"Value\":1}"u8.ToArray(), Headers()), token);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await WaitAsync(() => Task.FromResult(consumer.GetHealthState()?.IsIdle == true), token);
        await broker.CommandAsync(["rabbitmqctl", "stop_app"], token);

        var failure = await Assert.That(async () => await consumer.Completion.WaitAsync(TimeSpan.FromSeconds(10), token))
            .Throws<InvalidOperationException>();
        await Assert.That(failure!.Message).Contains("orders");
        await Assert.That(failure.Message).Contains("ConnectionFactory.TopologyRecoveryEnabled");
        await Assert.That(failure.InnerException).IsTypeOf<AlreadyClosedException>();
        await WaitAsync(() => Task.FromResult(host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping.IsCancellationRequested), token);

#if NET11_0_OR_GREATER
        await Assert.That(async () => await host.StopAsync(token)).Throws<InvalidOperationException>();
#else
        await host.StopAsync(token);
#endif
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Idle_connection_shutdown_respects_native_automatic_recovery(bool automaticRecovery)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token, dedicated: true);
        var factory = broker.Factory();
        factory.AutomaticRecoveryEnabled = automaticRecovery;
        factory.NetworkRecoveryInterval = TimeSpan.FromMilliseconds(100);
        var control = new RabbitMqReceiveControl();
        using var host = Host(factory, control);
        await host.StartAsync(token);
        var transport = (RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>();
        var consumer = transport.Consumers.Single();
        await WaitAsync(() => Task.FromResult(consumer.GetHealthState()?.IsIdle == true), token);
        await broker.CommandAsync(["rabbitmqctl", "stop_app"], token);

        if (!automaticRecovery)
        {
            await Assert.That(async () => await consumer.Completion.WaitAsync(token)).Throws<AlreadyClosedException>();
            await WaitAsync(() => Task.FromResult(host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping.IsCancellationRequested), token);
        }
        else
        {
            var probe = host.Services.GetRequiredKeyedService<ITransportHealthProbe>("rabbit");
            await WaitAsync(async () => (await probe.CheckAsync(token)).Status == HealthStatus.Unhealthy, token);
            await Assert.That(consumer.Completion.IsCompleted).IsFalse();
            await broker.CommandAsync(["rabbitmqctl", "start_app"], token);
            await WaitAsync(() => Task.FromResult(consumer.GetHealthState()?.IsIdle == true), token);
            await transport.SendAsync(new("orders", "{\"Value\":42}"u8.ToArray(), Headers()), token);
            await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(42);
            await Assert.That(consumer.Completion.IsCompleted).IsFalse();
        }

#if NET11_0_OR_GREATER
        if (!automaticRecovery)
        {
            await Assert.That(async () => await host.StopAsync(token)).Throws<AlreadyClosedException>();
        }
        else
#endif
        {
            await host.StopAsync(token);
        }

        if (automaticRecovery)
        {
            await Assert.That(consumer.Completion.IsCompletedSuccessfully).IsTrue();
        }
    }

    [Test]
    public async Task Hosted_consumer_and_health_recover_after_a_broker_restart()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token, dedicated: true);
        var factory = broker.Factory();
        factory.NetworkRecoveryInterval = TimeSpan.FromMilliseconds(100);
        var control = new RabbitMqReceiveControl();
        using var host = Host(factory, control);
        await host.StartAsync(token);
        var transport = host.Services.GetRequiredService<ITransport>();
        var probe = host.Services.GetRequiredKeyedService<ITransportHealthProbe>("rabbit");
        await transport.SendAsync(new("orders", "{\"Value\":1}"u8.ToArray(), Headers()), token);
        await control.Values.Reader.ReadAsync(token);
        // First drain completion before injecting the outage: duplicates while settling are legal.
        var consumer = ((RabbitMqNativeTransport)transport).Consumers.Single();
        await WaitAsync(() => Task.FromResult(consumer.GetHealthState()?.IsIdle == true), token);
        await broker.CommandAsync(["rabbitmqctl", "stop_app"], token);
        await WaitAsync(async () => (await probe.CheckAsync(token)).Status == HealthStatus.Unhealthy, token);
        await broker.CommandAsync(["rabbitmqctl", "start_app"], token);
        await WaitAsync(async () => (await probe.CheckAsync(token)).Status == HealthStatus.Healthy, token);
        await WaitAsync(() => Task.FromResult(consumer.GetHealthState()?.IsIdle == true), token);
        await transport.SendAsync(new("orders", "{\"Value\":2}"u8.ToArray(), Headers()), token);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(2);
        await host.StopAsync(token);
    }

    internal static IHost Host(ConnectionFactory factory, RabbitMqReceiveControl control, bool declareDeadLetter = true, TimeProvider? clock = null, int concurrency = 1, bool autoStart = true, bool secondConsumer = false, bool thirdConsumer = false,
        Action<ConsumePipelineBuilder>? configureOrdersPipeline = null, FailureOptions? ordersFailure = null, bool useHarness = false,
        ConsumerCircuitOptions? ordersCircuit = null, ushort? ordersPrefetch = null, bool ordersQuorum = false, ILoggerProvider? logs = null)
    {
        return new HostBuilder().ConfigureServices(services =>
                {
                    if (logs is not null)
                    {
                        services.AddLogging(logging => logging.AddProvider(logs));
                    }

                    services.AddSingleton(control);

                    if (clock is not null)
                    {
                        services.AddSingleton(clock);
                    }

                    services.AddRelayerRabbitMqHealthProviders("rabbit");
                    services.AddRelayerHealthChecks(new RelayerHealthCheckOptions { ConsumerStallTimeout = TimeSpan.FromSeconds(30) });
                    services.AddRelayer(builder =>
                    {
                        builder.Infrastructure().MessageTypes.Add<RabbitMqReceivePayload>("rabbit.receive");
                        builder.UseJsonSerializer(RabbitMqReceiveJson.Default);
                        builder.RabbitMQ("rabbit", rabbit =>
                        {
                            rabbit.TopologyMode = TopologyMode.Provision;
                            rabbit.Options.Configure(options =>
                            {
                                options.ConnectionFactory = factory;
                                options.AutoStartConsumers = autoStart;
                                options.Queues.Add(new("orders")
                                {
                                    Arguments = ordersQuorum ? new Dictionary<string, object?> { ["x-queue-type"] = "quorum" } : null
                                });

                                if (declareDeadLetter)
                                {
                                    options.Queues.Add(new("orders.dead-letter"));
                                }

                                if (secondConsumer)
                                {
                                    options.Queues.Add(new("audit"));
                                    options.Queues.Add(new("audit.dead-letter"));
                                }

                                if (thirdConsumer)
                                {
                                    options.Queues.Add(new("billing"));
                                    options.Queues.Add(new("billing.dead-letter"));
                                }
                            });

                            if (secondConsumer)
                            {
                                rabbit.Consume("audit", consumer => consumer.Handler<RabbitMqReceiveHandler>());
                            }

                            rabbit.Consume("orders", consumer =>
                            {
                                consumer.Concurrency(concurrency);
                                consumer.Options.ChannelOptions = new(false, false, consumerDispatchConcurrency: (ushort)concurrency);
                                consumer.Options.PrefetchCount = ordersPrefetch ?? (ushort)concurrency;
                                consumer.Options.CircuitBreaker = ordersCircuit;
                                consumer.Handler<RabbitMqReceiveHandler>();

                                if (ordersFailure is not null)
                                {
                                    consumer.Failures(ordersFailure);
                                }

                                if (configureOrdersPipeline is not null)
                                {
                                    consumer.ConfigurePipeline(configureOrdersPipeline);
                                }
                            });

                            if (thirdConsumer)
                            {
                                rabbit.Consume("billing", consumer => consumer.Handler<RabbitMqReceiveHandler>());
                            }
                        });
                    });

                    if (useHarness)
                    {
                        services.AddRelayerHarness();
                    }
                }).Build();
    }

    internal static KeyValuePair<string, WireString>[] Headers()
    {
        return [new("cloudEvents:id", new("receive-id")),
        new("cloudEvents:type", new("rabbit.receive;v=1")), new("content-type", new("application/json")),
        new("traceparent", new("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"))];
    }

    private static async Task WaitAsync(Func<Task<bool>> condition, CancellationToken token)
    {
        while (!await condition())
        {
            await Task.Delay(10, token);
        }
    }
}

public sealed class RabbitMqReceiveControl
{
    public Channel<int> Values
    {
        get;
    } = Channel.CreateUnbounded<int>();

    public Func<int, ValueTask>? Handle
    {
        get; init;
    }

    public Action<MessageContext>? NativeCallback
    {
        get; set;
    }
}

[Message("rabbit.receive")]
public sealed record RabbitMqReceivePayload(int Value);

public sealed class RabbitMqReceiveHandler(RabbitMqReceiveControl control) : IHandler<RabbitMqReceivePayload>
{
    public ValueTask HandleAsync(RabbitMqReceivePayload message, MessageContext context, CancellationToken cancellationToken)
    {
        control.NativeCallback?.Invoke(context);
        control.Values.Writer.TryWrite(message.Value);
        return control.Handle?.Invoke(message.Value) ?? default;
    }
}

internal sealed class RabbitMqClock : TimeProvider
{
    private long _ticks = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks;

    public override DateTimeOffset GetUtcNow()
    {
        return new(Volatile.Read(ref _ticks), TimeSpan.Zero);
    }

    internal void Advance(TimeSpan by)
    {
        Interlocked.Add(ref _ticks, by.Ticks);
    }
}

[JsonSerializable(typeof(RabbitMqReceivePayload))]
internal partial class RabbitMqReceiveJson : JsonSerializerContext;
