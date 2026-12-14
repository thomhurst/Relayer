using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using System.Threading.Channels;
using System.Threading.RateLimiting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Relayer.RabbitMQ;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Tests;

public class RabbitMqSendTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Replacing_one_publisher_preserves_confirms_on_both_publishers(bool useLimiter)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        factory.AutomaticRecoveryEnabled = false;
        await using var connection = await factory.CreateConnectionAsync(token);
        await using var reader = await connection.CreateChannelAsync(cancellationToken: token);
        await reader.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await reader.ExchangeDeclareAsync("orders.exchange", "direct", cancellationToken: token);
        await reader.QueueBindAsync("orders", "orders.exchange", "orders", cancellationToken: token);
        using var limiter = useLimiter ? new ConcurrencyLimiter(new()
        {
            PermitLimit = 4,
            QueueLimit = 4,
            QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
        }) : null;
        var builder = Host.CreateApplicationBuilder();
        Register(builder.Services, factory, ["orders", "orders.exchange:orders"], options =>
        {
            options.PublisherCount = 2;
            options.PublisherChannelOptions = new(true, true, limiter);
        }, outbox: null);
        using var host = builder.Build();
        await host.StartAsync(token);
        using var scope = host.Services.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await sender.SendAsync(new Sample(1), token);
        await reader.ExchangeDeleteAsync("orders.exchange", cancellationToken: token);
        await Assert.That(async () => await sender.SendAsync(new Other(), token)).Throws<OperationInterruptedException>();

        // The pool rotates through the surviving channel, the replacement, then the survivor again.
        await sender.SendAsync(new Sample(2), token);
        await sender.SendAsync(new Sample(3), token);
        await sender.SendAsync(new Sample(4), token);
        await Assert.That((await reader.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(4u);
        await host.StopAsync(token);
    }

    [Test]
    public async Task Generic_host_stop_cancels_connection_startup()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        var connecting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var resolve = factory.EndpointResolverFactory;
        factory.EndpointResolverFactory = endpoints =>
        {
            connecting.TrySetResult();
            release.Wait(token);
            return resolve(endpoints);
        };
        var builder = Host.CreateApplicationBuilder();
        Register(builder.Services, factory, ["orders"], options => options.PublisherCount = 1, outbox: null);
        using var host = builder.Build();
        var starting = Task.Run(() => host.StartAsync(token), token);
        await connecting.Task.WaitAsync(token);

        try
        {
            await host.StopAsync(new CancellationToken(canceled: true)).WaitAsync(token);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            // The host may surface the expired stop token. Startup must still be cancelled.
        }
        finally
        {
            release.Set();
        }

        await Assert.That(async () => await starting.WaitAsync(token)).Throws<OperationCanceledException>();
        var transport = host.Services.GetRequiredService<ITransport>();
        await Assert.That(async () => await transport.SendAsync(new("orders", new byte[] { 42 }), token))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Interrupted_batch_preserves_accepted_prefix_and_does_not_break_post_restart_confirms()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        await using var readerConnection = await factory.CreateConnectionAsync(token);
        await using var reader = await readerConnection.CreateChannelAsync(cancellationToken: token);
        await reader.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await using var provider = Provider(factory, ["orders"], options => options.PublisherCount = 1);
        var transport = provider.GetRequiredService<ITransport>();
        await transport.StartAsync(token);
        var preparing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var batch = Task.Run(async () => await transport.SendBatchAsync(new[]
        {
            new OutgoingMessage("orders", new byte[] { 1 }),
            new OutgoingMessage("orders", new byte[] { 2 }, options: new SendOptions().RabbitMQ(_ =>
            {
                preparing.SetResult();
                release.Wait(token);
            })),
            new OutgoingMessage("orders", new byte[] { 3 }),
        }, token), token);

        try
        {
            await preparing.Task.WaitAsync(token);
            BasicGetResult? first;

            while ((first = await reader.BasicGetAsync("orders", true, token)) is null)
            {
                await Task.Delay(15, token);
            }

            await Assert.That(first.Body.Span[0]).IsEqualTo((byte)1);
            await Assert.That(async () => await transport.StopAsync(new CancellationToken(canceled: true)).WaitAsync(token))
                .Throws<OperationCanceledException>();
        }
        finally
        {
            release.Set();
        }

        var error = await Assert.That(async () => await batch.WaitAsync(token)).Throws<Exception>();
        await Assert.That(error is AlreadyClosedException or ObjectDisposedException).IsTrue();
        await transport.StartAsync(token);
        await transport.SendBatchAsync(new[] { new OutgoingMessage("orders", new byte[] { 4 }) }, token);
        var received = (await reader.BasicGetAsync("orders", true, token))!;
        await Assert.That(received.Body.Span[0]).IsEqualTo((byte)4);
        await Assert.That(await reader.BasicGetAsync("orders", true, token)).IsNull();
        await transport.StopAsync(token);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Delivery_deadline_expiring_while_waiting_for_a_publisher_uses_immediate_routing(bool replaceChannel)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        await using var connection = await factory.CreateConnectionAsync(token);
        await using var reader = await connection.CreateChannelAsync(cancellationToken: token);
        await reader.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        var publisher = new RabbitMqPublisher(await connection.CreateChannelAsync(new(true, true), token));

        try
        {
            if (replaceChannel)
            {
                await publisher.Channel.CloseAsync(token);
            }

            await using var transport = new RabbitMqNativeTransport("rabbit", new()
            {
                ConnectionFactory = factory
            }, ["orders"]);
            var endpoint = new RabbitMqSendEndpoint("orders", factory, null, null,
                static (_, _, _) => ValueTask.CompletedTask, static (_, _) => ValueTask.CompletedTask)
            {
                // No such exchange exists. An expired deadline must use the ordinary destination instead.
                DelayedExchange = new("must.not.publish.here"),
            };
            var publishers = Channel.CreateBounded<RabbitMqPublisher>(1);
            var message = new OutgoingMessage("orders", new byte[] { 42 }, deliverAt: DateTimeOffset.UtcNow.AddMilliseconds(200));
            var initialDelay = endpoint.Delay(message.DeliverAt);
            await Assert.That(initialDelay).IsGreaterThan(0L);
            var send = new RabbitMqSendPool().Rent().Start(transport, endpoint, message, connection, publishers, token);
            await Assert.That(send.IsCompleted).IsFalse();
            // Timer completion alone does not prove that the wall-clock delivery deadline elapsed.
            // Keep the publisher unavailable until the same deadline predicate used by the send is zero.
            while (endpoint.Delay(message.DeliverAt) is var remainingDelay && remainingDelay > 0)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(remainingDelay), token);
            }

            await publishers.Writer.WriteAsync(publisher, token);
            await send;
            var received = (await reader.BasicGetAsync("orders", true, token))!;
            await Assert.That(received.Body.Span[0]).IsEqualTo((byte)42);
            await Assert.That(received.BasicProperties.Headers?.ContainsKey("x-delay") == true).IsFalse();
        }
        finally
        {
            await publisher.Channel.DisposeAsync();
        }
    }

    [Test]
    public async Task Delivery_deadline_expiring_during_native_preparation_uses_immediate_routing()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        await using var connection = await factory.CreateConnectionAsync(token);
        await using var reader = await connection.CreateChannelAsync(cancellationToken: token);
        await reader.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await reader.QueueDeclareAsync("scheduled", true, false, false, cancellationToken: token);
        await reader.ExchangeDeclareAsync("delay-observer", "direct", cancellationToken: token);
        await reader.QueueBindAsync("scheduled", "delay-observer", "orders", cancellationToken: token);
        await using var publisherChannel = await connection.CreateChannelAsync(new(true, true), token);
        await using var transport = new RabbitMqNativeTransport("rabbit", new()
        {
            ConnectionFactory = factory
        }, ["orders"]);
        var endpoint = new RabbitMqSendEndpoint("orders", factory, null, null,
            static (_, _, _) => ValueTask.CompletedTask, static (_, _) => ValueTask.CompletedTask)
        {
            // Observe the routing choice and prepared delay with native confirms and no plugin timer.
            DelayedExchange = new("delay-observer"),
        };
        var publishers = Channel.CreateBounded<RabbitMqPublisher>(1);
        await publishers.Writer.WriteAsync(new(publisherChannel), token);
        var deliverAt = DateTimeOffset.UtcNow.AddMilliseconds(500);
        var initialDelay = 0L;
        var options = new SendOptions().RabbitMQ(properties =>
        {
            initialDelay = endpoint.Delay(deliverAt);

            while (endpoint.Delay(deliverAt) is var remaining && remaining > 0)
            {
                token.WaitHandle.WaitOne(TimeSpan.FromMilliseconds(remaining));
                token.ThrowIfCancellationRequested();
            }

            properties.Headers!["x-delay"] = 5000L;
            properties.CorrelationId = "order-42";
        });
        var message = new OutgoingMessage("orders", new byte[] { 42 }, deliverAt: deliverAt, options: options);
        await new RabbitMqSendPool().Rent().Start(transport, endpoint, message, connection, publishers, token);

        await Assert.That(initialDelay).IsGreaterThan(0L);
        await Assert.That(await reader.BasicGetAsync("scheduled", true, token)).IsNull();
        var observed = (await reader.BasicGetAsync("orders", true, token))!;
        await Assert.That(observed.Body.Span[0]).IsEqualTo((byte)42);
        await Assert.That(observed.BasicProperties.CorrelationId).IsEqualTo("order-42");
        await Assert.That(observed.BasicProperties.Headers?.ContainsKey("x-delay") == true).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Stop_rejects_sends_after_overlapping_start(bool expired)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        await using var readerConnection = await factory.CreateConnectionAsync(token);
        await using var reader = await readerConnection.CreateChannelAsync(cancellationToken: token);
        await reader.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        var connecting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var resolve = factory.EndpointResolverFactory;
        factory.EndpointResolverFactory = endpoints =>
        {
            connecting.TrySetResult();
            release.Wait(token);
            return resolve(endpoints);
        };
        await using var transport = new RabbitMqNativeTransport("rabbit", new()
        {
            ConnectionFactory = factory,
            PublisherCount = 1,
        }, ["orders"]);
        var starting = Task.Run(() => transport.StartAsync(token), token);
        await connecting.Task.WaitAsync(token);
        var stopping = transport.StopAsync(expired ? new CancellationToken(canceled: true) : token);

        try
        {
            if (expired)
            {
                await stopping.WaitAsync(token);
                await Assert.That(starting.IsCompleted).IsFalse();
            }
            else
            {
                await Assert.That(stopping.IsCompleted).IsFalse();
            }
        }
        finally
        {
            release.Set();
        }

        await stopping;

        try
        {
            await starting;
        }
        catch (InvalidOperationException error) when (error.Message.Contains("not connected", StringComparison.Ordinal))
        {
            // Stop can close the connection before the consumer phase starts.
        }

        await Assert.That(transport.IsConnected).IsFalse();
        await Assert.That(async () => await transport.SendAsync(new("orders", new byte[] { 42 }), token))
            .Throws<InvalidOperationException>();

        await transport.StartAsync(token);
        await transport.SendAsync(new("orders", new byte[] { 43 }), token);
        await Assert.That((await reader.BasicGetAsync("orders", true, token))!.Body.Span[0]).IsEqualTo((byte)43);
    }

    [Test]
    public async Task Confirmed_concurrent_sends_preserve_native_headers_configuration_and_channel_isolation()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        await channel.ExchangeDeclareAsync("events", ExchangeType.Direct, true, false, cancellationToken: token);
        await channel.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await channel.QueueBindAsync("orders", "events", "placed", cancellationToken: token);
        await using var provider = Provider(broker.Factory(), ["events:placed", "orders"]);
        var transport = provider.GetRequiredService<ITransport>();
        await transport.StartAsync(token);
        var calls = 0;
        var options = new SendOptions().RabbitMQ(properties =>
        {
            Interlocked.Increment(ref calls);
            properties.Priority = 3;
            properties.Headers!["traceparent"] = "wrong";
            properties.Headers["native"] = "value";
        });
        const string Creation = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        var bytes = Encoding.UTF8.GetBytes("__id-123__");
        KeyValuePair<string, WireString>[] headers = [new("cloudEvents:id", new(bytes.AsMemory(2, 6))),
            new("cloudEvents:type", new("orders.placed;v=1")), new("content-type", new("application/json")),
            new("traceparent", new(Creation))];
        await Task.WhenAll(Enumerable.Range(0, 100).Select(index => transport.SendAsync(
            new("events:placed", BitConverter.GetBytes(index), headers, options: options), token).AsTask()));
        await Assert.That(calls).IsEqualTo(100);
        var received = new HashSet<int>();

        for (var i = 0; i < 100; i++)
        {
            var message = (await channel.BasicGetAsync("orders", true, token))!;
            received.Add(BitConverter.ToInt32(message.Body.Span));
            await Assert.That(message.BasicProperties.Persistent).IsTrue();
            await Assert.That(message.BasicProperties.Priority).IsEqualTo((byte)3);
            await Assert.That(message.BasicProperties.ContentType).IsEqualTo("application/json");
            await Assert.That(Header(message, "cloudEvents:id")).IsEqualTo("id-123");
            await Assert.That(Header(message, "traceparent")).IsEqualTo(Creation);
            await Assert.That(Header(message, "native")).IsEqualTo("value");
        }

        await Assert.That(received.Count).IsEqualTo(100);
        await transport.SendBatchAsync(new[] { new OutgoingMessage("orders", new byte[] { 1 }),
            new OutgoingMessage("events:placed", new byte[] { 2 }) }, token);

        for (var i = 0; i < 2; i++)
        {
            var message = (await channel.BasicGetAsync("orders", true, token))!;
            await Assert.That(message.BasicProperties.Priority).IsEqualTo((byte)0);
            await Assert.That(message.BasicProperties.ContentType).IsNull();
            await Assert.That(message.BasicProperties.Headers?.ContainsKey("native") == true).IsFalse();
        }

        await transport.StopAsync(token);
        await Assert.That(async () => await transport.SendAsync(new("orders", default), token)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Unroutable_missing_exchange_cancellation_and_closed_channels_do_not_report_success()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await channel.QueueDeclareAsync("full", true, false, false, new Dictionary<string, object?>
        {
            ["x-max-length"] = 1,
            ["x-overflow"] = "reject-publish",
        }, cancellationToken: token);
        await using var nackProvider = Provider(broker.Factory(), ["full"]);
        var nackTransport = nackProvider.GetRequiredService<ITransport>();
        await nackTransport.StartAsync(token);
        await nackTransport.SendAsync(new("full", new byte[] { 1 }), token);
        var nack = await Assert.That(async () => await nackTransport.SendAsync(new("full", new byte[] { 2 }), token)).Throws<PublishException>();
        await Assert.That(nack!.IsReturn).IsFalse();
        await using var provider = Provider(broker.Factory(), ["orders", "missing", "absent:key"], options => options.PublisherCount = 1);
        var transport = provider.GetRequiredService<ITransport>();
        await transport.StartAsync(token);
        var returned = await Assert.That(async () => await transport.SendAsync(new("missing", new byte[] { 1 }), token)).Throws<PublishException>();
        await Assert.That(returned!.IsReturn).IsTrue();
        await Assert.That(async () => await transport.SendAsync(new("absent:key", default), token)).Throws<Exception>();
        // A protocol exception closes its channel. A later operation gets a fresh native confirm channel.
        await transport.SendAsync(new("orders", new byte[] { 2 }), token);
        await Assert.That((await channel.BasicGetAsync("orders", true, token))!.Body.Span[0]).IsEqualTo((byte)2);
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.That(async () => await transport.SendAsync(new("orders", default), cancelled.Token)).Throws<OperationCanceledException>();
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(0u);
        await Assert.That(async () => await transport.SendAsync(new("orders", default, deliverAt: DateTimeOffset.UtcNow.AddMinutes(1)), token)).Throws<NotSupportedException>();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Startup_verifies_native_delayed_exchange_or_keeps_outbox_fallback(bool plugin)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token, plugin);
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        var outbox = new ScheduledOutbox();
        var services = new ServiceCollection();
        Register(services, broker.Factory(), ["orders"], options =>
        {
            options.DelayedExchanges.Add("", new("orders.delayed")
            {
                Type = "x-delayed-message",
                Arguments = new Dictionary<string, object?> { ["x-delayed-type"] = "direct" },
            });
        }, outbox, TopologyMode.Provision);
        using var host = new HostBuilder().ConfigureServices(collection =>
        {
            foreach (var service in services)
            {
                collection.Add(service);
            }
        }).Build();
        await using var hostLifetime = (IAsyncDisposable)host;
        await host.StartAsync(token);
        var provider = host.Services;
        var transport = provider.GetRequiredService<ITransport>();
        await Assert.That(transport.GetCapabilities("orders").MaxDeliveryDelay is not null).IsEqualTo(plugin);
        await transport.StartAsync(token);

        if (plugin)
        {
            await channel.QueueBindAsync("orders", "orders.delayed", "orders", cancellationToken: token);
            var delivery = new TaskCompletionSource<BasicDeliverEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
            var consumer = new AsyncEventingBasicConsumer(channel);
            long deliveredAt = 0;
            consumer.ReceivedAsync += (_, args) =>
            {
                if (args.Body.Span[0] == 42)
                {
                    deliveredAt = Stopwatch.GetTimestamp();
                    delivery.TrySetResult(args);
                }

                return Task.CompletedTask;
            };
            await channel.BasicConsumeAsync("orders", true, consumer, token);
            var started = Stopwatch.GetTimestamp();
            await transport.SendBatchAsync(new OutgoingMessage[]
            { new("orders", new byte[] { 42 }, deliverAt: DateTimeOffset.UtcNow.AddMilliseconds(500)),
              new("orders", new byte[] { 43 }) }, token);
            await delivery.Task.WaitAsync(token);
            await Assert.That(Stopwatch.GetElapsedTime(started, deliveredAt).TotalMilliseconds >= 450).IsTrue();
        }
        else
        {
            using var scope = provider.CreateScope();
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            var due = DateTimeOffset.UtcNow.AddMinutes(1);
            await sender.SendAsync(new Sample(42), options => options.DeliverAt = due, token);
            await Assert.That(outbox.DeliverAt).IsEqualTo(due);
            await Assert.That(outbox.Count).IsEqualTo(1);
            await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(0u);
            await sender.SendWithoutOutboxAsync(new Sample(43), cancellationToken: token);
            var sent = (await channel.BasicGetAsync("orders", true, token))!;
            await Assert.That(Header(sent, "cloudEvents:type")).IsEqualTo("rabbitmq.send.sample;v=1");
            await Assert.That(sent.BasicProperties.ContentType).IsEqualTo("application/json");
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Harness_preserves_hosted_startup_and_observes_native_sends(bool delayedExchange)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token, delayedExchange);
        var factory = broker.Factory();
        await using var connection = await factory.CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);

        var builder = Host.CreateApplicationBuilder();
        Register(builder.Services, factory, ["orders"], options =>
        {
            if (delayedExchange)
            {
                options.DelayedExchanges.Add("", new("orders.delayed")
                {
                    Type = "x-delayed-message",
                    Arguments = new Dictionary<string, object?> { ["x-delayed-type"] = "direct" },
                });
            }
        }, outbox: null, mode: TopologyMode.Provision);
        builder.Services.AddRelayerHarness();

        var host = builder.Build();
        await using var hostLifetime = (IAsyncDisposable)host;
        await host.StartAsync(token);

        var transport = host.Services.GetRequiredService<ITransport>();
        await Assert.That(transport.GetCapabilities("orders").MaxDeliveryDelay.HasValue).IsEqualTo(delayedExchange);

        using var scope = host.Services.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var message = new Sample(42);
        await sender.SendAsync(message, cancellationToken: token);

        var harness = host.Services.GetRequiredService<RelayerHarness>();
        await Assert.That(harness.GetDispatched<Sample>().Single()).IsEqualTo(message);
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(1u);
        await host.StopAsync(token);
    }

    [Test]
    [Arguments(TopologyMode.None)]
    [Arguments(TopologyMode.Validate)]
    public async Task Read_only_startup_does_not_probe_or_advertise_unverified_plugin(TopologyMode mode)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(timeout.Token);
        await using var provider = Provider(broker.Factory(), ["orders"], options => options.DelayedExchanges.Add("", new("absent") { Type = "x-delayed-message" }));
        var transport = provider.GetRequiredService<ITransport>();
        await ((ITransportCapabilityInitializer)transport).InitializeCapabilitiesAsync(mode, timeout.Token);
        await Assert.That(transport.GetCapabilities("orders").MaxDeliveryDelay).IsNull();
        await using var connection = await broker.Factory().CreateConnectionAsync(timeout.Token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: timeout.Token);
        var error = await Assert.That(async () => await channel.ExchangeDeclarePassiveAsync("absent", timeout.Token)).Throws<OperationInterruptedException>();
        await Assert.That(error!.ShutdownReason!.ReplyCode).IsEqualTo((ushort)404);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Sent_counter_counts_native_attempts_with_and_without_tracing(bool trace)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await using var provider = Provider(broker.Factory(), ["orders", "missing"]);
        var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
        long attempts = 0;
        using var meter = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, instrumentation) && instrument.Name == "messaging.client.sent.messages")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        meter.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref attempts, value));
        meter.Start();
        var tracing = provider.GetRequiredService<MessageTracing>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => trace && ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);
        var transport = provider.GetRequiredService<ITransport>();
        await transport.StartAsync(token);
        await transport.SendAsync(new("orders", new byte[] { 1 }), token);
        await transport.SendBatchAsync(new[] { new OutgoingMessage("orders", new byte[] { 2 }), new OutgoingMessage("orders", new byte[] { 3 }) }, token);
        await Assert.That(async () => await transport.SendAsync(new("missing", new byte[] { 4 }), token)).Throws<PublishException>();
        await Assert.That(attempts).IsEqualTo(4L);
        await Assert.That(async () => await transport.SendAsync(new("orders", default, orderingKey: new WireString("unsupported")), token)).Throws<NotSupportedException>();
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.That(async () => await transport.SendAsync(new("orders", default), cancelled.Token)).Throws<OperationCanceledException>();
        await Assert.That(async () => await transport.SendAsync(new("orders", default, options: new SendOptions().RabbitMQ(_ => throw new InvalidOperationException("Rejected before publish"))), token)).Throws<InvalidOperationException>();
        await Assert.That(attempts).IsEqualTo(4L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Native_publish_metrics_exclude_preparation(bool batch)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await using var provider = Provider(broker.Factory(), ["orders", "missing"], options => options.PublisherCount = 1);
        var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
        using var durations = new SendDurationCapture(instrumentation);
        long attempts = 0;
        using var meter = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, instrumentation) && instrument.Name == "messaging.client.sent.messages")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        meter.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref attempts, value));
        meter.Start();
        var transport = provider.GetRequiredService<ITransport>();
        await transport.StartAsync(token);

        var preparationError = new InvalidOperationException("Rejected before publish");
        var throwing = new SendOptions().RabbitMQ(_ => throw preparationError);
        await Assert.That(async () => await Send(new("orders", default, options: throwing), token))
            .Throws<InvalidOperationException>();
        await Assert.That(attempts).IsEqualTo(0L);
        await Assert.That(durations.Values).IsEmpty();

        using var cancelled = CancellationTokenSource.CreateLinkedTokenSource(token);
        var cancelling = new SendOptions().RabbitMQ(_ => cancelled.Cancel());
        var cancellation = await Assert.That(async () => await Send(new("orders", default, options: cancelling), cancelled.Token))
            .Throws<OperationCanceledException>();
        await Assert.That(cancellation!.CancellationToken).IsEqualTo(cancelled.Token);
        await Assert.That(attempts).IsEqualTo(0L);
        await Assert.That(durations.Values).IsEmpty();
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(0u);

        long preparedAt = 0;
        var slow = new SendOptions().RabbitMQ(_ =>
        {
            // Include a measured gap that the native duration must exclude.
            Thread.Sleep(100);
            preparedAt = Stopwatch.GetTimestamp();
        });
        await Send(new("orders", new byte[] { 42 }, options: slow), token);
        var sincePreparation = Stopwatch.GetElapsedTime(preparedAt).TotalSeconds;
        await Assert.That(preparedAt).IsGreaterThan(0L);
        await Assert.That(attempts).IsEqualTo(1L);
        var confirmed = durations.Values.Single();
        await Assert.That(confirmed.Seconds).IsGreaterThan(0d);
        await Assert.That(confirmed.Seconds).IsLessThanOrEqualTo(sincePreparation);
        await Assert.That(confirmed.Tags.ContainsKey("error.type")).IsFalse();
        await Assert.That((await channel.BasicGetAsync("orders", true, token))!.Body.Span[0]).IsEqualTo((byte)42);

        var returned = await Assert.That(async () => await Send(new("missing", default), token)).Throws<PublishException>();
        await Assert.That(returned!.IsReturn).IsTrue();
        await Assert.That(attempts).IsEqualTo(2L);
        await Assert.That(durations.Values.Count).IsEqualTo(2);
        var failed = durations.Values.Last();
        await Assert.That(failed.Seconds).IsGreaterThan(0d);
        await Assert.That(failed.Tags["error.type"]).IsEqualTo("_OTHER");

        ValueTask Send(OutgoingMessage message, CancellationToken cancellationToken)
        {
            return batch ? transport.SendBatchAsync(new[] { message }, cancellationToken) : transport.SendAsync(message, cancellationToken);
        }
    }

    [Test]
    public async Task Batch_propagates_ambient_context_and_starts_timing_only_subsequent_publishes()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        var queue = TestContext.Current!.Isolation.GetIsolatedName("ambient");
        await channel.QueueDeclareAsync(queue, true, false, false, cancellationToken: token);
        await using var provider = Provider(broker.Factory(), [queue]);
        var tracing = provider.GetRequiredService<MessageTracing>();
        tracing.Source.Dispose();
        var transport = provider.GetRequiredService<ITransport>();
        await transport.StartAsync(token);
        var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
        using var meter = new MeterListener();
        var observations = 0;
        meter.SetMeasurementEventCallback<double>((_, _, _, _) => Interlocked.Increment(ref observations));
        meter.Start();

        // The first publish has already entered RabbitMQ.Client when its activity starts.
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == RabbitMQActivitySource.PublisherSourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                options.Tags?.Any(tag => tag.Key == "messaging.destination.name" && Equals(tag.Value, queue)) == true
                    ? ActivitySamplingResult.AllDataAndRecorded : ActivitySamplingResult.None,
            ActivityStarted = span =>
            {
                if (Equals(span.GetTagItem("messaging.destination.name"), queue))
                {
                    meter.EnableMeasurementEvents(instrumentation.OperationDuration);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        using var parent = new Activity("request").SetIdFormat(ActivityIdFormat.W3C);
        parent.TraceStateString = "relayer=batch";
        parent.Start();
        await transport.SendBatchAsync(new[] { new OutgoingMessage(queue, default), new OutgoingMessage(queue, default) }, token);
        await Assert.That(observations).IsEqualTo(1);

        for (var i = 0; i < 2; i++)
        {
            var message = (await channel.BasicGetAsync(queue, true, token))!;
            await Assert.That(Header(message, "traceparent")).IsEqualTo(parent.Id);
            await Assert.That(Header(message, "tracestate")).IsEqualTo(parent.TraceStateString);
        }
    }

    [Test]
    public async Task Telemetry_uses_rabbitmq_destination_routing_tags_and_preserves_creation_context()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var native = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await native.CreateChannelAsync(cancellationToken: token);
        var queue = TestContext.Current!.Isolation.GetIsolatedName("orders");
        var missing = TestContext.Current!.Isolation.GetIsolatedName("missing");
        await channel.QueueDeclareAsync(queue, true, false, false, cancellationToken: token);
        await using var provider = Provider(broker.Factory(), [queue, missing]);
        var tracing = provider.GetRequiredService<MessageTracing>();
        var spans = new ConcurrentQueue<Activity>();
        var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
        var durations = new ConcurrentQueue<(double Seconds, bool Failed)>();
        using var meter = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, instrumentation) && instrument.Name == "messaging.client.operation.duration")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        meter.SetMeasurementEventCallback<double>((_, value, tags, _) =>
        {
            var failed = false;

            foreach (var tag in tags)
            {
                if (tag.Key == "error.type" && Equals(tag.Value, "_OTHER"))
                {
                    failed = true;
                }
            }

            durations.Enqueue((value, failed));
        });
        meter.Start();
        string? sampledRoutingKey = null;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source) || source.Name == RabbitMQActivitySource.PublisherSourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
            {
                if (options.Source == tracing.Source)
                {
                    sampledRoutingKey = options.Tags?.FirstOrDefault(tag => tag.Key == "messaging.rabbitmq.destination.routing_key").Value as string;
                }
                else if (options.Tags?.Any(tag => tag.Key == "messaging.destination.name" &&
                    (Equals(tag.Value, queue) || Equals(tag.Value, missing))) != true)
                {
                    return ActivitySamplingResult.None;
                }

                return ActivitySamplingResult.AllDataAndRecorded;
            },
            ActivityStopped = span =>
            {
                if (ReferenceEquals(span.Source, tracing.Source) || Equals(span.GetTagItem("messaging.destination.name"), queue) ||
                    Equals(span.GetTagItem("messaging.destination.name"), missing))
                {
                    spans.Enqueue(span);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        var transport = provider.GetRequiredService<ITransport>();
        await transport.StartAsync(token);
        const string Original = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        await transport.SendAsync(new(queue, new byte[] { 1 }, new KeyValuePair<string, WireString>[] { new("traceparent", new(Original)) }), token);
        var sent = (await channel.BasicGetAsync(queue, true, token))!;
        await Assert.That(Header(sent, "traceparent")).IsEqualTo(Original);
        var span = spans.Single(item => ReferenceEquals(item.Source, tracing.Source));
        await Assert.That(span.DisplayName).IsEqualTo($"send :{queue}");
        await Assert.That(span.Kind).IsEqualTo(ActivityKind.Client);
        await Assert.That(span.GetTagItem("messaging.system")).IsEqualTo("rabbitmq");
        await Assert.That(sampledRoutingKey).IsEqualTo(queue);
        await Assert.That(span.Links.Single().Context.TraceId.ToString()).IsEqualTo("0123456789abcdef0123456789abcdef");
        await transport.SendAsync(new(queue, new byte[] { 2 }), token);
        await Assert.That(spans.Count(item => ReferenceEquals(item.Source, tracing.Source))).IsEqualTo(2);
        await transport.SendBatchAsync(new[] { new OutgoingMessage(queue, new byte[] { 4 }), new OutgoingMessage(queue, new byte[] { 5 }) }, token);
        await Assert.That(spans.Count(item => ReferenceEquals(item.Source, tracing.Source))).IsEqualTo(4);
        await Assert.That(async () => await transport.SendAsync(new(missing, new byte[] { 3 }), token)).Throws<PublishException>();
        await Assert.That(durations.Count).IsEqualTo(5);
        await Assert.That(durations.Count(duration => duration.Failed)).IsEqualTo(1);
        await Assert.That(durations.All(duration => duration.Seconds > 0)).IsTrue();
        var publishes = spans.Where(item => item.Source.Name == RabbitMQActivitySource.PublisherSourceName).ToArray();
        await Assert.That(publishes.Length).IsEqualTo(5);

        foreach (var publish in publishes)
        {
            var parent = spans.Single(item => item.SpanId == publish.ParentSpanId);
            await Assert.That(parent.Source).IsSameReferenceAs(tracing.Source);
            await Assert.That(parent.TraceId).IsEqualTo(publish.TraceId);
            await Assert.That(publish.Status).IsEqualTo(parent.Status);
            await Assert.That(publish.Status).IsEqualTo(publish.OperationName == $"publish {missing}" ? ActivityStatusCode.Error : ActivityStatusCode.Unset);
        }

        await Assert.That(publishes.Single(item => item.Status == ActivityStatusCode.Error).GetTagItem("error.type"))
            .IsEqualTo(typeof(PublishReturnException).FullName);
        var failedSpan = spans.Last(item => ReferenceEquals(item.Source, tracing.Source));
        await Assert.That(failedSpan.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(failedSpan.GetTagItem("error.type")).IsEqualTo("_OTHER");
    }

    [Test]
    public async Task Shutdown_stops_admission_and_drains_a_borrowed_publisher_before_closing()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await using var provider = Provider(broker.Factory(), ["orders"], options => options.PublisherCount = 1);
        var transport = provider.GetRequiredService<ITransport>();
        await transport.StartAsync(token);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var send = Task.Run(async () => await transport.SendAsync(new("orders", new byte[] { 1 }, options: new SendOptions().RabbitMQ(_ =>
        {
            entered.SetResult();
            release.Wait(token);
        })), token), token);
        await entered.Task.WaitAsync(token);

        using (var waitingToken = new CancellationTokenSource())
        {
            var waiting = transport.SendAsync(new("orders", new byte[] { 2 }), waitingToken.Token);
            await Assert.That(waiting.IsCompleted).IsFalse();
            waitingToken.Cancel();
            await Assert.That(async () => await waiting).Throws<OperationCanceledException>();
        }

        var stop = transport.StopAsync(token);

        try
        {
            await Assert.That(stop.IsCompleted).IsFalse();
            await Assert.That(async () => await transport.SendAsync(new("orders", default), token)).Throws<InvalidOperationException>();
        }
        finally
        {
            release.Set();
        }

        await send;
        await stop;
        await Assert.That((await channel.QueueDeclarePassiveAsync("orders", token)).MessageCount).IsEqualTo(1u);
    }

    [Test]
    public async Task Batch_admits_before_confirms_and_drains_before_releasing_publisher_on_failure_or_cancellation()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        // This test changes the server-wide memory alarm, so it needs its own broker.
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token, dedicated: true);
        var factory = broker.Factory();
        await using var connection = await factory.CreateConnectionAsync(token);
        await using var reader = await connection.CreateChannelAsync(cancellationToken: token);
        await reader.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        var publisher = new RabbitMqPublisher(await connection.CreateChannelAsync(new(true, true), token));

        try
        {
            await using var transport = new RabbitMqNativeTransport("rabbit", new()
            {
                ConnectionFactory = factory
            }, ["orders"]);
            var publishers = Channel.CreateBounded<RabbitMqPublisher>(1);

            foreach (var outcome in new[] { "success", "preparation", "cancellation", "success" })
            {
                using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
                var prepared = 0;
                var messages = new OutgoingMessage[8];
                var lastPrepared = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                for (var i = 0; i < messages.Length; i++)
                {
                    var index = i;
                    var bytes = new byte[] { 0, (byte)i, 0 };
                    messages[i] = new("orders", bytes.AsMemory(1, 1),
                        new KeyValuePair<string, WireString>[] { new("id", new(bytes.AsMemory(1, 1))) },
                        options: new SendOptions().RabbitMQ(properties =>
                        {
                            Interlocked.Increment(ref prepared);
                            properties.Priority = (byte)index;

                            if (index != messages.Length - 1)
                            {
                                return;
                            }

                            lastPrepared.SetResult();

                            if (outcome == "preparation")
                            {
                                throw new InvalidOperationException("preparation failed");
                            }

                            if (outcome == "cancellation")
                            {
                                cancellation.Cancel();
                            }
                        }));
                }
                // The broker withholds confirmations while its memory alarm is active.
                await broker.CommandAsync(["rabbitmqctl", "set_vm_memory_high_watermark", "absolute", "1"], token);
                await publishers.Writer.WriteAsync(publisher, token);
                var batch = new RabbitMqSendPool().Rent().StartBatch(transport, messages, connection,
                    publishers, cancellation.Token, traceMessages: false);

                try
                {
                    await lastPrepared.Task.WaitAsync(token);
                    await Assert.That(prepared).IsEqualTo(messages.Length);

                    if (outcome != "cancellation")
                    {
                        await Assert.That(batch.IsCompleted).IsFalse();
                        await Assert.That(publishers.Reader.TryRead(out _)).IsFalse();
                    }
                }
                finally
                {
                    await broker.CommandAsync(["rabbitmqctl", "set_vm_memory_high_watermark", "0.6"], token);
                }

                if (outcome == "success")
                {
                    await batch;
                }
                else if (outcome == "preparation")
                {
                    await Assert.That(async () => await batch).Throws<InvalidOperationException>();
                }
                else
                {
                    await Assert.That(async () => await batch).Throws<OperationCanceledException>();
                }

                await Assert.That(publishers.Reader.TryRead(out var returned)).IsTrue();
                await Assert.That(ReferenceEquals(returned, publisher)).IsTrue();

                if (outcome == "success")
                {
                    for (var i = 0; i < messages.Length; i++)
                    {
                        var received = (await reader.BasicGetAsync("orders", true, token))!;
                        await Assert.That(received.Body.Span[0]).IsEqualTo((byte)i);
                        await Assert.That(received.BasicProperties.Priority).IsEqualTo((byte)i);
                        await Assert.That(((byte[])received.BasicProperties.Headers!["id"]!)[0]).IsEqualTo((byte)i);
                    }
                }

                await reader.QueuePurgeAsync("orders", token);
            }
        }
        finally
        {
            await publisher.Channel.DisposeAsync();
        }
    }

    [Test]
    [Arguments("missing")]
    [Arguments("full")]
    [Arguments("absent:key")]
    public async Task Batch_native_failures_are_reported_and_the_single_publisher_can_be_reused(string failedDestination)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        await using var reader = await connection.CreateChannelAsync(cancellationToken: token);
        await reader.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await reader.QueueDeclareAsync("full", true, false, false, new Dictionary<string, object?>
        {
            ["x-max-length"] = 1,
            ["x-overflow"] = "reject-publish"
        }, cancellationToken: token);
        await using var provider = Provider(broker.Factory(), ["orders", failedDestination], options => options.PublisherCount = 1);
        var transport = provider.GetRequiredService<ITransport>();
        await transport.StartAsync(token);

        if (failedDestination == "full")
        {
            await transport.SendAsync(new("full", new byte[] { 0 }), token);
        }

        var error = await Assert.That(async () => await transport.SendBatchAsync(new OutgoingMessage[]
        {
            new("orders", new byte[] { 1 }), new(failedDestination, new byte[] { 2 }), new("orders", new byte[] { 3 }),
        }, token)).Throws<Exception>();

        if (failedDestination != "absent:key")
        {
            await Assert.That(error is PublishException).IsTrue();
            await Assert.That(((PublishException)error!).IsReturn).IsEqualTo(failedDestination == "missing");
        }
        // A failed batch must drain and return its sole channel, recovering a protocol-closed one.
        await transport.SendBatchAsync(new OutgoingMessage[] { new("orders", new byte[] { 4 }) }, token);
        var bodies = new List<byte>();

        while (await reader.BasicGetAsync("orders", true, token) is { } received)
        {
            bodies.Add(received.Body.Span[0]);
        }

        await Assert.That(bodies.Count(value => value == 4)).IsEqualTo(1);
    }

    [Test]
    public async Task Late_publish_after_channel_close_waits_for_native_recovery()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var factory = broker.Factory();
        await using var readerConnection = await factory.CreateConnectionAsync(token);
        await using var reader = await readerConnection.CreateChannelAsync(cancellationToken: token);
        await reader.QueueDeclareAsync("orders", true, false, false, cancellationToken: token);
        await using var connection = await factory.CreateConnectionAsync(token);
        var publisher = new RabbitMqPublisher(await connection.CreateChannelAsync(new(true, true), token));
        var publishers = Channel.CreateBounded<RabbitMqPublisher>(1);
        await publishers.Writer.WriteAsync(publisher, token);
        await using var transport = new RabbitMqNativeTransport("rabbit", new()
        {
            ConnectionFactory = factory
        }, ["orders", "absent:key"]);
        var pool = new RabbitMqSendPool();
        var acknowledged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var serializing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var closed = new ManualResetEventSlim();
        using var late = new LateBody(serializing, closed, token);
        var shutdown = new TaskCompletionSource<ShutdownEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
        // Hold the receive loop on the first ack until the third publish passes the session's
        // open check. The missing exchange then closes the channel before the body is copied.
        publisher.Channel.BasicAcksAsync += (_, _) =>
        {
            acknowledged.TrySetResult();
            return serializing.Task.WaitAsync(token);
        };
        publisher.Channel.ChannelShutdownAsync += (_, _) =>
        {
            closed.Set();
            return Task.CompletedTask;
        };
        connection.ConnectionShutdownAsync += (_, reason) =>
        {
            shutdown.TrySetResult(reason);
            return Task.CompletedTask;
        };

        try
        {
            var first = publisher.Channel.BasicPublishAsync("", "orders", true, new BasicProperties(), new byte[] { 1 }, token);
            await acknowledged.Task.WaitAsync(token);
            await Assert.That(async () => await Send(new("absent:key", new byte[] { 2 }),
                new("orders", late.Body))).Throws<OperationInterruptedException>();
            await first;
            var reason = await shutdown.Task.WaitAsync(token);
            await Assert.That(reason.ReplyCode).IsEqualTo(Constants.ChannelError);

            await Send(new OutgoingMessage("orders", new byte[] { 4 }));
            await Assert.That((await reader.BasicGetAsync("orders", true, token))!.Body.Span[0]).IsEqualTo((byte)1);
            await Assert.That((await reader.BasicGetAsync("orders", true, token))!.Body.Span[0]).IsEqualTo((byte)4);
            await Assert.That(await reader.BasicGetAsync("orders", true, token)).IsNull();
        }
        finally
        {
            await publisher.Channel.DisposeAsync();
        }

        ValueTask Send(params OutgoingMessage[] batch)
        {
            return pool.Rent().StartBatch(transport, batch, connection, publishers, token, traceMessages: false);
        }
    }

    private sealed class LateBody(TaskCompletionSource serializing, ManualResetEventSlim closed, CancellationToken token)
        : System.Buffers.MemoryManager<byte>
    {
        private readonly byte[] _bytes = [3];

        internal ReadOnlyMemory<byte> Body => CreateMemory(1);

        public override Span<byte> GetSpan()
        {
            serializing.TrySetResult();
            closed.Wait(token);
            return _bytes;
        }

        public override System.Buffers.MemoryHandle Pin(int elementIndex = 0)
        {
            throw new NotSupportedException();
        }

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }

    private static string Header(BasicGetResult message, string name)
    {
        return Encoding.UTF8.GetString((byte[])message.BasicProperties.Headers![name]!);
    }

    private static ServiceProvider Provider(ConnectionFactory factory, string[] destinations,
        Action<RabbitMqTransportOptions>? configure = null, ScheduledOutbox? outbox = null)
    {
        var services = new ServiceCollection();
        Register(services, factory, destinations, configure, outbox);
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    private static void Register(IServiceCollection services, ConnectionFactory factory, string[] destinations,
        Action<RabbitMqTransportOptions>? configure, ScheduledOutbox? outbox, TopologyMode mode = TopologyMode.None)
    {
        if (outbox is not null)
        {
            services.AddScoped<IOutboxEnlistment>(_ => outbox);
        }

        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.RabbitMQ("rabbit", rabbit =>
            {
                rabbit.TopologyMode = mode;
                rabbit.Options.Configure(options =>
                {
                    options.ConnectionFactory = factory;
                    configure?.Invoke(options);
                });
                // Distinct message types keep the ordinary send API's one-route-per-type contract.
                rabbit.Send<Sample>(destinations[0]);

                if (destinations.Length > 1)
                {
                    rabbit.Send<Other>(destinations[1]);
                }

                if (destinations.Length > 2)
                {
                    rabbit.Send<Third>(destinations[2]);
                }
            });
        });
    }

    [Message("rabbitmq.send.sample")]
    public sealed record Sample(int Value);

    [Message("rabbitmq.send.other")]
    public sealed record Other;

    [Message("rabbitmq.send.third")]
    public sealed record Third;

    private sealed class ScheduledOutbox : IOutboxEnlistment
    {
        public bool IsActive => true;

        public bool SupportsScheduling => true;
        public DateTimeOffset? DeliverAt;
        public int Count;

        public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
        {
            DeliverAt = record.Message.DeliverAt;
            Count++;
            return ValueTask.CompletedTask;
        }
    }
}
