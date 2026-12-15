using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.GooglePubSub.Tests;

public class GooglePubSubTests
{
    [Test]
    public async Task Native_binding_borrows_body_and_attributes()
    {
        byte[] body = [1, 2, 3];
        var message = new PubsubMessage { Data = UnsafeByteOperations.UnsafeWrap(body) };
        message.Attributes.Add("ce_type", "test;v=1");
        var delivery = new GooglePubSubDelivery(message, null!);
        body[0] = 9;
        await Assert.That(GooglePubSubBinding.GetBody(delivery).FirstSpan[0]).IsEqualTo((byte)9);
        await Assert.That(GooglePubSubBinding.TryGetHeader(delivery, "ce_type", out var value)).IsTrue();
        await Assert.That(value.Text).IsSameReferenceAs(message.Attributes["ce_type"]);
        await Assert.That(GooglePubSubBinding.GetDeliveryCount(delivery)).IsNull();
        message.Attributes["googclient_deliveryattempt"] = "3";
        await Assert.That(GooglePubSubBinding.GetDeliveryCount(delivery)).IsEqualTo(3);
        await Assert.That(GooglePubSubBinding.TryGetHeader(delivery, "missing", out _)).IsFalse();
    }

    [Test]
    public async Task Native_settlement_rejects_metadata_delay_and_dead_letter()
    {
        await Assert.That(GooglePubSubConsumer.Resolve(Disposition.Redeliver(TimeSpan.Zero))).IsEqualTo(SubscriberClient.Reply.Nack);
        await Assert.That(() => GooglePubSubConsumer.Resolve(Disposition.Redeliver(TimeSpan.Zero, new[] { new KeyValuePair<string, WireString>("error", new("value")) }))).Throws<NotSupportedException>();
        await Assert.That(() => GooglePubSubConsumer.Resolve(Disposition.Redeliver(TimeSpan.FromSeconds(1)))).Throws<NotSupportedException>();
        await Assert.That(() => GooglePubSubConsumer.Resolve(Disposition.DeadLettered(new("failure")))).Throws<NotSupportedException>();
    }

    [Test]
    public async Task Registration_rejects_missing_native_clients_before_connecting()
    {
        var services = new ServiceCollection();
        services.AddRelayer(relayer => relayer.GooglePubSub("events", _ =>
        {
        }));
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetRequiredService<ITransport>()).Throws<InvalidOperationException>().WithMessageContaining("prepared native");
    }

    [Test]
    public async Task Native_topology_rejects_unvalidated_entity_settings()
    {
        await Assert.That(() => GooglePubSubTopology.ValidateDeclaration(new() { Name = "projects/test/subscriptions/orders", Topic = "projects/test/topics/orders", PushConfig = new() { PushEndpoint = "https://example.com" } }))
            .Throws<NotSupportedException>().WithMessageContaining("pull subscriptions");
    }

    [Test]
    public async Task Native_nack_redelivers_unchanged_body_and_creation_attributes()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        using var calls = new PubSubRpcCapture(true);
        await using var lease = await PubSubFixture.CreateAsync(tracing, token, diagnostics: calls);
        var fixture = (PubSubFixture)lease;
        var redelivered = new TaskCompletionSource<PubsubMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        var count = 0;
        fixture.RegisterConsumer(async (incoming, cancellation) =>
        {
            bool first = Interlocked.Increment(ref count) == 1;
            await fixture.SettleAsync(incoming, first ? Disposition.Redeliver(TimeSpan.Zero) : Disposition.Complete, cancellation);

            if (!first)
            {
                redelivered.TrySetResult(incoming.Message.Clone());
            }

            return Disposition.SettledByHandler;
        });
        await fixture.Transport.StartAsync(token);
        var parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        await fixture.Transport.SendAsync(new(fixture.Destination, "payload"u8.ToArray(), new[] { new KeyValuePair<string, WireString>("traceparent", new(parent)) }), token);
        var actual = await redelivered.Task.WaitAsync(token);
        await fixture.Transport.StopAsync(token);
        await calls.CheckAsync(1, nacks: 1);
        fixture.AssertAcknowledgements(count - 1);
        await Assert.That(actual.Data.ToStringUtf8()).IsEqualTo("payload");
        await Assert.That(actual.Attributes["traceparent"]).IsEqualTo(parent);
        await Assert.That(count).IsGreaterThanOrEqualTo(2);
        var decisions = spans.Where(activity => activity.GetTagItem("messaging.operation.type") is "settle").ToArray();
        await Assert.That(decisions.Length).IsEqualTo(count);
        await Assert.That(decisions[0].DisplayName).IsEqualTo($"nack {fixture.Destination}");
        await Assert.That(decisions[0].GetTagItem("messaging.operation.name")).IsEqualTo("nack");
        await Assert.That(decisions[1].DisplayName).IsEqualTo($"ack {fixture.Destination}");
        await Assert.That(decisions[1].GetTagItem("messaging.operation.name")).IsEqualTo("ack");
    }

    [Test]
    [Arguments(System.Net.Sockets.SocketError.ConnectionReset, false)]
    [Arguments(System.Net.Sockets.SocketError.Success, false)]
    [Arguments(System.Net.Sockets.SocketError.Shutdown, false)]
    [Arguments(System.Net.Sockets.SocketError.ConnectionReset, true)]
    [Arguments(System.Net.Sockets.SocketError.Success, true)]
    [Arguments(System.Net.Sockets.SocketError.Shutdown, true)]
    public async Task Fatal_native_initial_write_recreates_application_without_replacing_subscription(System.Net.Sockets.SocketError socketError, bool reconnectWhileRunning)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await using var lease = await PubSubFixture.CreateAsync(tracing, token, useProxy: reconnectWhileRunning);
        var fixture = (PubSubFixture)lease;
        var delivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.RegisterConsumer((_, _) =>
        {
            delivered.TrySetResult();
            return new(Disposition.Complete);
        });
        // Success selects the HTTP/2 handshake failure; Shutdown is Unix EPIPE (broken pipe).
        var failure = socketError == System.Net.Sockets.SocketError.Success
            ? new System.Net.Http.HttpIOException(System.Net.Http.HttpRequestError.InvalidResponse,
                "An HTTP/2 connection could not be established because the server did not complete the HTTP/2 handshake.",
                new System.Net.Http.HttpIOException(System.Net.Http.HttpRequestError.ResponseEnded, "The response ended prematurely."))
            : new IOException("The request was aborted.",
                new System.Net.Sockets.SocketException((int)socketError));
        fixture.InjectInitialWriteFailure(failure);
        var original = fixture.Transport;

        if (reconnectWhileRunning)
        {
            await fixture.DisconnectBeforeStartAsync(token);
        }

        await original.StartAsync(token);
        await Assert.That(async () => await fixture.ConsumerCompletion.WaitAsync(token)).Throws<IOException>();

        if (!reconnectWhileRunning)
        {
            await Assert.That(fixture.IsExpectedOutageFailure(failure)).IsTrue();
        }

        await Assert.That(fixture.IsExpectedOutageFailure(new IOException("Unrelated failure"))).IsFalse();
        await Assert.That(fixture.IsExpectedOutageFailure(new System.Net.Http.HttpIOException(
            System.Net.Http.HttpRequestError.InvalidResponse, "A different connection failed."))).IsFalse();

        if (!reconnectWhileRunning)
        {
            await Assert.That(async () => await original.StopAsync(token)).Throws<AggregateException>();
        }

        await fixture.ReconnectAsync(token);
        await Assert.That(ReferenceEquals(original, fixture.Transport)).IsFalse();

        if (!reconnectWhileRunning)
        {
            await fixture.Transport.StartAsync(token);
        }

        await fixture.Transport.SendAsync(new(fixture.Destination, "recovered"u8.ToArray()), token);
        await delivered.Task.WaitAsync(token);
        await fixture.Transport.StopAsync(token);
    }

    [Test]
    [Arguments(null)]
    [Arguments(25)]
    public async Task Shutdown_drains_inflight_processing_before_native_acknowledgement(int? maxTotalAckExtensionSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await using var lease = await PubSubFixture.CreateAsync(tracing, token);
        var fixture = (PubSubFixture)lease;
        // The client's default stop timeout is this limit. At 30 seconds or less it would cancel running handlers at once.
        fixture.MaxTotalAckExtension = maxTotalAckExtensionSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null;
        var handlerToken = CancellationToken.None;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.RegisterConsumer(async (incoming, cancellation) =>
        {
            handlerToken = cancellation;
            entered.TrySetResult();
            await release.Task.WaitAsync(cancellation);

            if (incoming.Message.Data.ToStringUtf8() != "durable")
            {
                throw new InvalidOperationException("Borrowed body changed.");
            }

            return Disposition.Complete;
        });

        try
        {
            await fixture.Transport.StartAsync(token);
            await fixture.Transport.SendAsync(new(fixture.Destination, "durable"u8.ToArray()), token);
            await entered.Task.WaitAsync(token);
            var stopping = fixture.Transport.StopAsync(token);
            await Assert.That(handlerToken.IsCancellationRequested).IsFalse();
            await Assert.That(stopping.IsCompleted).IsFalse();
            release.TrySetResult();
            await stopping;
            fixture.AssertAcknowledgements(1);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Test]
    public async Task Shutdown_drains_later_subscription_while_first_handler_is_inflight()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await using var lease = await PubSubFixture.CreateAsync(tracing, token);
        var fixture = (PubSubFixture)lease;
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.RegisterConsumer(async (_, cancellation) =>
        {
            firstEntered.TrySetResult();
            await releaseFirst.Task.WaitAsync(cancellation);
            return Disposition.Complete;
        });

        var secondName = SubscriptionName.FromProjectSubscription(
            "relayer-test", TestContext.Current!.Isolation.GetIsolatedName("shutdown-second"));
        var subscriber = fixture.Broker.Subscriber;
        await subscriber.CreateSubscriptionAsync(new Subscription
        {
            SubscriptionName = secondName,
            Topic = fixture.Destination,
            AckDeadlineSeconds = 10
        }, token);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new GooglePubSubConsumer(
            () => new SubscriberClientImpl(secondName, [subscriber], new(), static () => Task.CompletedTask),
            tracing, fixture.Destination, fixture.Adapter, secondName.ToString());
        second.Receive = (_, _) =>
        {
            secondEntered.TrySetResult();
            return new(Disposition.Complete);
        };
        fixture.Adapter.Consumers.Add(second);

        Task? stopping = null;

        try
        {
            await fixture.Transport.StartAsync(token);
            await fixture.Transport.SendAsync(new(fixture.Destination, "in flight"u8.ToArray()), token);
            await Task.WhenAll(firstEntered.Task, secondEntered.Task).WaitAsync(token);

            stopping = fixture.Transport.StopAsync(token);
            await second.Completion.WaitAsync(TimeSpan.FromSeconds(15), token);
            await Assert.That(stopping.IsCompleted).IsFalse();
        }
        finally
        {
            releaseFirst.TrySetResult();

            if (stopping is not null)
            {
                await stopping;
            }
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Hosted_startup_retry_registers_one_configured_worker_per_subscription(bool cancelBeforeNativeStart)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        using var firstStart = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token);
        var token = deadline.Token;
        await using var broker = await PubSubBroker.StartAsync(token);
        var compositionAttempts = 0;
        var (host, topic, _) = CreateStartupHost(broker, consumer => consumer.ConfigurePipeline(_ =>
        {
            if (++compositionAttempts != 1)
            {
                return;
            }

            if (!cancelBeforeNativeStart)
            {
                throw new InvalidOperationException("Transient composition failure.");
            }

            firstStart.Cancel();
        }));
        await using var lifetime = (IAsyncDisposable)host;
        var transport = host.Services.GetRequiredKeyedService<GooglePubSubTransport>("events");

        if (cancelBeforeNativeStart)
        {
            await Assert.That(() => host.StartAsync(firstStart.Token)).Throws<OperationCanceledException>();
            await Assert.That(transport.Consumers.Count).IsEqualTo(2);
            await Assert.That(transport.Consumers.All(worker => worker.Completion.IsCompletedSuccessfully)).IsTrue();
        }
        else
        {
            await Assert.That(() => host.StartAsync(firstStart.Token)).Throws<InvalidOperationException>()
                .WithMessageContaining("Transient composition failure.");
            await Assert.That(transport.Consumers).IsEmpty();
        }

        var composed = transport.Consumers.ToArray();
        await host.StartAsync(token);
        await Assert.That(transport.Consumers.Count).IsEqualTo(2);
        await Assert.That(transport.Consumers.All(worker => worker.Receive is not null && !worker.Completion.IsCompleted)).IsTrue();
        await Assert.That(compositionAttempts).IsEqualTo(cancelBeforeNativeStart ? 1 : 2);

        if (cancelBeforeNativeStart)
        {
            await Assert.That(transport.Consumers[0]).IsSameReferenceAs(composed[0]);
            await Assert.That(transport.Consumers[1]).IsSameReferenceAs(composed[1]);
        }

        var message = new PubsubMessage { Data = ByteString.CopyFromUtf8("""{"Value":42}""") };
        message.Attributes.Add("ce-id", "after-startup-retry");
        message.Attributes.Add("ce-source", "/startup-retry");
        message.Attributes.Add("ce-specversion", "1.0");
        message.Attributes.Add("ce-type", "tests.pubsub.order;v=1");
        await broker.Publisher.PublishAsync(topic, [message], token);
        var handled = host.Services.GetRequiredService<PubSubControl>();
        await Assert.That(await handled.Values.Reader.ReadAsync(token)).IsEqualTo(42);
        await Assert.That(await handled.Values.Reader.ReadAsync(token)).IsEqualTo(42);

        await host.StopAsync(token);
    }

    [Test]
    public async Task Startup_waits_for_rollback_and_preserves_both_failures()
    {
        var services = new ServiceCollection();
        services.AddRelayer(relayer => relayer.GooglePubSub("events", transport =>
            transport.Options.Configure(options =>
            {
                options.Publisher = new UnusedPublisher();
                options.Subscriber = new UnusedSubscriber();
            })));
        await using var provider = services.BuildServiceProvider();
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var transport = provider.GetRequiredKeyedService<GooglePubSubTransport>("events");
        var startup = new InvalidOperationException("startup");
        var shutdown = new InvalidOperationException("shutdown");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = new RollbackSubscriber(Task.FromException(shutdown));
        var second = new RollbackSubscriber(release.Task);
        transport.Consumers.Add(new(() => first, tracing, "orders", transport));
        transport.Consumers.Add(new(() => second, tracing, "orders", transport));
        transport.Consumers.Add(new(() => throw startup, tracing, "orders", transport));

        var starting = transport.StartAsync(default);

        try
        {
            await Task.WhenAll(first.Stopping.Task, second.Stopping.Task).WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(starting.IsCompleted).IsFalse();
        }
        finally
        {
            release.TrySetResult();
        }

        var failure = await Assert.That(() => starting).Throws<AggregateException>();
        var errors = failure!.Flatten().InnerExceptions;
        await Assert.That(errors.Count).IsEqualTo(2);
        await Assert.That(errors[0]).IsSameReferenceAs(startup);
        await Assert.That(errors[1]).IsSameReferenceAs(shutdown);

        var disposal = await Assert.That(async () => await provider.DisposeAsync()).Throws<AggregateException>();
        await Assert.That(disposal!.Flatten().InnerExceptions.Single()).IsSameReferenceAs(shutdown);
    }

    private sealed class UnusedPublisher : PublisherServiceApiClient;

    private sealed class UnusedSubscriber : SubscriberServiceApiClient;

    private sealed class RollbackSubscriber(Task shutdown) : SubscriberClient
    {
        internal readonly TaskCompletionSource Stopping = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override Task StartAsync(Func<PubsubMessage, CancellationToken, Task<Reply>> handlerAsync)
        {
            return Task.CompletedTask;
        }

        public override Task StopAsync(ShutdownOptions shutdownOptions, CancellationToken cancellationToken = default)
        {
            Stopping.SetResult();
            return shutdown;
        }
    }

    [Test]
    public async Task Hosted_startup_failure_stops_earlier_subscribers()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        await using var broker = await PubSubBroker.StartAsync(token);
        var (host, topic, first) = CreateStartupHost(broker,
            consumer => consumer.Options.Settings.AckDeadline = TimeSpan.FromSeconds(1));
        await using var lifetime = (IAsyncDisposable)host;

        await Assert.That(() => host.StartAsync(token)).Throws<ArgumentOutOfRangeException>();
        var transport = host.Services.GetRequiredKeyedService<GooglePubSubTransport>("events");
        var workers = transport.Consumers.ToArray();
        await Assert.That(workers.Length).IsEqualTo(2);
        await Assert.That(workers[0].Completion.IsCompletedSuccessfully).IsTrue();

        await Assert.That(() => host.StartAsync(token)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(transport.Consumers.Count).IsEqualTo(2);
        await Assert.That(transport.Consumers[0]).IsSameReferenceAs(workers[0]);
        await Assert.That(transport.Consumers[1]).IsSameReferenceAs(workers[1]);
        await Assert.That(workers[0].Completion.IsCompletedSuccessfully).IsTrue();

        var message = new PubsubMessage { Data = ByteString.CopyFromUtf8("""{"Value":42}""") };
        message.Attributes.Add("ce-id", "after-startup-failure");
        message.Attributes.Add("ce-source", "/startup-rollback");
        message.Attributes.Add("ce-specversion", "1.0");
        message.Attributes.Add("ce-type", "tests.pubsub.order;v=1");
        var published = await broker.Publisher.PublishAsync(topic, [message], token);
        await host.StopAsync(token);

        var handled = host.Services.GetRequiredService<PubSubControl>();
        await Assert.That(handled.Values.Reader.TryRead(out _)).IsFalse();
        var pending = await broker.Subscriber.PullAsync(first, 1, token);
        await Assert.That(pending.ReceivedMessages.Single().Message.MessageId).IsEqualTo(published.MessageIds.Single());
    }

    private static (IHost Host, TopicName Topic, SubscriptionName First) CreateStartupHost(PubSubBroker broker,
        Action<ConsumerBuilder<GooglePubSubConsumerOptions>> configureSecond)
    {
        var name = TestContext.Current!.Isolation.GetIsolatedName("startup");
        var topic = TopicName.FromProjectTopic("relayer-test", name);
        var deadLetter = TopicName.FromProjectTopic("relayer-test", name + "-dead");
        var first = SubscriptionName.FromProjectSubscription("relayer-test", name + "-first");
        var second = SubscriptionName.FromProjectSubscription("relayer-test", name + "-second");
        SubscriptionName[] subscriptions = [first, second];
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<PubSubControl>();
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(PubSubJson.Default);
            relayer.GooglePubSub("events", transport =>
            {
                transport.TopologyMode = TopologyMode.Provision;
                transport.Options.Configure(options =>
                {
                    options.Publisher = broker.Publisher;
                    options.Subscriber = broker.Subscriber;
                    options.PublisherSettings.EnableMessageOrdering = true;
                    options.Topics.Add(topic);
                    options.Topics.Add(deadLetter);

                    foreach (var subscription in subscriptions)
                    {
                        options.Subscriptions.Add(new()
                        {
                            SubscriptionName = subscription,
                            TopicAsTopicName = topic
                        });
                    }
                });

                foreach (var subscription in subscriptions)
                {
                    transport.Consume(subscription.ToString(), consumer =>
                    {
                        consumer.Failures(new()
                        {
                            DeadLetterEndpoint = deadLetter.ToString()
                        });
                        consumer.Handler<PubSubHandler>();

                        if (subscription == second)
                        {
                            configureSecond(consumer);
                        }
                    });
                }
            });
        });
        return (builder.Build(), topic, first);
    }

    [Test]
    public async Task Hosted_stop_deadline_releases_caller_while_disposal_joins_native_cleanup()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        using var stopDeadline = new CancellationTokenSource();
        var token = timeout.Token;
        await using var broker = await PubSubBroker.StartAsync(token);
        var name = TestContext.Current!.Isolation.GetIsolatedName("shutdown-deadline");
        var topic = TopicName.FromProjectTopic("relayer-test", name);
        var subscription = SubscriptionName.FromProjectSubscription("relayer-test", name);
        var deadLetter = TopicName.FromProjectTopic("relayer-test", name + "-dead");
        var handler = new PubSubShutdownHandler();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(handler);
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(PubSubJson.Default);
            relayer.GooglePubSub("events", transport =>
            {
                transport.TopologyMode = TopologyMode.Provision;
                transport.Options.Configure(options =>
                {
                    options.Publisher = broker.Publisher;
                    options.Subscriber = broker.Subscriber;
                    options.PublisherSettings = new()
                    {
                        EnableMessageOrdering = true
                    };
                    options.Topics.Add(topic);
                    options.Topics.Add(deadLetter);
                    options.Subscriptions.Add(new()
                    {
                        SubscriptionName = subscription,
                        Topic = topic.ToString(),
                        AckDeadlineSeconds = 10
                    });
                });
                transport.Send<PubSubOrder>(topic.ToString());
                transport.Consume(subscription.ToString(), consumer =>
                {
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = deadLetter.ToString()
                    });
                    consumer.Handler<PubSubShutdownHandler>();
                });
            });
        });
        var host = builder.Build();
        var lifetime = (IAsyncDisposable)host;
        Task? disposal = null;
        Task completion;
        var stopReturned = false;

        try
        {
            await host.StartAsync(token);

            using (var scope = host.Services.CreateScope())
            {
                var sender = scope.ServiceProvider.GetRequiredService<ISender>();
                await sender.SendWithoutOutboxAsync(new PubSubOrder(42), cancellationToken: token);
            }

            await handler.Entered.Task.WaitAsync(token);
            completion = host.Services.GetRequiredKeyedService<GooglePubSubTransport>("events").Consumers.Single().Completion;
            var stopping = host.StopAsync(stopDeadline.Token);
            await stopDeadline.CancelAsync();
            await handler.Cancelled.Task.WaitAsync(token);

            stopReturned = await Task.WhenAny(stopping, Task.Delay(TimeSpan.FromSeconds(10), token)) == stopping;
            await Assert.That(stopReturned).IsTrue();
            var error = await Assert.ThrowsAsync<AggregateException>(() => stopping);
            await Assert.That(error?.InnerExceptions.Single()).IsAssignableTo<OperationCanceledException>();
            await Assert.That(completion.IsCompleted).IsFalse();

            disposal = lifetime.DisposeAsync().AsTask();
            await Assert.That(disposal.IsCompleted).IsFalse();
        }
        finally
        {
            handler.ReleaseCleanup.TrySetResult();

            try
            {
                await (disposal ?? lifetime.DisposeAsync().AsTask()).WaitAsync(token);
            }
            catch (AggregateException error) when (!stopReturned && error.InnerExceptions.SingleOrDefault() is OperationCanceledException)
            {
                // Preserve the original assertion if native disposal reports the same hard stop.
            }
        }

        await Assert.That(completion.IsCompleted).IsTrue();
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Hosted_pipeline_validates_ordering_and_copies_poison_before_ack(bool keyedRoute, bool orderedSubscription)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        await using var broker = await PubSubBroker.StartAsync(token);
        // The emulator is shared: name this test's topics and subscriptions uniquely.
        var name = TestContext.Current!.Isolation.GetIsolatedName("orders");
        var topic = "projects/relayer-test/topics/" + name;
        var subscription = "projects/relayer-test/subscriptions/" + name;
        var deadLetter = topic + "-dead";
        var deadSubscription = subscription + "-dead";
        var handled = new PubSubControl();
        using var host = CreateOrderHost(broker.Publisher, broker.Subscriber, handled, topic, subscription, keyedRoute, orderedSubscription);

        if (keyedRoute && !orderedSubscription)
        {
            await Assert.That(() => host.StartAsync(token)).Throws<OptionsValidationException>()
                .WithMessageContaining("OrderedByKey is unavailable");
            return;
        }

        await host.StartAsync(token);

        using (var scope = host.Services.CreateScope())
        {
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            await sender.SendWithoutOutboxAsync(new PubSubOrder(-1), static options => options.GooglePubSub(static message => message.OrderingKey = "external-key"), cancellationToken: token);
            await sender.SendWithoutOutboxAsync(new PubSubOrder(42), cancellationToken: token);
        }

        await Assert.That(await handled.Values.Reader.ReadAsync(token)).IsEqualTo(42);
        var poison = await ReadPoisonAsync(broker, deadSubscription, token);
        await Assert.That(poison.Data.ToStringUtf8()).Contains("-1");
        await Assert.That(poison.OrderingKey).IsEqualTo("external-key");
        await Assert.That(GooglePubSubBinding.TryGetHeader(new(poison, null!), FailureHeaders.History, out var history)).IsTrue();
        await Assert.That(history.ToString()).Contains("poison");
        await Assert.That(poison.Attributes.Values.All(value => System.Text.Encoding.UTF8.GetByteCount(value) <= 1024)).IsTrue();
        await Assert.That(poison.Attributes.ContainsKey("ce-type")).IsTrue();
        await host.StopAsync(token);
        var transport = host.Services.GetRequiredService<ITransport>();
        await Assert.That(transport.GetCapabilities(deadLetter).OrderedByKey).IsFalse();
        await Assert.That((await transport.ApplyTopologyAsync(TopologyMode.Provision, token)).Differences.Count).IsEqualTo(0);
        await Assert.That((await transport.ApplyTopologyAsync(TopologyMode.Validate, token)).Differences.Count).IsEqualTo(0);
        // Existing subscriptions are never rewritten to satisfy a changed declaration.
        var native = await broker.Subscriber.GetSubscriptionAsync(subscription, token);
        native.AckDeadlineSeconds = 20;
        await broker.Subscriber.UpdateSubscriptionAsync(new()
        {
            Subscription = native,
            UpdateMask = new()
            {
                Paths = { "ack_deadline_seconds" }
            }
        }, token);
        await Assert.That((await transport.ApplyTopologyAsync(TopologyMode.Provision, token)).Differences.Single()).Contains("AckDeadlineSeconds");
    }

    internal static async Task<PubsubMessage> ReadPoisonAsync(PubSubBroker broker, string deadSubscription, CancellationToken token)
    {
        var dead = await broker.Subscriber.PullAsync(deadSubscription, 1, token);

        while (dead.ReceivedMessages.Count == 0)
        {
            dead = await broker.Subscriber.PullAsync(deadSubscription, 1, token);
        }

        return dead.ReceivedMessages.Single().Message;
    }

    internal static IHost CreateOrderHost(PublisherServiceApiClient publisher, SubscriberServiceApiClient subscriber,
        PubSubControl handled, string topic, string subscription, bool keyedRoute, bool orderedSubscription)
    {
        var deadLetter = topic + "-dead";
        var deadSubscription = subscription + "-dead";
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(handled);
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(PubSubJson.Default);
            relayer.GooglePubSub("events", transport =>
            {
                transport.TopologyMode = TopologyMode.Provision;
                transport.Options.Configure(options =>
                {
                    options.Publisher = publisher;
                    options.Subscriber = subscriber;
                    options.PublisherSettings = new()
                    {
                        EnableMessageOrdering = true
                    };
                    options.Topics.Add(TopicName.Parse(topic));
                    options.Topics.Add(TopicName.Parse(deadLetter));
                    options.Subscriptions.Add(new()
                    {
                        Name = subscription,
                        Topic = topic,
                        EnableMessageOrdering = orderedSubscription,
                        AckDeadlineSeconds = 10
                    });
                    options.Subscriptions.Add(new()
                    {
                        Name = deadSubscription,
                        Topic = deadLetter,
                        AckDeadlineSeconds = 10
                    });
                });
                transport.Send<PubSubOrder>(topic, route =>
                {
                    if (keyedRoute)
                    {
                        route.OrderingKey(static order => order.Value);
                    }
                });

                transport.Consume(subscription, consumer =>
                {
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = deadLetter,
                        RetryDelays = new[] { TimeSpan.Zero },
                        Jitter = 0
                    });
                    consumer.Handler<PubSubHandler>();
                });
            });
        });
        return builder.Build();
    }
}

[Message("tests.pubsub.order")]
public sealed record PubSubOrder(int Value);

public sealed class PubSubControl
{
    internal Channel<int> Values
    {
        get;
    } = Channel.CreateUnbounded<int>();
}

public sealed class PubSubHandler(PubSubControl control) : IHandler<PubSubOrder>
{
    public ValueTask HandleAsync(PubSubOrder message, MessageContext context, CancellationToken cancellationToken)
    {
        if (message.Value < 0)
        {
            throw new InvalidOperationException("poison");
        }

        if (context.GooglePubSub().Message.Data.IsEmpty)
        {
            throw new InvalidOperationException("Native message is missing.");
        }

        control.Values.Writer.TryWrite(message.Value);
        return default;
    }
}

public sealed class PubSubShutdownHandler : IHandler<PubSubOrder>
{
    internal TaskCompletionSource Entered
    {
        get;
    } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal TaskCompletionSource Cancelled
    {
        get;
    } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal TaskCompletionSource ReleaseCleanup
    {
        get;
    } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public async ValueTask HandleAsync(PubSubOrder message, MessageContext context, CancellationToken cancellationToken)
    {
        using var registration = cancellationToken.Register(() => Cancelled.TrySetResult());
        Entered.TrySetResult();
        await Cancelled.Task;
        await ReleaseCleanup.Task;
        cancellationToken.ThrowIfCancellationRequested();
    }
}

[JsonSerializable(typeof(PubSubOrder))]
internal partial class PubSubJson : JsonSerializerContext;
