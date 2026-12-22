using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Threading.Channels;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Grpc.Net.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.GooglePubSub.Tests;

public sealed class GooglePubSubBatchHandlerTests
{
    // Longer than any test, so only a full batch or a stop ends the collection.
    private static readonly TimeSpan s_untilFull = TimeSpan.FromHours(1);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Full_batches_are_handled_and_acknowledged(bool ordered)
    {
        await using var app = await BatchApp.CreateAsync(consumer => consumer.Batch(3, s_untilFull), outstanding: 3, ordered: ordered);
        await app.PublishAsync((1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e"), (6, "f"));
        await app.StartAsync();

        var first = await app.NextAsync();
        var second = await app.NextAsync();
        await app.Host.StopAsync(app.Token);

        await Assert.That(first.Length).IsEqualTo(3);
        await Assert.That(second.Length).IsEqualTo(3);
        await Assert.That(first.Concat(second)).IsEquivalentTo(new[] { 1, 2, 3, 4, 5, 6 });
        await app.AssertSettledAsync(acknowledged: 6, returned: 0, deadLetters: 0);
    }

    [Test]
    [Arguments(0)]
    [Arguments(100)]
    public async Task Partial_batch_is_handled_when_the_wait_ends(int waitMilliseconds)
    {
        await using var app = await BatchApp.CreateAsync(consumer => consumer.Batch(10, TimeSpan.FromMilliseconds(waitMilliseconds)), outstanding: 10);
        await app.StartAsync();

        await app.PublishAsync((1, ""));
        await Assert.That(await app.NextAsync()).IsEquivalentTo(new[] { 1 });
        // The consumer waits for the next message after a partial batch.
        await app.PublishAsync((2, ""));
        await Assert.That(await app.NextAsync()).IsEquivalentTo(new[] { 2 });

        await app.Host.StopAsync(app.Token);
        await app.AssertSettledAsync(acknowledged: 2, returned: 0, deadLetters: 0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failed_item_is_retried_then_dead_lettered_without_failing_the_rest(bool ordered)
    {
        await using var app = await BatchApp.CreateAsync(
            consumer => consumer.Batch(3, s_untilFull), outstanding: 3, ordered: ordered, retries: [TimeSpan.Zero]);
        app.Control.Handle = static (batch, _) =>
        {
            foreach (var item in batch)
            {
                if (item.Message.Value == 2)
                {
                    item.Fail(new TimeoutException("dependency unavailable"));
                }
            }

            return default;
        };
        using var metrics = new MetricTotals(app.Subscription);
        await app.PublishAsync((1, "a"), (2, "b"), (3, "c"));
        await app.StartAsync();

        await Assert.That(await app.NextAsync()).IsEquivalentTo(new[] { 1, 2, 3 });
        await Assert.That(await app.NextAsync()).IsEquivalentTo(new[] { 2 });

        await app.Host.StopAsync(app.Token);
        await app.AssertSettledAsync(acknowledged: 3, returned: 0, deadLetters: 1);
        await Assert.That(metrics["relayer.dead_lettered"]).IsEqualTo(1);
        await Assert.That(metrics["messaging.client.consumed.messages"]).IsEqualTo(3);
        await Assert.That(metrics["relayer.retries"]).IsEqualTo(1);
        await Assert.That(metrics["messaging.process.duration"]).IsEqualTo(1);
    }

    [Test]
    public async Task Returned_item_is_delivered_again_and_the_rest_is_acknowledged()
    {
        await using var app = await BatchApp.CreateAsync(consumer => consumer.Batch(2, TimeSpan.FromSeconds(1)), outstanding: 2);
        var returned = false;
        app.Control.Handle = (batch, _) =>
        {
            foreach (var item in batch)
            {
                if (item.Message.Value == 2 && !returned)
                {
                    returned = true;
                    item.Context.Features.GetRequired<NativeMessage<GooglePubSubDelivery>>().Disposition = Disposition.Redeliver(TimeSpan.Zero);
                }
            }

            return default;
        };
        await app.PublishAsync((1, ""), (2, ""));
        await app.StartAsync();
        var handled = new List<int>();

        while (handled.Count < 3)
        {
            handled.AddRange(await app.NextAsync());
        }

        await app.Host.StopAsync(app.Token);
        await Assert.That(handled).IsEquivalentTo(new[] { 1, 2, 2 });
        await app.AssertSettledAsync(acknowledged: 2, returned: 1, deadLetters: 0);
    }

    [Test]
    public async Task Failed_dead_letter_copy_returns_the_batch_and_keeps_the_consumer_running()
    {
        await using var app = await BatchApp.CreateAsync(consumer => consumer.Batch(2, s_untilFull), outstanding: 2);
        var calls = 0;
        app.Control.Handle = (batch, _) =>
        {
            // Decided here, because the test sees a batch before this code runs.
            if (Interlocked.Increment(ref calls) == 1)
            {
                batch.Items[0].Fail(new InvalidOperationException("poison"));
            }

            return default;
        };
        await app.Broker.Publisher.DeleteTopicAsync(app.DeadLetterTopic, app.Token);
        await app.PublishAsync((1, ""), (2, ""));
        await app.StartAsync();

        await Assert.That(await app.NextAsync()).IsEquivalentTo(new[] { 1, 2 });
        await PubSubCircuitApp.WaitAsync(() => app.Calls.Acknowledged == 2, app.Token);

        await app.Host.StopAsync(app.Token);
        await Assert.That(app.Calls.Returned).IsGreaterThanOrEqualTo(2);
    }

    [Test]
    public async Task Messages_with_the_same_ordering_key_are_handled_in_order()
    {
        const int PerKey = 5;
        await using var app = await BatchApp.CreateAsync(
            consumer => consumer.Concurrency(2).Batch(2, TimeSpan.FromMilliseconds(50)), outstanding: 4, ordered: true);
        // Values 10..14 have key "1" and values 20..24 have key "2".
        await app.PublishAsync([.. Enumerable.Range(0, PerKey).SelectMany(static index => new[] { (10 + index, "1"), (20 + index, "2") })]);
        await app.StartAsync();
        var batches = new List<int[]>();

        while (batches.Sum(static batch => batch.Length) < PerKey * 2)
        {
            batches.Add(await app.NextAsync());
        }

        await app.Host.StopAsync(app.Token);
        // The native client holds the next message of a key until the previous one has its reply.
        await Assert.That(batches.All(static batch => batch.Select(static value => value / 10).Distinct().Count() == batch.Length)).IsTrue();
        var handled = batches.SelectMany(static batch => batch).ToArray();
        await Assert.That(handled.Where(static value => value < 20)).IsEquivalentTo(new[] { 10, 11, 12, 13, 14 }, CollectionOrdering.Matching);
        await Assert.That(handled.Where(static value => value >= 20)).IsEquivalentTo(new[] { 20, 21, 22, 23, 24 }, CollectionOrdering.Matching);
        await app.AssertSettledAsync(acknowledged: PerKey * 2, returned: 0, deadLetters: 0);
    }

    [Test]
    public async Task Stop_finishes_the_running_batch_and_returns_messages_that_no_handler_received()
    {
        await using var app = await BatchApp.CreateAsync(consumer => consumer.Concurrency(2).Batch(2, s_untilFull), outstanding: 4, trackHealth: true);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        app.Control.Handle = (_, _) => new(finish.Task);
        await app.StartAsync();
        await Assert.That(app.Consumer.GetHealthState()!.Value.IsIdle).IsTrue();
        await app.PublishAsync((1, ""), (2, ""));
        await Assert.That(await app.NextAsync()).IsEquivalentTo(new[] { 1, 2 });
        await Assert.That(app.Consumer.GetHealthState()!.Value.IsIdle).IsFalse();
        var waits = app.Clock.LongWaits;
        // The second worker collects message 3 and waits for another.
        await app.PublishAsync((3, ""));
        await PubSubCircuitApp.WaitAsync(() => app.Clock.LongWaits > waits, app.Token);

        var stop = app.Host.StopAsync(app.Token);
        // The message returns before the running batch ends.
        await PubSubCircuitApp.WaitAsync(() => app.Calls.Returned == 1, app.Token);
        await Assert.That(stop.IsCompleted).IsFalse();
        await Assert.That(app.Calls.Acknowledged).IsEqualTo(0);
        finish.SetResult();
        await stop;

        await Assert.That(app.Control.Batches.Reader.TryRead(out _)).IsFalse();
        await app.AssertSettledAsync(acknowledged: 2, returned: 1, deadLetters: 0);
        await Assert.That(app.Calls.ReturnedWhilePulling).IsEqualTo(0);
    }

    [Test]
    public async Task Stop_deadline_cancels_the_running_batch()
    {
        await using var app = await BatchApp.CreateAsync(consumer => consumer.Batch(2, s_untilFull), outstanding: 2);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        app.Control.Handle = async (_, token) =>
        {
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
            }
            finally
            {
                cancelled.TrySetResult();
            }
        };
        await app.PublishAsync((1, ""), (2, ""));
        await app.StartAsync();
        await app.NextAsync();

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(app.Token);
        deadline.CancelAfter(TimeSpan.FromMilliseconds(200));
        await Assert.That(async () => await app.Host.StopAsync(deadline.Token)).Throws<Exception>();

        await cancelled.Task.WaitAsync(app.Token);
        await Assert.That(app.Calls.Acknowledged).IsEqualTo(0);
    }

    [Test]
    public async Task Permanent_subscriber_failure_is_reported_while_a_batch_fills()
    {
        await using var app = await BatchApp.CreateAsync(consumer => consumer.Batch(2, s_untilFull), outstanding: 2);
        await app.StartAsync();
        await app.PublishAsync((1, ""));
        await PubSubCircuitApp.WaitAsync(() => app.Clock.LongWaits > 0, app.Token);

        app.Pulls.Fail();

        // The client reports the failure only after every open callback has its reply.
        await Assert.That(async () => await app.Consumer.Completion.WaitAsync(app.Token)).Throws<RpcException>();
        await Assert.That(app.Control.Batches.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Restarted_transport_handles_batches_again()
    {
        await using var app = await BatchApp.CreateAsync(consumer => consumer.Batch(2, s_untilFull), outstanding: 2);
        await app.StartAsync();
        await app.PublishAsync((1, ""));
        await PubSubCircuitApp.WaitAsync(() => app.Clock.LongWaits > 0, app.Token);

        await app.Transport.StopAsync(app.Token);
        await Assert.That(app.Calls.Returned).IsEqualTo(1);
        await app.Transport.StartAsync(app.Token);
        await app.PublishAsync((2, ""));

        await Assert.That(await app.NextAsync()).IsEquivalentTo(new[] { 1, 2 });
        await app.Host.StopAsync(app.Token);
        await app.AssertSettledAsync(acknowledged: 2, returned: 1, deadLetters: 0);
    }

    [Test]
    [Arguments(1, 2)]
    [Arguments(2, 3)]
    public async Task Batch_handler_is_accepted_when_flow_control_equals_the_batch_size_times_concurrency(int concurrency, int size)
    {
        var transport = Resolve(consumer =>
        {
            consumer.Options.Settings.FlowControlSettings = new(size * concurrency, null);
            consumer.Concurrency(concurrency).Batch(size, TimeSpan.Zero).Handler<PubSubBatchHandler>();
        });
        await Assert.That(transport.Name).IsEqualTo("events");
    }

    [Test]
    public async Task Unsupported_batch_configurations_fail_at_startup_and_name_the_fix()
    {
        await Assert.That(() => Resolve(static consumer => consumer.Handler<PubSubBatchHandler>()))
            .Throws<InvalidOperationException>().WithMessageContaining("Add Batch(maxSize, maxWait)");
        await Assert.That(() => Resolve(static consumer => consumer.Batch(2, TimeSpan.Zero).Handler<PubSubHandler>()))
            .Throws<InvalidOperationException>().WithMessageContaining("Batch requires exactly one IBatchHandler<TMessage>");
        await Assert.That(() => Resolve(static consumer => consumer.Batch(2, TimeSpan.Zero).Handler<PubSubBatchHandler>()))
            .Throws<InvalidOperationException>().WithMessageContaining("MaxOutstandingElementCount to 2");

        foreach (var outstanding in new[] { 2, 3, 5, 7 })
        {
            await Assert.That(() => Resolve(consumer =>
            {
                consumer.Options.Settings.FlowControlSettings = new(outstanding, null);
                consumer.Concurrency(2).Batch(3, TimeSpan.Zero).Handler<PubSubBatchHandler>();
            })).Throws<InvalidOperationException>().WithMessageContaining("MaxOutstandingElementCount to 6");
        }

        await Assert.That(() => Resolve(static consumer => consumer.Concurrency(100_000).Batch(100_000, TimeSpan.Zero).Handler<PubSubBatchHandler>()))
            .Throws<InvalidOperationException>().WithMessageContaining("lower the batch size or Concurrency");
        await Assert.That(() => Resolve(static consumer =>
        {
            consumer.Options.CircuitBreaker = new();
            consumer.Options.Settings.FlowControlSettings = new(2, null);
            consumer.Batch(2, TimeSpan.Zero).Handler<PubSubBatchHandler>();
        })).Throws<NotSupportedException>().WithMessageContaining("remove CircuitBreaker or use IHandler<TMessage> without Batch");
    }

    // Fails the open pull streams as a permanent service error does.
    private sealed class PullFailure : Interceptor
    {
        private readonly TaskCompletionSource _failure = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal void Fail()
        {
            _failure.SetException(new RpcException(new(StatusCode.PermissionDenied, "denied")));
        }

        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
            ClientInterceptorContext<TRequest, TResponse> context, AsyncDuplexStreamingCallContinuation<TRequest, TResponse> continuation)
        {
            var call = continuation(context);
            return new(call.RequestStream, new Reader<TResponse>(call.ResponseStream, _failure.Task), call.ResponseHeadersAsync, call.GetStatus, call.GetTrailers, call.Dispose);
        }

        private sealed class Reader<T>(IAsyncStreamReader<T> native, Task failure) : IAsyncStreamReader<T>
        {
            public T Current => native.Current;

            public async Task<bool> MoveNext(CancellationToken cancellationToken)
            {
                var next = native.MoveNext(cancellationToken);
                await await Task.WhenAny(next, failure);
                return await next;
            }
        }
    }

    // Counts the waits for a full batch. Real time drives every timer.
    private sealed class WaitClock : TimeProvider
    {
        private int _longWaits;

        internal int LongWaits => Volatile.Read(ref _longWaits);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            return new Timer(this, base.CreateTimer(callback, state, dueTime, period));
        }

        private sealed class Timer(WaitClock owner, ITimer native) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                if (dueTime > s_untilFull / 2)
                {
                    Interlocked.Increment(ref owner._longWaits);
                }

                return native.Change(dueTime, period);
            }

            public void Dispose()
            {
                native.Dispose();
            }

            public ValueTask DisposeAsync()
            {
                return native.DisposeAsync();
            }
        }
    }

    // The sum of each counter, and the number of recorded durations.
    private sealed class MetricTotals : IDisposable
    {
        private readonly MeterListener _listener = new();
        private readonly ConcurrentDictionary<string, long> _totals = new();

        internal MetricTotals(string subscription)
        {
            _listener.InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Name is "relayer.dead_lettered" or "relayer.retries" or "messaging.client.consumed.messages" or "messaging.process.duration")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Add(instrument, value, tags));
            _listener.SetMeasurementEventCallback<double>((instrument, _, tags, _) => Add(instrument, 1, tags));
            _listener.Start();

            void Add(Instrument instrument, long value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
            {
                foreach (var tag in tags)
                {
                    // Parallel tests use the same instrument names.
                    if (Equals(tag.Value, subscription))
                    {
                        _totals.AddOrUpdate(instrument.Name, value, (_, total) => total + value);
                        return;
                    }
                }
            }
        }

        internal long this[string instrument]
        {
            get
            {
                return _totals.GetValueOrDefault(instrument);
            }
        }

        public void Dispose()
        {
            _listener.Dispose();
        }
    }

    // One batch consumer against the session's emulator.
    private sealed class BatchApp : IAsyncDisposable
    {
        private readonly CancellationTokenSource _timeout = new(TimeSpan.FromMinutes(2));

        internal required PubSubBroker Broker
        {
            get; init;
        }

        internal required IHost Host
        {
            get; init;
        }

        internal required string Topic
        {
            get; init;
        }

        internal string DeadLetterTopic => Topic + "-dead";

        internal string Subscription => Topic.Replace("/topics/", "/subscriptions/", StringComparison.Ordinal);

        internal required PubSubBatchControl Control
        {
            get; init;
        }

        internal required PubSubCircuitCalls Calls
        {
            get; init;
        }

        internal required PullFailure Pulls
        {
            get; init;
        }

        internal required WaitClock Clock
        {
            get; init;
        }

        internal CancellationToken Token => _timeout.Token;

        internal GooglePubSubTransport Transport => Host.Services.GetRequiredKeyedService<GooglePubSubTransport>("events");

        internal GooglePubSubConsumer Consumer => Transport.Consumers.Single();

        // Creates the topology, so a test can publish before the consumer starts.
        internal static async Task<BatchApp> CreateAsync(Action<ConsumerBuilder<GooglePubSubConsumerOptions>> configure, int outstanding,
            bool ordered = false, TimeSpan[]? retries = null, bool trackHealth = false)
        {
            using var startup = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            var broker = await PubSubBroker.StartAsync(startup.Token);
            var topic = TopicName.FromProjectTopic("relayer-test", TestContext.Current!.Isolation.GetIsolatedName("batch"));
            var control = new PubSubBatchControl();
            var calls = new PubSubCircuitCalls();
            var pulls = new PullFailure();
            var clock = new WaitClock();
            var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();
            // The host must stay up after a subscriber failure, so that the test can observe it.
            builder.Services.Configure<HostOptions>(static options => options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore);
            builder.Services.AddSingleton(control);
            builder.Services.AddSingleton<TimeProvider>(clock);
            var subscriber = new SubscriberServiceApiClientImpl(
                new Subscriber.SubscriberClient(broker.Invoker.Intercept(calls).Intercept(pulls)), null, null);
            builder.Services.AddRelayer(relayer =>
                    Configure(relayer, topic.ToString(), broker.Publisher, subscriber, consumer =>
                    {
                        consumer.Options.Settings = new()
                        {
                            FlowControlSettings = new(outstanding, null)
                        };
                        configure(consumer);
                        consumer.Failures(new()
                        {
                            DeadLetterEndpoint = topic + "-dead",
                            RetryDelays = retries ?? []
                        });
                        consumer.Handler<PubSubBatchHandler>();
                    }, ordered));
            var app = new BatchApp
            {
                Broker = broker,
                Host = builder.Build(),
                Topic = topic.ToString(),
                Control = control,
                Calls = calls,
                Pulls = pulls,
                Clock = clock,
            };
            app.Transport.HealthTracking = trackHealth;
            await app.Transport.ApplyTopologyAsync(TopologyMode.Provision, startup.Token);
            return app;
        }

        internal Task StartAsync()
        {
            return Host.StartAsync(Token);
        }

        internal async Task PublishAsync(params (int Value, string Key)[] messages)
        {
            // One publish request accepts one ordering key.
            foreach (var key in messages.GroupBy(static message => message.Key))
            {
                await Broker.Publisher.PublishAsync(Topic,
                    key.Select(static message => PubSubCircuitApp.Message($$"""{"Value":{{message.Value}}}""", message.Key)), Token);
            }
        }

        internal Task<int[]> NextAsync()
        {
            return Control.Batches.Reader.ReadAsync(Token).AsTask();
        }

        // Call after a stop, which waits for the settlement calls.
        internal async Task AssertSettledAsync(int acknowledged, int returned, int deadLetters)
        {
            await Assert.That(Calls.Acknowledged).IsEqualTo(acknowledged);
            await Assert.That(Calls.Returned).IsEqualTo(returned);
#pragma warning disable CS0612, CS0618 // An empty subscription must answer at once.
            var response = await Broker.Subscriber.PullAsync(new PullRequest
            {
                Subscription = Subscription + "-dead",
                MaxMessages = 100,
                ReturnImmediately = true
            }, Token);
#pragma warning restore CS0612, CS0618
            await Assert.That(response.ReceivedMessages.Count).IsEqualTo(deadLetters);
        }

        public async ValueTask DisposeAsync()
        {
            // The host's services are unavailable after disposal.
            var consumers = Transport.Consumers;

            try
            {
                await ((IAsyncDisposable)Host).DisposeAsync();
            }
            catch (Exception) when (consumers.Any(static consumer => consumer.Completion is { IsCompleted: true, IsCompletedSuccessfully: false }))
            {
                // The test already asserted the subscriber's failure, which disposal reports again.
            }
            finally
            {
                await Broker.DisposeAsync();
                _timeout.Dispose();
            }
        }
    }

    private static ITransport Resolve(Action<ConsumerBuilder<GooglePubSubConsumerOptions>> configure)
    {
        // Validation makes no call, so nothing listens at this address.
        var channel = GrpcChannel.ForAddress("http://127.0.0.1:1");
        var services = new ServiceCollection();
        services.AddSingleton<PubSubBatchControl>();
        services.AddSingleton<PubSubControl>();
        const string Topic = "projects/relayer-test/topics/validation";
        services.AddRelayer(relayer => Configure(relayer, Topic, new PublisherServiceApiClientImpl(new Publisher.PublisherClient(channel), null, null), new SubscriberServiceApiClientImpl(new Subscriber.SubscriberClient(channel), null, null), consumer =>
        {
            consumer.Failures(new()
            {
                DeadLetterEndpoint = Topic + "-dead"
            });
            configure(consumer);
        }));
        return services.BuildServiceProvider().GetRequiredService<ITransport>();
    }

    private static void Configure(IRelayerBuilder relayer, string topic, PublisherServiceApiClient publisher, SubscriberServiceApiClient subscriber,
        Action<ConsumerBuilder<GooglePubSubConsumerOptions>> configure, bool ordered = false)
    {
        relayer.AddMessageTypesFromThisAssembly();
        relayer.UseJsonSerializer(PubSubJson.Default);
        relayer.GooglePubSub("events", transport =>
        {
            var subscription = topic.Replace("/topics/", "/subscriptions/", StringComparison.Ordinal);
            transport.TopologyMode = TopologyMode.None;
            transport.Options.Configure(options =>
            {
                options.Publisher = publisher;
                options.Subscriber = subscriber;
                options.PublisherSettings.EnableMessageOrdering = true;
                options.Topics.Add(TopicName.Parse(topic));
                options.Topics.Add(TopicName.Parse(topic + "-dead"));
                options.Subscriptions.Add(new()
                {
                    Name = subscription,
                    Topic = topic,
                    EnableMessageOrdering = ordered,
                    AckDeadlineSeconds = 60
                });
                options.Subscriptions.Add(new()
                {
                    Name = subscription + "-dead",
                    Topic = topic + "-dead"
                });
            });
            transport.Consume(subscription, configure);
        });
    }
}

public sealed class PubSubBatchControl
{
    internal Channel<int[]> Batches
    {
        get;
    } = Channel.CreateUnbounded<int[]>();

    internal Func<Batch<PubSubOrder>, CancellationToken, ValueTask> Handle
    {
        get; set;
    } = static (_, _) => default;
}

public sealed class PubSubBatchHandler(PubSubBatchControl control) : IBatchHandler<PubSubOrder>
{
    public async ValueTask<BatchResult> HandleAsync(Batch<PubSubOrder> batch, CancellationToken cancellationToken)
    {
        control.Batches.Writer.TryWrite(batch.Items.Select(static item => item.Message.Value).ToArray());
        await control.Handle(batch, cancellationToken);
        return BatchResult.Success;
    }
}
