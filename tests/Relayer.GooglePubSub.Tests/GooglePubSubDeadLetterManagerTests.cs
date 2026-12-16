using System.Collections.Concurrent;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using TUnit.Assertions.Enums;

namespace Relayer.GooglePubSub.Tests;

public sealed class GooglePubSubDeadLetterManagerTests
{
    private const string Orders = "projects/test/topics/orders";
    private const string Dead = "projects/test/topics/orders-dead";
    private const string DeadSubscription = "projects/test/subscriptions/orders-dead";

    private static readonly Subscription s_dead = new()
    {
        Name = DeadSubscription,
        Topic = Dead
    };

    [Test]
    public async Task List_returns_the_declared_dead_letter_subscription_of_each_consumer()
    {
        await using var provider = Provider(new Subscriber(), null, [s_dead], ("orders", Orders, Dead), ("audit", Orders, Dead),
            ("billing", "projects/test/topics/billing", "projects/test/topics/billing-dead"));
        var manager = Manager(provider);

        await Assert.That(manager.List()).IsEquivalentTo(new[] { new DeadLetterSource(DeadSubscription, Orders) });
        await Assert.That(async () => await manager.PeekAsync("projects/test/subscriptions/billing-dead")).Throws<ArgumentException>()
            .WithMessageContaining("Declare a subscription on the consumer's dead-letter topic");
    }

    [Test]
    public async Task Several_subscriptions_on_one_dead_letter_topic_are_rejected()
    {
        await using var provider = Provider(new Subscriber(), null,
            [s_dead, new() { Name = DeadSubscription + "-2", Topic = Dead }], ("orders", Orders, Dead));

        await Assert.That(() => Manager(provider)).Throws<InvalidOperationException>()
            .WithMessageContaining("has several declared subscriptions");
    }

    [Test]
    public async Task An_ordered_dead_letter_subscription_is_rejected()
    {
        await using var provider = Provider(new Subscriber(), null,
            [new() { Name = DeadSubscription, Topic = Dead, EnableMessageOrdering = true }], ("orders", Orders, Dead));

        await Assert.That(() => Manager(provider)).Throws<InvalidOperationException>()
            .WithMessageContaining("without EnableMessageOrdering");
    }

    [Test]
    public async Task Two_source_topics_cannot_share_a_dead_letter_topic()
    {
        await using var provider = Provider(new Subscriber(), null, [s_dead],
            ("orders", Orders, Dead), ("billing", "projects/test/topics/billing", Dead));

        await Assert.That(() => Manager(provider)).Throws<InvalidOperationException>()
            .WithMessageContaining("has multiple redrive destinations");
    }

    [Test]
    public async Task A_source_topic_cannot_be_its_own_dead_letter_topic()
    {
        await using var provider = Provider(new Subscriber(), null, [], ("orders", Orders, Orders));

        await Assert.That(() => Manager(provider)).Throws<InvalidOperationException>()
            .WithMessageContaining("is both the source and the dead-letter topic");
    }

    [Test]
    public async Task Invalid_requests_fail_before_the_service_is_used()
    {
        var subscriber = new Subscriber("first");
        await using var provider = Provider(subscriber);
        var manager = Manager(provider);

        await Assert.That(async () => await manager.PeekAsync(DeadSubscription, 0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.RedriveAsync(DeadSubscription, maxMessages: 101)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.PurgeAsync(Dead)).Throws<ArgumentException>().WithMessageContaining(Dead);
        await Assert.That(async () => await manager.PeekAsync(DeadSubscription, cursor: "1")).Throws<ArgumentException>()
            .WithMessageContaining("Omit the cursor");
        await Assert.That(subscriber.Calls).IsEmpty();
    }

    [Test]
    public async Task Short_pulls_are_repeated_and_every_message_is_held_then_returned()
    {
        var subscriber = new Subscriber("first", "second");
        await using var provider = Provider(subscriber);

        var page = await Manager(provider).PeekAsync(DeadSubscription, 3);

        await Assert.That(page.Messages.Select(message => message.MessageId!)).IsEquivalentTo(["first", "second"], CollectionOrdering.Matching);
        await Assert.That(subscriber.Calls).IsEquivalentTo(
            ["pull 3", "hold first", "pull 2", "hold first,second", "pull 1", "release first,second"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task A_service_that_does_not_answer_fails_instead_of_looking_empty()
    {
        var subscriber = new Subscriber();
        await using var provider = Provider(subscriber);

        await Assert.That((await Manager(provider).PeekAsync(DeadSubscription)).Messages).IsEmpty();
        await Assert.That(subscriber.Calls).IsEquivalentTo(["pull 20", "pull now 20"], CollectionOrdering.Matching);

        subscriber.Unreachable = true;

        await Assert.That(async () => await Manager(provider).PeekAsync(DeadSubscription)).Throws<RpcException>();
        await Assert.That(async () => await Manager(provider).PurgeAsync(DeadSubscription)).Throws<RpcException>();
        // The caller cannot cancel a pull, so each one needs its own limit.
        await Assert.That(subscriber.PullLimits).Count().IsEqualTo(6);
        await Assert.That(subscriber.PullLimits).All(static limit => limit == TimeSpan.FromSeconds(3));
    }

    [Test]
    public async Task Receiving_stops_at_its_time_limit()
    {
        var clock = new Clock();
        var subscriber = new Subscriber("first", "second", "third")
        {
            OnPull = () => clock.Advance(TimeSpan.FromSeconds(15))
        };
        await using var provider = Provider(subscriber, clock);

        var page = await Manager(provider).PeekAsync(DeadSubscription);

        await Assert.That(page.Messages.Select(message => message.MessageId!)).IsEquivalentTo(["first", "second"], CollectionOrdering.Matching);
        await Assert.That(subscriber.Calls.Last()).IsEqualTo("release first,second");
    }

    [Test]
    public async Task Cancellation_during_a_pull_returns_the_pulled_messages()
    {
        using var cancellation = new CancellationTokenSource();
        var subscriber = new Subscriber("first")
        {
            OnPull = cancellation.Cancel
        };
        await using var provider = Provider(subscriber);

        await Assert.That(async () => await Manager(provider).PeekAsync(DeadSubscription, cancellationToken: cancellation.Token))
            .Throws<OperationCanceledException>();
        await Assert.That(subscriber.Calls.Last()).IsEqualTo("release first");
    }

    [Test]
    public async Task A_message_delivered_twice_is_examined_once_and_settled_with_its_newest_acknowledgement_id()
    {
        var subscriber = new Subscriber("first", "first");
        await using var provider = Provider(subscriber);
        var examined = 0;

        var count = await Manager(provider).RedriveAsync(DeadSubscription, _ => ++examined > 0);

        await Assert.That(count).IsEqualTo(1);
        await Assert.That(examined).IsEqualTo(1);
        await Assert.That(subscriber.Calls).IsEquivalentTo(
            ["pull 20", "hold first", "pull 19", "hold first#2", "publish first", "acknowledge first#2"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task A_slow_filter_extends_the_hold_of_every_waiting_message()
    {
        var clock = new Clock();
        var subscriber = new Subscriber("first", "second", "third");
        await using var provider = Provider(subscriber, clock);

        // Longer in total than one hold.
        var count = await Manager(provider).RedriveAsync(DeadSubscription, message =>
        {
            clock.Advance(TimeSpan.FromSeconds(30));
            return message.MessageId == "third";
        }, 3);

        await Assert.That(count).IsEqualTo(1);
        await Assert.That(subscriber.Calls.Skip(6)).IsEquivalentTo(
            ["hold first,second,third", "hold first,second,third", "hold first,second,third", "publish third", "acknowledge third", "release first,second"],
            CollectionOrdering.Matching);
    }

    [Test]
    public async Task A_message_whose_hold_has_ended_is_not_sent()
    {
        var clock = new Clock();
        var subscriber = new Subscriber("first");
        await using var provider = Provider(subscriber, clock);

        await Assert.That(async () => await Manager(provider).RedriveAsync(DeadSubscription, _ =>
        {
            clock.Advance(TimeSpan.FromSeconds(60));
            return true;
        }, 1)).Throws<InvalidOperationException>().WithMessageContaining("60 seconds for which Pub/Sub holds");
        // The hold has ended, so there is nothing to return.
        await Assert.That(subscriber.Calls).IsEquivalentTo(["pull 1", "hold first"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task A_failed_return_fails_a_peek_but_does_not_hide_an_earlier_error()
    {
        var subscriber = new Subscriber("first", "second")
        {
            FailRelease = true
        };
        await using var provider = Provider(subscriber);

        await Assert.That(async () => await Manager(provider).PeekAsync(DeadSubscription, 1)).Throws<InvalidOperationException>()
            .WithMessageContaining("available again within 60 seconds");
        await Assert.That(async () => await Manager(provider).RedriveAsync(DeadSubscription, _ => throw new FormatException("filter"), 1))
            .Throws<FormatException>();
    }

    [Test]
    public async Task A_failed_purge_returns_the_messages()
    {
        var subscriber = new Subscriber("first")
        {
            FailAcknowledge = true
        };
        await using var provider = Provider(subscriber);

        await Assert.That(async () => await Manager(provider).PurgeAsync(DeadSubscription, 1)).Throws<RpcException>();
        await Assert.That(subscriber.Calls).IsEquivalentTo(["pull 1", "hold first", "acknowledge first", "release first"], CollectionOrdering.Matching);
    }

    private static IDeadLetterManager Manager(ServiceProvider provider)
    {
        return provider.GetRequiredKeyedService<IDeadLetterManager>("events");
    }

    private static ServiceProvider Provider(Subscriber subscriber, TimeProvider? time = null)
    {
        return Provider(subscriber, time, [s_dead], ("orders", Orders, Dead));
    }

    private static ServiceProvider Provider(Subscriber subscriber, TimeProvider? time, Subscription[] deadSubscriptions,
        params (string Name, string Topic, string Dead)[] consumers)
    {
        var services = new ServiceCollection();

        if (time is not null)
        {
            services.AddSingleton(time);
        }

        services.AddSingleton(new PubSubControl());
        services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(PubSubJson.Default);
            relayer.GooglePubSub("events", transport =>
            {
                transport.Options.Configure(options =>
                {
                    options.Publisher = new Publisher(subscriber.Calls);
                    options.Subscriber = subscriber;
                    options.PublisherSettings = new()
                    {
                        EnableMessageOrdering = true
                    };

                    foreach (var topic in consumers.SelectMany(static item => new[] { item.Topic, item.Dead }).Distinct())
                    {
                        options.Topics.Add(TopicName.Parse(topic));
                    }

                    foreach (var (name, topic, dead) in consumers)
                    {
                        options.Subscriptions.Add(new()
                        {
                            Name = "projects/test/subscriptions/" + name,
                            Topic = topic,
                            // Startup requires a filter when the dead letters go to the same topic.
                            Filter = topic == dead ? "NOT attributes:relayer" : ""
                        });
                    }

                    foreach (var subscription in deadSubscriptions)
                    {
                        options.Subscriptions.Add(subscription);
                    }
                });

                foreach (var (name, _, dead) in consumers)
                {
                    transport.Consume("projects/test/subscriptions/" + name, consumer =>
                    {
                        consumer.Failures(new()
                        {
                            DeadLetterEndpoint = dead
                        });
                        consumer.Handler<PubSubHandler>();
                    });
                }
            });
        });
        return services.BuildServiceProvider();
    }

    private sealed class Clock : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp()
        {
            return _ticks;
        }

        internal void Advance(TimeSpan time)
        {
            _ticks += time.Ticks;
        }
    }

    private sealed class Publisher(ConcurrentQueue<string> calls) : PublisherServiceApiClient
    {
        public override Task<PublishResponse> PublishAsync(PublishRequest request, CallSettings? callSettings = null)
        {
            calls.Enqueue("publish " + request.Messages.Single().Data.ToStringUtf8());
            return Task.FromResult(new PublishResponse());
        }
    }

    // Returns one message per pull. The acknowledgement ID is the message ID, with a suffix for a repeated delivery.
    private sealed class Subscriber(params string[] ids) : SubscriberServiceApiClient
    {
        private readonly Queue<string> _ids = new(ids);
        private readonly Dictionary<string, int> _deliveries = [];

        internal ConcurrentQueue<string> Calls
        {
            get;
        } = new();

        internal ConcurrentQueue<TimeSpan?> PullLimits
        {
            get;
        } = new();

        internal Action? OnPull
        {
            get; init;
        }

        internal bool Unreachable
        {
            get; set;
        }

        internal bool FailRelease
        {
            get; init;
        }

        internal bool FailAcknowledge
        {
            get; init;
        }

        public override Task<PullResponse> PullAsync(PullRequest request, CallSettings? callSettings = null)
        {
#pragma warning disable CS0612, CS0618 // Records how the manager checks for an outage.
            var immediate = request.ReturnImmediately;
#pragma warning restore CS0612, CS0618
            Calls.Enqueue($"pull {(immediate ? "now " : "")}{request.MaxMessages}");
            PullLimits.Enqueue(callSettings?.Expiration?.Timeout);
            OnPull?.Invoke();

            if (_ids.TryDequeue(out var id))
            {
                var delivery = _deliveries[id] = _deliveries.GetValueOrDefault(id) + 1;
                return Task.FromResult(new PullResponse
                {
                    ReceivedMessages =
                    {
                        new ReceivedMessage
                        {
                            AckId = delivery == 1 ? id : $"{id}#{delivery}",
                            Message = new()
                            {
                                MessageId = id,
                                Data = ByteString.CopyFromUtf8(id)
                            }
                        }
                    }
                });
            }

            return immediate && !Unreachable ? Task.FromResult(new PullResponse())
                : Task.FromException<PullResponse>(new RpcException(new(StatusCode.DeadlineExceeded, "pull")));
        }

        public override Task ModifyAckDeadlineAsync(ModifyAckDeadlineRequest request, CallSettings? callSettings = null)
        {
            callSettings?.CancellationToken?.ThrowIfCancellationRequested();
            var release = request.AckDeadlineSeconds == 0;
            Calls.Enqueue((release ? "release " : "hold ") + string.Join(',', request.AckIds));
            return release && FailRelease ? Task.FromException(new RpcException(new(StatusCode.Unavailable, "release"))) : Task.CompletedTask;
        }

        public override Task AcknowledgeAsync(AcknowledgeRequest request, CallSettings? callSettings = null)
        {
            Calls.Enqueue("acknowledge " + string.Join(',', request.AckIds));
            return FailAcknowledge ? Task.FromException(new RpcException(new(StatusCode.Unavailable, "acknowledge"))) : Task.CompletedTask;
        }
    }
}
