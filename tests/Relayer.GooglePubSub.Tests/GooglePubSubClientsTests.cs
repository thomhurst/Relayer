using System.Threading.Channels;
using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.Transports;

namespace Relayer.GooglePubSub.Tests;

public sealed class GooglePubSubClientsTests
{
    private static readonly string[] s_transports = ["orders", "billing"];

    [Test]
    public async Task Named_transports_resolve_their_own_native_clients()
    {
        var apis = s_transports.ToDictionary(static name => name, static _ => (Publisher: new UnusedPublisher(), Subscriber: new UnusedSubscriber()));
        await using var provider = CreateProvider(apis);

        foreach (var name in s_transports)
        {
            var clients = provider.GetRequiredKeyedService<IGooglePubSubClients>(name);

            await Assert.That(clients.PublisherApi).IsSameReferenceAs(apis[name].Publisher);
            await Assert.That(clients.SubscriberApi).IsSameReferenceAs(apis[name].Subscriber);
        }
    }

    [Test]
    public async Task Publisher_is_available_only_for_a_topic_that_its_transport_declares()
    {
        await using var provider = CreateProvider(
            s_transports.ToDictionary(static name => name, static _ => (new UnusedPublisher(), new UnusedSubscriber())));
        var clients = provider.GetRequiredKeyedService<IGooglePubSubClients>("orders");
        var topic = UnusedTopic("orders");
        var otherTopic = UnusedTopic("orders-archive");
        var undeclared = UnusedTopic("billing").ToString();

        var publisher = clients.PublisherFor(topic.ToString());

        await Assert.That(publisher.TopicName).IsEqualTo(topic);
        await Assert.That(clients.PublisherFor(topic.ToString())).IsSameReferenceAs(publisher);
        await Assert.That(clients.PublisherFor(otherTopic.ToString()).TopicName).IsEqualTo(otherTopic);
        await Assert.That(() => clients.PublisherFor(undeclared)).Throws<InvalidOperationException>()
            .WithMessageContaining($"Pub/Sub transport 'orders': undeclared topic '{undeclared}'");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Handler_receives_the_clients_of_its_consumers_transport(bool batch)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        await using var broker = await PubSubBroker.StartAsync(token);
        var isolated = TestContext.Current!.Isolation.GetIsolatedName("clients");
        var seen = new SeenClients();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(seen);
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(PubSubJson.Default);

            foreach (var name in s_transports)
            {
                AddConsumer(relayer, name, broker, $"{isolated}-{name}", batch);
            }
        });
        var host = builder.Build();
        await using var lifetime = (IAsyncDisposable)host;
        await host.StartAsync(token);

        // One message at a time, so each delivery belongs to a known transport.
        foreach (var name in s_transports)
        {
            var clients = host.Services.GetRequiredKeyedService<IGooglePubSubClients>(name);
            var topic = TopicName.FromProjectTopic("relayer-test", $"{isolated}-{name}").ToString();
            await clients.PublisherFor(topic).PublishAsync(PubSubCircuitApp.Message("""{"Value":1}""", ""));

            await Assert.That(await seen.Deliveries.Reader.ReadAsync(token)).IsSameReferenceAs(clients);
        }

        await host.StopAsync(token);
    }

    private static void AddConsumer(IRelayerBuilder relayer, string name, PubSubBroker broker, string entity, bool batch)
    {
        var topic = TopicName.FromProjectTopic("relayer-test", entity);
        var deadLetter = TopicName.FromProjectTopic("relayer-test", entity + "-dead");
        var subscription = SubscriptionName.FromProjectSubscription("relayer-test", entity);
        relayer.GooglePubSub(name, transport =>
        {
            transport.TopologyMode = TopologyMode.Provision;
            transport.Options.Configure(options =>
            {
                options.Publisher = broker.Publisher;
                options.Subscriber = broker.Subscriber;
                // Dead-letter copies require it.
                options.PublisherSettings.EnableMessageOrdering = true;
                options.Topics.Add(topic);
                options.Topics.Add(deadLetter);
                options.Subscriptions.Add(new()
                {
                    SubscriptionName = subscription,
                    TopicAsTopicName = topic
                });
            });
            transport.Consume(subscription.ToString(), consumer =>
            {
                consumer.Failures(new()
                {
                    DeadLetterEndpoint = deadLetter.ToString()
                });

                if (batch)
                {
                    consumer.Options.Settings.FlowControlSettings = new(2, null);
                    consumer.Batch(2, TimeSpan.Zero).Handler<ClientsBatchHandler>();
                }
                else
                {
                    consumer.Handler<ClientsHandler>();
                }
            });
        });
    }

    private static ServiceProvider CreateProvider(Dictionary<string, (UnusedPublisher Publisher, UnusedSubscriber Subscriber)> apis)
    {
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            foreach (var (name, api) in apis)
            {
                relayer.GooglePubSub(name, transport => transport.Options.Configure(options =>
                {
                    options.Publisher = api.Publisher;
                    options.Subscriber = api.Subscriber;
                    options.Topics.Add(UnusedTopic(name));
                    options.Topics.Add(UnusedTopic(name + "-archive"));
                }));
            }
        });
        return services.BuildServiceProvider();
    }

    private static TopicName UnusedTopic(string name)
    {
        return TopicName.FromProjectTopic("relayer-test", name);
    }

    private sealed class UnusedPublisher : PublisherServiceApiClient;

    private sealed class UnusedSubscriber : SubscriberServiceApiClient;
}

public sealed class SeenClients
{
    // Null when the delivery has no clients, so the test fails on it instead of waiting for its deadline.
    internal Channel<IGooglePubSubClients?> Deliveries
    {
        get;
    } = Channel.CreateUnbounded<IGooglePubSubClients?>();
}

public sealed class ClientsHandler(SeenClients seen) : IHandler<PubSubOrder>
{
    public ValueTask HandleAsync(PubSubOrder message, MessageContext context, CancellationToken cancellationToken)
    {
        seen.Deliveries.Writer.TryWrite(context.GooglePubSub().Clients);
        return default;
    }
}

public sealed class ClientsBatchHandler(SeenClients seen) : IBatchHandler<PubSubOrder>
{
    public ValueTask<BatchResult> HandleAsync(Batch<PubSubOrder> batch, CancellationToken cancellationToken)
    {
        seen.Deliveries.Writer.TryWrite(batch.Items[0].Context.GooglePubSub().Clients);
        return new(BatchResult.Success);
    }
}
