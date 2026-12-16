using System.Net.Http.Json;
using System.Text.Json;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.AspNetCore;
using Encoding = System.Text.Encoding;

namespace Relayer.GooglePubSub.Tests;

public sealed class GooglePubSubDeadLetterTests
{
    [Test]
    [Arguments("")]
    [Arguments("key")]
    public async Task Peek_returns_each_message_once_and_makes_all_of_them_available_again(string key)
    {
        await using var fixture = await Fixture.StartAsync(key);
        await fixture.PublishDeadAsync("first", "second", "third");

        var page = await fixture.Manager.PeekAsync(fixture.DeadSubscription, 2, cancellationToken: fixture.Token);

        await Assert.That(page.Messages.Count).IsEqualTo(2);
        await Assert.That(Bodies(page).Distinct().Count()).IsEqualTo(2);
        await Assert.That(page.NextCursor).IsNull();
        await Assert.That(page.Messages[0].Features.GetRequired<PubsubMessage>().Attributes["ce-id"]).IsEqualTo(Bodies(page)[0]);
        await fixture.AssertDeadLettersAsync("first", "second", "third");
        await fixture.AssertDeadLettersAsync("first", "second", "third");
    }

    [Test]
    [Arguments("")]
    [Arguments("key")]
    public async Task Redrive_moves_matching_messages_and_keeps_their_content(string key)
    {
        await using var fixture = await Fixture.StartAsync(key);
        await fixture.PublishDeadAsync("first", "second", "third");

        var count = await fixture.Manager.RedriveAsync(fixture.DeadSubscription,
            message => message.Features.GetRequired<PubsubMessage>().Attributes["ce-id"] == "second", cancellationToken: fixture.Token);

        await Assert.That(count).IsEqualTo(1);
        var redriven = await GooglePubSubTests.ReadPoisonAsync(fixture.Broker, fixture.Subscription, fixture.Token);
        await Assert.That(redriven.Data.ToStringUtf8()).IsEqualTo("second");
        await Assert.That(redriven.OrderingKey).IsEqualTo(key);
        await Assert.That(redriven.Attributes.Count).IsEqualTo(2);
        await Assert.That(redriven.Attributes["ce-id"]).IsEqualTo("second");
        await Assert.That(redriven.Attributes["application"]).IsEqualTo("value");
        await fixture.AssertDeadLettersAsync("first", "third");
    }

    [Test]
    [Arguments("")]
    [Arguments("key")]
    public async Task Failed_redrive_leaves_the_messages_available(string key)
    {
        await using var fixture = await Fixture.StartAsync(key);
        await fixture.PublishDeadAsync("first", "second");

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.DeadSubscription,
            _ => throw new FormatException("filter"), cancellationToken: fixture.Token)).Throws<FormatException>();
        await fixture.AssertDeadLettersAsync("first", "second");

        using var cancellation = new CancellationTokenSource();
        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.DeadSubscription, _ =>
        {
            cancellation.Cancel();
            return true;
        }, cancellationToken: cancellation.Token)).Throws<OperationCanceledException>();
        await fixture.AssertDeadLettersAsync("first", "second");

        await fixture.Broker.Publisher.DeleteTopicAsync(fixture.Topic, fixture.Token);
        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.DeadSubscription, cancellationToken: fixture.Token))
            .Throws<RpcException>();
        await fixture.AssertDeadLettersAsync("first", "second");
    }

    [Test]
    [Arguments("")]
    [Arguments("key")]
    public async Task Filter_without_a_match_examines_each_message_at_most_once(string key)
    {
        await using var fixture = await Fixture.StartAsync(key);
        await fixture.PublishDeadAsync("first", "second", "third");
        var examined = new List<string>();

        var count = await fixture.Manager.RedriveAsync(fixture.DeadSubscription, message =>
        {
            examined.Add(Encoding.UTF8.GetString(message.Body.Span));
            return false;
        }, 100, fixture.Token);

        await Assert.That(count).IsEqualTo(0);
        await Assert.That(examined.ToArray()).IsEquivalentTo(new[] { "first", "second", "third" });
        await fixture.AssertDeadLettersAsync("first", "second", "third");
    }

    [Test]
    [Arguments("")]
    [Arguments("key")]
    public async Task Purge_removes_at_most_the_requested_number(string key)
    {
        await using var fixture = await Fixture.StartAsync(key);
        await fixture.PublishDeadAsync("first", "second", "third");

        await Assert.That(await fixture.Manager.PurgeAsync(fixture.DeadSubscription, 2, fixture.Token)).IsEqualTo(2);
        await Assert.That(await fixture.Manager.PurgeAsync(fixture.DeadSubscription, 2, fixture.Token)).IsEqualTo(1);
        await Assert.That(await fixture.Manager.PurgeAsync(fixture.DeadSubscription, 2, fixture.Token)).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Http_endpoints_redrive_a_failed_message_to_its_handler(bool ordered)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await PubSubBroker.StartAsync(token);
        var name = TestContext.Current!.Isolation.GetIsolatedName("redrive-http");
        var topic = "projects/relayer-test/topics/" + name;
        var subscription = "projects/relayer-test/subscriptions/" + name;
        var dead = subscription + "-dead";
        using var host = GooglePubSubTests.CreateOrderHost(broker.Publisher, broker.Subscriber, new(), topic, subscription,
            keyedRoute: ordered, orderedSubscription: ordered);
        await host.StartAsync(token);

        using (var scope = host.Services.CreateScope())
        {
            // The handler rejects negative values.
            await scope.ServiceProvider.GetRequiredService<ISender>().SendWithoutOutboxAsync(new PubSubOrder(-1), cancellationToken: token);
        }

        var web = WebApplication.CreateBuilder();
        web.WebHost.UseTestServer();
        web.Services.AddKeyedSingleton("events", host.Services.GetRequiredKeyedService<IDeadLetterManager>("events"));
        await using var app = web.Build();
        app.MapRelayerDeadLetters("events", "/dead-letters");
        await app.StartAsync(token);
        using var client = app.GetTestClient();

        var sources = await client.GetFromJsonAsync<JsonElement>("/dead-letters/", token);
        await Assert.That(sources[0].GetProperty("id").GetString()).IsEqualTo(dead);
        await Assert.That(sources[0].GetProperty("destination").GetString()).IsEqualTo(topic);

        // The handler fails again, so a successful redrive brings a second copy with a new ID.
        var first = await WaitForDeadLetterAsync(client, dead, null, token);
        using var redriven = await client.PostAsJsonAsync("/dead-letters/redrive", new
        {
            source = dead,
            messageIds = new[] { first }
        }, token);
        redriven.EnsureSuccessStatusCode();
        await Assert.That((await redriven.Content.ReadFromJsonAsync<JsonElement>(token)).GetProperty("affectedMessages").GetInt32()).IsEqualTo(1);
        await WaitForDeadLetterAsync(client, dead, first, token);

        using var purged = await client.PostAsJsonAsync("/dead-letters/purge", new
        {
            source = dead
        }, token);
        await Assert.That((await purged.Content.ReadFromJsonAsync<JsonElement>(token)).GetProperty("affectedMessages").GetInt32()).IsEqualTo(1);
        await host.StopAsync(token);
    }

    private static async Task<string> WaitForDeadLetterAsync(HttpClient client, string source, string? previous, CancellationToken token)
    {
        while (true)
        {
            // Each empty peek waits for the time limit of one pull.
            var page = await client.GetFromJsonAsync<JsonElement>("/dead-letters/messages?source=" + Uri.EscapeDataString(source), token);

            foreach (var message in page.GetProperty("messages").EnumerateArray())
            {
                if (message.GetProperty("messageId").GetString() is { } id && id != previous)
                {
                    return id;
                }
            }
        }
    }

    private static string[] Bodies(DeadLetterPage page)
    {
        return page.Messages.Select(message => Encoding.UTF8.GetString(message.Body.Span)).ToArray();
    }

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly CancellationTokenSource _timeout;
        private readonly IHost _host;
        private readonly string _key;

        private Fixture(CancellationTokenSource timeout, PubSubBroker broker, string name, string key)
        {
            _timeout = timeout;
            _key = key;
            Broker = broker;
            Topic = "projects/relayer-test/topics/" + name;
            Subscription = "projects/relayer-test/subscriptions/" + name;
            _host = GooglePubSubTests.CreateOrderHost(broker.Publisher, broker.Subscriber, new(), Topic, Subscription,
                keyedRoute: false, orderedSubscription: key.Length != 0);
        }

        internal PubSubBroker Broker
        {
            get;
        }

        internal string Topic
        {
            get;
        }

        internal string Subscription
        {
            get;
        }

        internal string DeadSubscription => Subscription + "-dead";

        // The host is not started, so its consumer does not take the redriven messages.
        internal IDeadLetterManager Manager => _host.Services.GetRequiredKeyedService<IDeadLetterManager>("events");

        internal CancellationToken Token => _timeout.Token;

        internal static async Task<Fixture> StartAsync(string key)
        {
            var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            var broker = await PubSubBroker.StartAsync(timeout.Token);
            var fixture = new Fixture(timeout, broker, TestContext.Current!.Isolation.GetIsolatedName("redrive"), key);
            await fixture._host.Services.GetRequiredKeyedService<GooglePubSubTransport>("events")
                .ApplyTopologyAsync(TopologyMode.Provision, timeout.Token);
            return fixture;
        }

        internal Task PublishDeadAsync(params string[] bodies)
        {
            return Broker.Publisher.PublishAsync(Topic + "-dead", bodies.Select(body => new PubsubMessage
            {
                Data = ByteString.CopyFromUtf8(body),
                OrderingKey = _key,
                Attributes =
                {
                    ["ce-id"] = body,
                    ["application"] = "value"
                }
            }), Token);
        }

        internal async Task AssertDeadLettersAsync(params string[] bodies)
        {
            await Assert.That(Bodies(await Manager.PeekAsync(DeadSubscription, bodies.Length + 1, cancellationToken: Token))).IsEquivalentTo(bodies);
        }

        public async ValueTask DisposeAsync()
        {
            await ((IAsyncDisposable)_host).DisposeAsync();
            await Broker.DisposeAsync();
            _timeout.Dispose();
        }
    }
}
