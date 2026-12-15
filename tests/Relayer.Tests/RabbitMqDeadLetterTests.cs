using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Relayer.AspNetCore;
using Relayer.RabbitMQ;
using Relayer.Transports;

namespace Relayer.Tests;

public sealed class RabbitMqDeadLetterTests
{
    private const string Source = "orders";
    private const string DeadLetters = "orders.dead-letter";

    [Test]
    [Arguments("classic")]
    [Arguments("quorum")]
    public async Task Peek_returns_each_message_once_and_leaves_all_of_them(string queueType)
    {
        await using var fixture = await Fixture.StartAsync(queueType);
        await fixture.PublishAsync("first", "second", "third");

        var page = await fixture.Manager.PeekAsync(DeadLetters, 2, cancellationToken: fixture.Token);

        await Assert.That(Ids(page)).IsEquivalentTo(new[] { "first", "second" });
        await Assert.That(page.NextCursor).IsNull();
        await Assert.That(Encoding.UTF8.GetString(page.Messages[0].Body.Span)).IsEqualTo(page.Messages[0].MessageId);
        await Assert.That(page.Messages[0].Features.GetRequired<BasicGetResult>().BasicProperties.CorrelationId).IsEqualTo("correlation");

        var next = await fixture.Manager.PeekAsync(DeadLetters, 100, cancellationToken: fixture.Token);

        await Assert.That(Ids(next)).IsEquivalentTo(new[] { "first", "second", "third" });
        var peeked = next.Messages.Single(message => message.MessageId == "first").Features.GetRequired<BasicGetResult>();
        await Assert.That(peeked.Redelivered).IsTrue();
        // This broker counts a returned message toward a quorum queue's x-delivery-limit. The guide documents it.
        await Assert.That(peeked.BasicProperties.Headers!.TryGetValue("x-delivery-count", out var count) ? count : null)
            .IsEqualTo(queueType == "quorum" ? 1L : null);
    }

    [Test]
    [Arguments("classic")]
    [Arguments("quorum")]
    public async Task Redrive_moves_matching_messages_and_keeps_their_content(string queueType)
    {
        await using var fixture = await Fixture.StartAsync(queueType);
        await fixture.Channel.QueueDeclareAsync("copied", true, false, false, cancellationToken: fixture.Token);
        await fixture.PublishAsync("first", "second", "third");
        // Raises the dead-letter queue's delivery count, which must not follow the message.
        var peeked = await fixture.Manager.PeekAsync(DeadLetters, cancellationToken: fixture.Token);
        var dead = peeked.Messages.Single(message => message.MessageId == "second").Features.GetRequired<BasicGetResult>().BasicProperties;

        var count = await fixture.Manager.RedriveAsync(DeadLetters, message =>
        {
            if (message.MessageId != "second")
            {
                return false;
            }

            // A carbon-copy header would also route the redriven message to this queue.
            message.Features.GetRequired<BasicGetResult>().BasicProperties.Headers!["CC"] = new List<object?> { "copied" };
            return true;
        }, cancellationToken: fixture.Token);

        await Assert.That(count).IsEqualTo(1);
        var redriven = await fixture.Channel.BasicGetAsync(Source, true, fixture.Token)
            ?? throw new InvalidOperationException("Expected a redriven message.");
        var properties = redriven.BasicProperties;
        await Assert.That(Encoding.UTF8.GetString(redriven.Body.Span)).IsEqualTo("second");
        await Assert.That(properties.MessageId).IsEqualTo("second");
        await Assert.That(properties.CorrelationId).IsEqualTo("correlation");
        await Assert.That(properties.ContentType).IsEqualTo("text/plain");
        await Assert.That(properties.Priority).IsEqualTo((byte)3);
        await Assert.That(properties.DeliveryMode).IsEqualTo(DeliveryModes.Persistent);
        // The native client traces this publish and would otherwise replace the stored creation context.
        await Assert.That(Text(properties.Headers!["traceparent"])).IsEqualTo(Text(dead.Headers!["traceparent"]));
        await Assert.That(properties.Headers["number"]).IsEqualTo(42);
        await Assert.That(properties.Headers.ContainsKey("x-delivery-count")).IsFalse();
        await Assert.That(await fixture.CountAsync(Source)).IsEqualTo(0u);
        await Assert.That(await fixture.CountAsync("copied")).IsEqualTo(0u);
        await Assert.That(Ids(await fixture.Manager.PeekAsync(DeadLetters, cancellationToken: fixture.Token)))
            .IsEquivalentTo(new[] { "first", "third" });
    }

    [Test]
    [Arguments("classic")]
    [Arguments("quorum")]
    public async Task Failed_redrive_leaves_the_message_in_the_dead_letter_queue(string queueType)
    {
        await using var fixture = await Fixture.StartAsync(queueType);
        await fixture.PublishAsync("first", "second");

        await Assert.That(async () => await fixture.Manager.RedriveAsync(DeadLetters,
            _ => throw new FormatException("filter"), cancellationToken: fixture.Token)).Throws<FormatException>();
        await fixture.AssertDeadLettersAsync("first", "second");

        using var cancellation = new CancellationTokenSource();
        await Assert.That(async () => await fixture.Manager.RedriveAsync(DeadLetters, _ =>
        {
            cancellation.Cancel();
            return true;
        }, cancellationToken: cancellation.Token)).Throws<OperationCanceledException>();
        await fixture.AssertDeadLettersAsync("first", "second");
        await Assert.That(await fixture.CountAsync(Source)).IsEqualTo(0u);

        // The carbon-copy queue exists, so the broker would confirm this publish if the header were kept.
        await fixture.Channel.QueueDeclareAsync("copied", true, false, false, cancellationToken: fixture.Token);
        await fixture.Channel.QueueDeleteAsync(Source, cancellationToken: fixture.Token);
        await Assert.That(async () => await fixture.Manager.RedriveAsync(DeadLetters, message =>
        {
            message.Features.GetRequired<BasicGetResult>().BasicProperties.Headers!["CC"] = new List<object?> { "copied" };
            return true;
        }, cancellationToken: fixture.Token)).Throws<PublishException>();
        await fixture.AssertDeadLettersAsync("first", "second");
    }

    [Test]
    [Arguments("classic")]
    [Arguments("quorum")]
    public async Task Filter_without_a_match_examines_each_message_at_most_once(string queueType)
    {
        await using var fixture = await Fixture.StartAsync(queueType);
        await fixture.PublishAsync("first", "second", "third");
        var examined = new List<string>();

        var count = await fixture.Manager.RedriveAsync(DeadLetters, message =>
        {
            examined.Add(message.MessageId!);
            return false;
        }, 100, fixture.Token);

        await Assert.That(count).IsEqualTo(0);
        await Assert.That(examined.ToArray()).IsEquivalentTo(new[] { "first", "second", "third" });
        await fixture.AssertDeadLettersAsync("first", "second", "third");
    }

    [Test]
    [Arguments("classic")]
    [Arguments("quorum")]
    public async Task Purge_removes_at_most_the_requested_number(string queueType)
    {
        await using var fixture = await Fixture.StartAsync(queueType);
        await fixture.PublishAsync("first", "second", "third");

        await Assert.That(await fixture.Manager.PurgeAsync(DeadLetters, 2, fixture.Token)).IsEqualTo(2);
        await fixture.AssertDeadLettersAsync("third");
        await Assert.That(await fixture.Manager.PurgeAsync(DeadLetters, 2, fixture.Token)).IsEqualTo(1);
        await Assert.That(await fixture.Manager.PurgeAsync(DeadLetters, 2, fixture.Token)).IsEqualTo(0);
        await Assert.That(await fixture.CountAsync(Source)).IsEqualTo(0u);
    }

    [Test]
    public async Task Redrive_stops_when_the_connection_recovers_during_the_operation()
    {
        await using var fixture = await Fixture.StartAsync("classic");
        await fixture.PublishAsync("first", "second");
        var recovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Transport.Connection.RecoverySucceededAsync += (_, _) =>
        {
            recovered.TrySetResult();
            return Task.CompletedTask;
        };

        // The recovered channel silently ignores old delivery tags, so continuing would duplicate every message.
        await Assert.That(async () => await fixture.Manager.RedriveAsync(DeadLetters, _ =>
        {
            fixture.CloseConnectionsAsync().GetAwaiter().GetResult();
            recovered.Task.WaitAsync(fixture.Token).GetAwaiter().GetResult();
            return true;
        }, cancellationToken: fixture.Token)).Throws<InvalidOperationException>().WithMessageContaining("channel closed during dead-letter maintenance");

        await fixture.AssertDeadLettersAsync("first", "second");
        await Assert.That((await fixture.Manager.PeekAsync(DeadLetters, cancellationToken: fixture.Token)).Messages.Count).IsEqualTo(2);
    }

    [Test]
    public async Task Http_endpoints_redrive_a_failed_message_to_its_handler_by_its_relayer_message_id()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        var fail = true;
        var control = new RabbitMqReceiveControl
        {
            Handle = _ => Volatile.Read(ref fail) ? ValueTask.FromException(new FormatException("poison")) : default
        };
        using var host = RabbitMqReceiveTests.Host(broker.Factory(), control, ordersFailure: new()
        {
            RetryDelays = []
        });
        await host.StartAsync(token);
        await host.Services.GetRequiredService<ITransport>().SendAsync(
            new(Source, "{\"Value\":42}"u8.ToArray(), RabbitMqReceiveTests.Headers()), token);
        var manager = host.Services.GetRequiredKeyedService<IDeadLetterManager>("rabbit");

        while ((await manager.PeekAsync(DeadLetters, cancellationToken: token)).Messages.Count == 0)
        {
            await Task.Delay(20, token);
        }

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddKeyedSingleton("rabbit", manager);
        await using var app = builder.Build();
        app.MapRelayerDeadLetters("rabbit", "/dead-letters");
        await app.StartAsync(token);
        using var client = app.GetTestClient();

        var sources = await client.GetFromJsonAsync<JsonElement>("/dead-letters/", token);
        await Assert.That(sources[0].GetProperty("id").GetString()).IsEqualTo(DeadLetters);
        await Assert.That(sources[0].GetProperty("destination").GetString()).IsEqualTo(Source);
        var page = await client.GetFromJsonAsync<JsonElement>("/dead-letters/messages?source=" + DeadLetters, token);
        await Assert.That(page.GetProperty("messages")[0].GetProperty("messageId").GetString()).IsEqualTo("receive-id");

        Volatile.Write(ref fail, false);

        while (control.Values.Reader.TryRead(out _))
        {
        }

        using var redriven = await client.PostAsJsonAsync("/dead-letters/redrive", new
        {
            source = DeadLetters,
            messageIds = new[] { "receive-id" }
        }, token);
        redriven.EnsureSuccessStatusCode();
        await Assert.That((await redriven.Content.ReadFromJsonAsync<JsonElement>(token)).GetProperty("affectedMessages").GetInt32()).IsEqualTo(1);
        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(42);
        using var purged = await client.PostAsJsonAsync("/dead-letters/purge", new
        {
            source = DeadLetters
        }, token);
        await Assert.That((await purged.Content.ReadFromJsonAsync<JsonElement>(token)).GetProperty("affectedMessages").GetInt32()).IsEqualTo(0);
        await host.StopAsync(token);
    }

    private static string[] Ids(DeadLetterPage page)
    {
        return page.Messages.Select(message => message.MessageId!).ToArray();
    }

    private static string Text(object? header)
    {
        return Encoding.UTF8.GetString((byte[])header!);
    }

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly RabbitMqTopologyTests.Broker _broker;
        private readonly CancellationTokenSource _timeout;

        private Fixture(RabbitMqTopologyTests.Broker broker, CancellationTokenSource timeout, RabbitMqNativeTransport transport, IChannel channel)
        {
            _broker = broker;
            _timeout = timeout;
            Transport = transport;
            Channel = channel;
            Manager = new RabbitMqDeadLetterManager(transport,
                [new ConsumerDefinition<RabbitMqConsumerOptions>(Source, new(), [], 1, 1, TimeSpan.Zero)]);
        }

        internal RabbitMqNativeTransport Transport
        {
            get;
        }

        internal IChannel Channel
        {
            get;
        }

        internal IDeadLetterManager Manager
        {
            get;
        }

        internal CancellationToken Token => _timeout.Token;

        internal static async Task<Fixture> StartAsync(string queueType)
        {
            var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            var broker = await RabbitMqTopologyTests.Broker.StartAsync(timeout.Token);
            var factory = broker.Factory();
            factory.NetworkRecoveryInterval = TimeSpan.FromMilliseconds(100);
            var transport = new RabbitMqNativeTransport("rabbit", new()
            {
                ConnectionFactory = factory,
                PublisherCount = 1
            }, [Source]);
            await transport.ConnectAsync(timeout.Token);
            var channel = await transport.Connection.CreateChannelAsync(new CreateChannelOptions(true, true), timeout.Token);

            foreach (var queue in new[] { Source, DeadLetters })
            {
                await channel.QueueDeclareAsync(queue, true, false, false,
                    new Dictionary<string, object?> { ["x-queue-type"] = queueType }, cancellationToken: timeout.Token);
            }

            return new(broker, timeout, transport, channel);
        }

        internal async Task PublishAsync(params string[] ids)
        {
            foreach (var id in ids)
            {
                await Channel.BasicPublishAsync("", DeadLetters, true, new BasicProperties
                {
                    MessageId = id,
                    CorrelationId = "correlation",
                    ContentType = "text/plain",
                    Priority = 3,
                    Persistent = true,
                    Headers = new Dictionary<string, object?> { ["traceparent"] = "creation-context", ["number"] = 42 },
                }, Encoding.UTF8.GetBytes(id), Token);
            }
        }

        internal async Task AssertDeadLettersAsync(params string[] ids)
        {
            await Assert.That(Ids(await Manager.PeekAsync(DeadLetters, 100, cancellationToken: Token))).IsEquivalentTo(ids);
        }

        internal async Task<uint> CountAsync(string queue)
        {
            return (await Channel.QueueDeclarePassiveAsync(queue, Token)).MessageCount;
        }

        internal Task CloseConnectionsAsync()
        {
            return _broker.CommandAsync(["rabbitmqctl", "close_all_connections", "--vhost", _broker.VirtualHost, "test"], Token);
        }

        public async ValueTask DisposeAsync()
        {
            await Transport.DisposeAsync();
            await _broker.DisposeAsync();
            _timeout.Dispose();
        }
    }
}
