using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.AmazonSqs;
using Relayer.AspNetCore;
using TUnit.Assertions.Enums;

namespace Relayer.Tests;

public sealed class SqsDeadLetterTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Peek_returns_each_message_once_and_makes_all_of_them_visible_again(bool fifo)
    {
        await using var fixture = await Fixture.StartAsync(fifo);
        await fixture.SendDeadAsync("first", "second", "third");

        var page = await fixture.Manager.PeekAsync(fixture.Dead, 2, cancellationToken: fixture.Token);

        await Assert.That(Bodies(page).Distinct().Count()).IsEqualTo(2);
        await Assert.That(page.Messages.Count).IsEqualTo(2);
        await Assert.That(page.NextCursor).IsNull();
        await Assert.That(await fixture.CountAsync(fixture.DeadUrl)).IsEqualTo(3);

        var next = await fixture.Manager.PeekAsync(fixture.Dead, 100, cancellationToken: fixture.Token);

        await Assert.That(Bodies(next)).IsEquivalentTo(new[] { "first", "second", "third" });
        var peeked = next.Messages.Single(message => message.MessageId == page.Messages[0].MessageId).Features.GetRequired<Message>();
        await Assert.That(peeked.MessageAttributes["number"].StringValue).IsEqualTo("42");
        // The guide documents that a peek counts as a receive.
        await Assert.That(peeked.Attributes["ApproximateReceiveCount"]).IsEqualTo("2");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Redrive_moves_matching_messages_and_keeps_their_content(bool fifo)
    {
        await using var fixture = await Fixture.StartAsync(fifo);
        // The source queue has just seen these deduplication IDs. Reusing one would lose the redriven message.
        await fixture.SendAsync(fixture.SourceUrl, "first", "second", "third");
        await fixture.DrainAsync(fixture.SourceUrl, 3);
        await fixture.SendDeadAsync("first", "second", "third");

        var count = await fixture.Manager.RedriveAsync(fixture.Dead,
            message => message.Features.GetRequired<Message>().MessageAttributes["ce_id"].StringValue == "second",
            cancellationToken: fixture.Token);

        await Assert.That(count).IsEqualTo(1);
        var redriven = (await fixture.DrainAsync(fixture.SourceUrl, 1)).Single();
        await Assert.That(redriven.Body).IsEqualTo("second");
        await Assert.That(redriven.MessageAttributes.Count).IsEqualTo(3);
        await Assert.That(redriven.MessageAttributes["ce_id"].StringValue).IsEqualTo("second");
        await Assert.That(redriven.MessageAttributes["number"].DataType).IsEqualTo("Number");
        await Assert.That(redriven.MessageAttributes["binary"].BinaryValue.ToArray()).IsEquivalentTo(new byte[] { 1, 2, 3 }, CollectionOrdering.Matching);

        if (fifo)
        {
            await Assert.That(redriven.Attributes["MessageGroupId"]).IsEqualTo("group");
        }

        await fixture.AssertDeadLettersAsync("first", "third");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failed_redrive_leaves_the_message_in_the_dead_letter_queue(bool fifo)
    {
        await using var fixture = await Fixture.StartAsync(fifo);
        await fixture.SendDeadAsync("first", "second");

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead,
            _ => throw new FormatException("filter"), cancellationToken: fixture.Token)).Throws<FormatException>();
        await fixture.AssertDeadLettersAsync("first", "second");

        using var cancellation = new CancellationTokenSource();
        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, _ =>
        {
            cancellation.Cancel();
            return true;
        }, cancellationToken: cancellation.Token)).Throws<OperationCanceledException>();
        await fixture.AssertDeadLettersAsync("first", "second");
        await Assert.That(await fixture.CountAsync(fixture.SourceUrl)).IsEqualTo(0);

        await fixture.Client.DeleteQueueAsync(fixture.SourceUrl, fixture.Token);
        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token))
            .Throws<AmazonSQSException>();
        await fixture.AssertDeadLettersAsync("first", "second");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Filter_without_a_match_examines_each_message_at_most_once(bool fifo)
    {
        await using var fixture = await Fixture.StartAsync(fifo);
        await fixture.SendDeadAsync("first", "second", "third");
        var examined = new List<string>();

        var count = await fixture.Manager.RedriveAsync(fixture.Dead, message =>
        {
            examined.Add(Encoding.UTF8.GetString(message.Body.Span));
            return false;
        }, 100, fixture.Token);

        await Assert.That(count).IsEqualTo(0);
        await Assert.That(examined.ToArray()).IsEquivalentTo(new[] { "first", "second", "third" });
        await fixture.AssertDeadLettersAsync("first", "second", "third");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Purge_removes_at_most_the_requested_number_across_native_batches(bool fifo)
    {
        await using var fixture = await Fixture.StartAsync(fifo);
        await fixture.SendDeadAsync(Enumerable.Range(1, 12).Select(value => "message-" + value).ToArray());

        await Assert.That(await fixture.Manager.PurgeAsync(fixture.Dead, 11, fixture.Token)).IsEqualTo(11);
        await Assert.That(await fixture.CountAsync(fixture.DeadUrl)).IsEqualTo(1);
        await Assert.That(await fixture.Manager.PurgeAsync(fixture.Dead, 11, fixture.Token)).IsEqualTo(1);
        await Assert.That(await fixture.Manager.PurgeAsync(fixture.Dead, 11, fixture.Token)).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Http_endpoints_redrive_a_message_until_its_handler_succeeds(bool fifo)
    {
        await using var fixture = await Fixture.StartAsync(fifo);
        var token = fixture.Token;
        var control = new Control
        {
            Failing = true
        };
        var builder = Host.CreateApplicationBuilder();
        Configure(builder.Services, fixture.Client, control, (fixture.Source, fixture.Dead));
        using var host = builder.Build();
        await host.StartAsync(token);
        await fixture.SendAsync(fixture.SourceUrl, """{"Value":42}""");

        var web = WebApplication.CreateBuilder();
        web.WebHost.UseTestServer();
        web.Services.AddKeyedSingleton("sqs", host.Services.GetRequiredKeyedService<IDeadLetterManager>("sqs"));
        await using var app = web.Build();
        app.MapRelayerDeadLetters("sqs", "/dead-letters");
        await app.StartAsync(token);
        using var client = app.GetTestClient();

        var sources = await client.GetFromJsonAsync<JsonElement>("/dead-letters/", token);
        await Assert.That(sources[0].GetProperty("id").GetString()).IsEqualTo(fixture.Dead);
        await Assert.That(sources[0].GetProperty("destination").GetString()).IsEqualTo(fixture.Source);

        // The first redrive fails again at once. SQS must not drop its dead-letter copy as a duplicate of the first copy.
        for (var attempt = 1; attempt <= 2; attempt++)
        {
            await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(42);
            var id = await WaitForDeadLetterAsync(client, fixture.Dead, token);
            control.Failing = attempt == 1;
            using var redriven = await client.PostAsJsonAsync("/dead-letters/redrive", new
            {
                source = fixture.Dead,
                messageIds = new[] { id }
            }, token);
            redriven.EnsureSuccessStatusCode();
            await Assert.That((await redriven.Content.ReadFromJsonAsync<JsonElement>(token)).GetProperty("affectedMessages").GetInt32()).IsEqualTo(1);
        }

        await Assert.That(await control.Values.Reader.ReadAsync(token)).IsEqualTo(42);
        await host.StopAsync(token);
        await Assert.That(await fixture.CountAsync(fixture.SourceUrl)).IsEqualTo(0);
        using var purged = await client.PostAsJsonAsync("/dead-letters/purge", new
        {
            source = fixture.Dead
        }, token);
        await Assert.That((await purged.Content.ReadFromJsonAsync<JsonElement>(token)).GetProperty("affectedMessages").GetInt32()).IsEqualTo(0);
    }

    internal static ServiceProvider Provider(IAmazonSQS client, TimeProvider? time, params (string Source, string Dead)[] consumers)
    {
        var services = new ServiceCollection();

        if (time is not null)
        {
            services.AddSingleton(time);
        }

        Configure(services, client, new(), consumers);
        return services.BuildServiceProvider();
    }

    private static void Configure(IServiceCollection services, IAmazonSQS client, Control control, params (string Source, string Dead)[] consumers)
    {
        services.AddSingleton(control);
        services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AmazonSqs("sqs", sqs =>
            {
                sqs.TopologyMode = TopologyMode.None;
                sqs.Options.Configure(options =>
                {
                    options.SqsClient = client;

                    foreach (var queue in consumers.SelectMany(item => new[] { item.Source, item.Dead }).Distinct())
                    {
                        options.Queues.Add(Queue(queue));
                    }
                });

                foreach (var (source, dead) in consumers)
                {
                    sqs.Consume(source, consumer =>
                    {
                        consumer.Handler<Handler>();
                        consumer.Options.ConfigureReceive = request => request.WaitTimeSeconds = 1;
                        consumer.Failures(new()
                        {
                            RetryDelays = [],
                            RedeliveryDelays = [],
                            DeadLetterEndpoint = dead
                        });
                    });
                }
            });
        });
    }

    private static async Task<string> WaitForDeadLetterAsync(HttpClient client, string source, CancellationToken token)
    {
        while (true)
        {
            // Each empty peek long-polls for a second.
            var page = await client.GetFromJsonAsync<JsonElement>("/dead-letters/messages?source=" + source, token);
            var messages = page.GetProperty("messages");

            if (messages.GetArrayLength() > 0)
            {
                return messages[0].GetProperty("messageId").GetString()!;
            }
        }
    }

    private static CreateQueueRequest Queue(string name)
    {
        return new(name)
        {
            Attributes = name.EndsWith(".fifo", StringComparison.Ordinal) ? new()
            {
                ["FifoQueue"] = "true"
            } : []
        };
    }

    private static string[] Bodies(DeadLetterPage page)
    {
        return page.Messages.Select(message => Encoding.UTF8.GetString(message.Body.Span)).ToArray();
    }

    internal sealed class Control
    {
        private volatile bool _failing;

        internal bool Failing
        {
            get
            {
                return _failing;
            }
            set
            {
                _failing = value;
            }
        }

        internal Channel<int> Values
        {
            get;
        } = Channel.CreateUnbounded<int>();
    }

    internal sealed class Handler(Control control) : IHandler<SqsReceiveFlociTests.Payload>
    {
        public ValueTask HandleAsync(SqsReceiveFlociTests.Payload message, MessageContext context, CancellationToken cancellationToken)
        {
            // Read before the test can change it.
            var failing = control.Failing;
            control.Values.Writer.TryWrite(message.Value);
            return failing ? throw new InvalidOperationException("poison") : default;
        }
    }

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly CancellationTokenSource _timeout;
        private readonly ServiceProvider _provider;

        private Fixture(CancellationTokenSource timeout, AmazonSQSClient client, string source, string dead, string sourceUrl, string deadUrl)
        {
            _timeout = timeout;
            Client = client;
            Source = source;
            Dead = dead;
            SourceUrl = sourceUrl;
            DeadUrl = deadUrl;
            _provider = Provider(client, null, (source, dead));
        }

        internal AmazonSQSClient Client
        {
            get;
        }

        internal string Source
        {
            get;
        }

        internal string Dead
        {
            get;
        }

        internal string SourceUrl
        {
            get;
        }

        internal string DeadUrl
        {
            get;
        }

        // The host is not started: management resolves the queue URLs itself.
        internal IDeadLetterManager Manager => _provider.GetRequiredKeyedService<IDeadLetterManager>("sqs");

        internal CancellationToken Token => _timeout.Token;

        internal static async Task<Fixture> StartAsync(bool fifo)
        {
            var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            var client = new AmazonSQSClient(new BasicAWSCredentials("test", "test"), new AmazonSQSConfig
            {
                ServiceURL = await SharedBrokers.FlociUrlAsync(timeout.Token),
                AuthenticationRegion = "us-east-1"
            });
            var suffix = fifo ? ".fifo" : "";
            var source = TestContext.Current!.Isolation.GetIsolatedName("redrive") + suffix;
            var dead = TestContext.Current!.Isolation.GetIsolatedName("redrive-dead") + suffix;
            var sourceUrl = (await client.CreateQueueAsync(Queue(source), timeout.Token)).QueueUrl;
            var deadUrl = (await client.CreateQueueAsync(Queue(dead), timeout.Token)).QueueUrl;
            return new(timeout, client, source, dead, sourceUrl, deadUrl);
        }

        internal Task SendDeadAsync(params string[] bodies)
        {
            return SendAsync(DeadUrl, bodies);
        }

        internal async Task SendAsync(string url, params string[] bodies)
        {
            var fifo = url.EndsWith(".fifo", StringComparison.Ordinal);

            foreach (var body in bodies)
            {
                var json = body.StartsWith('{');
                var identity = json ? "event" : body;
                var attributes = new Dictionary<string, MessageAttributeValue>
                {
                    ["ce_id"] = new()
                    {
                        DataType = "String",
                        StringValue = identity
                    },
                    ["number"] = new()
                    {
                        DataType = "Number",
                        StringValue = "42"
                    },
                    ["binary"] = new()
                    {
                        DataType = "Binary",
                        BinaryValue = new MemoryStream([1, 2, 3])
                    }
                };

                if (json)
                {
                    attributes["ce_type"] = new()
                    {
                        DataType = "String",
                        StringValue = "sqs.receive;v=1"
                    };
                }

                await Client.SendMessageAsync(new SendMessageRequest
                {
                    QueueUrl = url,
                    MessageBody = body,
                    MessageAttributes = attributes,
                    MessageGroupId = fifo ? "group" : null,
                    MessageDeduplicationId = fifo ? identity : null
                }, Token);
            }
        }

        internal async Task<List<Message>> DrainAsync(string url, int count)
        {
            var messages = new List<Message>();

            while (messages.Count < count)
            {
                var response = await Client.ReceiveMessageAsync(new ReceiveMessageRequest
                {
                    QueueUrl = url,
                    MaxNumberOfMessages = 10,
                    WaitTimeSeconds = 1,
                    MessageAttributeNames = ["All"],
                    MessageSystemAttributeNames = ["All"]
                }, Token);

                foreach (var message in response.Messages ?? [])
                {
                    messages.Add(message);
                    await Client.DeleteMessageAsync(url, message.ReceiptHandle, Token);
                }
            }

            return messages;
        }

        // Counts the visible messages and requires that none is hidden.
        internal async Task<int?> CountAsync(string url)
        {
            var queue = await Client.GetQueueAttributesAsync(url,
                ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"], Token);
            await Assert.That(queue.ApproximateNumberOfMessagesNotVisible).IsEqualTo(0);
            return queue.ApproximateNumberOfMessages;
        }

        internal async Task AssertDeadLettersAsync(params string[] bodies)
        {
            await Assert.That(await CountAsync(DeadUrl)).IsEqualTo(bodies.Length);
            await Assert.That(Bodies(await Manager.PeekAsync(Dead, 100, cancellationToken: Token))).IsEquivalentTo(bodies);
        }

        public async ValueTask DisposeAsync()
        {
            await _provider.DisposeAsync();
            Client.Dispose();
            _timeout.Dispose();
        }
    }
}
