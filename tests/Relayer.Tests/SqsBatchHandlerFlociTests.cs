using System.Collections.Concurrent;
using System.Diagnostics;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.AmazonSqs;
using Relayer.Transports;

namespace Relayer.Tests;

// Application batch handlers over real SQS receives, DeleteMessageBatch and the core batch pipeline.
public sealed class SqsBatchHandlerFlociTests
{
    [Test]
    public async Task Failed_items_retry_or_dead_letter_without_failing_the_rest_of_the_batch()
    {
        await using var test = await Fixture.StartAsync(new()
        {
            // 3 recovers on its in-process retry. 5 never does.
            Fails = static (value, attempt) => value == 5 || (value == 3 && attempt == 1),
        });
        var tracing = test.Host.Services.GetRequiredService<MessageTracing>();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = spans.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        using var metrics = new TelemetryTests.Capture(test.Host.Services.GetRequiredService<RelayerInstrumentation>());
        // 6 has an unknown type and 8 invalid JSON.
        await test.SendAsync(Enumerable.Range(0, 10).Select(value => value switch
        {
            6 => Entry(value, type: "tests.sqs.unknown;v=1"),
            8 => Entry(value, body: "{"),
            _ => Entry(value),
        }));
        await test.Host.StartAsync(test.Token);
        await test.WaitForEmptyAsync(test.Source);
        await test.Host.StopAsync(test.Token);

        var batches = test.Control.Batches.ToArray();
        await Assert.That(batches[0]).IsEquivalentTo([0, 1, 2, 3, 4, 5, 7, 9]);
        await Assert.That(batches[1]).IsEquivalentTo([3, 5]);
        await Assert.That(batches.Length).IsEqualTo(2);
        await Assert.That((await test.ReceiveAsync(test.Dead)).Select(message => message.MessageAttributes["ce_id"].StringValue))
            .IsEquivalentTo(["event-5", "event-6", "event-8"]);
        await Assert.That(metrics.Total("relayer.dead_lettered")).IsEqualTo(3);
        await Assert.That(metrics.Total("messaging.client.consumed.messages")).IsEqualTo(10);
        await Assert.That(metrics.Total("relayer.retries")).IsEqualTo(2);
        await Assert.That(metrics.Values.Count(static value => value.Name == "messaging.process.duration")).IsEqualTo(1);
        await Assert.That(test.Client.DeleteRequests).IsEqualTo(1);
        var process = spans.Single(span => span.DisplayName == "process " + test.Source);
        var delete = spans.Single(span => span.DisplayName == "delete " + test.Source);
        await Assert.That(process.GetTagItem("messaging.batch.message_count")).IsEqualTo(10);
        await Assert.That(delete.GetTagItem("messaging.batch.message_count")).IsEqualTo(10);
        await Assert.That(delete.ParentSpanId).IsEqualTo(process.SpanId);
    }

    [Test]
    public async Task Delayed_redelivery_returns_only_the_failed_item()
    {
        await using var test = await Fixture.StartAsync(new()
        {
            Fails = static (value, attempt) => value == 1 && attempt == 1,
        }, redelivery: TimeSpan.FromSeconds(1));
        await test.SendAsync(Enumerable.Range(0, 3).Select(value => Entry(value)));
        await test.Host.StartAsync(test.Token);
        await test.WaitForEmptyAsync(test.Source);
        await test.Host.StopAsync(test.Token);

        var batches = test.Control.Batches.ToArray();
        await Assert.That(batches.Length).IsEqualTo(2);
        await Assert.That(batches[0]).IsEquivalentTo([0, 1, 2]);
        await Assert.That(batches[1]).IsEquivalentTo([1]);
        await Assert.That((await test.ReceiveAsync(test.Dead)).Count).IsEqualTo(0);
    }

    [Test]
    public async Task Entry_that_the_native_delete_reports_as_failed_is_delivered_again()
    {
        await using var test = await Fixture.StartAsync(new(), visibility: 3);
        test.Client.InvalidateFirstReceipt = true;
        await test.SendAsync(Enumerable.Range(0, 3).Select(value => Entry(value)));
        await test.Host.StartAsync(test.Token);
        await test.WaitForEmptyAsync(test.Source);
        await test.Host.StopAsync(test.Token);

        var batches = test.Control.Batches.ToArray();
        await Assert.That(batches.Length).IsEqualTo(2);
        await Assert.That(batches[0]).IsEquivalentTo([0, 1, 2]);
        await Assert.That(batches[1]).IsEquivalentTo([batches[0][0]]);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Stop_finishes_the_received_batch_unless_its_deadline_passes(bool finishes)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var test = await Fixture.StartAsync(new()
        {
            Gate = token =>
            {
                entered.TrySetResult();
                return release.Task.WaitAsync(token);
            },
        });
        await test.SendAsync(Enumerable.Range(0, 3).Select(value => Entry(value)));
        await test.Host.StartAsync(test.Token);
        await entered.Task.WaitAsync(test.Token);
        using var deadline = new CancellationTokenSource();
        var stopping = test.Host.StopAsync(deadline.Token);
        await Assert.That(stopping.IsCompleted).IsFalse();

        if (finishes)
        {
            release.SetResult();
            await stopping.WaitAsync(test.Token);
        }
        else
        {
            await deadline.CancelAsync();

            try
            {
                await stopping.WaitAsync(test.Token);
            }
            catch (OperationCanceledException) when (!test.Token.IsCancellationRequested)
            {
            }
        }

        await Assert.That(test.Control.Batches.Count).IsEqualTo(1);
        await Assert.That(test.Client.DeleteRequests).IsEqualTo(finishes ? 1 : 0);
        await Assert.That(await test.CountAsync(test.Source)).IsEqualTo(finishes ? 0 : 3);
    }

    private static SendMessageBatchRequestEntry Entry(int value, string type = "tests.sqs.batch;v=1", string? body = null)
    {
        return new(value.ToString(System.Globalization.CultureInfo.InvariantCulture), body ?? $$"""{"Value":{{value}}}""")
        {
            MessageAttributes = new()
            {
                ["ce_id"] = Text("event-" + value),
                ["ce_type"] = Text(type),
                ["content-type"] = Text("application/json"),
            },
        };
    }

    private static MessageAttributeValue Text(string value)
    {
        return new()
        {
            DataType = "String",
            StringValue = value
        };
    }

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly CancellationTokenSource _deadline = new(TimeSpan.FromMinutes(2));

        internal required NativeClient Client
        {
            get; init;
        }

        internal required SqsBatchControl Control
        {
            get; init;
        }

        internal IHost Host
        {
            get; private set;
        } = null!;

        internal string Source
        {
            get;
        } = TestContext.Current!.Isolation.GetIsolatedName("batch-handler");

        internal string Dead => Source + "-dead";

        internal CancellationToken Token => _deadline.Token;

        internal static async Task<Fixture> StartAsync(SqsBatchControl control, TimeSpan? redelivery = null, int visibility = 60)
        {
            var fixture = new Fixture
            {
                Client = new(await SharedBrokers.FlociUrlAsync(CancellationToken.None)),
                Control = control
            };
            // Create the queues first, so the messages are ready for one native receive.
            await fixture.Client.CreateQueueAsync(fixture.Source, fixture.Token);
            await fixture.Client.CreateQueueAsync(fixture.Dead, fixture.Token);
            var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(control);
            builder.Services.AddRelayer(relayer =>
            {
                relayer.AddMessageTypesFromThisAssembly();
                relayer.AmazonSqs("sqs", sqs =>
                {
                    sqs.Options.Configure(options =>
                    {
                        options.SqsClient = fixture.Client;
                        options.Queues.Add(new(fixture.Source));
                        options.Queues.Add(new(fixture.Dead));
                    });
                    sqs.Consume(fixture.Source, consumer =>
                    {
                        consumer.Handler<SqsBatchHandler>();
                        consumer.Batch(10, TimeSpan.Zero);
                        consumer.Options.ConfigureReceive = request =>
                        {
                            request.WaitTimeSeconds = 1;
                            request.VisibilityTimeout = visibility;
                        };
                        consumer.Failures(new()
                        {
                            RetryDelays = redelivery is null ? [TimeSpan.Zero] : [],
                            RedeliveryDelays = redelivery is { } delay ? [delay] : [],
                            Jitter = 0,
                            DeadLetterEndpoint = fixture.Dead
                        });
                    });
                });
            });
            fixture.Host = builder.Build();
            return fixture;
        }

        internal async Task SendAsync(IEnumerable<SendMessageBatchRequestEntry> entries)
        {
            var response = await Client.SendMessageBatchAsync(Url(Source), entries.ToList(), Token);
            await Assert.That(response.Failed ?? []).IsEmpty();
        }

        internal async Task<List<Message>> ReceiveAsync(string queue)
        {
            var response = await Client.ReceiveMessageAsync(new ReceiveMessageRequest
            {
                QueueUrl = Url(queue),
                MaxNumberOfMessages = 10,
                MessageAttributeNames = ["All"]
            }, Token);
            return response.Messages ?? [];
        }

        internal async Task<int> CountAsync(string queue)
        {
            var response = await Client.GetQueueAttributesAsync(Url(queue),
                ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"], Token);
            return response.Attributes.Values.Sum(int.Parse);
        }

        internal async Task WaitForEmptyAsync(string queue)
        {
            while (await CountAsync(queue) != 0)
            {
                await Task.Delay(50, Token);
            }
        }

        private string Url(string queue)
        {
            return Client.Config.ServiceURL.TrimEnd('/') + "/000000000000/" + queue;
        }

        public async ValueTask DisposeAsync()
        {
            // A failed test can leave its handler waiting.
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));

            try
            {
                await Host.StopAsync(deadline.Token);
                await Client.DeleteQueueAsync(Url(Source), CancellationToken.None);
                await Client.DeleteQueueAsync(Url(Dead), CancellationToken.None);
            }
            finally
            {
                Host.Dispose();
                Client.Dispose();
                _deadline.Dispose();
            }
        }
    }

    private sealed class NativeClient(string endpoint) : AmazonSQSClient(new BasicAWSCredentials("test", "test"),
        new AmazonSQSConfig { ServiceURL = endpoint, AuthenticationRegion = "us-east-1", MaxErrorRetry = 0 })
    {
        internal bool InvalidateFirstReceipt;
        internal int DeleteRequests;

        public override Task<DeleteMessageBatchResponse> DeleteMessageBatchAsync(DeleteMessageBatchRequest request, CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref DeleteRequests) == 1 && InvalidateFirstReceipt)
            {
                // The emulator then reports a mixed success/failure response.
                request.Entries[0].ReceiptHandle = "invalid-receipt";
            }

            return base.DeleteMessageBatchAsync(request, cancellationToken);
        }
    }
}
