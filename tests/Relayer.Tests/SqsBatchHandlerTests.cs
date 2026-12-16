using System.Diagnostics;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Relayer.AmazonSqs;
using Relayer.Transports;

namespace Relayer.Tests;

public sealed class SqsBatchHandlerTests
{
    [Test]
    [Arguments("large", "from 2 to 10")]
    [Arguments("wait", "Batch(5, TimeSpan.Zero)")]
    [Arguments("fifo", "use a standard queue")]
    [Arguments("circuit", "remove CircuitBreaker")]
    [Arguments("single-handler", "exactly one IBatchHandler<TMessage>")]
    [Arguments("no-batch", "Add Batch(maxSize, TimeSpan.Zero)")]
    public async Task Unsupported_batch_declarations_fail_before_any_native_request_and_name_the_fix(string scenario, string fix)
    {
        using var client = new SqsBatchReceiveTests.BatchClient();
        var suffix = scenario == "fifo" ? ".fifo" : "";
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AmazonSqs("sqs", sqs =>
            {
                sqs.Options.Configure(options =>
                {
                    options.SqsClient = client;

                    foreach (var queue in new[] { "orders", "dead" })
                    {
                        options.Queues.Add(new(queue + suffix)
                        {
                            Attributes = suffix.Length == 0 ? [] : new()
                            {
                                ["FifoQueue"] = "true"
                            }
                        });
                    }
                });
                sqs.Consume("orders" + suffix, consumer =>
                {
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = "dead" + suffix
                    });

                    if (scenario == "single-handler")
                    {
                        consumer.Handler<SingleHandler>();
                    }
                    else
                    {
                        consumer.Handler<SqsBatchHandler>();
                    }

                    if (scenario != "no-batch")
                    {
                        consumer.Batch(scenario == "large" ? 11 : 5, scenario == "wait" ? TimeSpan.FromMilliseconds(1) : TimeSpan.Zero);
                    }

                    if (scenario == "circuit")
                    {
                        consumer.Options.CircuitBreaker = new();
                    }
                });
            });
        });
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetServices<ITransport>().ToArray()).Throws<Exception>().WithMessageContaining(fix);
        await Assert.That(client.Polls).IsEqualTo(0);
    }

    [Test]
    [Arguments(null, true)]
    [Arguments(5, true)]
    [Arguments(1, false)]
    [Arguments(10, false)]
    public async Task Batch_size_sets_the_native_limit_and_rejects_a_different_value(int? configured, bool starts)
    {
        using var client = new SqsBatchReceiveTests.BatchClient();
        int? limit = null;
        await using var consumer = new SqsConsumer(Declaration(5, request =>
        {
            limit = request.MaxNumberOfMessages;
            request.MaxNumberOfMessages = configured ?? request.MaxNumberOfMessages;
        }), client, "url", static (_, _) => default)
        {
            ReceiveBatch = static (_, _, _) => default
        };

        if (starts)
        {
            await consumer.StartAsync(default);
            await consumer.StopAsync(default);
        }
        else
        {
            await Assert.That(async () => await consumer.StartAsync(default)).Throws<InvalidOperationException>()
                .WithMessageContaining("set it to the Batch size (5)");
            await Assert.That(client.Polls).IsEqualTo(0);
        }

        await Assert.That(limit).IsEqualTo(5);
    }

    [Test]
    public async Task Last_settlement_deletes_all_completed_messages_and_reports_each_failure()
    {
        // The client fails visibility changes (no server) and reports the second delete entry as failed and the third as missing.
        using var client = new VisibilityClient();
        using var instrumentation = new RelayerInstrumentation();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), [], instrumentation: instrumentation);
        var stopped = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = stopped.Add,
        };
        ActivitySource.AddActivityListener(listener);
        var settlement = new SqsSettlement(tracing, new()
        {
            System = "aws_sqs",
            Destination = "orders"
        });
        Exception? failure = null;
        await using var consumer = new SqsConsumer(Declaration(5), client, "url", static (_, _) => default);
        using var batch = new SqsHandlerBatch(consumer, async (deliveries, _, token) =>
        {
            for (var i = 0; i < deliveries.Length; i++)
            {
                var delivery = deliveries.Span[i];
                await Assert.That(client.Requests).IsEqualTo(0);

                try
                {
                    await delivery.HandlerBatch!.SettleAsync(settlement, delivery, i switch
                    {
                        1 => Disposition.Redeliver(TimeSpan.Zero),
                        2 => Disposition.SettledByHandler,
                        _ => Disposition.Complete,
                    }, token);
                }
                catch (Exception error)
                {
                    await Assert.That(i).IsEqualTo(deliveries.Length - 1);
                    failure = error;
                }
            }
        }, 5);

        // The second pass proves that the reused batch keeps nothing from the first.
        for (var pass = 1; pass <= 2; pass++)
        {
            failure = null;
            client.Requests = 0;
            client.Deleted.Clear();
            stopped.Clear();
            await batch.ProcessAsync(new()
            {
                Messages = new[] { "a", "b", "c", "d", "e" }.Select(id => SqsBatchReceiveTests.Message(id, id)).ToList()
            }, TimeProvider.System.GetTimestamp(), default);

            await Assert.That(client.Deleted).IsEquivalentTo(["a", "d", "e"]);
            var errors = ((AggregateException)failure!).InnerExceptions.Select(error => error.Message).ToArray();
            await Assert.That(errors.Length).IsEqualTo(3);
            await Assert.That(errors[0]).IsEqualTo("SQS could not settle message 'b': no visibility");
            await Assert.That(errors[1]).IsEqualTo("SQS could not settle message 'd': expired");
            await Assert.That(errors[2]).Contains("message 'e': SQS DeleteMessageBatch omitted");
            var span = stopped.Single(activity => activity.DisplayName == "delete orders");
            await Assert.That(span.GetTagItem("messaging.batch.message_count")).IsEqualTo(3);
            await Assert.That(span.GetTagItem("aws.request_id")).IsEqualTo("delete-id");
            await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Error);
        }

        var durations = metrics.Values.Where(value => Equals(value.Tags["messaging.operation.name"], "delete")).ToArray();
        await Assert.That(durations.Length).IsEqualTo(2);
        await Assert.That(durations.All(value => Equals(value.Tags["error.type"], "_OTHER"))).IsTrue();
    }

    private static ConsumerDefinition<AmazonSqsConsumerOptions> Declaration(int size, Action<ReceiveMessageRequest>? configure = null)
    {
        return new("orders", new()
        {
            ConfigureReceive = configure
        }, [], 1, size, TimeSpan.Zero, failure: new()
        {
            DeadLetterEndpoint = "dead"
        });
    }

    private sealed class VisibilityClient() : AmazonSQSClient(new Amazon.Runtime.BasicAWSCredentials("test", "test"),
        new AmazonSQSConfig { ServiceURL = "http://localhost", AuthenticationRegion = "us-east-1" })
    {
        internal readonly List<string> Deleted = [];
        internal int Requests;

        public override Task<ChangeMessageVisibilityResponse> ChangeMessageVisibilityAsync(ChangeMessageVisibilityRequest request,
            CancellationToken cancellationToken = default)
        {
            return Task.FromException<ChangeMessageVisibilityResponse>(new AmazonSQSException("no visibility"));
        }

        public override Task<DeleteMessageBatchResponse> DeleteMessageBatchAsync(DeleteMessageBatchRequest request,
            CancellationToken cancellationToken = default)
        {
            Requests++;
            Deleted.AddRange(request.Entries.Select(entry => entry.ReceiptHandle));
            return Task.FromResult(new DeleteMessageBatchResponse
            {
                ResponseMetadata = new() { RequestId = "delete-id" },
                Successful = [new() { Id = request.Entries[0].Id }],
                Failed = [new() { Id = request.Entries[1].Id, Code = "ReceiptHandleIsInvalid", Message = "expired" }],
            });
        }
    }

    internal sealed class SingleHandler : IHandler<SqsBatchPayload>
    {
        public ValueTask HandleAsync(SqsBatchPayload message, MessageContext context, CancellationToken cancellationToken)
        {
            return default;
        }
    }
}

[Message("tests.sqs.batch")]
public sealed record SqsBatchPayload(int Value);

internal sealed class SqsBatchControl
{
    internal readonly System.Collections.Concurrent.ConcurrentQueue<int[]> Batches = new();
    internal Func<int, int, bool> Fails = static (_, _) => false;
    internal Func<CancellationToken, Task> Gate = static _ => Task.CompletedTask;
}

internal sealed class SqsBatchHandler(SqsBatchControl control) : IBatchHandler<SqsBatchPayload>
{
    public async ValueTask<BatchResult> HandleAsync(Batch<SqsBatchPayload> batch, CancellationToken cancellationToken)
    {
        var values = new int[batch.Items.Count];

        for (var i = 0; i < values.Length; i++)
        {
            var item = batch.Items[i];
            values[i] = item.Message.Value;

            if (control.Fails(item.Message.Value, item.Context.Attempt))
            {
                item.Fail(new InvalidOperationException("failed item"));
            }
        }

        control.Batches.Enqueue(values);
        await control.Gate(cancellationToken);
        return BatchResult.Success;
    }
}
