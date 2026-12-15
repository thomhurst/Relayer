using System.Text.Json;
using System.Text.Json.Serialization;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Relayer.AmazonSqs;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>An SQS batch handler versus the same native receive, handler and batch delete without Relayer.</summary>
/// <remarks>
/// Results are per message. Both paths open one scope with a sender and deserialize every message for each batch. The client
/// returns cached responses, so network and SDK costs are excluded; this is not an end-to-end throughput claim.
/// </remarks>
[MemoryDiagnoser]
public class SqsBatchHandlerBenchmarks
{
    private const int Batches = 64;
    private const int Messages = 10;
    private const string Queue = "benchmark";
    private readonly SqsBatchBenchmarkPayload[] _payloads = new SqsBatchBenchmarkPayload[Messages];
    private Client _client = null!;
    private ServiceProvider _provider = null!;
    private ReceiveMessageRequest _request = null!;
    private DeleteMessageBatchRequest _delete = null!;
    private SqsConsumer _consumer = null!;
    private SqsHandlerBatch _batch = null!;

    [GlobalSetup]
    public void Setup()
    {
        _client = new(Messages);
        _request = new()
        {
            QueueUrl = Queue,
            MaxNumberOfMessages = Messages
        };
        _delete = new()
        {
            QueueUrl = Queue,
            Entries = Enumerable.Range(0, Messages).Select(static i => new DeleteMessageBatchRequestEntry { Id = i.ToString() }).ToList()
        };
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            relayer.Infrastructure().MessageTypes.Add<SqsBatchBenchmarkPayload>("benchmarks.sqs-batch");
            relayer.UseJsonSerializer(SqsBatchBenchmarkJson.Default);
            relayer.AmazonSqs("benchmark", sqs =>
            {
                sqs.Options.Configure(options =>
                {
                    options.SqsClient = _client;
                    options.Queues.Add(new(Queue));
                    options.Queues.Add(new("dead"));
                });
                sqs.Consume(Queue, consumer =>
                {
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = "dead"
                    });
                    consumer.Batch(Messages, TimeSpan.Zero);
                    consumer.Handler<SqsBatchBenchmarkHandler>();
                });
            });
        });
        _provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var declaration = (ConsumerDefinition<AmazonSqsConsumerOptions>)_provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0];
        var tracing = _provider.GetRequiredService<MessageTracing>();
        var endpoint = new MessagingEndpoint
        {
            System = "aws_sqs",
            Destination = Queue
        };
        var failures = new FailurePipeline(_provider, "benchmark", Queue, Queue, nativeRedeliveryOnly: false, declaration.Failure,
            static (context, _) => SqsHostedService.Copy(context), scheduler: null, timeProvider: null);
        var pipeline = new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(),
            _provider.GetRequiredService<MessageTypeRegistry>(), _provider.GetRequiredService<IMessageSerializer>(), failures)
            .Tracing(tracing, endpoint)
            .Settle(new SqsSettlement(tracing, endpoint).SettleBatchItemAsync)
            .BuildBatch(_provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<SqsBatchBenchmarkPayload, SqsBatchBenchmarkHandler>(),
                declaration);
        var receive = new ReceivePipeline<SqsDelivery, SqsMessageBinding>(pipeline, new(), Messages);
        _consumer = new(declaration, _client, Queue, receive.ProcessSettledAsync);
        _batch = new(_consumer, receive.ProcessBatchAsync, Messages);
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = Batches * Messages)]
    public async Task Native()
    {
        for (var i = 0; i < Batches; i++)
        {
            var response = await _client.ReceiveMessageAsync(_request);

            await using (var scope = _provider.CreateAsyncScope())
            {
                // Relayer offers every batch a scoped sender.
                _ = scope.ServiceProvider.GetRequiredService<ISender>();

                for (var message = 0; message < response.Messages.Count; message++)
                {
                    _payloads[message] = JsonSerializer.Deserialize(response.Messages[message].Body, SqsBatchBenchmarkJson.Default.SqsBatchBenchmarkPayload);
                    _delete.Entries[message].ReceiptHandle = response.Messages[message].ReceiptHandle;
                }

                scope.ServiceProvider.GetRequiredService<SqsBatchBenchmarkHandler>().Handle(_payloads);
            }

            EnsureDeleted((await _client.DeleteMessageBatchAsync(_delete)).Successful.Count);
        }
    }

    [Benchmark(OperationsPerInvoke = Batches * Messages)]
    public async Task Relayer()
    {
        var before = _client.Deletes;

        for (var i = 0; i < Batches; i++)
        {
            var receivedAt = TimeProvider.System.GetTimestamp();
            await _batch.ProcessAsync(await _client.ReceiveMessageAsync(_request), receivedAt, default);
        }

        EnsureDeleted((_client.Deletes - before) / Batches * Messages);
    }

    private static void EnsureDeleted(int count)
    {
        if (count != Messages)
        {
            throw new InvalidOperationException("The batch was not deleted.");
        }
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        _batch.Dispose();
        await _consumer.DisposeAsync();
        await _provider.DisposeAsync();
        _client.Dispose();
    }

    private sealed class Client : AmazonSQSClient
    {
        private readonly Task<ReceiveMessageResponse> _receive;
        private readonly Task<DeleteMessageBatchResponse> _delete;
        internal int Deletes;

        internal Client(int messages) : base(new BasicAWSCredentials("test", "test"),
            new AmazonSQSConfig { ServiceURL = "http://localhost", AuthenticationRegion = "us-east-1" })
        {
            _receive = Task.FromResult(new ReceiveMessageResponse
            {
                Messages = Enumerable.Range(0, messages).Select(static i => new Message
                {
                    Body = "{\"Value\":42}",
                    ReceiptHandle = i.ToString(),
                    Attributes = new()
                    {
                        ["ApproximateReceiveCount"] = "1"
                    },
                    MessageAttributes = new()
                    {
                        ["ce_id"] = Text("benchmark"),
                        ["ce_type"] = Text("benchmarks.sqs-batch;v=1")
                    }
                }).ToList()
            });
            _delete = Task.FromResult(new DeleteMessageBatchResponse
            {
                Successful = Enumerable.Range(0, messages).Select(static i => new DeleteMessageBatchResultEntry { Id = i.ToString() }).ToList(),
                Failed = []
            });
        }

        private static MessageAttributeValue Text(string value)
        {
            return new()
            {
                DataType = "String",
                StringValue = value
            };
        }

        public override Task<ReceiveMessageResponse> ReceiveMessageAsync(ReceiveMessageRequest request, CancellationToken cancellationToken = default)
        {
            return _receive;
        }

        public override Task<DeleteMessageBatchResponse> DeleteMessageBatchAsync(DeleteMessageBatchRequest request, CancellationToken cancellationToken = default)
        {
            Deletes++;
            return _delete;
        }
    }
}

public readonly record struct SqsBatchBenchmarkPayload(int Value);

[JsonSerializable(typeof(SqsBatchBenchmarkPayload))]
internal sealed partial class SqsBatchBenchmarkJson : JsonSerializerContext;

public sealed class SqsBatchBenchmarkHandler : IBatchHandler<SqsBatchBenchmarkPayload>
{
    private static readonly InvalidOperationException s_unexpected = new("Unexpected benchmark payload.");

    public ValueTask<BatchResult> HandleAsync(Batch<SqsBatchBenchmarkPayload> batch, CancellationToken cancellationToken)
    {
        foreach (var item in batch)
        {
            if (item.Message.Value != 42)
            {
                return new(BatchResult.Failure(s_unexpected));
            }
        }

        return new(BatchResult.Success);
    }

    public void Handle(ReadOnlySpan<SqsBatchBenchmarkPayload> payloads)
    {
        foreach (var payload in payloads)
        {
            if (payload.Value != 42)
            {
                throw s_unexpected;
            }
        }
    }
}
