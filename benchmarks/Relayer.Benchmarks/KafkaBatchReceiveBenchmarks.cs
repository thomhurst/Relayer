using System.Text.Json;
using BenchmarkDotNet.Attributes;
using Dekaf;
using Dekaf.Admin;
using Dekaf.Consumer;
using Dekaf.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Kafka;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Broker-backed Kafka batch handlers versus the same Dekaf batch runtime with a raw handler.</summary>
/// <remarks>
/// Results are per record. Partition ordering lets Dekaf fill batches from its buffer. Both paths open one scope with a sender and
/// deserialize every record for each batch. Each invocation replays 4096 records and includes the stop commit.
/// </remarks>
[MemoryDiagnoser]
public class KafkaBatchReceiveBenchmarks
{
    private const int Records = 4096;
    private IAdminClient _admin = null!;
    private IKafkaConsumer<byte[], byte[]> _raw = null!;
    private IKafkaConsumer<byte[], byte[]> _native = null!;
    private KafkaConsumer _adapter = null!;
    private ServiceProvider _provider = null!;
    private ReceivePipeline<KafkaDelivery, KafkaMessageBinding> _receive = null!;
    private PartitionedProcessingOptions _rawOptions = null!;
    private PartitionBatchProcessor<byte[], byte[]> _rawProcessor = null!;
    private KafkaBenchmarkPayload[] _payloads = null!;
    private CancellationTokenSource _run = null!;
    private int _count;
    private string _topic = null!;

    [Params(10, 100)]
    public int BatchSize
    {
        get; set;
    }

    /// <summary>Include the bookkeeping of a closed circuit in the Relayer path.</summary>
    [Params(false, true)]
    public bool CircuitEnabled
    {
        get; set;
    }

    [GlobalSetup]
    public async Task Setup()
    {
        var bootstrap = Environment.GetEnvironmentVariable("RELAYER_KAFKA_BOOTSTRAP_SERVERS")
            ?? throw new InvalidOperationException("Set RELAYER_KAFKA_BOOTSTRAP_SERVERS to a test Kafka broker.");
        _topic = "relayer-batch-receive-benchmark-" + Guid.NewGuid().ToString("N");
        _admin = new AdminClientBuilder().WithBootstrapServers(bootstrap).Build();
        await _admin.CreateTopicsAsync([new() { Name = _topic, NumPartitions = 1, ReplicationFactor = 1 }]);

        await using (var producer = await new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(bootstrap).BuildAsync())
        {
            var headers = new Headers().Add("ce_id", "benchmark").Add("ce_type", "benchmarks.kafka-receive;v=1");
            var body = "{\"Value\":42}"u8.ToArray();

            for (var i = 0; i < Records; i++)
            {
                await producer.ProduceAsync(new()
                {
                    Topic = _topic,
                    Key = null,
                    Value = body,
                    Headers = headers
                });
            }
        }

        _raw = await BuildConsumer(bootstrap, "raw");
        _native = await BuildConsumer(bootstrap, "relayer");
        _payloads = new KafkaBenchmarkPayload[BatchSize];
        _rawOptions = new()
        {
            Ordering = PartitionedProcessingOrder.Partition,
            MaxConcurrentHandlers = 1,
            MaxHandlerBatchSize = BatchSize,
            // Holds the whole replay. A smaller buffer pauses the partition, and the pause delays then dominate both timings.
            MaxBufferedRecordsPerPartition = Records,
            CommitPolicy = PartitionCommitPolicy.CommitCompletedPeriodically,
        };
        _rawProcessor = RawAsync;
        var services = new ServiceCollection();
        services.AddScoped<KafkaBatchBenchmarkHandler>();
        services.AddRelayer(relayer =>
        {
            relayer.Infrastructure().MessageTypes.Add<KafkaBenchmarkPayload>("benchmarks.kafka-receive");
            relayer.UseJsonSerializer(KafkaReceiveBenchmarkJson.Default);

            relayer.Kafka("benchmark", kafka =>
            {
                kafka.Options.Configure(options => options.BootstrapServers.Add(bootstrap));
                kafka.Consume(_topic, consumer =>
                {
                    consumer.Options.Group = _topic + "relayer";
                    consumer.Batch(BatchSize, TimeSpan.Zero);
                    consumer.Handler<KafkaBatchBenchmarkHandler>();
                });
            });
        });
        _provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var tracing = _provider.GetRequiredService<MessageTracing>();
        _adapter = new(() => _native, tracing, _topic, _topic + "relayer", _rawOptions, 1, batchSize: BatchSize)
        {
            ReceiveBatch = ReceiveAsync
        };
        var failures = new FailurePipeline(_provider, "benchmark", _topic, _adapter.Endpoint.ConsumerGroup!,
            new()
            {
                DeadLetterEndpoint = _topic + ".dead-letter"
            }, KafkaHostedService.Copy);
        var pipeline = new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(),
            _provider.GetRequiredService<MessageTypeRegistry>(), _provider.GetRequiredService<IMessageSerializer>(),
            failures, _provider.GetService<IFailureClassifier>())
            .Tracing(tracing, _adapter.Endpoint)
            .BuildBatch(_provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<KafkaBenchmarkPayload, KafkaBatchBenchmarkHandler>(),
                _provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0]);
        _receive = new ReceivePipeline<KafkaDelivery, KafkaMessageBinding>(pipeline, new(), BatchSize);

        if (CircuitEnabled)
        {
            var telemetry = _provider.GetRequiredService<RelayerInstrumentation>().CreateEndpoint(new()
            {
                System = _adapter.Endpoint.System,
                Destination = _adapter.Endpoint.Destination,
                ConsumerGroup = _adapter.Endpoint.ConsumerGroup,
            });
            _adapter.ConfigureCircuit(new(), pipeline, telemetry, TimeProvider.System);
        }
    }

    private async Task<IKafkaConsumer<byte[], byte[]>> BuildConsumer(string bootstrap, string suffix)
    {
        var consumer = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(bootstrap).WithGroupId(_topic + suffix)
            .WithOffsetCommitMode(OffsetCommitMode.Manual).WithAutoOffsetStore(false).WithAutoOffsetReset(AutoOffsetReset.Earliest)
            // The fetch left waiting at the end of the topic otherwise dominates the next replay.
            .WithFetchMaxWait(TimeSpan.FromMilliseconds(1)).Build();
        consumer.Assign(new TopicPartition(_topic, 0));
        await consumer.InitializeAsync();
        return consumer;
    }

    [IterationSetup]
    public void Rewind()
    {
        _raw.Seek(new(_topic, 0, 0));
        _native.Seek(new(_topic, 0, 0));
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = Records)]
    public Task<int> RawDekaf()
    {
        return RunAsync(_raw, _rawProcessor, _rawOptions);
    }

    [Benchmark(OperationsPerInvoke = Records)]
    public Task<int> Relayer()
    {
        return RunAsync(_native, _adapter.BatchProcessor, _adapter.Options);
    }

    private async Task<int> RunAsync(IKafkaConsumer<byte[], byte[]> consumer, PartitionBatchProcessor<byte[], byte[]> processor,
        PartitionedProcessingOptions options)
    {
        _count = 0;
        using var run = _run = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        try
        {
            await consumer.RunPartitionedBatchesAsync(processor, options, run.Token);
        }
        catch (OperationCanceledException) when (_count >= Records)
        {
        }

        if (_count < Records)
        {
            throw new InvalidOperationException("Native run ended before all benchmark records.");
        }

        return _count;
    }

    private void Completed(int count)
    {
        _count += count;

        if (_count == Records)
        {
            _run.Cancel();
        }
    }

    private async ValueTask RawAsync(PartitionBatchProcessorContext<byte[], byte[]> context,
        IReadOnlyList<ConsumeResult<byte[], byte[]>> records, CancellationToken cancellationToken)
    {
        await using var scope = _provider.CreateAsyncScope();
        // Relayer offers every batch a scoped sender.
        _ = scope.ServiceProvider.GetRequiredService<ISender>();

        for (var i = 0; i < records.Count; i++)
        {
            _payloads[i] = JsonSerializer.Deserialize(records[i].Value, KafkaReceiveBenchmarkJson.Default.KafkaBenchmarkPayload);
        }

        scope.ServiceProvider.GetRequiredService<KafkaBatchBenchmarkHandler>().Handle(_payloads.AsSpan(0, records.Count));
        Completed(records.Count);
    }

    private async ValueTask ReceiveAsync(KafkaBatch batch, CancellationToken cancellationToken)
    {
        await _receive.ProcessHandlerBatchAsync(batch, cancellationToken);
        Completed(batch.Count);
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        if (_adapter is not null)
        {
            await _adapter.DisposeAsync();
        }

        if (_raw is not null)
        {
            await _raw.DisposeAsync();
        }

        if (_provider is not null)
        {
            await _provider.DisposeAsync();
        }

        if (_admin is not null)
        {
            try
            {
                if (_topic is not null)
                {
                    await _admin.DeleteTopicsAsync([_topic]);
                }
            }
            finally
            {
                await _admin.DisposeAsync();
            }
        }
    }
}

public sealed class KafkaBatchBenchmarkHandler : IBatchHandler<KafkaBenchmarkPayload>
{
    private static readonly InvalidOperationException s_unexpected = new("Unexpected benchmark payload.");

    public ValueTask<BatchResult> HandleAsync(Batch<KafkaBenchmarkPayload> batch, CancellationToken cancellationToken)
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

    public void Handle(ReadOnlySpan<KafkaBenchmarkPayload> payloads)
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
