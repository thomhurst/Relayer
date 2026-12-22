using System.Text.Json.Serialization;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Relayer.Nats;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Native fetch, JSON, one batch handler call and a confirmed ACK for each message, with the ACKs of a batch in flight together. Publication is outside the measurement.</summary>
[MemoryDiagnoser]
public class NatsBatchHandlerBenchmarks
{
    // Keeps each measured iteration long enough, because IterationSetup turns off the automatic invocation count.
    private const int Count = 4096;
    private const int BatchSize = 64;
    private static readonly TimeSpan s_wait = TimeSpan.FromSeconds(5);
    private readonly NatsJSFetchOpts _fetch = new()
    {
        MaxMsgs = BatchSize,
        Expires = s_wait
    };
    // A consumer that can stop passes a cancelable token, and the native waits allocate only for such tokens.
    private readonly CancellationTokenSource _stop = new();
    private readonly Disposition[] _dispositions = new Disposition[BatchSize];
    private readonly NatsHeaders _headers = new()
    {
        ["ce-type"] = "benchmarks.nats.batch;v=1",
        ["ce-id"] = "benchmark",
        ["ce-source"] = "/",
        ["ce-specversion"] = "1.0",
    };
    private readonly byte[] _body = "{\"Value\":42}"u8.ToArray();
    private NatsConnection _connection = null!;
    private NatsJSContext _js = null!;
    private INatsJSConsumer _consumer = null!;
    private ServiceProvider _provider = null!;
    private IMessageSerializer _serializer = null!;
    private ReceivePipeline<NatsDelivery, NatsBinding> _receive = null!;
    private NatsBatchReceiver _receiver = null!;
    private string _stream = null!;

    [GlobalSetup]
    public async Task Setup()
    {
        _connection = new(new NatsOpts { Url = Environment.GetEnvironmentVariable("NATS_URL") ?? "nats://localhost:4222" });
        _js = new(_connection);
        _stream = "batch_" + Guid.NewGuid().ToString("N");
        await _js.CreateStreamAsync(new(_stream, [_stream])
        {
            Storage = StreamConfigStorage.Memory
        });
        _consumer = await _js.CreateConsumerAsync(_stream, new ConsumerConfig("worker"));
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(NatsBatchBenchmarkJson.Default);
            relayer.Nats("benchmark", nats =>
            {
                nats.Options.Configure(options => options.Consumers.Add(new(_stream, "worker")));
                nats.Consume("worker", consumer =>
                {
                    consumer.Options.Stream = _stream;
                    consumer.Batch(BatchSize, s_wait);
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = "unused"
                    });
                    consumer.Handler<NatsBatchBenchmarkHandler>();
                });
            });
        });
        _provider = services.BuildServiceProvider();
        _serializer = _provider.GetRequiredService<IMessageSerializer>();
        var definition = (ConsumerDefinition<NatsConsumerOptions>)_provider.GetRequiredService<RelayerConfiguration>()
            .Transports.Single().Consumers.Single();
        var worker = new NatsConsumerWorker(_stream, "worker", new(), 1, _provider.GetRequiredService<MessageTracing>());
        var pipeline = new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(),
            _provider.GetRequiredService<MessageTypeRegistry>(), _serializer, static (_, error, _) => ValueTask.FromException(error))
            .SettleBatchConcurrently(worker.SettleBatchItemAsync, NatsConsumerWorker.BatchItemSettled)
            .BuildBatch(_provider.GetRequiredService<HandlerRegistry>().Descriptors.Single(definition.Selects), definition);
        _receive = new(pipeline, new("ce-"), BatchSize);
        _receiver = new(_consumer, NatsBatchRequests.Create(definition)!, _stop.Token, _stop.Token);
    }

    [IterationSetup]
    public void PublishIteration()
    {
        PublishAsync().GetAwaiter().GetResult();
    }

    private async Task PublishAsync()
    {
        for (var i = 0; i < Count; i++)
        {
            var ack = await _js.PublishAsync(_stream, _body, NatsRawSerializer<byte[]>.Default, headers: _headers);
            ack.EnsureSuccess();
        }
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = Count)]
    public async Task NativeBatch()
    {
        var messages = new INatsJSMsg<ReadOnlyMemory<byte>>[BatchSize];
        var acknowledgements = new ValueTask[BatchSize];

        for (var handled = 0; handled < Count;)
        {
            var count = 0;

            await foreach (var message in _consumer.FetchAsync(_fetch, NatsRawSerializer<ReadOnlyMemory<byte>>.Default, _stop.Token))
            {
                message.EnsureSuccess();
                // Holds the delivery count, which a raw consumer also needs to recognize redelivered messages.
                _ = message.Metadata;
                messages[count++] = message;
            }

            await using (var scope = _provider.CreateAsyncScope())
            {
                var handler = scope.ServiceProvider.GetRequiredService<NatsBatchBenchmarkHandler>();

                for (var i = 0; i < count; i++)
                {
                    handler.Total += _serializer.Deserialize<NatsBatchBenchmarkOrder>(new(messages[i].Data)).Value;
                }
            }

            for (var i = 0; i < count; i++)
            {
                acknowledgements[i] = messages[i].AckAsync(new()
                {
                    DoubleAck = true
                }, _stop.Token);
            }

            for (var i = 0; i < count; i++)
            {
                await acknowledgements[i];
            }

            handled += count;
        }
    }

    [Benchmark(OperationsPerInvoke = Count)]
    public async Task RelayerBatch()
    {
        for (var handled = 0; handled < Count;)
        {
            var count = await _receiver.ReceiveAsync();
            await _receive.ProcessBatchAsync(_receiver.Deliveries, _dispositions);
            _receiver.Clear();
            handled += count;
        }
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        _receiver?.Dispose();
        _stop.Dispose();

        if (_js is not null)
        {
            await _js.DeleteStreamAsync(_stream);
        }

        if (_connection is not null)
        {
            await _connection.DisposeAsync();
        }

        if (_provider is not null)
        {
            await _provider.DisposeAsync();
        }
    }
}

[Message("benchmarks.nats.batch")]
public sealed record NatsBatchBenchmarkOrder(int Value);

public sealed class NatsBatchBenchmarkHandler : IBatchHandler<NatsBatchBenchmarkOrder>
{
    internal long Total;

    public ValueTask<BatchResult> HandleAsync(Batch<NatsBatchBenchmarkOrder> batch, CancellationToken cancellationToken)
    {
        foreach (var item in batch)
        {
            Total += item.Message.Value;
        }

        return new(BatchResult.Success);
    }
}

[JsonSerializable(typeof(NatsBatchBenchmarkOrder))]
internal partial class NatsBatchBenchmarkJson : JsonSerializerContext;
