using System.Buffers;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Relayer.RabbitMQ;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>A RabbitMQ batch handler against the same batching written directly on RabbitMQ.Client.</summary>
/// <remarks>
/// Results are per message. Both paths copy each body into pooled storage, open one scope with a sender for each batch, deserialize
/// every message and acknowledge each one separately. Seed and drain run outside measurement.
/// </remarks>
[MemoryDiagnoser]
public class RabbitMqBatchReceiveBenchmarks
{
    private const int Records = 4096;
    private const int Size = 32;
    private const ushort Prefetch = 128;
    private readonly RabbitMqBatchBenchmarkPayload[] _payloads = new RabbitMqBatchBenchmarkPayload[Size];
    private readonly BasicDeliverEventArgs[] _messages = new BasicDeliverEventArgs[Size];
    private IConnection _connection = null!;
    private IChannel _publisher = null!;
    private IChannel? _raw;
    private ServiceProvider _provider = null!;
    private RabbitMqConsumer? _adapter;
    private string _queue = null!;
    private TaskCompletionSource _completion = null!;
    private int _count;

    [GlobalSetup(Target = nameof(RawClient))]
    public Task SetupRaw()
    {
        return SetupAsync(false);
    }

    [GlobalSetup(Target = nameof(Relayer))]
    public Task SetupRelayer()
    {
        return SetupAsync(true);
    }

    private async Task SetupAsync(bool relayer)
    {
        var uri = Environment.GetEnvironmentVariable("RELAYER_RABBITMQ_URI")
        ?? throw new InvalidOperationException("Set RELAYER_RABBITMQ_URI to a test RabbitMQ broker.");
        var factory = new ConnectionFactory { Uri = new(uri) };
        _connection = await factory.CreateConnectionAsync();
        _publisher = await _connection.CreateChannelAsync(new(true, true));
        _queue = "relayer-batch-benchmark-" + Guid.NewGuid().ToString("N");
        await _publisher.QueueDeclareAsync(_queue, true, false, false);
        var services = new ServiceCollection();
        services.AddSingleton(this);
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<RabbitMqBatchBenchmarkPayload>("benchmarks.rabbit-batch");
            builder.UseJsonSerializer(RabbitMqBatchBenchmarkJson.Default);

            if (!relayer)
            {
                return;
            }

            builder.RabbitMQ("benchmark", rabbit =>
            {
                rabbit.TopologyMode = TopologyMode.None;
                rabbit.Options.Configure(options => options.ConnectionFactory = factory);
                rabbit.Consume(_queue, consumer =>
                {
                    consumer.Options.PrefetchCount = Prefetch;
                    consumer.Batch(Size, TimeSpan.Zero);
                    consumer.Handler<RabbitMqBatchBenchmarkHandler>();
                });
            });
        });

        if (!relayer)
        {
            services.AddScoped<RabbitMqBatchBenchmarkHandler>();
        }

        _provider = services.BuildServiceProvider();

        if (!relayer)
        {
            return;
        }

        foreach (var service in _provider.GetServices<IHostedService>())
        {
            await service.StartAsync(default);
        }

        _adapter = ((RabbitMqNativeTransport)_provider.GetRequiredService<ITransport>()).Consumers.Single();
        await _adapter.StopAsync(default);
    }

    [IterationSetup]
    public void Seed()
    {
        SeedAsync().GetAwaiter().GetResult();
    }

    private async Task SeedAsync()
    {
        _count = 0;
        _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var properties = new BasicProperties
        {
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>
            {
                ["cloudEvents:id"] = "benchmark",
                ["cloudEvents:type"] = "benchmarks.rabbit-batch;v=1"
            }
        };
        var sends = new List<Task>(Size);

        for (var i = 0; i < Records; i++)
        {
            sends.Add(_publisher.BasicPublishAsync("", _queue, true, properties, "{\"Value\":42}"u8.ToArray()).AsTask());

            if (sends.Count == Size)
            {
                await Task.WhenAll(sends);
                sends.Clear();
            }
        }
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = Records)]
    public async Task<int> RawClient()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        _raw = await _connection.CreateChannelAsync(new(false, false, consumerDispatchConcurrency: 1), timeout.Token);
        await _raw.BasicQosAsync(0, Prefetch, false, timeout.Token);
        var received = Channel.CreateUnbounded<BasicDeliverEventArgs>(new()
        {
            SingleReader = true
        });
        await _raw.BasicConsumeAsync(_queue, false, new CopyingConsumer(_raw, received.Writer), timeout.Token);

        while (_count < Records && await received.Reader.WaitToReadAsync(timeout.Token))
        {
            var count = 0;

            while (count < Size && received.Reader.TryRead(out var message))
            {
                _messages[count++] = message;
            }

            await ProcessRawAsync(count, timeout.Token);
        }

        return _count;
    }

    private async ValueTask ProcessRawAsync(int count, CancellationToken token)
    {
        await using (var scope = _provider.CreateAsyncScope())
        {
            // Relayer offers every batch a scoped sender.
            _ = scope.ServiceProvider.GetRequiredService<ISender>();

            for (var i = 0; i < count; i++)
            {
                _payloads[i] = JsonSerializer.Deserialize(_messages[i].Body.Span, RabbitMqBatchBenchmarkJson.Default.RabbitMqBatchBenchmarkPayload);
            }

            scope.ServiceProvider.GetRequiredService<RabbitMqBatchBenchmarkHandler>().Handle(_payloads.AsSpan(0, count));
        }

        for (var i = 0; i < count; i++)
        {
            await _raw!.BasicAckAsync(_messages[i].DeliveryTag, false, token);
            System.Runtime.InteropServices.MemoryMarshal.TryGetArray(_messages[i].Body, out var body);
            ArrayPool<byte>.Shared.Return(body.Array!);
        }
    }

    [Benchmark(OperationsPerInvoke = Records)]
    public async Task<int> Relayer()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await _adapter!.StartAsync(_connection, timeout.Token);
        await _completion.Task.WaitAsync(timeout.Token);
        return _count;
    }

    internal void Completed(int count)
    {
        if (Interlocked.Add(ref _count, count) == Records)
        {
            _completion.TrySetResult();
        }
    }

    [IterationCleanup]
    public void Drain()
    {
        DrainAsync().GetAwaiter().GetResult();
    }

    private async Task DrainAsync()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));

        if (_adapter is not null)
        {
            await _adapter.StopAsync(timeout.Token);
        }
        else if (_raw is not null)
        {
            await _raw.DisposeAsync();
            _raw = null;
        }
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await _provider.DisposeAsync();
        await _publisher.QueueDeleteAsync(_queue, false, false);
        await _publisher.DisposeAsync();
        await _connection.DisposeAsync();
    }

    private sealed class CopyingConsumer(IChannel channel, ChannelWriter<BasicDeliverEventArgs> received) : AsyncDefaultBasicConsumer(channel)
    {
        public override Task HandleBasicDeliverAsync(string consumerTag, ulong deliveryTag, bool redelivered, string exchange,
            string routingKey, IReadOnlyBasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default)
        {
            var copy = ArrayPool<byte>.Shared.Rent(body.Length);
            body.CopyTo(copy);
            received.TryWrite(new(consumerTag, deliveryTag, redelivered, exchange, routingKey, properties, copy.AsMemory(0, body.Length), cancellationToken));
            return Task.CompletedTask;
        }
    }
}

public readonly record struct RabbitMqBatchBenchmarkPayload(int Value);

[JsonSerializable(typeof(RabbitMqBatchBenchmarkPayload))]
internal sealed partial class RabbitMqBatchBenchmarkJson : JsonSerializerContext;

public sealed class RabbitMqBatchBenchmarkHandler(RabbitMqBatchReceiveBenchmarks owner) : IBatchHandler<RabbitMqBatchBenchmarkPayload>
{
    public ValueTask<BatchResult> HandleAsync(Batch<RabbitMqBatchBenchmarkPayload> batch, CancellationToken cancellationToken)
    {
        foreach (var item in batch)
        {
            Verify(item.Message);
        }

        owner.Completed(batch.Count);
        return new(BatchResult.Success);
    }

    public void Handle(ReadOnlySpan<RabbitMqBatchBenchmarkPayload> payloads)
    {
        foreach (var payload in payloads)
        {
            Verify(payload);
        }

        owner.Completed(payloads.Length);
    }

    private static void Verify(RabbitMqBatchBenchmarkPayload payload)
    {
        if (payload.Value != 42)
        {
            throw new InvalidOperationException("Unexpected benchmark payload.");
        }
    }
}
