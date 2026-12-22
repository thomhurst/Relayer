using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.AzureServiceBus;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>A Service Bus batch handler against the same batching written directly on the native processor.</summary>
/// <remarks>
/// Results are per message. Both paths hold one native callback open for each message, open one scope with a sender for each batch,
/// deserialize every message and complete the messages of a batch at the same time. Both are measured until the last native
/// callback has ended, which is after its message is settled. Seed and the native stop run outside measurement.
/// </remarks>
[MemoryDiagnoser]
public class ServiceBusBatchReceiveBenchmarks
{
    private const int Records = 512;
    private const int Size = 32;
    private readonly ServiceBusBatchBenchmarkPayload[] _payloads = new ServiceBusBatchBenchmarkPayload[Size];
    private readonly OpenCallback[] _callbacks = new OpenCallback[Size];
    private readonly Task[] _completions = new Task[Size];
    private ServiceBusAdministrationClient _admin = null!;
    private MeasuredClient _client = null!;
    private ServiceBusSender _sender = null!;
    private ServiceBusProcessor? _processor;
    private ServiceBusConsumer? _adapter;
    private ServiceProvider _provider = null!;
    private Channel<OpenCallback> _received = null!;
    private string _queue = null!;
    private TaskCompletionSource _completion = null!;
    private int _count;

    [GlobalSetup(Target = nameof(RawSdk))]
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
        var connection = Environment.GetEnvironmentVariable("RELAYER_SERVICEBUS_CONNECTION_STRING")
        ?? throw new InvalidOperationException("Set RELAYER_SERVICEBUS_CONNECTION_STRING to a test Service Bus namespace.");
        _admin = new(Environment.GetEnvironmentVariable("RELAYER_SERVICEBUS_ADMIN_CONNECTION_STRING") ?? connection);
        _queue = "relayer-batch-benchmark-" + Guid.NewGuid().ToString("N");
        await _admin.CreateQueueAsync(new CreateQueueOptions(_queue) { DefaultMessageTimeToLive = TimeSpan.FromHours(1) });
        _client = new(this, connection, new ServiceBusClientOptions { RetryOptions = new() { TryTimeout = TimeSpan.FromSeconds(3) } });
        _sender = _client.CreateSender(_queue);
        var services = new ServiceCollection();
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<ServiceBusBatchBenchmarkPayload>("benchmarks.servicebus-batch");
            builder.UseJsonSerializer(ServiceBusBatchBenchmarkJson.Default);

            if (!relayer)
            {
                return;
            }

            builder.ServiceBus("benchmark", bus =>
            {
                bus.TopologyMode = TopologyMode.None;
                bus.Options.Configure(options => options.Client = _client);
                bus.Consume(_queue, consumer =>
                {
                    consumer.Options.ProcessorOptions = ProcessorOptions();
                    consumer.Batch(Size, TimeSpan.Zero);
                    consumer.Handler<ServiceBusBatchBenchmarkHandler>();
                });
            });
        });

        if (!relayer)
        {
            services.AddScoped<ServiceBusBatchBenchmarkHandler>();
        }

        _provider = services.BuildServiceProvider();

        if (!relayer)
        {
            _processor = _client.CreateProcessor(_queue, ProcessorOptions());
            _processor.ProcessMessageAsync += args =>
            {
                var callback = new OpenCallback(args);
                _received.Writer.TryWrite(callback);
                return callback.Task;
            };
            _processor.ProcessErrorAsync += args =>
            {
                _completion.TrySetException(args.Exception);
                return Task.CompletedTask;
            };
            return;
        }

        foreach (var service in _provider.GetServices<IHostedService>())
        {
            await service.StartAsync(default);
        }

        _adapter = _provider.GetRequiredKeyedService<ServiceBusSendTransport>("benchmark").Consumers.Single();
        await _adapter.StopAsync(default);
    }

    private static ServiceBusProcessorOptions ProcessorOptions()
    {
        return new()
        {
            AutoCompleteMessages = false,
            MaxConcurrentCalls = Size,
            PrefetchCount = Size * 2,
        };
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

        for (var sent = 0; sent < Records; sent += Size)
        {
            await _sender.SendMessagesAsync(Enumerable.Range(0, Size).Select(static _ =>
            {
                var message = new ServiceBusMessage("{\"Value\":42}"u8.ToArray());
                message.ApplicationProperties["cloudEvents:id"] = "benchmark";
                message.ApplicationProperties["cloudEvents:type"] = "benchmarks.servicebus-batch;v=1";
                return message;
            }));
        }
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = Records)]
    public async Task<int> RawSdk()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        _received = Channel.CreateUnbounded<OpenCallback>(new()
        {
            SingleReader = true
        });
        await _processor!.StartProcessingAsync(timeout.Token);

        var handled = 0;

        while (handled < Records && await _received.Reader.WaitToReadAsync(timeout.Token))
        {
            var count = 0;

            while (count < Size && _received.Reader.TryRead(out var callback))
            {
                _callbacks[count++] = callback;
            }

            await ProcessRawAsync(count, timeout.Token);
            handled += count;
        }

        await _completion.Task.WaitAsync(timeout.Token);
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
                var message = _callbacks[i].Args.Message;
                var body = message.GetRawAmqpMessage().Body.TryGetData(out var sections) && sections is IReadOnlyList<ReadOnlyMemory<byte>> { Count: 1 } indexed ? indexed[0] : message.Body.ToMemory();
                _payloads[i] = JsonSerializer.Deserialize(body.Span, ServiceBusBatchBenchmarkJson.Default.ServiceBusBatchBenchmarkPayload);
            }

            scope.ServiceProvider.GetRequiredService<ServiceBusBatchBenchmarkHandler>().Handle(_payloads.AsSpan(0, count));
        }

        for (var i = 0; i < count; i++)
        {
            _completions[i] = _callbacks[i].Args.CompleteMessageAsync(_callbacks[i].Args.Message, token);
        }

        for (var i = 0; i < count; i++)
        {
            await _completions[i];
        }

        for (var i = 0; i < count; i++)
        {
            _callbacks[i].SetResult();
        }
    }

    [Benchmark(OperationsPerInvoke = Records)]
    public async Task<int> Relayer()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await _adapter!.StartAsync(timeout.Token);
        await _completion.Task.WaitAsync(timeout.Token);
        return _count;
    }

    private void CallbackEnded()
    {
        if (Interlocked.Increment(ref _count) == Records)
        {
            _completion.TrySetResult();
        }
    }

    [IterationCleanup]
    public void Drain()
    {
        DrainAsync().GetAwaiter().GetResult();
    }

    private Task DrainAsync()
    {
        return _adapter?.StopAsync(default) ?? _processor!.StopProcessingAsync();
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        if (_processor is not null)
        {
            await _processor.DisposeAsync();
        }

        await _provider.DisposeAsync();
        await _sender.DisposeAsync();
        await _client.DisposeAsync();
        await _admin.DeleteQueueAsync(_queue);
    }

    // Both paths get their processor here, so the same code ends both measurements.
    private sealed class MeasuredClient(ServiceBusBatchReceiveBenchmarks owner, string connection, ServiceBusClientOptions options) : ServiceBusClient(connection, options)
    {
        public override ServiceBusProcessor CreateProcessor(string queueName, ServiceBusProcessorOptions options)
        {
            return new MeasuredProcessor(owner, this, queueName, options);
        }
    }

    private sealed class MeasuredProcessor(ServiceBusBatchReceiveBenchmarks owner, ServiceBusClient client, string queue, ServiceBusProcessorOptions options) : ServiceBusProcessor(client, queue, options)
    {
        protected override async Task OnProcessMessageAsync(ProcessMessageEventArgs args)
        {
            await base.OnProcessMessageAsync(args).ConfigureAwait(false);
            owner.CallbackEnded();
        }
    }

    private sealed class OpenCallback(ProcessMessageEventArgs args) : TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    {
        internal ProcessMessageEventArgs Args
        {
            get;
        } = args;
    }
}

public readonly record struct ServiceBusBatchBenchmarkPayload(int Value);

[JsonSerializable(typeof(ServiceBusBatchBenchmarkPayload))]
internal sealed partial class ServiceBusBatchBenchmarkJson : JsonSerializerContext;

public sealed class ServiceBusBatchBenchmarkHandler : IBatchHandler<ServiceBusBatchBenchmarkPayload>
{
    public ValueTask<BatchResult> HandleAsync(Batch<ServiceBusBatchBenchmarkPayload> batch, CancellationToken cancellationToken)
    {
        foreach (var item in batch)
        {
            Verify(item.Message);
        }

        return new(BatchResult.Success);
    }

    public void Handle(ReadOnlySpan<ServiceBusBatchBenchmarkPayload> payloads)
    {
        foreach (var payload in payloads)
        {
            Verify(payload);
        }
    }

    private static void Verify(ServiceBusBatchBenchmarkPayload payload)
    {
        if (payload.Value != 42)
        {
            throw new InvalidOperationException("Unexpected benchmark payload.");
        }
    }
}
