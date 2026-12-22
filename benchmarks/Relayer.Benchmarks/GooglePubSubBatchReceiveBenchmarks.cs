using System.Buffers;
using System.Threading.Channels;
using BenchmarkDotNet.Attributes;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Net.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.GooglePubSub;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>A Pub/Sub batch handler against the same batching written directly on SubscriberClient.</summary>
/// <remarks>
/// Results are per message. Both paths keep each native callback open until its message is handled, open one scope with a sender for
/// each batch and deserialize every message. Publishing and shutdown run outside measurement.
/// </remarks>
[MemoryDiagnoser]
public class GooglePubSubBatchReceiveBenchmarks
{
    private const int Records = 512;
    private const int Size = 32;
    private readonly PubSubBenchmarkOrder[] _orders = new PubSubBenchmarkOrder[Size];
    private readonly Open[] _open = new Open[Size];
    private readonly PubSubReceiveCounter _counter = new();
    private readonly PubsubMessage[] _messages = new PubsubMessage[Records];
    private GrpcChannel _channel = null!;
    private PublisherServiceApiClient _publisher = null!;
    private SubscriberServiceApiClient _subscriber = null!;
    private ServiceProvider _provider = null!;
    private IMessageSerializer _serializer = null!;
    private GooglePubSubTransport? _transport;
    private SubscriberClient? _raw;
    private string _topic = null!;
    private string _subscription = null!;

    [GlobalSetup(Target = nameof(NativeClient))]
    public Task SetupNative()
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
        var address = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST") ?? throw new InvalidOperationException("Set PUBSUB_EMULATOR_HOST to a Pub/Sub emulator.");
        _channel = GrpcChannel.ForAddress("http://" + address);
        _publisher = new PublisherServiceApiClientImpl(new Publisher.PublisherClient(_channel), null, null);
        _subscriber = new SubscriberServiceApiClientImpl(new Subscriber.SubscriberClient(_channel), null, null);
        var topic = TopicName.FromProjectTopic("relayer-test", "batch-benchmark-" + Guid.NewGuid().ToString("N"));
        _topic = topic.ToString();
        _subscription = _topic.Replace("/topics/", "/subscriptions/", StringComparison.Ordinal);
        await _publisher.CreateTopicAsync(_topic);
        await _publisher.CreateTopicAsync(_topic + "-dead");
        await _subscriber.CreateSubscriptionAsync(new Subscription { Name = _subscription, Topic = _topic, AckDeadlineSeconds = 60 });

        for (var i = 0; i < Records; i++)
        {
            var message = new PubsubMessage { Data = ByteString.CopyFromUtf8("{\"Value\":42}") };
            message.Attributes["ce-type"] = "benchmarks.pubsub.order;v=1";
            message.Attributes["ce-id"] = "benchmark";
            message.Attributes["ce-source"] = "/";
            message.Attributes["ce-specversion"] = "1.0";
            _messages[i] = message;
        }

        var services = new ServiceCollection();
        services.AddSingleton(_counter);
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<PubSubBenchmarkOrder>("benchmarks.pubsub.order");
            builder.UseJsonSerializer(PubSubBenchmarkJson.Default);

            if (!relayer)
            {
                return;
            }

            builder.GooglePubSub("benchmark", pubsub =>
            {
                pubsub.TopologyMode = TopologyMode.None;
                pubsub.Options.Configure(options =>
                {
                    options.Publisher = _publisher;
                    options.Subscriber = _subscriber;
                    options.PublisherSettings.EnableMessageOrdering = true;
                    options.Topics.Add(topic);
                    options.Topics.Add(TopicName.Parse(_topic + "-dead"));
                    options.Subscriptions.Add(new()
                    {
                        Name = _subscription,
                        Topic = _topic
                    });
                });
                pubsub.Consume(_subscription, consumer =>
                {
                    consumer.Options.Settings = Settings();
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = _topic + "-dead"
                    });
                    consumer.Batch(Size, TimeSpan.Zero);
                    consumer.Handler<PubSubBatchBenchmarkHandler>();
                });
            });
        });

        if (!relayer)
        {
            services.AddScoped<PubSubBatchBenchmarkHandler>();
        }

        _provider = services.BuildServiceProvider();
        _serializer = _provider.GetRequiredService<IMessageSerializer>();

        if (!relayer)
        {
            return;
        }

        foreach (var service in _provider.GetServices<IHostedService>())
        {
            await service.StartAsync(default);
        }

        _transport = _provider.GetRequiredKeyedService<GooglePubSubTransport>("benchmark");
        await _transport.StopAsync(default);
    }

    private static SubscriberClient.Settings Settings()
    {
        return new()
        {
            FlowControlSettings = new(Size, null)
        };
    }

    [IterationSetup]
    public void Publish()
    {
        _counter.Begin(Records);
        _publisher.PublishAsync(_topic, _messages).GetAwaiter().GetResult();
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = Records)]
    public async Task NativeClient()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var received = Channel.CreateUnbounded<Open>(new()
        {
            SingleReader = true
        });
        _raw = new SubscriberClientImpl(SubscriptionName.Parse(_subscription), [_subscriber], Settings(), static () => Task.CompletedTask);
        _ = _raw.StartAsync((message, _) =>
        {
            var reply = new TaskCompletionSource<SubscriberClient.Reply>();
            received.Writer.TryWrite(new(message, reply));
            return reply.Task;
        });

        while (!_counter.Completion.IsCompleted && await received.Reader.WaitToReadAsync(timeout.Token))
        {
            var count = 0;

            while (count < Size && received.Reader.TryRead(out var open))
            {
                _open[count++] = open;
            }

            await ProcessNativeAsync(count);
        }
    }

    private async ValueTask ProcessNativeAsync(int count)
    {
        await using (var scope = _provider.CreateAsyncScope())
        {
            // Relayer offers every batch a scoped sender.
            _ = scope.ServiceProvider.GetRequiredService<ISender>();

            for (var i = 0; i < count; i++)
            {
                _orders[i] = _serializer.Deserialize<PubSubBenchmarkOrder>(new ReadOnlySequence<byte>(_open[i].Message.Data.Memory));
            }

            scope.ServiceProvider.GetRequiredService<PubSubBatchBenchmarkHandler>().Handle(_orders.AsSpan(0, count));
        }

        for (var i = 0; i < count; i++)
        {
            _open[i].Reply.SetResult(SubscriberClient.Reply.Ack);
        }
    }

    [Benchmark(OperationsPerInvoke = Records)]
    public async Task Relayer()
    {
        await _transport!.StartAsync(default);
        await _counter.Completion.WaitAsync(TimeSpan.FromSeconds(30));
    }

    [IterationCleanup]
    public void Stop()
    {
        StopAsync().GetAwaiter().GetResult();
    }

    private async Task StopAsync()
    {
        if (_transport is not null)
        {
            await _transport.StopAsync(default);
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
        await _subscriber.DeleteSubscriptionAsync(_subscription);
        await _publisher.DeleteTopicAsync(_topic);
        await _publisher.DeleteTopicAsync(_topic + "-dead");
        _channel.Dispose();
    }

    private readonly record struct Open(PubsubMessage Message, TaskCompletionSource<SubscriberClient.Reply> Reply);
}

public sealed class PubSubBatchBenchmarkHandler(PubSubReceiveCounter counter) : IBatchHandler<PubSubBenchmarkOrder>
{
    public ValueTask<BatchResult> HandleAsync(Batch<PubSubBenchmarkOrder> batch, CancellationToken cancellationToken)
    {
        foreach (var item in batch)
        {
            counter.Record(item.Message);
        }

        return new(BatchResult.Success);
    }

    public void Handle(ReadOnlySpan<PubSubBenchmarkOrder> orders)
    {
        foreach (var order in orders)
        {
            counter.Record(order);
        }
    }
}
