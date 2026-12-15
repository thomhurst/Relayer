using System.Buffers;
using System.Net;
using System.Text.Json.Serialization;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.AMQP;
using RabbitMQ.Stream.Client.Reliable;
using Relayer.Pipeline;
using Relayer.RabbitMQ.Streams;
using Relayer.Serialization;
using Relayer.Transports;
using StreamMessage = RabbitMQ.Stream.Client.Message;

namespace Relayer.Benchmarks;

/// <summary>Windows of confirmed native publishes versus the full JSON and CloudEvents direct send path.</summary>
/// <remarks>The native producer batches on a background loop, so a single awaited send measures only its confirmation latency.</remarks>
[MemoryDiagnoser]
public class RabbitMqStreamsSendBenchmarks
{
    private const int Operations = 1024;
    private readonly RabbitMqStreamsBenchmarkOrder _order = new(42);
    private readonly ArrayBufferWriter<byte> _buffer = new();
    private readonly MessageEnvelope _envelope = new(new("benchmarks.streams.order", 1), "/", new("cloudEvents:"));
    private readonly ValueTask[] _pending = new ValueTask[Operations];
    private StreamSystem _system = null!;
    private Producer _producer = null!;
    private IHost _host = null!;
    private IServiceScope _scope = null!;
    private ISender _sender = null!;
    private ITransport _transport = null!;
    private IMessageSerializer _serializer = null!;
    private readonly SendHeaders _adapterHeaders = new();
    private TaskCompletionSource _confirmed = null!;
    private int _remaining;
    private string _stream = null!;

    /// <summary>Sends started before their confirmations are awaited.</summary>
    [Params(64, 1024)]
    public int InFlight
    {
        get; set;
    }

    [GlobalSetup]
    public async Task Setup()
    {
        _stream = "benchmark_" + Guid.NewGuid().ToString("N");
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(RabbitMqStreamsBenchmarkJson.Default);
            relayer.RabbitMQStreams("benchmark", transport =>
            {
                transport.TopologyMode = TopologyMode.Provision;
                transport.Options.Configure(options =>
                {
                    options.Configuration = RabbitMqStreamsBenchmarkBroker.Configuration();
                    options.Streams.Add(new(_stream)
                    {
                        Configuration = new(_stream)
                        {
                            MaxLengthBytes = 500_000_000,
                            MaxSegmentSizeBytes = 50_000_000,
                        }
                    });
                });
                transport.Send<RabbitMqStreamsBenchmarkOrder>(_stream);
            });
        });
        _host = builder.Build();
        await _host.StartAsync();
        _scope = _host.Services.CreateScope();
        _sender = _scope.ServiceProvider.GetRequiredService<ISender>();
        _transport = _host.Services.GetRequiredService<ITransport>();
        _serializer = _host.Services.GetMessageSerializer("benchmark");
        _system = await StreamSystem.Create(RabbitMqStreamsBenchmarkBroker.Configuration());
        _producer = await Producer.Create(new(_system, _stream)
        {
            ConfirmationHandler = confirmation =>
            {
                if (confirmation.Status != ConfirmationStatus.Confirmed)
                {
                    _confirmed.TrySetException(new InvalidOperationException(confirmation.Status.ToString()));
                }
                else if (Interlocked.Add(ref _remaining, -confirmation.Messages.Count) == 0)
                {
                    _confirmed.TrySetResult();
                }

                return Task.CompletedTask;
            },
        });
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = Operations)]
    public async Task NativeJsonSend()
    {
        for (var sent = 0; sent < Operations; sent += InFlight)
        {
            _confirmed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _remaining = InFlight;

            for (var i = 0; i < InFlight; i++)
            {
                _buffer.Clear();
                _serializer.Serialize(_order, _buffer);
                var headers = new ApplicationProperties();
                _envelope.Write<ApplicationProperties, Headers>(headers, MessageEnvelopeMetadata.Create(default));
                // The producer serializes the message later, so every in-flight message needs its own body.
                await _producer.Send(new StreamMessage(_buffer.WrittenSpan.ToArray())
                {
                    ApplicationProperties = headers,
                    Properties = new()
                    {
                        ContentType = _serializer.ContentType
                    },
                });
            }

            await _confirmed.Task;
        }
    }

    [Benchmark(OperationsPerInvoke = Operations)]
    public async Task RelayerJsonSend()
    {
        for (var sent = 0; sent < Operations; sent += InFlight)
        {
            for (var i = 0; i < InFlight; i++)
            {
                _pending[i] = _sender.SendWithoutOutboxAsync(_order);
            }

            for (var i = 0; i < InFlight; i++)
            {
                await _pending[i];
            }
        }
    }

    /// <summary>Isolates the adapter from the sender's route and deadline handling.</summary>
    [Benchmark(OperationsPerInvoke = Operations)]
    public async Task AdapterJsonSend()
    {
        for (var sent = 0; sent < Operations; sent += InFlight)
        {
            for (var i = 0; i < InFlight; i++)
            {
                _buffer.Clear();
                _adapterHeaders.Clear();
                _serializer.Serialize(_order, _buffer);
                _envelope.Write<SendHeaders, SendHeaders>(_adapterHeaders, MessageEnvelopeMetadata.Create(default));
                _adapterHeaders.Add("content-type", new WireString(_serializer.ContentType));
                // The adapter copies the body and headers before it returns, so the buffers are free for the next send.
                _pending[i] = _transport.SendAsync(new OutgoingMessage(_stream, _buffer.WrittenMemory, _adapterHeaders.Written).WithTracingStarted(), default);
            }

            for (var i = 0; i < InFlight; i++)
            {
                await _pending[i];
            }
        }
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        _scope.Dispose();
        await _producer.Close();
        await _host.StopAsync();
        await ((IAsyncDisposable)_host).DisposeAsync();
        await _system.DeleteStream(_stream);
        await _system.Close();
    }

    private readonly struct Headers : IMessageHeaderWriter<ApplicationProperties>
    {
        public static void SetHeader(ApplicationProperties message, string name, ReadOnlySpan<char> value)
        {
            message[name] = value.ToString();
        }

        public static void RemoveHeader(ApplicationProperties message, string name)
        {
            message.Remove(name);
        }
    }
}

/// <summary>Reads a published stream from the broker: both paths deserialize JSON, resolve the same scoped handler and store the final offset.</summary>
/// <remarks>Each invocation opens and closes one native consumer. The message count amortizes that equal cost.</remarks>
[MemoryDiagnoser]
public class RabbitMqStreamsReceiveBenchmarks
{
    private const int Count = 100_000;
    private StreamSystem _system = null!;
    private ServiceProvider _provider = null!;
    private IMessageSerializer _serializer = null!;
    private ReceivePipeline<RabbitMqStreamDelivery, RabbitMqStreamBinding> _receive = null!;
    private string _stream = null!;
    private int _run;

    [GlobalSetup]
    public async Task Setup()
    {
        _stream = "receive_" + Guid.NewGuid().ToString("N");
        _system = await StreamSystem.Create(RabbitMqStreamsBenchmarkBroker.Configuration());
        await _system.CreateStream(new(_stream));
        await PublishAsync();
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(RabbitMqStreamsBenchmarkJson.Default);
            new ConsumerBuilder<object>(relayer.Services, relayer.Infrastructure().Handlers, "manual").Handler<RabbitMqStreamsBenchmarkHandler>();
        });
        _provider = services.BuildServiceProvider();
        _serializer = _provider.GetRequiredService<IMessageSerializer>();
        var pipeline = new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(),
            _provider.GetRequiredService<MessageTypeRegistry>(), _serializer, static (_, error, _) => ValueTask.FromException(error))
            .Handler(_provider.GetRequiredService<HandlerRegistry>().GetHandler<RabbitMqStreamsBenchmarkOrder, RabbitMqStreamsBenchmarkHandler>()).Build(1);
        _receive = new(pipeline, new("cloudEvents:"), 1);
    }

    private async Task PublishAsync()
    {
        var remaining = Count;
        var confirmed = new TaskCompletionSource();
        var producer = await Producer.Create(new(_system, _stream)
        {
            ConfirmationHandler = confirmation =>
            {
                if (Interlocked.Add(ref remaining, -confirmation.Messages.Count) == 0)
                {
                    confirmed.TrySetResult();
                }

                return Task.CompletedTask;
            },
        });

        for (var i = 0; i < Count; i++)
        {
            await producer.Send(new StreamMessage("{\"Value\":42}"u8.ToArray())
            {
                ApplicationProperties = new()
                {
                    ["cloudEvents:type"] = "benchmarks.streams.order;v=1",
                    ["cloudEvents:id"] = "benchmark",
                    ["cloudEvents:source"] = "/",
                    ["cloudEvents:specversion"] = "1.0",
                },
            });
        }

        await confirmed.Task;
        await producer.Close();
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = Count)]
    public async Task NativeJsonReceive()
    {
        var reference = "native-" + _run++;
        var received = 0;
        var completed = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = await Consumer.Create(new(_system, _stream)
        {
            Reference = reference,
            OffsetSpec = new OffsetTypeFirst(),
            MessageHandler = async (_, _, context, native) =>
            {
                await using var scope = _provider.CreateAsyncScope();
                var message = _serializer.Deserialize<RabbitMqStreamsBenchmarkOrder>(native.Data.Contents);
                await scope.ServiceProvider.GetRequiredService<RabbitMqStreamsBenchmarkHandler>().HandleAsync(message, null!, default);

                if (++received == Count)
                {
                    completed.SetResult(context.Offset);
                }
            },
        });
        var offset = await completed.Task;
        await consumer.Close();
        await _system.StoreOffset(reference, _stream, offset);
    }

    [Benchmark(OperationsPerInvoke = Count)]
    public async Task RelayerJsonReceive()
    {
        var received = 0;
        var completed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var options = new RabbitMqStreamsConsumerOptions
        {
            Reference = "relayer-" + _run++
        };
        var consumer = new RabbitMqStreamConsumer(new(_stream, options, [], 1, 1, TimeSpan.Zero), ReceiveAsync,
            _provider.GetRequiredService<MessageTracing>(), new()
            {
                System = "rabbitmq",
                Destination = _stream
            });
        await consumer.StartAsync(_system, new(false, [_stream]), [], default);
        await completed.Task;
        await consumer.StopAsync(default);

        ValueTask<Disposition> ReceiveAsync(RabbitMqStreamDelivery delivery, CancellationToken token)
        {
            if (++received == Count)
            {
                completed.SetResult();
            }

            return _receive.ProcessAsync(delivery, token);
        }
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await _provider.DisposeAsync();
        await _system.DeleteStream(_stream);
        await _system.Close();
    }
}

internal static class RabbitMqStreamsBenchmarkBroker
{
    internal static StreamSystemConfig Configuration()
    {
        var endpoint = new DnsEndPoint(Environment.GetEnvironmentVariable("RABBITMQ_STREAM_HOST") ?? "localhost",
            int.Parse(Environment.GetEnvironmentVariable("RABBITMQ_STREAM_PORT") ?? "5552"));
        return new()
        {
            Endpoints = [endpoint],
            AddressResolver = new AddressResolver(endpoint),
        };
    }
}

[Message("benchmarks.streams.order")]
public sealed record RabbitMqStreamsBenchmarkOrder(int Value);

public sealed class RabbitMqStreamsBenchmarkHandler : IHandler<RabbitMqStreamsBenchmarkOrder>
{
    public ValueTask HandleAsync(RabbitMqStreamsBenchmarkOrder message, MessageContext context, CancellationToken cancellationToken)
    {
        return default;
    }
}

[JsonSerializable(typeof(RabbitMqStreamsBenchmarkOrder))]
internal partial class RabbitMqStreamsBenchmarkJson : JsonSerializerContext;
