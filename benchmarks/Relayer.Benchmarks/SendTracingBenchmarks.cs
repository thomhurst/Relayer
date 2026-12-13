using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.PostgreSql;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Compares the real send route and native batch tracing seam with synchronous native sinks, not broker throughput.</summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class SendTracingBenchmarks
{
    private ServiceProvider _provider = null!;
    private IServiceScope _scope = null!;
    private ISender _sender = null!;
    private Sink _sink = null!;
    private IMessageSerializer _serializer = null!;
    private ActivityListener? _listener;
    private Activity? _request;
    private MeterListener? _metrics;
    private readonly Enlistment _outbox = new();
    private OutgoingMessage[] _outboxBatch = [];
    private readonly SendOrder _message = new(42);
    private readonly OutgoingMessage _serialized = new("orders", new byte[] { 1 },
        new KeyValuePair<string, WireString>[] { new("x-route", new("east")), new("x-route", new("west")) });
    private readonly OutgoingMessage _withContext = new("orders", new byte[] { 1 },
        new KeyValuePair<string, WireString>[]
        {
            new("ce_id", new("42")),
            new("ce_type", new("order;v=1")),
            new("ce_source", new("/shop")),
            new("ce_correlationid", new("cart")),
            new("x-route", new("east")),
            new("x-route", new("west")),
            new("traceparent", new("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")),
            new("tracestate", new("vendor=value")),
        });
    private readonly RegionalSendOrder _rawMessage = new(42, "west");
    private readonly ArrayBufferWriter<byte> _body = new();
    private readonly OutgoingMessage[] _batch = [new("orders", new byte[] { 1 }), new("orders", new byte[] { 2 })];

    [Params("NoListener", "AmbientNoListener", "Metrics", "Drop", "Record")]
    public string Mode
    {
        get; set;
    } = "NoListener";

    [GlobalSetup]
    public void Setup()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IOutboxEnlistment>(_outbox);
        services.AddSingleton<ITransport>(provider => new Sink(provider.GetRequiredService<MessageTracing>()));
        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.AddTransport<SendBenchmarkOptions, SendBenchmarkOptions>("sink", transport =>
            {
                transport.Send<SendOrder>("orders");
                transport.Send<RegionalSendOrder>("orders", route => route.SendOptions = new()
                {
                    EnvelopeMode = MessageEnvelopeMode.Raw,
                });
            });
        });
        _provider = services.BuildServiceProvider();
        var tracing = _provider.GetRequiredService<MessageTracing>();

        if (Mode == "AmbientNoListener")
        {
            _request = new Activity("request").SetIdFormat(ActivityIdFormat.W3C).Start();
        }

        if (Mode is "Drop" or "Record")
        {
            _listener = new()
            {
                ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
                Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                    Mode == "Drop" ? ActivitySamplingResult.None : ActivitySamplingResult.AllDataAndRecorded,
            };
            ActivitySource.AddActivityListener(_listener);
        }

        if (Mode == "Metrics")
        {
            var instrumentation = _provider.GetRequiredService<RelayerInstrumentation>();
            _metrics = new()
            {
                InstrumentPublished = (instrument, listener) =>
                {
                    if (ReferenceEquals(instrument.Meter.Scope, instrumentation))
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                },
            };
            _metrics.SetMeasurementEventCallback<long>(static (_, _, _, _) =>
            {
            });
            _metrics.Start();
        }

        var buffered = new BufferedOutboxMessage();
        buffered.Copy(new(Guid.CreateVersion7(), "sink", "benchmark.order;v=1", new("orders", new byte[] { 1 },
            new KeyValuePair<string, WireString>[]
            {
                new("traceparent", new WireString("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")),
            }), DateTimeOffset.UtcNow), 1);
        _outboxBatch = [buffered.ToMessage(), buffered.ToMessage()];
        _scope = _provider.CreateScope();
        _sender = _scope.ServiceProvider.GetRequiredService<ISender>();
        _sink = (Sink)_provider.GetRequiredService<ITransport>();
        _serializer = _provider.GetRequiredService<IMessageSerializer>();
    }

    [Benchmark(Baseline = true), BenchmarkCategory("Single")]
    public ValueTask SerializeAndSendNative()
    {
        _body.Clear();
        _serializer.Serialize(_message, _body);
        return _sink.SendNative(new("orders", _body.WrittenMemory), default);
    }

    [Benchmark, BenchmarkCategory("Single")]
    public ValueTask DirectSend()
    {
        return _sender.SendWithoutOutboxAsync(_message);
    }

    [Benchmark, BenchmarkCategory("Single")]
    public ValueTask SerializedSendWithRepeatedHeaders()
    {
        return _sink.SendAsync(_serialized, default);
    }

    [Benchmark, BenchmarkCategory("Single")]
    public ValueTask SerializedSendWithCreationContext()
    {
        return _sink.SendAsync(_withContext, default);
    }

    [Benchmark, BenchmarkCategory("Single")]
    public ValueTask RawDirectSend()
    {
        return _sender.SendWithoutOutboxAsync(_rawMessage, static options =>
        {
            options.Headers["ce_id"] = "legacy-42";
            options.Headers["ce_type"] = "legacy.invoice";
            options.Headers["ce_source"] = "/legacy";
        });
    }

    [Benchmark(Baseline = true), BenchmarkCategory("Batch")]
    [Arguments(1)]
    [Arguments(2)]
    public ValueTask NativeBatch(int count)
    {
        return _sink.SendBatchNative(_batch.AsMemory(0, count), default);
    }

    [Benchmark, BenchmarkCategory("Batch")]
    [Arguments(1)]
    [Arguments(2)]
    public ValueTask TracedBatch(int count)
    {
        return _sink.SendBatchAsync(_batch.AsMemory(0, count), default);
    }

    [Benchmark, BenchmarkCategory("Single")]
    public ValueTask OutboxEnqueue()
    {
        return _sender.SendViaOutboxAsync(_message);
    }

    [Benchmark(Baseline = true), BenchmarkCategory("OutboxDispatch")]
    public ValueTask NativeOutboxDispatch()
    {
        return _sink.SendBatchNative(_outboxBatch, default);
    }

    [Benchmark, BenchmarkCategory("OutboxDispatch")]
    public ValueTask TracedOutboxDispatch()
    {
        return _sink.SendBatchAsync(_outboxBatch, default);
    }

    [Benchmark(Baseline = true), BenchmarkCategory("SingleOutboxDispatch")]
    public ValueTask NativeSingleOutboxDispatch()
    {
        return _sink.SendNative(_outboxBatch[0], default);
    }

    [Benchmark, BenchmarkCategory("SingleOutboxDispatch")]
    public ValueTask TracedSingleOutboxDispatch()
    {
        return _sink.SendAsync(_outboxBatch[0], default);
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _scope.Dispose();
        _listener?.Dispose();
        _request?.Dispose();
        _metrics?.Dispose();
        _provider.Dispose();
    }

    private sealed class Enlistment : IOutboxEnlistment
    {
        private readonly BufferedOutboxMessage _row = new();

        public bool IsActive => true;

        public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
        {
            _row.Copy(record, 32);
            return default;
        }
    }

    private sealed class Sink : ITransport, ITransportSendTracing, IDisposable
    {
        private readonly SendTracing _tracing;

        public int Bytes
        {
            get; private set;
        }

        internal Sink(MessageTracing tracing)
        {
            _tracing = new(tracing,
                        new()
                        {
                            System = "relayer.inmemory",
                            Destination = "orders"
                        }, SendInstrumented, SendBatchInstrumented);
        }

        public string Name => "sink";

        public SendTracing GetSendTracing(string destination)
        {
            return _tracing;
        }

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                MaxBatchSize = 100
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            return _tracing.SendAsync(message, cancellationToken);
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            return _tracing.SendBatchAsync(messages, cancellationToken);
        }

        private ValueTask SendInstrumented(OutgoingMessage message, CancellationToken cancellationToken)
        {
            _tracing.RecordNativeSend();
            return SendNative(message, cancellationToken);
        }

        private ValueTask SendBatchInstrumented(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            _tracing.RecordNativeSend(messages.Length);
            return SendBatchNative(messages, cancellationToken);
        }

        internal ValueTask SendNative(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Bytes = message.Body.Length;
            return default;
        }

        internal ValueTask SendBatchNative(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            Bytes = messages.Length;
            return default;
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return new(new TopologyReport([]));
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return default;
        }

        public void Dispose()
        {
        }
    }
}
