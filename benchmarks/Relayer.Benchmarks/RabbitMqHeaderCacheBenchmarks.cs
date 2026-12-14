using BenchmarkDotNet.Attributes;
using RabbitMQ.Client;
using Relayer.RabbitMQ;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Measures borrowed header preparation across changing lengths without broker latency.</summary>
[MemoryDiagnoser]
public class RabbitMqHeaderCacheBenchmarks
{
    private RabbitMqPublisher _publisher = null!;
    private OutgoingMessage[] _messages = null!;
    private int _next;

    [Params(2, 257)]
    public int Shapes
    {
        get; set;
    }

    [GlobalSetup]
    public void Setup()
    {
        _publisher = new(null!);
        _messages = new OutgoingMessage[Shapes];

        for (var i = 0; i < Shapes; i++)
        {
            var value = new byte[i + 3];
            _messages[i] = new("orders", default,
                new KeyValuePair<string, WireString>[] { new("id", new(value.AsMemory(1, i + 1))) });
        }

        for (var i = 0; i < Shapes; i++)
        {
            Prepare();
        }
    }

    [Benchmark]
    public void Prepare()
    {
        _publisher.Prepare(_messages[_next]);
        _publisher.ApplyDelay(0);
        _publisher.Clear();

        if (++_next == Shapes)
        {
            _next = 0;
        }
    }
}

/// <summary>Compares native field-table sizing and encoding for identical AMQP long strings.</summary>
[MemoryDiagnoser]
public class RabbitMqHeaderEncodingBenchmarks
{
    private IAmqpWriteable _array = null!;
    private IAmqpWriteable _slice = null!;
    private byte[] _buffer = null!;

    [Params(36, 1024)]
    public int Length
    {
        get; set;
    }

    [GlobalSetup]
    public void Setup()
    {
        ReadOnlyMemory<byte> slice = new byte[Length + 2].AsMemory(1, Length);
        _array = new BasicProperties { Headers = new Dictionary<string, object?> { ["id"] = slice.ToArray() } };
        _slice = new BasicProperties { Headers = new Dictionary<string, object?> { ["id"] = slice } };
        _buffer = new byte[_array.GetRequiredBufferSize()];
    }

    [Benchmark(Baseline = true)]
    public int ExactArray()
    {
        return _array.WriteTo(_buffer.AsSpan(0, _array.GetRequiredBufferSize()));
    }

    [Benchmark]
    public int BorrowedSlice()
    {
        return _slice.WriteTo(_buffer.AsSpan(0, _slice.GetRequiredBufferSize()));
    }
}
