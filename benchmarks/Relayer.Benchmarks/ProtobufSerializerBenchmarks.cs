using System.Buffers;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Relayer.Serialization;
using Relayer.Serialization.Protobuf;

namespace Relayer.Benchmarks;

/// <summary>Compares adapter dispatch with the same native generated parser and reusable output buffer.</summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
[CategoriesColumn]
public class ProtobufSerializerBenchmarks
{
    private readonly StringValue _message = new() { Value = "An order for Zoë" };
    private readonly ArrayBufferWriter<byte> _buffer = new();
    private readonly IMessageSerializer _serializer = new ProtobufMessageSerializer(types => types.Add(StringValue.Parser));
    private Action<StringValue, IBufferWriter<byte>> _write = null!;
    private Func<ReadOnlySequence<byte>, StringValue> _read = null!;
    private ReadOnlySequence<byte> _source;

    [GlobalSetup]
    public void Setup()
    {
        _write = _serializer.BindWriter<StringValue>();
        _read = _serializer.BindReader<StringValue>();
        _source = new ReadOnlySequence<byte>(_message.ToByteArray());
    }

    [Benchmark(Baseline = true), BenchmarkCategory("Write")]
    public int NativeWrite()
    {
        _buffer.Clear();
        _message.WriteTo(_buffer);
        return _buffer.WrittenCount;
    }

    [Benchmark, BenchmarkCategory("Write")]
    public int RelayerWrite()
    {
        _buffer.Clear();
        _serializer.Serialize(_message, _buffer);
        return _buffer.WrittenCount;
    }

    [Benchmark, BenchmarkCategory("Write")]
    public int ComposedSerialize()
    {
        _buffer.Clear();
        _write(_message, _buffer);
        return _buffer.WrittenCount;
    }

    [Benchmark, BenchmarkCategory("Read")]
    public StringValue ComposedDeserialize()
    {
        return _read(_source);
    }

    [Benchmark(Baseline = true), BenchmarkCategory("Read")]
    public StringValue NativeRead()
    {
        return StringValue.Parser.ParseFrom(_source);
    }

    [Benchmark, BenchmarkCategory("Read")]
    public StringValue RelayerRead()
    {
        return _serializer.Deserialize<StringValue>(_source);
    }
}
