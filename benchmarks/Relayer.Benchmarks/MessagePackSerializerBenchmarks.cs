using System.Buffers;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using MessagePack;
using Relayer.Serialization;
using Relayer.Serialization.MessagePack;

namespace Relayer.Benchmarks;

/// <summary>Compares adapter dispatch with the same native string formatter and reusable output buffer.</summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
[CategoriesColumn]
public class MessagePackSerializerBenchmarks
{
    private static readonly MessagePackSerializerOptions s_options = MessagePackSerializerOptions.DefaultAot;
    private readonly string _message = "An order for Zoë";
    private readonly ArrayBufferWriter<byte> _buffer = new();
    private readonly IMessageSerializer _serializer = new MessagePackMessageSerializer(s_options);
    private ReadOnlySequence<byte> _source;

    [GlobalSetup]
    public void Setup()
    {
        _source = new ReadOnlySequence<byte>(MessagePackSerializer.Serialize(_message, s_options));
    }

    [Benchmark(Baseline = true), BenchmarkCategory("Write")]
    public int NativeWrite()
    {
        _buffer.Clear();
        MessagePackSerializer.Serialize(_buffer, _message, s_options);
        return _buffer.WrittenCount;
    }

    [Benchmark, BenchmarkCategory("Write")]
    public int RelayerWrite()
    {
        _buffer.Clear();
        _serializer.Serialize(_message, _buffer);
        return _buffer.WrittenCount;
    }

    [Benchmark(Baseline = true), BenchmarkCategory("Read")]
    public string NativeRead()
    {
        return MessagePackSerializer.Deserialize<string>(_source, s_options);
    }

    [Benchmark, BenchmarkCategory("Read")]
    public string RelayerRead()
    {
        return _serializer.Deserialize<string>(_source);
    }
}
