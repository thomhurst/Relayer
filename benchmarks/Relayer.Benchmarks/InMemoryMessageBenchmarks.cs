using BenchmarkDotNet.Attributes;
using Relayer.InMemory;
using Relayer.Transports;

namespace Relayer.Benchmarks;

[MemoryDiagnoser]
public class InMemoryMessageBenchmarks
{
    private readonly InMemoryMessage _message = new();
    private readonly OutgoingMessage _outgoing = new("orders", new byte[100_000],
        Enumerable.Repeat(new KeyValuePair<string, WireString>("key", new("value")), 257).ToArray());

    private readonly OutgoingMessage _small = new("orders", new byte[64 * 1024],
        Enumerable.Repeat(new KeyValuePair<string, WireString>("key", new("value")), 256).ToArray());

    [Benchmark(OperationsPerInvoke = 2)]
    public void CopyAndClearAlternatingDeliveries()
    {
        _message.Copy(_small, measureSize: false);
        _message.Clear();
        CopyAndClearOversizedDelivery();
    }

    [Benchmark]
    public void CopyAndClearOversizedDelivery()
    {
        _message.Copy(_outgoing, measureSize: false);
        _message.Clear();
    }
}
