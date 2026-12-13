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

    [Benchmark]
    public void CopyAndClearOversizedDelivery()
    {
        _message.Copy(_outgoing, measureSize: false);
        _message.Clear();
    }
}
