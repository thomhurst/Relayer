using System.Text;
using BenchmarkDotNet.Attributes;

namespace Relayer.Benchmarks;

[MemoryDiagnoser]
public class ReplyCorrelationBenchmarks
{
    private readonly RequestReplies<int, int> _replies = new("rpc", "requests", "replies", new() { MaxPendingRequests = 1 });
    private WireString _lateReply;

    [GlobalSetup]
    public void Setup()
    {
        var previous = _replies.Reserve();
        _lateReply = new(Encoding.UTF8.GetBytes(previous.Correlation));
        _replies.Release(previous);
        _replies.Reserve();
    }

    // A late reply to an occupied slot measures matching without request or completion allocations.
    [Benchmark]
    public void MatchLateReply()
    {
        _replies.Complete(42, _lateReply);
    }
}
