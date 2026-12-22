using BenchmarkDotNet.Attributes;

namespace Relayer.Benchmarks;

/// <summary>Scheduling and deadline reuse across full scans, excluding database and broker I/O.</summary>
[MemoryDiagnoser]
public class OrderedLaneWorkerBenchmarks
{
    private const int Turns = 32 * 128;

    [Params(1, 4)]
    public int Concurrency
    {
        get; set;
    }

    [Benchmark(OperationsPerInvoke = Turns)]
    public Task Dispatch()
    {
        return OrderedLaneWorker.RunAsync(new Worker(Concurrency), TimeSpan.FromSeconds(30),
            TimeSpan.FromSeconds(1), TimeProvider.System, default, default);
    }

    private sealed class Worker(int concurrency) : IOrderedLaneWorker
    {
        private int _remaining = Turns;

        public int Lanes => 32;

        public int Concurrency => concurrency;

        public bool StopRequested => _remaining == 0;

        public bool IsReady(int lane)
        {
            return true;
        }

        public bool IsAssigned(int lane)
        {
            return true;
        }

        public ValueTask FindReadyAsync(CancellationToken cancellationToken)
        {
            return default;
        }

        public ValueTask RebalanceAsync(CancellationToken cancellationToken)
        {
            return default;
        }

        public ValueTask ReleaseAsync(CancellationToken cancellationToken)
        {
            return default;
        }

        public void DispatchFailed(Exception error)
        {
            throw error;
        }

        public void ReleaseFailed(Exception error)
        {
            throw error;
        }

        public ValueTask<int> DispatchLaneAsync(int lane, int slot, OrderedBatchCancellation cancellation)
        {
            _remaining--;
            return new(1);
        }
    }
}
