using BenchmarkDotNet.Attributes;
using Relayer.Transports;

namespace Relayer.Benchmarks;

// Dedicated workers keep thread startup outside measurement. Compare the three slot access
// patterns with adjacent timestamps and with a cache line between timestamps.
[MemoryDiagnoser]
public class ReceiveHealthBenchmarks
{
    private const int Workers = 4;
    private const int Repetitions = 16384;
    private readonly Barrier _gate = new(Workers + 1);
    private readonly Thread[] _threads = new Thread[Workers];
    private long[] _active = null!;
    private bool _stop;

    [Params("Dense", "Spaced", "Current")]
    public string Layout
    {
        get; set;
    } = null!;

    [Params("RabbitMQ", "ServiceBus", "SQS")]
    public string Transport
    {
        get; set;
    } = null!;

    [GlobalSetup]
    public void Setup()
    {
        _active = new long[Workers * (Layout == "Spaced" ? 8 : 1)];

        for (var i = 0; i < Workers; i++)
        {
            var worker = i;
            _threads[i] = new Thread(() => Run(worker))
            {
                IsBackground = true
            };
            _threads[i].Start();
        }
    }

    [Benchmark(OperationsPerInvoke = Workers * Repetitions)]
    public void Track()
    {
        _gate.SignalAndWait();
        _gate.SignalAndWait();
    }

    private void Run(int worker)
    {
        var current = Layout == "Current";
        var stride = _active.Length / Workers;
        var assigned = Transport == "SQS";
        var rabbit = Transport == "RabbitMQ";

        while (true)
        {
            _gate.SignalAndWait();

            if (_stop)
            {
                return;
            }

            for (var i = 0; i < Repetitions; i++)
            {
                var slot = worker * stride;

                if (assigned)
                {
                    Volatile.Write(ref _active[slot], TimeProvider.System.GetUtcNow().UtcTicks);
                }
                else if (current)
                {
                    slot = ReceiveHealth.Activate(_active, TimeProvider.System);

                    if (slot < 0)
                    {
                        continue;
                    }
                }
                else
                {
                    var ticks = rabbit ? 0 : TimeProvider.System.GetUtcNow().UtcTicks;
                    slot = 0;

                    while (slot < _active.Length && Interlocked.CompareExchange(ref _active[slot], rabbit ? TimeProvider.System.GetUtcNow().UtcTicks : ticks, 0) != 0)
                    {
                        slot += stride;
                    }

                    if (slot == _active.Length)
                    {
                        continue;
                    }
                }

                Volatile.Write(ref _active[slot], 0);
            }

            _gate.SignalAndWait();
        }
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _stop = true;
        _gate.SignalAndWait();

        foreach (var thread in _threads)
        {
            thread.Join();
        }

        _gate.Dispose();
    }
}
