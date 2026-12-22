using System.Runtime.CompilerServices;
using System.Threading.Channels;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Relayer.InMemory;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Measures a batch that waits for its second message after the first has arrived.</summary>
/// <remarks>All results are per two-message batch. Every batch arms the receive timer once.</remarks>
[MemoryDiagnoser]
public class InMemoryBatchWaitBenchmarks
{
    private static readonly OutgoingMessage s_message = new("orders", new byte[] { 42 });
    private readonly ArmedClock _clock = new();
    private readonly Channel<int> _received = Channel.CreateBounded<int>(1);
    private ServiceProvider? _provider;
    private InMemoryTransport? _transport;

    [GlobalSetup]
    public async Task Setup()
    {
        _transport = new("native", new Dictionary<string, InMemoryEndpointOptions> { ["orders"] = new() }, _clock);

        var services = new ServiceCollection();
        services.AddRelayer(static _ =>
        {
        });
        services.AddSingleton<ITransport>(_transport);
        _provider = services.BuildServiceProvider();

        var consumer = new ConsumerDefinition<InMemoryConsumerOptions>("orders", new(), [], concurrency: 1, batchSize: 2, TimeSpan.FromMinutes(1));
        _transport.RegisterBatchConsumer("orders", Receive,
            single => new(_provider, "native", consumer, "orders", singleReceive: single, timeProvider: _clock), group: null, concurrency: 1);
        await _transport.StartAsync(default);
    }

    private ValueTask Receive(ReadOnlyMemory<InMemoryDelivery> deliveries, Memory<Disposition> dispositions, CancellationToken cancellationToken)
    {
        foreach (var delivery in deliveries.Span)
        {
            delivery.Complete();
        }

        if (!_received.Writer.TryWrite(deliveries.Length))
        {
            throw new InvalidOperationException("Completion channel is full.");
        }

        return default;
    }

    [Benchmark(Description = "Partial batch wait (2 messages/batch)")]
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<int> PartialBatchRoundTrip()
    {
        await _transport!.SendAsync(s_message, default);
        await _clock.Armed.ReadAsync();
        await _transport.SendAsync(s_message, default);
        return await _received.Reader.ReadAsync();
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await _transport!.DisposeAsync();
        await _provider!.DisposeAsync();
    }

    // Reports each armed timer, so the second message always arrives during the batch wait.
    private sealed class ArmedClock : TimeProvider
    {
        private readonly Channel<bool> _armed = Channel.CreateUnbounded<bool>();

        internal ChannelReader<bool> Armed => _armed.Reader;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ArmedTimer(base.CreateTimer(callback, state, dueTime, period), _armed.Writer);
            timer.Report(dueTime);
            return timer;
        }
    }

    private sealed class ArmedTimer(ITimer timer, ChannelWriter<bool> armed) : ITimer
    {
        internal void Report(TimeSpan dueTime)
        {
            if (dueTime != Timeout.InfiniteTimeSpan)
            {
                armed.TryWrite(true);
            }
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            var changed = timer.Change(dueTime, period);
            Report(dueTime);
            return changed;
        }

        public void Dispose()
        {
            timer.Dispose();
        }

        public ValueTask DisposeAsync()
        {
            return timer.DisposeAsync();
        }
    }
}
