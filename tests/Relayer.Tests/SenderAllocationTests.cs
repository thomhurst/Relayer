using Microsoft.Extensions.DependencyInjection;
using static Relayer.Tests.SenderTests;

namespace Relayer.Tests;

// Thread-local allocation assertions for the direct send path, kept apart from SenderTests so that
// mutation runs can exclude them (https://github.com/StuDevLabs/mutato/issues/939).
public class SenderAllocationTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Direct_send_has_zero_steady_state_allocations_with_the_default_serializer(bool scalarKey)
    {
        using var provider = CreateProvider(builder => builder.DeclareRoute<OrderPlaced>("sink", "orders", route =>
        {
            if (scalarKey)
            {
                route.OrderingKey(static message => message.OrderId);
            }
        }), new SinkTransport());
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var message = new OrderPlaced(Guid.NewGuid());

        for (var i = 0; i < 1000; i++)
        {
            await sender.SendAsync(message);
        }

        TimerQueueWarmup.WarmContention();
        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            await sender.SendAsync(message);
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
    }

    [Test]
    public async Task Overlapping_asynchronous_sends_retain_the_peak_pool_and_allocate_zero_bytes_after_warmup()
    {
        // Cross the first pool segment, and complete before consumption to exercise both lifetimes separately.
        var concurrency = Environment.ProcessorCount + 1;
        var transport = new ManualCompletionTransport(concurrency);
        using var provider = CreateProvider(builder => builder.DeclareRoute<OrderPlaced>("manual", "orders"), transport);
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var message = new OrderPlaced(Guid.NewGuid());
        var pending = new ValueTask[concurrency];

        for (var batch = 0; batch < 20; batch++)
        {
            transport.BeginBatch();

            for (var i = 0; i < concurrency; i++)
            {
                pending[i] = sender.SendAsync(message);
            }

            transport.CompleteBatch();

            for (var i = 0; i < concurrency; i++)
            {
                await pending[i];
            }
        }

        TimerQueueWarmup.WarmContention();
        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var batch = 0; batch < 20; batch++)
        {
            transport.BeginBatch();

            for (var i = 0; i < concurrency; i++)
            {
                pending[i] = sender.SendAsync(message);
            }

            transport.CompleteBatch();

            for (var i = 0; i < concurrency; i++)
            {
                await pending[i];
            }
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
    }
}
