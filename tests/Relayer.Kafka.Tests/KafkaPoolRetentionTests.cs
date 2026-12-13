using Relayer.Tests.Shared;
using Relayer.Transports;

namespace Relayer.Kafka.Tests;

public class KafkaPoolRetentionTests
{
    [Test]
    public async Task Oversized_batch_and_text_buffers_are_not_retained()
    {
        var pool = new KafkaSendPool();
        var large = pool.Rent(65);
        large.EnsurePending(65);
        pool.Return(large);
        var small = pool.Rent(1);
        await Assert.That(small.States.Length).IsEqualTo(1);
        var state = small.States[0];
        state.Prepare(new("orders", default, new KeyValuePair<string, WireString>[] { new("text", new(new string('x', 4097))) }));
        var bytes = state.Headers[0].Value;
        pool.Return(small);
        var reused = pool.Rent(1);
        reused.States[0].Prepare(new("orders", default, new KeyValuePair<string, WireString>[] { new("text", new("x")) }));
        await Assert.That(reused.States[0].Headers[0].Value.Equals(bytes[..1])).IsFalse();
        pool.Return(reused);
    }

    [Test]
    public async Task Burst_drops_overflow_and_bounds_pages_while_reusing_retained_state()
    {
        var pool = new KafkaSendPool();
        await BoundedTransportPoolAssertions.Burst(pool, () => pool.Rent(1), item => pool.Return((KafkaSendOperation)item), 64);
    }

    [Test]
    public async Task Concurrent_rentals_are_exclusive()
    {
        var pool = new KafkaSendPool();
        await BoundedTransportPoolAssertions.Exclusive(() => pool.Rent(1), item => pool.Return((KafkaSendOperation)item));
    }
}
