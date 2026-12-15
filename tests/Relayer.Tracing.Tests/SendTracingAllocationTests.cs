using static Relayer.Tests.SendTracingTests;

namespace Relayer.Tests;

// Thread-local allocation assertion for untraced sends, kept apart from SendTracingTests so that
// mutation runs can exclude it (https://github.com/StuDevLabs/mutato/issues/939).
public class SendTracingAllocationTests
{
    [Test]
    public async Task No_listener_direct_send_is_allocation_free_after_warmup()
    {
        using var fixture = new Fixture(listen: false);

        for (var i = 0; i < 100; i++)
        {
            fixture.Sender.SendWithoutOutboxAsync(fixture.Message).GetAwaiter().GetResult();
        }

        TimerQueueWarmup.WarmContention();
        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            fixture.Sender.SendWithoutOutboxAsync(fixture.Message).GetAwaiter().GetResult();
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0);
    }
}
