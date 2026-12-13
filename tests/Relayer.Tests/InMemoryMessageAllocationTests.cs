using Relayer.InMemory;
using Relayer.Transports;

namespace Relayer.Tests;

public class InMemoryMessageAllocationTests
{
    [Test]
    public async Task Oversized_deliveries_reuse_storage_after_warmup()
    {
        var headers = Enumerable.Repeat(new KeyValuePair<string, WireString>("key", new("value")), 257).ToArray();
        var outgoing = new OutgoingMessage("orders", new byte[100_000], headers);
        var message = new InMemoryMessage();

        message.Copy(outgoing);
        message.Clear();

        var before = GC.GetAllocatedBytesForCurrentThread();
        message.Copy(outgoing);
        message.Clear();
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        await Assert.That(allocated).IsEqualTo(0L);
    }
}
