using System.Text;
using Relayer.Transports;

namespace Relayer.Tests;

public sealed class BufferedOutboxMessageTests
{
    // Stored rows and other application versions rely on these lanes. They come from an independent 32-bit FNV-1a
    // calculation, so never update them to match the code: a different lane breaks ordering during a rolling deployment.
    [Test]
    [Arguments("", 7, 2)]
    [Arguments("", 16, 5)]
    [Arguments("", 65536, 40389)]
    [Arguments("a", 7, 5)]
    [Arguments("a", 16, 12)]
    [Arguments("a", 65536, 10540)]
    [Arguments("foobar", 7, 0)]
    [Arguments("foobar", 16, 8)]
    [Arguments("foobar", 65536, 63848)]
    [Arguments("customer-42", 7, 0)]
    [Arguments("customer-42", 16, 14)]
    [Arguments("customer-42", 65536, 44478)]
    [Arguments("größe-東京-🚚", 7, 5)]
    [Arguments("größe-東京-🚚", 16, 7)]
    [Arguments("größe-東京-🚚", 65536, 22103)]
    public async Task Ordering_key_keeps_its_lane_as_text_and_as_UTF8(string key, int lanes, int expected)
    {
        var text = new BufferedOutboxMessage();
        text.Copy(Record(new WireString(key)), lanes);
        var utf8 = new BufferedOutboxMessage();
        utf8.Copy(Record(new WireString(Encoding.UTF8.GetBytes(key))), lanes);

        await Assert.That(text.Lane).IsEqualTo(expected);
        await Assert.That(utf8.Lane).IsEqualTo(expected);
    }

    [Test]
    public async Task Message_without_an_ordering_key_has_no_lane()
    {
        // Rows are reused, so the lane of the previous message must not remain.
        var row = new BufferedOutboxMessage();
        row.Copy(Record(new WireString("customer-42")), 16);
        row.Copy(Record(null), 16);

        await Assert.That(row.Lane).IsNull();
        await Assert.That(row.OrderingKey.HasValue).IsFalse();
    }

    [Test]
    public async Task Message_copied_as_unordered_has_no_lane()
    {
        var row = new BufferedOutboxMessage();
        row.Copy(Record(new WireString("customer-42")), 16);
        row.Copy(Record(new WireString("customer-42")), 16, unordered: true);

        await Assert.That(row.Lane).IsNull();
        await Assert.That(row.OrderingKey.HasValue).IsFalse();
    }

    private static OutboxRecord Record(WireString? key)
    {
        return new OutboxRecord(Guid.CreateVersion7(), "memory", "order.placed.v1",
            new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty, default, key), DateTimeOffset.UtcNow);
    }
}
