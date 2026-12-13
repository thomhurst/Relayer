using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql.Tests;

public class OutboxBufferTests
{
    [Test]
    public async Task Returning_a_burst_releases_excess_rows_without_clearing_transferred_storage()
    {
        var source = new List<BufferedOutboxMessage>();

        for (var i = 0; i < 1025; i++)
        {
            source.Add(new());
        }

        var row = source[0];
        var large = new byte[131072];
        large[0] = 42;
        row.Copy(new(Guid.CreateVersion7(), "events", "order",
            new OutgoingMessage("orders", large, new KeyValuePair<string, WireString>[] { new("café", new(large)) }), DateTimeOffset.UtcNow), 32);
        var batch = new OutboxDispatchBatch();
        batch.Take(source, source.Count, DateTimeOffset.MaxValue);
        var owner = new OutboxDispatchBatch();
        owner.Append(batch);
        batch.Clear();
        await Assert.That(batch.Rows.Capacity).IsLessThanOrEqualTo(1024);
        await Assert.That(owner.Rows[0]).IsSameReferenceAs(row);
        var message = row.ToMessage();
        await Assert.That(message.Body.Span[0]).IsEqualTo((byte)42);
        await Assert.That(message.Headers.Span[0].Key).IsEqualTo("café");
        owner.Clear();
        await Assert.That(owner.Rows.Capacity).IsLessThanOrEqualTo(1024);
        await Assert.That(row.RetainedBytes).IsEqualTo(0);

        row.Copy(new(Guid.CreateVersion7(), "events", "order",
            new OutgoingMessage("orders", new byte[8], default), DateTimeOffset.UtcNow), 32);
        await Assert.That(row.ToMessage().Headers.Length).IsEqualTo(0);
        var capacity = row.RetainedBytes;
        row.Clear();
        await Assert.That(capacity).IsGreaterThan(0);
        await Assert.That(row.RetainedBytes).IsEqualTo(capacity);
    }
}
