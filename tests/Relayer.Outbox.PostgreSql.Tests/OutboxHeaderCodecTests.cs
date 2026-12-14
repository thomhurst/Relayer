using System.Buffers;
using Relayer.Outbox.PostgreSql;
using TUnit.Assertions.Enums;

namespace Relayer.Outbox.PostgreSql.Tests;

public class OutboxHeaderCodecTests
{
    [Test]
    public async Task Cached_names_follow_exact_bytes_across_ascii_and_unicode_changes()
    {
        var buffer = new ArrayBufferWriter<byte>();
        KeyValuePair<string, WireString>[] entries = [];

        foreach (var name in new[] { "aa", "aA", "é", "é", "zz", "a", "ø", "é" })
        {
            buffer.ResetWrittenCount();
            OutboxHeaderCodec.Write(buffer, [new(name, new("value"))]);
            var decoded = OutboxHeaderCodec.Read(buffer.WrittenMemory, ref entries);
            await Assert.That(decoded.Span[0].Key).IsEqualTo(name);
        }
    }

    [Test]
    public async Task Warm_codec_preserves_names_and_bytes_without_allocating()
    {
        KeyValuePair<string, WireString>[] headers = [new("type", new("order.v1")), new(new string('é', 300), new(new byte[] { 255, 0, 254 })), new("empty", new(""))];
        var buffer = new ArrayBufferWriter<byte>(2048);
        KeyValuePair<string, WireString>[] entries = [];

        for (var i = 0; i < 100; i++)
        {
            buffer.Clear();
            OutboxHeaderCodec.Write(buffer, headers);
            OutboxHeaderCodec.Read(buffer.WrittenMemory, ref entries);
        }

        var decodedName = entries[1].Key;
        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 100; i++)
        {
            buffer.Clear();
            OutboxHeaderCodec.Write(buffer, headers);
            OutboxHeaderCodec.Read(buffer.WrittenMemory, ref entries);
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
        await Assert.That(entries[1].Key).IsSameReferenceAs(decodedName);
        await Assert.That(entries[1].Key).IsEqualTo(headers[1].Key);
        await Assert.That(entries[1].Value.Utf8.ToArray()).IsEquivalentTo(new byte[] { 255, 0, 254 }, CollectionOrdering.Matching);
    }

    [Test]
    public async Task Corrupt_encodings_fail_clearly()
    {
        foreach (var data in new byte[][] { [], [1], [2, 0, 0, 0, 0, 0, 0, 0],
            [1, 0, 0, 0, 255, 255, 255, 255], [1, 0, 0, 0, 1, 0, 0, 0],
            [1, 0, 0, 0, 0, 0, 0, 0, 1],
            [1, 0, 0, 0, 1, 0, 0, 0, 50, 0, 0, 0, 0, 0, 0, 0] })
        {
            await Assert.ThrowsAsync<InvalidDataException>(() =>
            {
                KeyValuePair<string, WireString>[] entries = [];
                OutboxHeaderCodec.Read(data, ref entries);
                return Task.CompletedTask;
            });
        }
    }
}
