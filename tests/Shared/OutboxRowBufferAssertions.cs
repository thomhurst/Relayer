using System.Buffers;
using System.Data.Common;
using Relayer.Transports;

namespace Relayer.TestFixtures;

internal static class OutboxRowBufferAssertions
{
    internal static async Task VerifyAsync(DbDataSource source, IOutboxStore store, DateTimeOffset now)
    {
        var rows = new OutboxRecord[2];

        async Task Read(int length)
        {
            var bytes = new byte[length];
            bytes.AsSpan().Fill(0xfe);
            var encoded = new ArrayBufferWriter<byte>();
            DurableOutboxHeaderCodec.Write(encoded, [new("key", new WireString(bytes))]);
            await using var command = source.CreateCommand("UPDATE relayer_outbox SET body = @body, headers = @headers");
            Add(command, "body", bytes);
            Add(command, "headers", encoded.WrittenSpan.ToArray());
            await command.ExecuteNonQueryAsync();

            await Assert.That(await store.ReadPendingAsync(new(null, now), rows, default)).IsEqualTo(2);

            foreach (var row in rows)
            {
                await Assert.That(row.Message.Body.Span.SequenceEqual(bytes)).IsTrue();
                await Assert.That(row.Message.Headers.Span[0].Value.Utf8.Span.SequenceEqual(bytes)).IsTrue();
            }
        }

        await Read(128);
        var body = rows[0].Message.Body;
        var header = rows[0].Message.Headers.Span[0].Value.Utf8;
        await Assert.That(body.Equals(rows[1].Message.Body)).IsFalse();
        await Assert.That(header.Equals(rows[1].Message.Headers.Span[0].Value.Utf8)).IsFalse();

        await Read(65537);
        await Read(0);
        await Read(17);
        await Assert.That(body[..17].Equals(rows[0].Message.Body)).IsTrue();
        await Assert.That(header[..17].Equals(rows[0].Message.Headers.Span[0].Value.Utf8)).IsTrue();
    }

    private static void Add(DbCommand command, string name, byte[] value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.Value = value;
        command.Parameters.Add(parameter);
    }
}
