using System.Data.Common;

namespace Relayer;

// Each destination index owns one slot. Returned slices live until the next read on this store.
internal sealed class DurableOutboxRowBuffer
{
    private const int RetentionLimit = 64 * 1024;
    private byte[] _body = [];
    private byte[] _headers = [];
    private readonly byte[] _sequence = new byte[20];
    private KeyValuePair<string, WireString>[] _entries = [];
    private KeyValuePair<string, WireString>[] _ordered = [];

    internal ReadOnlyMemory<byte> ReadBody(DbDataReader reader)
    {
        return ReadBytes(reader, 4, ref _body);
    }

    internal ReadOnlyMemory<KeyValuePair<string, WireString>> ReadHeaders(DbDataReader reader, long? sequence)
    {
        var data = ReadBytes(reader, 5, ref _headers);

        // Both decoded arrays borrow bytes from data. Keep oversized values out of both caches,
        // including when decoding a malformed row fails partway through.
        if (data.Length > RetentionLimit)
        {
            KeyValuePair<string, WireString>[] entries = [];
            KeyValuePair<string, WireString>[] ordered = [];
            return Decode(data, sequence, ref entries, ref ordered);
        }

        return Decode(data, sequence, ref _entries, ref _ordered);
    }

    private ReadOnlyMemory<KeyValuePair<string, WireString>> Decode(ReadOnlyMemory<byte> data, long? sequence,
        ref KeyValuePair<string, WireString>[] entries, ref KeyValuePair<string, WireString>[] ordered)
    {
        var headers = DurableOutboxHeaderCodec.Read(data, ref entries);
        return sequence is long value
            ? OrderedSequenceHeader.Add(headers.Span, ref ordered, _sequence, value)
            : headers;
    }

    private static ReadOnlyMemory<byte> ReadBytes(DbDataReader reader, int ordinal, ref byte[] buffer)
    {
        var length = checked((int)reader.GetBytes(ordinal, 0, null, 0, 0));
        var target = buffer;

        if (length > buffer.Length)
        {
            target = GC.AllocateUninitializedArray<byte>(length);

            if (length <= RetentionLimit)
            {
                buffer = target;
            }
        }

        if (reader.GetBytes(ordinal, 0, target, 0, length) != length)
        {
            throw new InvalidDataException("Truncated outbox row.");
        }

        return target.AsMemory(0, length);
    }
}
