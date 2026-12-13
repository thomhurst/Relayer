using System.Buffers;

namespace Relayer;

internal static class OutboxBufferRetention
{
    // Keep ordinary batches and buffers warm, but release large backing arrays on return.
    private const int MaxRows = 1024;
    private const int MaxBytes = 64 * 1024;

    internal static void Trim<T>(List<T> rows)
    {
        if (rows.Capacity > MaxRows)
        {
            if (rows.Count > MaxRows)
            {
                rows.RemoveRange(MaxRows, rows.Count - MaxRows);
            }

            rows.Capacity = rows.Count;
        }
    }

    internal static void Reset(ref ArrayBufferWriter<byte> buffer)
    {
        if (buffer.Capacity > MaxBytes)
        {
            buffer = new();
        }
        else
        {
            buffer.ResetWrittenCount();
        }
    }

    internal static void ReleaseHeaders(ref KeyValuePair<string, WireString>[] headers)
    {
        if (headers.Length > 64)
        {
            headers = [];
            return;
        }

        // Keep common names for reuse, never borrowed payloads or oversized names.
        for (var i = 0; i < headers.Length; i++)
        {
            headers[i] = headers[i].Key is { Length: <= 256 } name ? new(name, default) : default;
        }
    }
}
