using System.Runtime.InteropServices;

namespace Relayer.Outbox.SqlServer;

// Ownership moves from the committing scope to the worker. Swap reusable buffers, never borrow a DbContext.
internal sealed class OutboxDispatchBatch
{
    private static readonly Comparison<SqlServerBufferedMessage> s_comparison = Compare;

    internal List<SqlServerBufferedMessage> Rows
    {
        get;
    } = [];

    internal int Count
    {
        get; private set;
    }

    internal static bool Eligible(SqlServerBufferedMessage row)
    {
        return row.Lane is null;
    }

    internal void Take(List<SqlServerBufferedMessage> source, int count)
    {
        for (var i = 0; i < count; i++)
        {
            if (Eligible(source[i]))
            {
                TakeRow(source, i);
            }
        }
    }

    internal void TakeRow(List<SqlServerBufferedMessage> source, int index)
    {
        if (Count == Rows.Count)
        {
            Rows.Add(new());
        }

        var row = source[index];
        source[index] = Rows[Count];
        Rows[Count++] = row;
    }

    // Both batches already own only unordered rows. Swap their reusable buffers;
    // returning the emptied notification must not clear payloads now owned by this batch.
    internal void Append(OutboxDispatchBatch source)
    {
        for (var i = 0; i < source.Count; i++)
        {
            if (Count == Rows.Count)
            {
                Rows.Add(new());
            }

            var empty = Rows[Count];
            Rows[Count++] = source.Rows[i];
            source.Rows[i] = empty;
        }

        source.Count = 0;
    }

    // Take excludes ordered lanes, so unstable sorting cannot change an ordering guarantee.
    internal void Sort()
    {
        CollectionsMarshal.AsSpan(Rows)[..Count].Sort(s_comparison);
    }

    internal void Clear()
    {
        for (var i = 0; i < Count; i++)
        {
            Rows[i].Clear();
        }

        OutboxBufferRetention.Trim(Rows);
        Count = 0;
    }

    private static int Compare(SqlServerBufferedMessage x, SqlServerBufferedMessage y)
    {
        var transport = StringComparer.Ordinal.Compare(x.Transport, y.Transport);
        return transport != 0 ? transport : StringComparer.Ordinal.Compare(x.Destination, y.Destination);
    }
}
