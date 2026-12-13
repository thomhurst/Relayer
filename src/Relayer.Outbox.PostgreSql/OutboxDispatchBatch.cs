using System.Runtime.InteropServices;

namespace Relayer.Outbox.PostgreSql;

// Ownership moves from the committing scope to the worker. Swap reusable buffers, never borrow a DbContext.
internal sealed class OutboxDispatchBatch
{
    private static readonly Comparison<BufferedOutboxMessage> s_comparison = Compare;

    internal List<BufferedOutboxMessage> Rows
    {
        get;
    } = [];

    internal int Count
    {
        get; private set;
    }

    internal static bool Eligible(BufferedOutboxMessage row, DateTimeOffset now)
    {
        return row.Lane is null && (row.DeliverAt is not { } due || due <= now);
    }

    internal void Take(List<BufferedOutboxMessage> source, int count, DateTimeOffset now)
    {
        for (var i = 0; i < count; i++)
        {
            if (Eligible(source[i], now))
            {
                TakeRow(source, i);
            }
        }
    }

    internal void TakeRow(List<BufferedOutboxMessage> source, int index)
    {
        if (Count == Rows.Count)
        {
            Rows.Add(new());
        }

        var row = source[index];
        source[index] = Rows[Count];
        Rows[Count++] = row;
    }

    // Both batches already own only eligible unordered rows. Swap their reusable buffers;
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

    internal void TakeRow(OutboxDispatchBatch source, int index)
    {
        if (Count == Rows.Count)
        {
            Rows.Add(new());
        }

        Rows[Count] = source.ExchangeRow(index, Rows[Count]);
        Count++;
    }

    internal BufferedOutboxMessage ExchangeRow(int index, BufferedOutboxMessage replacement)
    {
        var row = Rows[index];
        Rows[index] = replacement;
        return row;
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

    private static int Compare(BufferedOutboxMessage x, BufferedOutboxMessage y)
    {
        var transport = StringComparer.Ordinal.Compare(x.Transport, y.Transport);
        return transport != 0 ? transport : StringComparer.Ordinal.Compare(x.Destination, y.Destination);
    }
}
