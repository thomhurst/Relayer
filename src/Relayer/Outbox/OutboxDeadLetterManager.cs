using System.Data;
using System.Data.Common;
using Relayer.Outbox;
using Relayer.Transports;

namespace Relayer;

// Providers keep native SQL, row locks and row mapping. The shared part bounds each call, keeps it in one
// transaction and reports committed changes. Management never sends; dispatchers pick up restored rows.
internal abstract class OutboxDeadLetterManager(string name, string database, RelayerInstrumentation? instrumentation) : IDeadLetterManager
{
    private readonly IReadOnlyList<DeadLetterSource> _listed = Array.AsReadOnly(new[] { new DeadLetterSource(name, name) });

    public IReadOnlyList<DeadLetterSource> List()
    {
        return _listed;
    }

    public async ValueTask<DeadLetterPage> PeekAsync(string source, int maxMessages = 20, string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        Validate(source, maxMessages);
        var after = ParseCursor(cursor);
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        var rows = await ReadAsync(connection, null, maxMessages, after, cancellationToken).ConfigureAwait(false);
        return new(rows.ConvertAll(static row => row.Message).AsReadOnly(), rows.Count == 0 ? null : rows[^1].Message.MessageId);
    }

    public ValueTask<int> RedriveAsync(string source, Func<DeadLetterMessage, bool>? filter = null,
        int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        return MaintainAsync(source, filter, maxMessages, null, false, cancellationToken);
    }

    public ValueTask<int> RedriveFromAsync(string source, string cursor, Func<DeadLetterMessage, bool>? filter = null,
        int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(cursor);
        return MaintainAsync(source, filter, maxMessages, cursor, false, cancellationToken);
    }

    public ValueTask<int> PurgeAsync(string source, int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        return MaintainAsync(source, null, maxMessages, null, true, cancellationToken);
    }

    protected abstract ValueTask<DbConnection> OpenConnectionAsync(CancellationToken cancellationToken);

    /// <summary>Reads rows in ID order. With a transaction, locks them and skips rows that another call has locked.</summary>
    protected abstract ValueTask<List<DeadRow>> ReadAsync(DbConnection connection, DbTransaction? transaction,
        int limit, Guid? after, CancellationToken cancellationToken);

    /// <summary>Restores the row to pending, deletes its dead copy and returns the number of restored rows.</summary>
    protected abstract ValueTask<int> RestoreAsync(DbConnection connection, DbTransaction transaction, DeadRow row,
        CancellationToken cancellationToken);

    /// <summary>Deletes the dead copy and its parked row, and returns the number of deleted parked rows.</summary>
    protected abstract ValueTask<int> DiscardAsync(DbConnection connection, DbTransaction transaction, DeadRow row,
        CancellationToken cancellationToken);

    private async ValueTask<int> MaintainAsync(string source, Func<DeadLetterMessage, bool>? filter, int maxMessages,
        string? cursor, bool purge, CancellationToken cancellationToken)
    {
        Validate(source, maxMessages);
        var after = ParseCursor(cursor);
        await using var connection = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        var rows = await ReadAsync(connection, transaction, maxMessages, after, cancellationToken).ConfigureAwait(false);
        int changed = 0, restored = 0, purged = 0;
        var observer = purge ? null : instrumentation?.Observer;
        List<Guid>? redriven = observer is null ? null : [];

        foreach (var row in rows)
        {
            if (purge)
            {
                purged += await DiscardAsync(connection, transaction, row, cancellationToken).ConfigureAwait(false);
                changed++;
                continue;
            }

            if (filter is not null && !filter(row.Message))
            {
                continue;
            }

            if (await RestoreAsync(connection, transaction, row, cancellationToken).ConfigureAwait(false) != 1)
            {
                throw new InvalidOperationException($"Ordered dead row {row.Id:D} has no parked barrier. Restore its durable row at the original sequence before redrive, or explicitly purge the dead row to discard it. The redrive batch was rolled back.");
            }

            if (!row.Ordered)
            {
                restored++;
            }

            redriven?.Add(row.Id);
            changed++;
        }

        using var observation = observer is not null && redriven is { Count: > 0 }
            ? new OutboxCommitObservation(observer, redriven.ToArray())
            : null;
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        observation?.Commit();

        // A redriven unordered row is back in the table. A parked row never left it until a purge deletes it.
        if (restored != 0)
        {
            instrumentation?.AddOutboxPending(restored);
        }

        if (purged != 0)
        {
            instrumentation?.RecordOutboxParkedPurged(purged);
        }

        return changed;
    }

    // Dispatch moves malformed rows to dead storage, so one must not prevent inspection or removal of the others.
    protected static OutgoingMessage ReadMessage(string destination, byte[] body, byte[] headers, string? orderingKey,
        DateTimeOffset? deliverAt)
    {
        if (string.IsNullOrWhiteSpace(destination))
        {
            return default;
        }

        try
        {
            KeyValuePair<string, WireString>[] entries = [];
            return new(destination, body, DurableOutboxHeaderCodec.Read(headers, ref entries),
                orderingKey is null ? null : new WireString(orderingKey), deliverAt);
        }
        catch (InvalidDataException)
        {
            return default;
        }
    }

    private Guid? ParseCursor(string? cursor)
    {
        if (cursor is null)
        {
            return null;
        }

        return Guid.TryParseExact(cursor, "D", out var after)
            ? after
            : throw new ArgumentException($"Invalid {database} dead-letter cursor. Pass the NextCursor of a page that PeekAsync returned for this source.", nameof(cursor));
    }

    private void Validate(string source, int limit)
    {
        if (!StringComparer.Ordinal.Equals(source, name))
        {
            throw new ArgumentException($"Unknown {database} outbox dead-letter source.", nameof(source));
        }

        if (limit is < 1 or > 1000)
        {
            throw new ArgumentOutOfRangeException(nameof(limit));
        }
    }

    protected readonly record struct DeadRow(Guid Id, bool Ordered, DeadLetterMessage Message);
}
