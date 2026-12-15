namespace Relayer.Outbox.PostgreSql;

/// <summary>Shares insert commands and their SQL between outbox scopes, so a scope that sends nothing creates neither.</summary>
internal sealed class PostgreSqlOutboxBatchPool
{
    private readonly SlotPool<PostgreSqlOutboxBatch> _batches = new(capacity: 64);
    private InsertSql? _lastSql;

    // A scope can select another tenant's schema or reloaded names. Keep only the last one, so retention does not
    // grow with the number of tenants.
    internal string GetInsertSql(string? schema, string tablePrefix)
    {
        var current = Volatile.Read(ref _lastSql);

        if (current is null || current.Schema != schema || current.TablePrefix != tablePrefix)
        {
            var table = PostgreSqlOutboxSchema.QuoteIdentifier(schema ?? "public") + "." +
                PostgreSqlOutboxSchema.QuoteIdentifier(tablePrefix + "outbox");
            current = new(schema, tablePrefix, PostgreSqlOutboxBatch.CreateInsertSql(table));
            Volatile.Write(ref _lastSql, current);
        }

        return current.Text;
    }

    internal PostgreSqlOutboxBatch Rent()
    {
        return _batches.TryRent() ?? new();
    }

    // Executing a batch clears its rows and detaches its connection. A batch that failed is not returned.
    internal void Return(PostgreSqlOutboxBatch batch)
    {
        if (!_batches.TryReturn(batch))
        {
            batch.Dispose();
        }
    }

    private sealed record InsertSql(string? Schema, string TablePrefix, string Text);
}
