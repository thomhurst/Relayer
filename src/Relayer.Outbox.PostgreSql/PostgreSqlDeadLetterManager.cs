using System.Data.Common;
using Npgsql;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql;

/// <summary>Durable outbox failure details available through a dead-letter snapshot's Features.</summary>
public sealed record PostgreSqlDeadLetterDetails(OutboxRecord Record, DateTimeOffset FailedAt);

internal sealed class PostgreSqlDeadLetterManager : OutboxDeadLetterManager
{
    private readonly NpgsqlDataSource _source;
    private readonly string _table;
    private readonly string _dead;

    internal PostgreSqlDeadLetterManager(string name, NpgsqlDataSource source, PostgreSqlOutboxOptions options,
        RelayerInstrumentation? instrumentation = null) : base(name, "PostgreSQL", instrumentation)
    {
        _source = source;
        var schema = PostgreSqlOutboxSchema.QuoteIdentifier(options.Schema ?? "public") + ".";
        _table = schema + PostgreSqlOutboxSchema.QuoteIdentifier(options.TablePrefix + "outbox");
        _dead = schema + PostgreSqlOutboxSchema.QuoteIdentifier(options.TablePrefix + "outbox_dead");
    }

    protected override async ValueTask<DbConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        return await _source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override ValueTask<int> RestoreAsync(DbConnection connection, DbTransaction transaction, DeadRow row,
        CancellationToken cancellationToken)
    {
        return MoveAsync(row.Ordered
            ? $"UPDATE {_table} SET status = 'pending', attempts = 0, last_error = NULL WHERE id = @id AND status = 'parked'"
            : $"INSERT INTO {_table} (id, lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, tenant_id) SELECT id, lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, tenant_id FROM {_dead} WHERE id = @id",
            connection, transaction, row.Id, cancellationToken);
    }

    protected override ValueTask<int> DiscardAsync(DbConnection connection, DbTransaction transaction, DeadRow row,
        CancellationToken cancellationToken)
    {
        return MoveAsync($"DELETE FROM {_table} WHERE id = @id AND status = 'parked'", connection, transaction, row.Id, cancellationToken);
    }

    private async ValueTask<int> MoveAsync(string sql, DbConnection connection, DbTransaction transaction, Guid id,
        CancellationToken cancellationToken)
    {
        int affected;

        using (var command = new NpgsqlCommand(sql, (NpgsqlConnection)connection, (NpgsqlTransaction)transaction))
        {
            command.Parameters.AddWithValue("id", id);
            affected = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        using (var command = new NpgsqlCommand($"DELETE FROM {_dead} WHERE id = @id", (NpgsqlConnection)connection, (NpgsqlTransaction)transaction))
        {
            command.Parameters.AddWithValue("id", id);
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        return affected;
    }

    protected override async ValueTask<List<DeadRow>> ReadAsync(DbConnection connection, DbTransaction? transaction,
        int limit, Guid? after, CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand($"SELECT id, transport, message_type, destination, body, headers, ordering_key, deliver_at, created_at, lane, attempts, last_error, tenant_id, failed_at FROM {_dead} WHERE (@after IS NULL OR id > @after) ORDER BY id LIMIT @limit" +
            (transaction is null ? "" : " FOR UPDATE SKIP LOCKED"), (NpgsqlConnection)connection, (NpgsqlTransaction?)transaction);
        command.Parameters.Add(new NpgsqlParameter<Guid?>("after", NpgsqlTypes.NpgsqlDbType.Uuid) { TypedValue = after });
        command.Parameters.AddWithValue("limit", limit);
        var rows = new List<DeadRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            KeyValuePair<string, WireString>[] entries = [];
            var headers = OutboxHeaderCodec.Read(reader.GetFieldValue<byte[]>(5), ref entries);
            var outgoing = new OutgoingMessage(reader.GetString(3), reader.GetFieldValue<byte[]>(4), headers,
                reader.IsDBNull(6) ? null : new WireString(reader.GetString(6)),
                reader.IsDBNull(7) ? null : reader.GetFieldValue<DateTimeOffset>(7));
            var row = new OutboxRecord(reader.GetGuid(0), reader.GetString(1), reader.GetString(2), outgoing,
                reader.GetFieldValue<DateTimeOffset>(8), reader.IsDBNull(9) ? null : reader.GetInt32(9), reader.GetInt32(10),
                reader.IsDBNull(11) ? null : reader.GetString(11), reader.IsDBNull(12) ? null : reader.GetString(12));
            var snapshot = new DeadLetterMessage { MessageId = row.Id.ToString("D"), Body = outgoing.Body };
            snapshot.Features.Set(new PostgreSqlDeadLetterDetails(row, reader.GetFieldValue<DateTimeOffset>(13)));
            rows.Add(new(row.Id, row.Lane is not null, snapshot));
        }

        return rows;
    }
}
