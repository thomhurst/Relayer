using System.Data.Common;
using MySqlConnector;
using Relayer.Transports;

namespace Relayer.Outbox.MySql;

/// <summary>Durable outbox failure details available through a dead-letter snapshot's Features.</summary>
/// <remarks>
/// Record.Message is default when the stored headers or destination are malformed.
/// Record.LastError describes the failure and the snapshot's Body still holds the stored bytes.
/// </remarks>
public sealed record MySqlDeadLetterDetails(OutboxRecord Record, DateTimeOffset FailedAt);

internal sealed class MySqlDeadLetterManager : OutboxDeadLetterManager
{
    private readonly MySqlDataSource _source;
    private readonly string _peek, _lock, _redriveOrdered, _redriveUnordered, _purge;

    internal MySqlDeadLetterManager(string name, MySqlDataSource source, MySqlOutboxOptions options,
        RelayerInstrumentation? instrumentation = null) : base(name, "MySQL", instrumentation)
    {
        _source = source;
        var table = MySqlOutboxSchema.Table(options);
        var dead = MySqlOutboxSchema.DeadTable(options);
        _peek = $"""
            SELECT id, transport, message_type, destination, body, headers, ordering_key, deliver_at,
                created_at, lane, attempts, last_error, tenant_id, failed_at
            FROM {dead} WHERE (@after IS NULL OR id > @after) ORDER BY id LIMIT @limit
            """;
        _lock = _peek + " FOR UPDATE SKIP LOCKED";
        _redriveOrdered = Move($"UPDATE {table} SET status = 'pending', attempts = 0, last_error = NULL WHERE id = @id AND status = 'parked'");
        _redriveUnordered = Move($"""
            INSERT INTO {table} (id, lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, tenant_id)
            SELECT id, lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, tenant_id
            FROM {dead} WHERE id = @id
            """);
        _purge = Move($"DELETE FROM {table} WHERE id = @id AND status = 'parked'");

        string Move(string change)
        {
            return $"{change}; SELECT ROW_COUNT(); DELETE FROM {dead} WHERE id = @id;";
        }
    }

    protected override async ValueTask<DbConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        MySqlOutboxStore.CheckOperation(cancellationToken);
        return await _source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override ValueTask<int> RestoreAsync(DbConnection connection, DbTransaction transaction, DeadRow row,
        CancellationToken cancellationToken)
    {
        return MoveAsync(row.Ordered ? _redriveOrdered : _redriveUnordered, connection, transaction, row.Id, cancellationToken);
    }

    protected override ValueTask<int> DiscardAsync(DbConnection connection, DbTransaction transaction, DeadRow row,
        CancellationToken cancellationToken)
    {
        return MoveAsync(_purge, connection, transaction, row.Id, cancellationToken);
    }

    private static async ValueTask<int> MoveAsync(string sql, DbConnection connection, DbTransaction transaction, Guid id,
        CancellationToken cancellationToken)
    {
        await using var command = new MySqlCommand(sql, (MySqlConnection)connection, (MySqlTransaction)transaction);
        command.Parameters.Add("id", MySqlDbType.Binary).Value = id.ToByteArray(bigEndian: true);
        return (int)(long)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    protected override async ValueTask<List<DeadRow>> ReadAsync(DbConnection connection, DbTransaction? transaction,
        int limit, Guid? after, CancellationToken cancellationToken)
    {
        await using var command = new MySqlCommand(transaction is null ? _peek : _lock, (MySqlConnection)connection, (MySqlTransaction?)transaction);
        command.Parameters.AddWithValue("limit", limit);
        command.Parameters.Add("after", MySqlDbType.Binary).Value = after is { } cursor ? cursor.ToByteArray(bigEndian: true) : DBNull.Value;
        var rows = new List<DeadRow>();
        var id = new byte[16];
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            // GetBytes ignores the application's GuidFormat, which can map BINARY(16) to Guid.
            reader.GetBytes(0, 0, id, 0, id.Length);
            var body = reader.GetFieldValue<byte[]>(4);
            var message = ReadMessage(reader.GetString(3), body, reader.GetFieldValue<byte[]>(5),
                reader.IsDBNull(6) ? null : reader.GetString(6), reader.IsDBNull(7) ? null : MySqlOutboxStore.Utc(reader.GetDateTime(7)));
            var row = new OutboxRecord(new Guid(id, bigEndian: true), reader.GetString(1), reader.GetString(2), message,
                MySqlOutboxStore.Utc(reader.GetDateTime(8)), reader.IsDBNull(9) ? null : reader.GetInt32(9), reader.GetInt32(10),
                reader.IsDBNull(11) ? null : reader.GetString(11), reader.IsDBNull(12) ? null : reader.GetString(12));
            var snapshot = new DeadLetterMessage { MessageId = row.Id.ToString("D"), Body = body };
            snapshot.Features.Set(new MySqlDeadLetterDetails(row, MySqlOutboxStore.Utc(reader.GetDateTime(13))));
            rows.Add(new(row.Id, row.Lane is not null, snapshot));
        }

        return rows;
    }
}
