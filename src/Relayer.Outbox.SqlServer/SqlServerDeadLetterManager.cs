using System.Data;
using System.Data.Common;
using Microsoft.Data.SqlClient;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer;

/// <summary>Durable outbox failure details available through a dead-letter snapshot's Features.</summary>
/// <remarks>
/// Record.Message is default when the stored headers or destination are malformed.
/// Record.LastError describes the failure and the snapshot's Body still holds the stored bytes.
/// </remarks>
public sealed record SqlServerDeadLetterDetails(OutboxRecord Record, DateTimeOffset FailedAt);

internal sealed class SqlServerDeadLetterManager : OutboxDeadLetterManager
{
    private readonly string _connectionString;
    private readonly string _peek, _lock, _redriveOrdered, _redriveUnordered, _purge;

    internal SqlServerDeadLetterManager(string name, string connectionString, SqlServerOutboxOptions options,
        RelayerInstrumentation? instrumentation = null) : base(name, "SQL Server", instrumentation)
    {
        _connectionString = connectionString;
        var table = SqlServerOutboxSchema.Table(options);
        var dead = SqlServerOutboxSchema.DeadTable(options);
        _peek = Read("");
        _lock = Read(", UPDLOCK, ROWLOCK");
        _redriveOrdered = Move($"UPDATE {table} SET status = 'pending', attempts = 0, last_error = NULL WHERE id = @id AND status = 'parked'");
        _redriveUnordered = Move($"""
            INSERT INTO {table} (id, lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, tenant_id)
            SELECT id, lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, tenant_id
            FROM {dead} WHERE id = @id
            """);
        _purge = Move($"DELETE FROM {table} WHERE id = @id AND status = 'parked'");

        // A recovery pass can hold new dead rows locked while it sends. Skip locked rows instead of waiting for it.
        // READPAST needs this isolation level, and locking reads when the database uses row versioning.
        string Read(string locks)
        {
            return $"""
                SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
                SELECT TOP (@limit) id, transport, message_type, destination, body, headers, ordering_key, deliver_at,
                    created_at, lane, attempts, last_error, tenant_id, failed_at
                FROM {dead} WITH (READPAST, READCOMMITTEDLOCK{locks})
                WHERE (@after IS NULL OR id > @after) ORDER BY id
                """;
        }

        string Move(string change)
        {
            return $"""
                DECLARE @affected int;
                {change};
                SET @affected = @@ROWCOUNT;
                DELETE FROM {dead} WHERE id = @id;
                SELECT @affected;
                """;
        }
    }

    protected override async ValueTask<DbConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        SqlServerOutboxStore.CheckOperation(cancellationToken);
        var connection = new SqlConnection(_connectionString);

        try
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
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
        await using var command = new SqlCommand(sql, (SqlConnection)connection, (SqlTransaction)transaction);
        command.Parameters.Add("@id", SqlDbType.Binary, 16).Value = id.ToByteArray(bigEndian: true);
        return (int)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    protected override async ValueTask<List<DeadRow>> ReadAsync(DbConnection connection, DbTransaction? transaction,
        int limit, Guid? after, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(transaction is null ? _peek : _lock, (SqlConnection)connection, (SqlTransaction?)transaction);
        command.Parameters.Add("@limit", SqlDbType.Int).Value = limit;
        command.Parameters.Add("@after", SqlDbType.Binary, 16).Value = after is { } id ? id.ToByteArray(bigEndian: true) : DBNull.Value;
        var rows = new List<DeadRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var body = reader.GetFieldValue<byte[]>(4);
            var row = new OutboxRecord(new Guid(reader.GetFieldValue<byte[]>(0), bigEndian: true), reader.GetString(1), reader.GetString(2),
                ReadMessage(reader, body), reader.GetDateTimeOffset(8), reader.IsDBNull(9) ? null : reader.GetInt32(9), reader.GetInt32(10),
                reader.IsDBNull(11) ? null : reader.GetString(11), reader.IsDBNull(12) ? null : reader.GetString(12));
            var snapshot = new DeadLetterMessage { MessageId = row.Id.ToString("D"), Body = body };
            snapshot.Features.Set(new SqlServerDeadLetterDetails(row, reader.GetDateTimeOffset(13)));
            rows.Add(new(row.Id, row.Lane is not null, snapshot));
        }

        return rows;
    }

    // Dispatch moves malformed rows to dead storage, so one must not prevent inspection or removal of the others.
    private static OutgoingMessage ReadMessage(SqlDataReader reader, byte[] body)
    {
        var destination = reader.GetString(3);

        if (string.IsNullOrWhiteSpace(destination))
        {
            return default;
        }

        try
        {
            KeyValuePair<string, WireString>[] entries = [];
            var headers = DurableOutboxHeaderCodec.Read(reader.GetFieldValue<byte[]>(5), ref entries);
            return new(destination, body, headers, reader.IsDBNull(6) ? null : new WireString(reader.GetString(6)),
                reader.IsDBNull(7) ? null : reader.GetDateTimeOffset(7));
        }
        catch (InvalidDataException)
        {
            return default;
        }
    }
}
