using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using System.Text;
using MySqlConnector;

namespace Relayer.Outbox.MySql;

/// <summary>The inbox statements for the EF Core consumer boundary, and the identity rules that the ADO.NET boundary shares.</summary>
internal sealed class MySqlInbox
{
    // Strict encoding prevents two invalid UTF-16 identities from becoming the same replacement bytes.
    private static readonly UTF8Encoding s_encoding = new(false, true);

    private readonly string _insert;
    private readonly string _insertWithMarker;
    private readonly string _insertBatch;
    private readonly string _verify;

    internal MySqlInbox(MySqlOutboxOptions options)
    {
        var table = MySqlOutboxSchema.InboxTable(options);
        // An integer marker reads the same with every DateTimeKind and zero-date connection setting.
        const string Marker = "TIMESTAMPDIFF(MICROSECOND, '1970-01-01', processed_at)";
        const string Row = "WHERE consumer = @consumer AND message_id = @id";
        _insert = InsertSql(options);
        // MySQL has no RETURNING clause. The row's own timestamp identifies the attempt without another column.
        // Up to 16 random seconds keep it distinct from a competing delivery that reads the same microsecond.
        // FOR SHARE reads the latest row without starting the transaction's snapshot before the handler.
        _insertWithMarker = $"INSERT IGNORE INTO {table} (consumer, message_id, processed_at) " +
            "VALUES (@consumer, @id, TIMESTAMPADD(MICROSECOND, FLOOR(RAND() * 16000000), UTC_TIMESTAMP(6))); " +
            $"SELECT ROW_COUNT(), {Marker} FROM {table} {Row} FOR SHARE";
        _insertBatch = InsertBatchSql(options);
        // FOR SHARE waits for a commit that is still in progress.
        _verify = $"SELECT {Marker} FROM {table} {Row} FOR SHARE";
    }

    // Validated inputs and exact affected counts make IGNORE independent of CLIENT_FOUND_ROWS.
    internal static string InsertSql(MySqlOutboxOptions options)
    {
        return $"INSERT IGNORE INTO {MySqlOutboxSchema.InboxTable(options)} (consumer, message_id) VALUES (@consumer, @id)";
    }

    // Records a batch in one round trip and returns its new IDs. MySQL has no RETURNING clause, so the timestamp of the
    // new rows identifies the attempt, as in the single insert for EF Core. LAST_INSERT_ID(value) keeps it for the
    // next statements, because user variables need a connection string option.
    // An existing row with the same timestamp moves by a microsecond, so it can never pass for a new one. Every other
    // existing row stays unchanged. DISTINCT keeps a repeat inside the batch from moving its own new row.
    // The update takes an exclusive lock on an existing row. The shared lock of INSERT IGNORE deadlocks more often when
    // several batches wait for a transaction that rolls back. IGNORE would also hide other errors.
    // All instances insert in key order, so overlapping batches wait for each other instead of deadlocking.
    // The join reads single keys, and FOR SHARE does not start the transaction's snapshot before the handler.
    internal static string InsertBatchSql(MySqlOutboxOptions options)
    {
        var table = MySqlOutboxSchema.InboxTable(options);
        const string Batch = "JSON_TABLE(@ids, '$[*]' COLUMNS (id CHAR(32) PATH '$')) AS item";
        const string Marker = "TIMESTAMPADD(MICROSECOND, LAST_INSERT_ID(), '1970-01-01')";
        return $"""
            DO LAST_INSERT_ID(TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6)) + FLOOR(RAND() * 16000000));
            INSERT INTO {table} (consumer, message_id, processed_at)
            SELECT @consumer, batch.id, {Marker} FROM (SELECT DISTINCT UNHEX(item.id) AS id FROM {Batch}) AS batch
            ORDER BY batch.id
            ON DUPLICATE KEY UPDATE processed_at = TIMESTAMPADD(MICROSECOND, {table}.processed_at = {Marker}, {table}.processed_at);
            SELECT recorded.message_id FROM {Batch}
            STRAIGHT_JOIN {table} AS recorded FORCE INDEX (PRIMARY)
                ON recorded.consumer = @consumer AND recorded.message_id = UNHEX(item.id)
            WHERE recorded.processed_at = {Marker}
            FOR SHARE OF recorded
            """;
    }

    internal static byte[] EncodeConsumer(string consumer)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumer);
        var identity = s_encoding.GetBytes(consumer);

        if (identity.Length > 768)
        {
            throw new ArgumentException("MySQL consumer identities must fit in 768 UTF-8 bytes.", nameof(consumer));
        }

        return identity;
    }

    // The pool belongs to one consumer, so a rented command keeps its consumer parameter.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<(bool Inserted, ulong Marker)> TryInsertAsync(SlotPool<DbCommand> commands, MySqlTransaction transaction,
        string consumer, Guid id, bool captureMarker, CancellationToken cancellationToken)
    {
        var command = (MySqlCommand?)commands.TryRent() ?? CreateCommand(consumer);

        try
        {
            command.CommandText = captureMarker ? _insertWithMarker : _insert;
            command.Connection = transaction.Connection;
            command.Transaction = transaction;
            id.TryWriteBytes((byte[])command.Parameters[1].Value!, bigEndian: true, out _);

            if (!captureMarker)
            {
                return (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1, 0);
            }

            var reader = await command.ExecuteReaderAsync(CommandBehavior.Default, cancellationToken).ConfigureAwait(false);

            await using (reader.ConfigureAwait(false))
            {
                if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("The MySQL inbox insert returned no row.");
                }

                return (reader.GetInt64(0) == 1, (ulong)reader.GetInt64(1));
            }
        }
        finally
        {
            command.Transaction = null;
            command.Connection = null;
            commands.TryReturn(command);
        }
    }

    /// <summary>Records the batch in one round trip and collects the IDs that no earlier transaction recorded.</summary>
    internal ValueTask InsertBatchAsync(MySqlInboxBatch batch, MySqlTransaction transaction, CancellationToken cancellationToken)
    {
        return batch.InsertAsync(_insertBatch, transaction, cancellationToken);
    }

    internal async ValueTask<bool> IsCommittedAsync(MySqlConnection connection, string consumer, Guid id, ulong marker,
        CancellationToken cancellationToken)
    {
        await using var command = CreateCommand(consumer);
        command.CommandText = _verify;
        command.Connection = connection;
        id.TryWriteBytes((byte[])command.Parameters[1].Value!, bigEndian: true, out _);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is long stored && (ulong)stored == marker;
    }

    private static MySqlCommand CreateCommand(string consumer)
    {
        var command = new MySqlCommand();
        command.Parameters.Add(new("consumer", MySqlDbType.VarBinary)
        {
            Value = EncodeConsumer(consumer)
        });
        command.Parameters.Add(new("id", MySqlDbType.Binary)
        {
            Value = new byte[16]
        });
        return command;
    }
}
