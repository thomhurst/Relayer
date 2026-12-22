using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Microsoft.Data.SqlClient;

namespace Relayer.Outbox.SqlServer;

/// <summary>The inbox insert shared by the ADO.NET and EF Core consumer boundaries.</summary>
internal sealed class SqlServerInbox
{
    private readonly string _insert;
    private readonly string _insertWithMarker;
    private readonly string _insertBatch;
    private readonly string _verify;

    internal SqlServerInbox(SqlServerOutboxOptions options)
    {
        var table = SqlServerOutboxSchema.InboxTable(options);
        _insert = InsertSql(table, "", "", "");
        // The row's own timestamp identifies the attempt without another column. Up to 1.7 random seconds
        // keep it distinct from a competing delivery that reads the same clock tick.
        _insertWithMarker = "DECLARE @processed_at datetimeoffset(7) = DATEADD(nanosecond, 100 * CAST(CRYPT_GEN_RANDOM(3) AS int), SYSUTCDATETIME()); " +
        InsertSql(table, ", processed_at", ", @processed_at", ", @processed_at");
        _insertBatch = InsertBatchSql(table);
        _verify = $"SELECT COUNT(*) FROM {table} WITH (READCOMMITTEDLOCK) WHERE consumer = @consumer AND message_id = CONVERT(uniqueidentifier, @id) AND processed_at = @processed_at";
    }

    // Only the primary key coordinates deliveries, so different messages never wait for each other.
    // The check waits for an open delivery of the same message and skips a committed one without raising an error.
    // READCOMMITTEDLOCK stops Serializable from locking a key range and Snapshot from missing a newer commit.
    // FORCESEEK keeps the check off the rows of other open deliveries.
    // Deliveries that both find no row race to the insert. The loser waits there, then catches error 2627 (duplicate key).
    // XACT_ABORT would doom the transaction on that error. The setting reverts when this batch ends.
    // The count comes from @@ROWCOUNT, because NOCOUNT suppresses affected-row tokens.
    private static string InsertSql(string table, string columns, string values, string results)
    {
        return $"""
            SET XACT_ABORT OFF;
            DECLARE @inserted int;
            BEGIN TRY
                INSERT INTO {table} (consumer, message_id{columns}) SELECT @consumer, CONVERT(uniqueidentifier, @id){values}
                WHERE NOT EXISTS (SELECT 1 FROM {table} WITH (READCOMMITTEDLOCK, FORCESEEK) WHERE consumer = @consumer AND message_id = CONVERT(uniqueidentifier, @id));
                SET @inserted = @@ROWCOUNT;
            END TRY
            BEGIN CATCH
                IF ERROR_NUMBER() <> 2627
                BEGIN;
                    THROW;
                END;
                SET @inserted = 0;
            END CATCH;
            SELECT @inserted{results}
            """;
    }

    // The same check and locks as the single insert, for all IDs in one statement and in key order.
    // A duplicate key error undoes the whole statement. The savepoint also releases its locks: a repeated attempt that
    // still held some of them could deadlock with another batch. The next attempt then sees the committed row.
    // Every error means that another transaction recorded at least one more ID, which bounds the attempts.
    // LOOP JOIN keeps the check on single keys. ROWLOCK keeps the insert off the pages of other batches.
    // The IDs arrive as one binary value, because OPENJSON needs a newer compatibility level and a table type needs a schema change.
    internal static string InsertBatchSql(string table)
    {
        return $"""
            SET XACT_ABORT OFF;
            DECLARE @batch TABLE (id uniqueidentifier NOT NULL PRIMARY KEY);
            DECLARE @inserted TABLE (id uniqueidentifier NOT NULL);
            WITH
                n16 AS (SELECT 0 AS n FROM (VALUES (0), (0), (0), (0), (0), (0), (0), (0), (0), (0), (0), (0), (0), (0), (0), (0)) AS v(n)),
                n256 AS (SELECT 0 AS n FROM n16 AS a CROSS JOIN n16 AS b),
                n65536 AS (SELECT 0 AS n FROM n256 AS a CROSS JOIN n256 AS b),
                positions AS (SELECT TOP (DATALENGTH(@ids) / 16) CAST(ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS int) AS position
                    FROM n65536 AS a CROSS JOIN n65536 AS b)
            INSERT INTO @batch (id) SELECT DISTINCT CONVERT(uniqueidentifier, SUBSTRING(@ids, position * 16 - 15, 16)) FROM positions;
            DECLARE @attempts int = @@ROWCOUNT;
            WHILE 1 = 1
            BEGIN
                SAVE TRANSACTION relayer_inbox;
                BEGIN TRY
                    INSERT INTO {table} WITH (ROWLOCK) (consumer, message_id)
                    OUTPUT inserted.message_id INTO @inserted
                    SELECT @consumer, batch.id FROM @batch AS batch
                    WHERE NOT EXISTS (SELECT 1 FROM {table} AS recorded WITH (READCOMMITTEDLOCK, FORCESEEK)
                        WHERE recorded.consumer = @consumer AND recorded.message_id = batch.id)
                    ORDER BY batch.id
                    OPTION (LOOP JOIN, MAXDOP 1);
                    BREAK;
                END TRY
                BEGIN CATCH
                    IF ERROR_NUMBER() <> 2627 OR @attempts = 0
                    BEGIN;
                        THROW;
                    END;
                    SET @attempts -= 1;
                    ROLLBACK TRANSACTION relayer_inbox;
                    DELETE FROM @inserted;
                END CATCH;
            END;
            SELECT id FROM @inserted
            """;
    }

    internal static void ValidateConsumer(string consumer)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumer);

        if (consumer.Length > 256 || consumer.EndsWith(' '))
        {
            throw new ArgumentException("Consumer identities must fit 256 UTF-16 code units and must not end in a space.", nameof(consumer));
        }
    }

    // The pool belongs to one consumer, so a rented command keeps its consumer parameter.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<(bool Inserted, ulong Marker)> TryInsertAsync(SlotPool<DbCommand> commands, SqlTransaction transaction,
        string consumer, Guid id, bool captureMarker, CancellationToken cancellationToken)
    {
        var command = (SqlCommand?)commands.TryRent() ?? CreateCommand(consumer);

        try
        {
            command.CommandText = captureMarker ? _insertWithMarker : _insert;
            command.Connection = transaction.Connection;
            command.Transaction = transaction;
            // SqlClient takes object values. SQL Server's binary UUID layout matches Guid.TryWriteBytes.
            id.TryWriteBytes((byte[])command.Parameters[1].Value);
            var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow, cancellationToken).ConfigureAwait(false);

            await using (reader.ConfigureAwait(false))
            {
                if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("The SQL Server inbox insert returned no row count.");
                }

                return (reader.GetInt32(0) != 0, captureMarker ? (ulong)reader.GetDateTimeOffset(1).UtcTicks : 0);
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
    internal ValueTask InsertBatchAsync(SqlServerInboxBatch batch, SqlTransaction transaction, CancellationToken cancellationToken)
    {
        return batch.InsertAsync(_insertBatch, transaction, cancellationToken);
    }

    internal async ValueTask<bool> IsCommittedAsync(SqlConnection connection, string consumer, Guid id, ulong marker,
        CancellationToken cancellationToken)
    {
        await using var command = CreateCommand(consumer);
        command.CommandText = _verify;
        command.Connection = connection;
        id.TryWriteBytes((byte[])command.Parameters[1].Value);
        command.Parameters.Add("@processed_at", SqlDbType.DateTimeOffset).Value = new DateTimeOffset((long)marker, TimeSpan.Zero);
        return (int)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))! != 0;
    }

    private static SqlCommand CreateCommand(string consumer)
    {
        var command = new SqlCommand();
        command.Parameters.Add("@consumer", SqlDbType.NVarChar, 256).Value = consumer;
        command.Parameters.Add("@id", SqlDbType.Binary, 16).Value = new byte[16];
        return command;
    }
}
