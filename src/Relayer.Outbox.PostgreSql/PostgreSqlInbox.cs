using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Npgsql;
using NpgsqlTypes;

namespace Relayer.Outbox.PostgreSql;

/// <summary>The inbox insert shared by the ADO.NET and EF Core consumer boundaries.</summary>
internal sealed class PostgreSqlInbox
{
    private readonly string? _schema;
    private readonly string _tablePrefix;
    private readonly string _insertWithTransactionId;
    private readonly string _insertBatch;
    private readonly string _verifyCommit;

    internal PostgreSqlInbox(string? schema, string tablePrefix)
    {
        _schema = schema;
        _tablePrefix = tablePrefix;
        var table = PostgreSqlOutboxSchema.QuoteIdentifier(schema ?? "public") + "." + PostgreSqlOutboxSchema.QuoteIdentifier(tablePrefix + "inbox");
        // The unique key makes an overlapping delivery wait for the first transaction to end.
        InsertSql = $"INSERT INTO {table} (consumer, message_id, processed_at) VALUES (@consumer, @id, clock_timestamp()) ON CONFLICT (consumer, message_id) DO NOTHING";
        _insertWithTransactionId = InsertSql + " RETURNING pg_catalog.pg_current_xact_id()";
        // Every instance locks the keys in the same order, so overlapping batches wait for each other instead of deadlocking here.
        _insertBatch = $"INSERT INTO {table} (consumer, message_id, processed_at) SELECT @consumer, batch.id, clock_timestamp() " +
            "FROM unnest(@ids) AS batch(id) ORDER BY batch.id ON CONFLICT (consumer, message_id) DO NOTHING RETURNING message_id";
        // Check the full transaction ID so a reused 32-bit xmin cannot verify an old attempt.
        _verifyCommit = $"SELECT EXISTS (SELECT 1 FROM {table} WHERE consumer = @consumer AND message_id = @id " +
            "AND xmin = CAST(@transaction_id AS xid) AND pg_catalog.pg_xact_status(@transaction_id) = 'committed')";
    }

    internal string InsertSql
    {
        get;
    }

    internal bool Matches(string? schema, string tablePrefix)
    {
        return _schema == schema && _tablePrefix == tablePrefix;
    }

    // The pool belongs to one consumer, so a rented command keeps its consumer parameter.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<(bool Inserted, ulong Marker)> TryInsertAsync(SlotPool<DbCommand> commands, NpgsqlTransaction transaction,
        string consumer, Guid id, bool captureMarker, CancellationToken cancellationToken)
    {
        var command = (NpgsqlCommand?)commands.TryRent() ?? CreateCommand(consumer);

        try
        {
            // The current delivery selects both the tenant table and the RETURNING clause.
            command.CommandText = captureMarker ? _insertWithTransactionId : InsertSql;
            command.Connection = transaction.Connection;
            command.Transaction = transaction;
            ((NpgsqlParameter<Guid>)command.Parameters[1]).TypedValue = id;

            if (!captureMarker)
            {
                return (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 0, 0);
            }

            var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow, cancellationToken).ConfigureAwait(false);

            await using (reader.ConfigureAwait(false))
            {
                return await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
                    ? (true, reader.GetFieldValue<ulong>(0))
                    : (false, 0);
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
    internal ValueTask InsertBatchAsync(PostgreSqlInboxBatch batch, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        return batch.InsertAsync(_insertBatch, transaction, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<bool> IsCommittedAsync(NpgsqlConnection connection, string consumer, Guid id, ulong marker,
        CancellationToken cancellationToken)
    {
        await using var command = CreateCommand(consumer);
        command.CommandText = _verifyCommit;
        command.Connection = connection;
        ((NpgsqlParameter<Guid>)command.Parameters[1]).TypedValue = id;
        command.Parameters.Add(new NpgsqlParameter<ulong>("transaction_id", NpgsqlDbType.Xid8) { TypedValue = marker });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    /// <summary>Makes the next commit fail if a handler swallowed an SQL error.</summary>
    /// <remarks>
    /// PostgreSQL answers COMMIT with ROLLBACK after any failed statement, and Npgsql reports that as success, so the
    /// message would be settled without its work. PostgreSQL rejects SAVEPOINT in that state. Npgsql sends the savepoint
    /// together with the commit, so this adds no round trip.
    /// </remarks>
    internal static Task RejectAbortedCommitAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        return transaction.SaveAsync("relayer_commit", cancellationToken);
    }

    private static NpgsqlCommand CreateCommand(string consumer)
    {
        var command = new NpgsqlCommand();
        command.Parameters.Add(new NpgsqlParameter<string>("consumer", consumer));
        command.Parameters.Add(new NpgsqlParameter<Guid>("id", Guid.Empty));
        return command;
    }
}
