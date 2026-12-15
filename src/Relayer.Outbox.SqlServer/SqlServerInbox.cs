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
    private readonly string _verify;

    internal SqlServerInbox(SqlServerOutboxOptions options)
    {
        var table = SqlServerOutboxSchema.InboxTable(options);
        // Native serializable key-range locking waits for an overlapping owner before checking its committed key.
        // UPDLOCK prevents two absent-key readers from taking shared ranges and then deadlocking on insert.
        var condition = $"WHERE NOT EXISTS (SELECT 1 FROM {table} WITH (UPDLOCK, HOLDLOCK) WHERE consumer = @consumer AND message_id = CONVERT(uniqueidentifier, @id))";
        // Read @@ROWCOUNT, because NOCOUNT suppresses affected-row tokens.
        _insert = $"INSERT INTO {table} (consumer, message_id) SELECT @consumer, CONVERT(uniqueidentifier, @id) {condition}; SELECT @@ROWCOUNT";
        // The row's own timestamp identifies the attempt without another column. Up to 1.7 random seconds
        // keep it distinct from a competing delivery that reads the same clock tick.
        _insertWithMarker = "DECLARE @processed_at datetimeoffset(7) = DATEADD(nanosecond, 100 * CAST(CRYPT_GEN_RANDOM(3) AS int), SYSUTCDATETIME()); " +
            $"INSERT INTO {table} (consumer, message_id, processed_at) SELECT @consumer, CONVERT(uniqueidentifier, @id), @processed_at {condition}; SELECT @@ROWCOUNT, @processed_at";
        _verify = $"SELECT COUNT(*) FROM {table} WITH (READCOMMITTEDLOCK) WHERE consumer = @consumer AND message_id = CONVERT(uniqueidentifier, @id) AND processed_at = @processed_at";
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
