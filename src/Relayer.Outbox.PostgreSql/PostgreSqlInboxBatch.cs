using System.Runtime.CompilerServices;
using Npgsql;
using NpgsqlTypes;
using Relayer.Pipeline;

namespace Relayer.Outbox.PostgreSql;

/// <summary>Reusable storage for the inbox records of one batch. It belongs to one consumer.</summary>
internal sealed class PostgreSqlInboxBatch : InboxBatch
{
    private readonly NpgsqlCommand _command = new();

    internal PostgreSqlInboxBatch(string consumer)
    {
        _command.Parameters.Add(new NpgsqlParameter<string>("consumer", consumer));
        _command.Parameters.AddWithValue("ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid, Ids);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask InsertAsync(string sql, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        _command.CommandText = sql;
        _command.Connection = transaction.Connection;
        _command.Transaction = transaction;

        try
        {
            var reader = await _command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

            await using (reader.ConfigureAwait(false))
            {
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    Inserted.Add(reader.GetGuid(0));
                }
            }
        }
        finally
        {
            _command.Transaction = null;
            _command.Connection = null;
        }
    }
}
