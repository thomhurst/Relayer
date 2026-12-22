using System.Data;
using System.Numerics;
using System.Runtime.CompilerServices;
using Microsoft.Data.SqlClient;
using Relayer.Pipeline;

namespace Relayer.Outbox.SqlServer;

/// <summary>Reusable storage for the inbox records of one batch. It belongs to one consumer.</summary>
internal sealed class SqlServerInboxBatch : InboxBatch
{
    private const int IdSize = 16;
    private readonly SqlCommand _command = new();
    private readonly SqlParameter _idsParameter;
    // One for each power of two, because SqlClient sends a whole array and copies the types that can send a part of one.
    private readonly byte[]?[] _buffers = new byte[]?[28];

    internal SqlServerInboxBatch(string consumer)
    {
        _command.Parameters.Add("@consumer", SqlDbType.NVarChar, 256).Value = consumer;
        // One declared size for every batch, so SQL Server reuses one plan.
        _idsParameter = _command.Parameters.Add("@ids", SqlDbType.VarBinary, -1);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask InsertAsync(string sql, SqlTransaction transaction, CancellationToken cancellationToken)
    {
        WriteIds();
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

    private void WriteIds()
    {
        var slots = checked((int)BitOperations.RoundUpToPowerOf2((uint)Ids.Count));
        var buffer = _buffers[BitOperations.Log2((uint)slots)] ??= new byte[checked(slots * IdSize)];

        for (var i = 0; i < slots; i++)
        {
            // The statement ignores repeats, so one of the IDs also fills the unused slots.
            // SQL Server's binary UUID layout matches Guid.TryWriteBytes.
            Ids[i < Ids.Count ? i : 0].TryWriteBytes(buffer.AsSpan(i * IdSize));
        }

        _idsParameter.Value = buffer;
    }
}
