using System.Runtime.CompilerServices;
using Npgsql;
using NpgsqlTypes;
using Relayer.Pipeline;

namespace Relayer.Outbox.PostgreSql;

/// <summary>Reusable storage for the inbox records of one batch. It belongs to one consumer.</summary>
internal sealed class PostgreSqlInboxBatch
{
    private readonly List<Guid> _ids = [];
    // The attempt's index for each ID. They differ after an invalid ID.
    private readonly List<int> _indexes = [];
    private readonly HashSet<Guid> _inserted = [];
    private readonly HashSet<Guid> _first = [];
    private readonly NpgsqlCommand _command = new();

    internal PostgreSqlInboxBatch(string consumer)
    {
        _command.Parameters.Add(new NpgsqlParameter<string>("consumer", consumer));
        _command.Parameters.AddWithValue("ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid, _ids);
    }

    /// <summary>Reads the message IDs. A message without a valid ID fails alone, before the transaction.</summary>
    /// <returns>False when no message is left.</returns>
    internal bool Read(ConsumeBatchAttempt attempt)
    {
        for (var i = 0; i < attempt.Count; i++)
        {
            try
            {
                _ids.Add(PostgreSqlConsumer.ParseMessageId(attempt.GetMessageId(i)));
                _indexes.Add(i);
            }
            catch (MessageEnvelopeException error)
            {
                attempt.Fail(i, error);
            }
        }

        return _ids.Count != 0;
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
                    _inserted.Add(reader.GetGuid(0));
                }
            }
        }
        finally
        {
            _command.Transaction = null;
            _command.Connection = null;
        }
    }

    /// <summary>Keeps duplicates from the handler.</summary>
    internal (int Handled, int Repeats) ExcludeDuplicates(ConsumeBatchAttempt attempt)
    {
        if (_inserted.Count == _ids.Count)
        {
            return default;
        }

        var handled = 0;
        var repeats = 0;

        for (var i = 0; i < _ids.Count; i++)
        {
            if (_inserted.Remove(_ids[i]))
            {
                _first.Add(_ids[i]);
            }
            else if (_first.Contains(_ids[i]))
            {
                attempt.CompleteRepeat(_indexes[i]);
                repeats++;
            }
            else
            {
                attempt.CompleteHandled(_indexes[i]);
                handled++;
            }
        }

        return (handled, repeats);
    }

    internal void Clear()
    {
        _ids.Clear();
        _indexes.Clear();
        _inserted.Clear();
        _first.Clear();
    }
}
