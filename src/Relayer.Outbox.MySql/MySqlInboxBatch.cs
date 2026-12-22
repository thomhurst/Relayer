using System.Runtime.CompilerServices;
using MySqlConnector;
using Relayer.Pipeline;

namespace Relayer.Outbox.MySql;

/// <summary>Reusable storage for the inbox records of one batch. It belongs to one consumer.</summary>
internal sealed class MySqlInboxBatch : InboxBatch
{
    // Each ID is 32 hexadecimal digits between quotes, followed by a comma or the closing bracket.
    private const int IdLength = 35;
    private readonly MySqlCommand _command = new();
    private readonly MySqlParameter _idsParameter;
    private readonly byte[] _id = new byte[16];
    private char[] _json = [];

    internal MySqlInboxBatch(byte[] consumer)
    {
        _command.Parameters.Add(new("consumer", MySqlDbType.VarBinary)
        {
            Value = consumer
        });
        _idsParameter = _command.Parameters.Add(new("ids", MySqlDbType.LongText));
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask InsertAsync(string sql, MySqlTransaction transaction, CancellationToken cancellationToken)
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
                    // GetGuid would depend on the application's GuidFormat setting.
                    reader.GetBytes(0, 0, _id, 0, _id.Length);
                    Inserted.Add(new Guid(_id, bigEndian: true));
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
        var length = checked(Ids.Count * IdLength + 1);

        if (_json.Length < length)
        {
            _json = new char[Math.Max(length, _json.Length * 2)];
        }

        _json[0] = '[';

        for (var i = 0; i < Ids.Count; i++)
        {
            var item = _json.AsSpan(i * IdLength + 1, IdLength);
            item[0] = '"';
            Ids[i].TryFormat(item[1..], out _, "N");
            item[33] = '"';
            item[34] = ',';
        }

        _json[length - 1] = ']';
        _idsParameter.Value = new ReadOnlyMemory<char>(_json, 0, length);
    }
}
