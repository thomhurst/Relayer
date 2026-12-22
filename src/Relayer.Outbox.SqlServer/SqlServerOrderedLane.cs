using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Microsoft.Data.SqlClient;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer;

internal sealed class SqlServerOrderedLane : IDisposable
{
    private readonly SqlServerOutboxStore _reader;
    private readonly string _connectionString;
    private readonly string _read;
    private readonly OrderedLaneList _lanes = new(xml: true);
    private readonly SqlCommand _ready;
    private readonly SqlCommand _claim;
    private readonly SqlCommand _complete;
    private readonly SqlCommand _fail;
    private readonly SqlCommand _retry;
    private readonly SqlCommand _discard;
    private readonly SqlCommand _release;
    private readonly int _maxAttempts;
    private readonly byte[] _id = new byte[16];
    private readonly byte[] _token = new byte[16];

    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    internal SqlServerOrderedLane(string connectionString, SqlServerOutboxOptions options, TimeSpan duration, int maxAttempts)
    {
        _connectionString = connectionString;
        _reader = new(connectionString, options);
        var table = SqlServerOutboxSchema.Table(options);

        string Pending(string lane)
        {
            return $"FROM {table} AS pending WHERE lane = {lane} AND status = 'pending' AND NOT EXISTS (SELECT 1 FROM {table} AS parked WHERE parked.lane = {lane} AND parked.status = 'parked' AND parked.ordering_key COLLATE Latin1_General_100_BIN2 = pending.ordering_key COLLATE Latin1_General_100_BIN2 AND DATALENGTH(parked.ordering_key) = DATALENGTH(pending.ordering_key) AND parked.seq < pending.seq)";
        }

        _read = $"SELECT TOP (@limit) id, transport, message_type, destination, body, headers, ordering_key, deliver_at, created_at, lane, attempts, last_error, tenant_id, seq {Pending("@lane")} ORDER BY seq";
        // XML nodes work even when the database compatibility level predates OPENJSON.
        _ready = new($"""
            SELECT assigned.id
            FROM @lanes.nodes('/l') AS lanes(node)
            CROSS APPLY (VALUES (lanes.node.value('(text())[1]', 'int'))) AS assigned(id)
            CROSS APPLY (SELECT TOP (1) deliver_at, claim_expires_at {Pending("assigned.id")} ORDER BY seq) AS head
            WHERE (head.deliver_at IS NULL OR head.deliver_at <= SYSUTCDATETIME())
              AND (head.claim_expires_at IS NULL OR head.claim_expires_at <= SYSUTCDATETIME())
            """);
        _ready.Parameters.Add("@lanes", SqlDbType.Xml);
        var fenced = "id = @id AND claim_token = @token AND claim_expires_at > SYSUTCDATETIME()";
        _claim = Create($"UPDATE {table} SET claim_token = @token, claim_expires_at = DATEADD(millisecond, @duration, SYSUTCDATETIME()) WHERE id = @id AND status = 'pending' AND (deliver_at IS NULL OR deliver_at <= SYSUTCDATETIME()) AND (claim_expires_at IS NULL OR claim_expires_at <= SYSUTCDATETIME()); SELECT CAST(@@ROWCOUNT AS bit)");
        _claim.Parameters.Add("@duration", SqlDbType.Int).Value = checked((int)Math.Ceiling(duration.TotalMilliseconds));
        _complete = Create(SqlServerDispatchSql.Complete(options, fenced, "SYSUTCDATETIME()") + "; SELECT CAST(@@ROWCOUNT AS bit)");
        _fail = Create(SqlServerDispatchSql.Failure(table, SqlServerOutboxSchema.DeadTable(options), fenced));
        _fail.Parameters.Add("@error", SqlDbType.NVarChar, -1);
        _fail.Parameters.Add("@maxAttempts", SqlDbType.Int).Value = maxAttempts;
        _maxAttempts = maxAttempts;
        _retry = Create(SqlServerDispatchSql.Retry(table, fenced, "SYSUTCDATETIME()"));
        _retry.Parameters.Add("@error", SqlDbType.NVarChar, -1);
        _discard = Create(SqlServerDispatchSql.Discard(table, fenced));
        _release = Create($"UPDATE {table} SET claim_token = NULL, claim_expires_at = NULL WHERE {fenced}; SELECT CAST(@@ROWCOUNT AS bit)");
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask FindReadyAsync(bool[] assigned, bool[] ready, CancellationToken cancellationToken)
    {
        Array.Clear(ready);

        if (_lanes.Get(assigned) is not { } lanes)
        {
            return;
        }

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        _ready.Parameters[0].Value = lanes;
        _ready.Connection = connection;

        try
        {
            await using var reader = await _ready.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                ready[reader.GetInt32(0)] = true;
            }
        }
        finally
        {
            _ready.Connection = null;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> ReadAsync(SqlConnection connection, SqlTransaction transaction, int lane, Memory<OutboxRecord> rows, CancellationToken cancellationToken)
    {
        using var command = new SqlCommand(_read, connection, transaction);
        command.Parameters.Add("@lane", SqlDbType.Int).Value = lane;
        command.Parameters.Add("@limit", SqlDbType.Int).Value = rows.Length;
        return await _reader.ReadRowsAsync(command, rows, cancellationToken, includeOrderedSequence: true).ConfigureAwait(false);
    }

    internal ValueTask<bool> ClaimAsync(SqlConnection connection, SqlTransaction transaction, OutboxClaim claim, CancellationToken token)
    {
        return MutateAsync(connection, transaction, _claim, claim, null, token);
    }

    internal ValueTask<bool> CompleteAsync(SqlConnection connection, SqlTransaction transaction, OutboxClaim claim, CancellationToken token)
    {
        return MutateAsync(connection, transaction, _complete, claim, null, token);
    }

    internal ValueTask<bool> FailAsync(SqlConnection connection, SqlTransaction transaction, OutboxClaim claim, string error, CancellationToken token, bool permanent = false)
    {
        // A limit of one parks the row now, whatever its attempt count.
        _fail.Parameters["@maxAttempts"].Value = permanent ? 1 : _maxAttempts;
        return MutateAsync(connection, transaction, _fail, claim, error, token);
    }

    internal ValueTask<bool> RetryAsync(SqlConnection connection, SqlTransaction transaction, OutboxClaim claim, string error, CancellationToken token)
    {
        return MutateAsync(connection, transaction, _retry, claim, error, token);
    }

    internal ValueTask<bool> DiscardAsync(SqlConnection connection, SqlTransaction transaction, OutboxClaim claim, CancellationToken token)
    {
        return MutateAsync(connection, transaction, _discard, claim, null, token);
    }

    // Returns a message that was not sent to the queue at once. It counts no attempt.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask ReleaseClaimAsync(SqlConnection connection, SqlTransaction transaction, OutboxClaim claim,
        CancellationToken cancellationToken)
    {
        if (!await MutateAsync(connection, transaction, _release, claim, null, cancellationToken).ConfigureAwait(false))
        {
            throw new InvalidOperationException("Ordered outbox claim expired while stopping. The batch remains available for recovery.");
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> MutateAsync(SqlConnection connection, SqlTransaction transaction, SqlCommand command, OutboxClaim claim, string? error, CancellationToken cancellationToken)
    {
        claim.MessageId.TryWriteBytes(_id, bigEndian: true, out _);
        claim.Token.TryWriteBytes(_token, bigEndian: true, out _);
        command.Connection = connection;
        command.Transaction = transaction;

        if (error is not null)
        {
            command.Parameters["@error"].Value = error;
        }

        try
        {
            return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
        }
        finally
        {
            command.Transaction = null;
            command.Connection = null;

            if (error is not null)
            {
                command.Parameters["@error"].Value = DBNull.Value;
            }
        }
    }

    private SqlCommand Create(string sql)
    {
        var command = new SqlCommand(sql);
        command.Parameters.Add("@id", SqlDbType.Binary, 16).Value = _id;
        command.Parameters.Add("@token", SqlDbType.Binary, 16).Value = _token;
        return command;
    }

    public void Dispose()
    {
        _ready.Dispose();
        _claim.Dispose();
        _complete.Dispose();
        _fail.Dispose();
        _retry.Dispose();
        _discard.Dispose();
        _release.Dispose();
    }
}
