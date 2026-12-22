using System.Runtime.CompilerServices;
using MySqlConnector;
using Relayer.Transports;

namespace Relayer.Outbox.MySql;

internal sealed class MySqlOrderedLane : IDisposable
{
    private readonly MySqlDataSource _source;
    private readonly MySqlOutboxStore _reader;
    private readonly MySqlStoreParameters _read;
    private readonly OrderedLaneList _lanes = new(xml: false);
    private readonly MySqlCommand _ready;
    private readonly MySqlStoreParameters _claim;
    private readonly MySqlStoreParameters _complete;
    private readonly MySqlStoreParameters _fail;
    private readonly MySqlStoreParameters _retry;
    private readonly MySqlStoreParameters _discard;
    private readonly MySqlStoreParameters _release;
    private readonly int _maxAttempts;
    private readonly bool _retainSent;

    internal MySqlOrderedLane(MySqlDataSource source, MySqlOutboxOptions options, TimeSpan duration, int maxAttempts)
    {
        _source = source;
        _reader = new(source, options);
        var table = MySqlOutboxSchema.Table(options);

        string Heads(string lane)
        {
            return $"FROM {table} AS pending WHERE lane = {lane} AND status = 'pending' AND NOT EXISTS (SELECT 1 FROM {table} AS parked WHERE parked.lane = pending.lane AND parked.status = 'parked' AND BINARY parked.ordering_key = BINARY pending.ordering_key AND parked.seq < pending.seq) ORDER BY seq";
        }

        _read = new($"SELECT id, transport, message_type, destination, body, headers, ordering_key, deliver_at, created_at, lane, attempts, last_error, tenant_id, seq {Heads("CAST(@lane AS SIGNED)")} LIMIT @limit");
        _ready = new($"""
            SELECT assigned.id
            FROM JSON_TABLE(@lanes, '$[*]' COLUMNS (id INT PATH '$')) AS assigned
            CROSS JOIN LATERAL (SELECT deliver_at, claim_expires_at {Heads("assigned.id")} LIMIT 1) AS head
            WHERE (head.deliver_at IS NULL OR head.deliver_at <= UTC_TIMESTAMP(6))
              AND (head.claim_expires_at IS NULL OR head.claim_expires_at <= UTC_TIMESTAMP(6))
            """);
        _ready.Parameters.Add("lanes", MySqlDbType.LongText);
        const string Fenced = "id = @id AND claim_token = @token AND claim_expires_at > UTC_TIMESTAMP(6)";
        _claim = new($"UPDATE {table} SET claim_token = @token, claim_expires_at = TIMESTAMPADD(MICROSECOND, @duration, UTC_TIMESTAMP(6)) WHERE id = @id AND status = 'pending' AND (deliver_at IS NULL OR deliver_at <= UTC_TIMESTAMP(6)) AND (claim_expires_at IS NULL OR claim_expires_at <= UTC_TIMESTAMP(6))");
        _claim.Command.Parameters.AddWithValue("duration", (long)Math.Ceiling(duration.TotalMicroseconds));
        _retainSent = options.RetainSentMessages;
        _complete = new(MySqlSentHistory.Complete(options, Fenced) + (_retainSent ? "; SELECT ROW_COUNT();" : ""));
        _discard = new($"DELETE FROM {table} WHERE {Fenced}");
        _release = new($"UPDATE {table} SET claim_token = NULL, claim_expires_at = NULL WHERE {Fenced}");
        _retry = new(MySqlRetrySql.Update(table, Fenced, "UTC_TIMESTAMP(6)"));
        _fail = new($"""
            UPDATE {table} SET status = IF(attempts + 1 >= @maximum, 'parked', 'pending'), attempts = attempts + 1, last_error = @error, claim_token = NULL, claim_expires_at = NULL WHERE {Fenced};
            SELECT ROW_COUNT();
            {MySqlDeadSql.Copy(table, MySqlOutboxSchema.DeadTable(options), "status='parked'")};
            """);
        _maxAttempts = maxAttempts;
        _fail.Command.Parameters.AddWithValue("maximum", maxAttempts);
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

        await using var connection = await _source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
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
    internal async ValueTask<int> ReadAsync(MySqlConnection connection, MySqlTransaction transaction,
        int lane, Memory<OutboxRecord> rows, CancellationToken cancellationToken)
    {
        var command = _read.Command;
        _read.Read(lane, null, rows.Length);
        command.Connection = connection;
        command.Transaction = transaction;

        try
        {
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            return await _reader.ReadRowsAsync(reader, rows, cancellationToken, includeOrderedSequence: true, isolateMalformed: true).ConfigureAwait(false);
        }
        finally
        {
            command.Transaction = null;
            command.Connection = null;
        }
    }

    internal ValueTask<bool> ClaimAsync(MySqlConnection connection, MySqlTransaction transaction, OutboxClaim claim,
        CancellationToken cancellationToken)
    {
        return MutateAsync(connection, transaction, _claim, claim, null, cancellationToken);
    }

    internal ValueTask<bool> CompleteAsync(MySqlConnection connection, MySqlTransaction transaction, OutboxClaim claim,
        CancellationToken cancellationToken)
    {
        return MutateAsync(connection, transaction, _complete, claim, null, cancellationToken, returnsCount: _retainSent);
    }

    internal ValueTask<bool> FailAsync(MySqlConnection connection, MySqlTransaction transaction, OutboxClaim claim,
        string error, CancellationToken cancellationToken, bool permanent = false)
    {
        // A limit of one parks the row now, whatever its attempt count.
        _fail.Command.Parameters["maximum"].Value = permanent ? 1 : _maxAttempts;
        return MutateAsync(connection, transaction, _fail, claim, error, cancellationToken, returnsCount: true);
    }

    internal ValueTask<bool> RetryAsync(MySqlConnection connection, MySqlTransaction transaction, OutboxClaim claim,
        string error, CancellationToken cancellationToken)
    {
        return MutateAsync(connection, transaction, _retry, claim, error, cancellationToken);
    }

    // The broker did not accept the message, so sent history must not record it.
    internal ValueTask<bool> DiscardAsync(MySqlConnection connection, MySqlTransaction transaction, OutboxClaim claim,
        CancellationToken cancellationToken)
    {
        return MutateAsync(connection, transaction, _discard, claim, null, cancellationToken);
    }

    // Returns a message that was not sent to the queue at once. It counts no attempt.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask ReleaseClaimAsync(MySqlConnection connection, MySqlTransaction transaction, OutboxClaim claim,
        CancellationToken cancellationToken)
    {
        if (!await MutateAsync(connection, transaction, _release, claim, null, cancellationToken).ConfigureAwait(false))
        {
            throw new InvalidOperationException("Ordered outbox claim expired while stopping. The batch remains available for recovery.");
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private static async ValueTask<bool> MutateAsync(MySqlConnection connection, MySqlTransaction transaction,
        MySqlStoreParameters operation, OutboxClaim claim, string? error, CancellationToken cancellationToken,
        bool returnsCount = false)
    {
        var command = operation.Command;
        operation.Claim(claim);
        command.Connection = connection;
        command.Transaction = transaction;
        command.Parameters["error"].Value = (object?)error ?? DBNull.Value;

        try
        {
            // The dead copy and the sent record add to the native total, so those mutations return the count for the outbox row.
            return returnsCount
                ? (long)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))! == 1
                : await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1;
        }
        finally
        {
            command.Transaction = null;
            command.Connection = null;
            command.Parameters["error"].Value = DBNull.Value;
        }
    }

    public void Dispose()
    {
        _reader.Dispose();
        _read.Command.Dispose();
        _ready.Dispose();
        _claim.Command.Dispose();
        _complete.Command.Dispose();
        _fail.Command.Dispose();
        _retry.Command.Dispose();
        _discard.Command.Dispose();
        _release.Command.Dispose();
    }
}
