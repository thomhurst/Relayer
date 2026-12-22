using System.Globalization;
using System.Runtime.CompilerServices;
using System.Transactions;
using MySqlConnector;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox.MySql;

/// <summary>MySQL durable reads and atomic fenced mutations over the Relayer outbox table.</summary>
/// <remarks>
/// The caller owns the data source. Dispose this scoped store after use; operations must not overlap.
/// Operations require native autocommit and reject ambient transactions before opening a connection.
/// This does not enqueue messages, establish lane ownership or start dispatch and cleanup workers.
/// </remarks>
public sealed class MySqlOutboxStore : IOutboxStore, IDisposable
{
    private readonly MySqlDataSource _dataSource;
    private readonly string _failureSql;
    private readonly int _failureLimit;
    private readonly bool _retainSent;
    private readonly MySqlStoreParameters _read;
    private readonly MySqlStoreParameters _claim;
    private readonly MySqlStoreParameters _renew;
    private readonly MySqlStoreParameters _complete;
    private readonly MySqlStoreParameters _fail;
    private readonly MySqlStoreParameters _retry;
    private readonly MySqlStoreParameters _discard;
    private readonly MySqlStoreParameters _count;
    private readonly MySqlStoreParameters _boundedCount;
    private readonly MySqlDispatchMutations _claimBatch;
    private readonly MySqlDispatchMutations _completeBatch;
    private readonly List<DurableOutboxRowBuffer> _rows = [];
    private readonly byte[] _readId = new byte[16];
    private bool _disposed;

    // Only the store owned by a maintenance worker borrows its active sweep session.
    internal MySqlConnection? RecoveryConnection
    {
        private get; set;
    }

    /// <summary>Uses an application-owned data source and snapshots the table prefix.</summary>
    public MySqlOutboxStore(MySqlDataSource dataSource, MySqlOutboxOptions? options = null)
        : this(dataSource, options, recoveryClaimMicroseconds: null)
    {
    }

    internal MySqlOutboxStore(MySqlDataSource dataSource, MySqlOutboxOptions? options, long? recoveryClaimMicroseconds)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ValidateDataSource(dataSource);
        _dataSource = dataSource;
        options ??= new();
        var table = MySqlOutboxSchema.Table(options);
        var dead = MySqlOutboxSchema.DeadTable(options);
        _failureLimit = options.MaxDispatchAttempts;
        _retainSent = options.RetainSentMessages;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_failureLimit);

        static string EligibleAt(string now)
        {
            return $"status = 'pending' AND (deliver_at IS NULL OR deliver_at <= {now}) AND (claim_expires_at IS NULL OR claim_expires_at <= {now})";
        }

        static string FencedAt(string now)
        {
            return $"id = @id AND claim_token = @token AND claim_expires_at > {now}";
        }

        var eligible = EligibleAt("@now");
        var fenced = FencedAt("@now");
        // Maintenance uses the same clock for selection, claims and fenced mutations.
        var dispatchNow = recoveryClaimMicroseconds.HasValue ? "UTC_TIMESTAMP(6)" : "@now";
        var dispatchExpires = recoveryClaimMicroseconds is { } microseconds
            ? FormattableString.Invariant($"TIMESTAMPADD(MICROSECOND, {microseconds}, {dispatchNow})")
            : "@expires";
        var dispatchFence = FencedAt(dispatchNow);
        _read = new($"SELECT id, transport, message_type, destination, body, headers, ordering_key, deliver_at, created_at, lane, attempts, last_error, tenant_id FROM {table} WHERE {eligible} AND lane <=> CAST(@lane AS SIGNED) AND (@after IS NULL OR id > @after) ORDER BY id LIMIT @limit");
        _claim = new($"UPDATE {table} SET claim_token = @token, claim_expires_at = @expires WHERE id = @id AND {eligible}");
        _renew = new($"UPDATE {table} SET claim_expires_at = GREATEST(claim_expires_at, @expires) WHERE {fenced}");
        _complete = new($"DELETE FROM {table} WHERE {fenced}");
        _retry = new(MySqlRetrySql.Update(table, dispatchFence, dispatchNow) + MySqlDispatchMutations.AutocommitFence);
        _discard = new($"DELETE FROM {table} WHERE {dispatchFence}" + MySqlDispatchMutations.AutocommitFence);
        _fail = new($"UPDATE {table} SET attempts=attempts+1,last_error=@error WHERE {dispatchFence}");
        _failureSql = $"""
            {MySqlDeadSql.Copy(table, dead, "attempts>=@limit")};
            DELETE FROM {table} WHERE id=@id AND attempts>=@limit AND lane IS NULL;
            UPDATE {table} SET status=IF(attempts>=@limit,'parked',status),claim_token=NULL,claim_expires_at=NULL WHERE id=@id;
            SELECT NOT EXISTS (SELECT 1 FROM {table} WHERE id=@id);
            """;
        _claimBatch = new($"UPDATE {table} SET claim_token = @token, claim_expires_at = {dispatchExpires} WHERE id = @id AND lane IS NULL AND {EligibleAt(dispatchNow)}");
        _completeBatch = new(MySqlSentHistory.Complete(options, dispatchFence), recordsHistory: _retainSent);
        _count = new($"SELECT COUNT(*) FROM {table} WHERE {eligible}");
        _boundedCount = new($"SELECT COUNT(*) FROM (SELECT 1 FROM {table} WHERE {eligible} LIMIT @countLimit) AS pending");
        _boundedCount.Command.Parameters.Add("countLimit", MySqlDbType.Int64);
    }

    internal static void ValidateDataSource(MySqlDataSource dataSource)
    {
        if (new MySqlConnectionStringBuilder(dataSource.ConnectionString).UseAffectedRows)
        {
            throw new ArgumentException("MySQL outbox stores require UseAffectedRows=false so unchanged live claim renewals report ownership correctly.", nameof(dataSource));
        }
    }

    internal async Task ValidateDispatchSessionAsync(CancellationToken cancellationToken)
    {
        EnsureAvailable(cancellationToken);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new MySqlCommand("SELECT @@SESSION.autocommit", connection);
        var autocommit = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);

        if (Convert.ToInt64(autocommit, CultureInfo.InvariantCulture) != 1)
        {
            throw new InvalidOperationException(MySqlDispatchMutations.AutocommitRequired);
        }
    }

    /// <inheritdoc />
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<int> ReadPendingAsync(OutboxReadRequest request, Memory<OutboxRecord> destination,
        CancellationToken cancellationToken)
    {
        EnsureAvailable(cancellationToken);

        if (request.Lane < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "Lane must not be negative.");
        }

        if (destination.IsEmpty)
        {
            return 0;
        }

        _read.Now(request.Now);
        _read.Read(request.Lane, request.AfterId, destination.Length);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        var command = _read.Command;
        command.Connection = connection;

        try
        {
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            return await ReadRowsAsync(reader, destination, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            command.Connection = null;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> ReadRecoveryAsync(MySqlCommand command, Memory<OutboxRecord> destination,
        CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await ReadRowsAsync(reader, destination, cancellationToken, isolateMalformed: true).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> ReadRowsAsync(MySqlDataReader reader, Memory<OutboxRecord> destination,
        CancellationToken cancellationToken, bool includeOrderedSequence = false, bool isolateMalformed = false)
    {
        var count = 0;

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            reader.GetBytes(0, 0, _readId, 0, 16);
            var id = new Guid(_readId, bigEndian: true);

            try
            {
                if (_rows.Count == count)
                {
                    _rows.Add(new());
                }

                var slot = _rows[count];
                var headers = slot.ReadHeaders(reader, includeOrderedSequence ? reader.GetInt64(13) : null);

                var transport = reader.GetString(1);
                var type = reader.GetString(2);
                var target = reader.GetString(3);

                if (isolateMalformed && (string.IsNullOrWhiteSpace(transport) || string.IsNullOrWhiteSpace(type) || string.IsNullOrWhiteSpace(target)))
                {
                    throw new InvalidDataException("Transport, message type and destination must be nonempty.");
                }

                var message = new OutgoingMessage(target, slot.ReadBody(reader), headers,
                    reader.IsDBNull(6) ? null : new WireString(reader.GetString(6)),
                    reader.IsDBNull(7) ? null : Utc(reader.GetDateTime(7)));
                destination.Span[count++] = new(id, transport, type, message, Utc(reader.GetDateTime(8)),
                    reader.IsDBNull(9) ? null : reader.GetInt32(9), reader.GetInt32(10),
                    reader.IsDBNull(11) ? null : reader.GetString(11), reader.IsDBNull(12) ? null : reader.GetString(12));
            }
            catch (InvalidDataException error) when (isolateMalformed)
            {
                destination.Span[count++] = new(id, "", "", default, default, Attempts: reader.GetInt32(10), LastError: "Malformed outbox row: " + error.Message);
            }
        }

        return count;
    }

    internal ValueTask<FailureOutcome> QuarantineAsync(OutboxClaim claim, string error, CancellationToken cancellationToken)
    {
        return FailAsync(claim, error, DateTimeOffset.UtcNow, 1, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> TryClaimAsync(OutboxClaim claim, DateTimeOffset now, DateTimeOffset expiresAt,
        CancellationToken cancellationToken)
    {
        Validate(claim, now, expiresAt);
        _claim.Expires(expiresAt);
        return MutateAsync(_claim, claim, now, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> RenewClaimAsync(OutboxClaim claim, DateTimeOffset now, DateTimeOffset expiresAt,
        CancellationToken cancellationToken)
    {
        Validate(claim, now, expiresAt);
        _renew.Expires(expiresAt);
        return MutateAsync(_renew, claim, now, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> CompleteAsync(OutboxClaim claim, DateTimeOffset now, CancellationToken cancellationToken)
    {
        Validate(claim);
        return _retainSent ? CompleteAndRecordAsync(claim, now, cancellationToken) : MutateAsync(_complete, claim, now, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> CompleteAndRecordAsync(OutboxClaim claim, DateTimeOffset now, CancellationToken cancellationToken)
    {
        EnsureAvailable(cancellationToken);
        _completeBatch.Prepare(new ReadOnlySpan<OutboxClaim>(in claim), now, now);
        var recoveryConnection = RecoveryConnection;
        await using var ownedConnection = recoveryConnection is null
            ? await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false)
            : null;
        return await _completeBatch.ExecuteAsync(recoveryConnection ?? ownedConnection!, default, cancellationToken).ConfigureAwait(false) == 1;
    }

    /// <inheritdoc />
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<bool> RecordFailureAsync(OutboxClaim claim, string error, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        Validate(claim);
        ArgumentNullException.ThrowIfNull(error);
        return (await RecordDispatchFailureAsync(claim, error, now, cancellationToken).ConfigureAwait(false)).Accepted;
    }

    internal ValueTask<FailureOutcome> RecordDispatchFailureAsync(OutboxClaim claim, string error, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        return FailAsync(claim, error, now, _failureLimit, cancellationToken);
    }

    // Retried send failures remain pending, independently of the explicit poison budget.
    internal ValueTask<bool> RecordRetryAsync(OutboxClaim claim, string error, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(error);
        return SettleFailedSendAsync(_retry, claim, error, now, cancellationToken);
    }

    // The broker did not accept the message, so sent history must not record it.
    internal ValueTask<bool> DiscardAsync(OutboxClaim claim, DateTimeOffset now, CancellationToken cancellationToken)
    {
        return SettleFailedSendAsync(_discard, claim, null, now, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> SettleFailedSendAsync(MySqlStoreParameters operation, OutboxClaim claim, string? error,
        DateTimeOffset now, CancellationToken cancellationToken)
    {
        Validate(claim);
        EnsureAvailable(cancellationToken);
        operation.Claim(claim);
        operation.Now(now);
        var recoveryConnection = RecoveryConnection;
        await using var ownedConnection = recoveryConnection is null
            ? await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false)
            : null;
        var command = operation.Command;
        command.Connection = recoveryConnection ?? ownedConnection!;
        command.Parameters["error"].Value = (object?)error ?? DBNull.Value;

        try
        {
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new InvalidOperationException(MySqlDispatchMutations.MissingAffectedRowCount);
            }

            return MySqlDispatchMutations.GetAffectedRows(reader) == 1;
        }
        finally
        {
            command.Connection = null;
            command.Parameters["error"].Value = DBNull.Value;
        }
    }

    // Only returned after the native transaction commits; stale claims and rollback have no terminal outcome.
    internal readonly record struct FailureOutcome(bool Accepted, bool Removed)
    {
        internal void RecordTelemetry(RelayerInstrumentation? instrumentation, Guid rowId)
        {
            if (!Removed || instrumentation is null)
            {
                return;
            }

            instrumentation.AddOutboxPending(-1);
            instrumentation.RecordOutboxPoison();
            instrumentation.ObserveOutboxSettled(rowId);
        }
    }

    // Native transaction makes the raw dead copy and live-row transition indivisible.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<FailureOutcome> FailAsync(OutboxClaim claim, string error, DateTimeOffset now, int limit,
        CancellationToken cancellationToken)
    {
        EnsureAvailable(cancellationToken);
        var recoveryConnection = RecoveryConnection;
        await using var ownedConnection = recoveryConnection is null
            ? await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false)
            : null;
        var connection = recoveryConnection ?? ownedConnection!;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var command = _fail.Command;
        _fail.Claim(claim);
        _fail.Now(now);
        command.Parameters["error"].Value = error;
        command.Connection = connection;
        command.Transaction = transaction;
        // Keep the claim until the raw copy and terminal transition finish under its row lock.
        var original = command.CommandText;

        try
        {
            if (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
            {
                return default;
            }

            command.Parameters["limit"].Value = limit;
            command.CommandText = _failureSql;
            var removed = Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false)) != 0;
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return new(true, removed);
        }
        finally
        {
            command.CommandText = original;
            command.Transaction = null;
            command.Connection = null;
            command.Parameters["error"].Value = DBNull.Value;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> MutateAsync(MySqlStoreParameters operation, OutboxClaim claim, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        EnsureAvailable(cancellationToken);
        operation.Claim(claim);
        operation.Now(now);
        var recoveryConnection = RecoveryConnection;
        await using var ownedConnection = recoveryConnection is null
            ? await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false)
            : null;
        var connection = recoveryConnection ?? ownedConnection!;
        var command = operation.Command;
        command.Connection = connection;

        try
        {
            // Native affected-row behavior can report zero when renewal does not change the expiry.
            // CLIENT_FOUND_ROWS (UseAffectedRows=false) is validated during registration/construction.
            return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1;
        }
        finally
        {
            command.Connection = null;
            command.Parameters["error"].Value = DBNull.Value;
        }
    }

    /// <inheritdoc />
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<long?> GetPendingCountAsync(DateTimeOffset now, CancellationToken cancellationToken)
    {
        EnsureAvailable(cancellationToken);
        _count.Now(now);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        var command = _count.Command;
        command.Connection = connection;

        try
        {
            return (long)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
        }
        finally
        {
            command.Connection = null;
        }
    }

    /// <inheritdoc />
    public async ValueTask<long?> GetPendingCountAsync(DateTimeOffset now, long countLimit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(countLimit);
        EnsureAvailable(cancellationToken);
        _boundedCount.Now(now);
        var command = _boundedCount.Command;
        command.Parameters["countLimit"].Value = countLimit;
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        command.Connection = connection;

        try
        {
            return (long)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
        }
        finally
        {
            command.Connection = null;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<bool> TryClaimForDispatchAsync(OutboxClaim claim, DateTimeOffset now, DateTimeOffset expires,
        CancellationToken cancellationToken)
    {
        EnsureAvailable(cancellationToken);
        Validate(claim, now, expires);
        _claimBatch.Prepare(new ReadOnlySpan<OutboxClaim>(in claim), now, RoundDispatchExpiry(now, expires));
        var recoveryConnection = RecoveryConnection;
        await using var ownedConnection = recoveryConnection is null
            ? await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false)
            : null;
        var connection = recoveryConnection ?? ownedConnection!;
        return await _claimBatch.ExecuteAsync(connection, default, cancellationToken).ConfigureAwait(false) == 1;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask ClaimBatchAsync(ReadOnlyMemory<OutboxClaim> claims, Memory<bool> claimed,
        DateTimeOffset now, DateTimeOffset expires, CancellationToken cancellationToken)
    {
        EnsureAvailable(cancellationToken);

        if (claimed.Length != claims.Length)
        {
            throw new ArgumentException("Claims and outcomes must have equal lengths.", nameof(claimed));
        }

        claimed.Span.Clear();

        if (claims.IsEmpty)
        {
            return;
        }

        ValidateBatch(claims.Span, now, expires);
        _claimBatch.Prepare(claims.Span, now, RoundDispatchExpiry(now, expires));
        var recoveryConnection = RecoveryConnection;
        await using var ownedConnection = recoveryConnection is null
            ? await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false)
            : null;
        var connection = recoveryConnection ?? ownedConnection!;
        await _claimBatch.ExecuteAsync(connection, claimed, cancellationToken).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<long> CompleteBatchAsync(ReadOnlyMemory<OutboxClaim> claims,
        DateTimeOffset now, CancellationToken cancellationToken, IRelayerObserver? observer = null)
    {
        EnsureAvailable(cancellationToken);

        if (claims.IsEmpty)
        {
            return 0;
        }

        ValidateBatch(claims.Span);
        _completeBatch.Prepare(claims.Span, now, now);
        var recoveryConnection = RecoveryConnection;
        await using var ownedConnection = recoveryConnection is null
            ? await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false)
            : null;
        var connection = recoveryConnection ?? ownedConnection!;

        if (observer is null)
        {
            return await _completeBatch.ExecuteAsync(connection, default, cancellationToken).ConfigureAwait(false);
        }

        var outcomes = new bool[claims.Length];

        try
        {
            return await _completeBatch.ExecuteAsync(connection, outcomes, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            // A batch that did not commit has no outcomes. A single autocommitted delete keeps its outcome if a later read fails.
            for (var i = 0; i < outcomes.Length; i++)
            {
                if (outcomes[i])
                {
                    observer.OutboxSettled(claims.Span[i].MessageId);
                }
            }
        }
    }

    private static DateTimeOffset RoundDispatchExpiry(DateTimeOffset now, DateTimeOffset expires)
    {
        // The binding truncates both timestamps to microseconds. Round their difference
        // so the stored expiry is far enough from the timestamp used by the claim predicate.
        long remainingTicks = (expires - now).Ticks % TimeSpan.TicksPerMicrosecond;
        return remainingTicks == 0 ? expires : expires.AddTicks(TimeSpan.TicksPerMicrosecond - remainingTicks);
    }

    private static void ValidateBatch(ReadOnlySpan<OutboxClaim> claims, DateTimeOffset? now = null, DateTimeOffset? expires = null)
    {
        foreach (var claim in claims)
        {
            Validate(claim, now, expires);
        }
    }

    internal static DateTimeOffset Utc(DateTime value)
    {
        return new(DateTime.SpecifyKind(value, DateTimeKind.Utc));
    }

    private void EnsureAvailable(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        CheckOperation(cancellationToken);
    }

    internal static void CheckOperation(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (Transaction.Current is not null)
        {
            throw new InvalidOperationException("MySQL outbox operations cannot join an ambient transaction. Call outside an ambient TransactionScope.");
        }
    }

    private static void Validate(OutboxClaim claim, DateTimeOffset? now = null, DateTimeOffset? expiresAt = null)
    {
        if (claim.MessageId == Guid.Empty || claim.Token == Guid.Empty)
        {
            throw new ArgumentException("Outbox message ID and claim token must not be empty.", nameof(claim));
        }

        if (expiresAt <= now)
        {
            throw new ArgumentOutOfRangeException(nameof(expiresAt), "Claim expiry must be after now.");
        }
    }

    /// <summary>Releases cached commands. Does not dispose the application data source.</summary>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _read.Command.Dispose();
        _claim.Command.Dispose();
        _renew.Command.Dispose();
        _complete.Command.Dispose();
        _fail.Command.Dispose();
        _retry.Command.Dispose();
        _discard.Command.Dispose();
        _count.Command.Dispose();
        _boundedCount.Command.Dispose();
        _claimBatch.Dispose();
        _completeBatch.Dispose();
        _rows.Clear();
    }
}
