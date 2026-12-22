using System.Runtime.CompilerServices;
using Npgsql;
using NpgsqlTypes;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql;

/// <summary>PostgreSQL durable reads and fenced mutations over the shared Relayer schema.</summary>
/// <remarks>
/// The caller owns the data source. Instances are scoped and do not support concurrent operations.
/// This does not enqueue messages, start dispatch workers, or establish ordered lane ownership.
/// </remarks>
public sealed class PostgreSqlOutboxStore : IOutboxStore
{
    private readonly NpgsqlDataSource _dataSource;
    private NpgsqlConnection? _dispatchConnection;
    private NpgsqlTransaction? _dispatchTransaction;

    internal NpgsqlTransaction? DispatchTransaction => _dispatchTransaction;
    private readonly string _read;
    private readonly string _claim;
    private readonly string _claimBatch;
    private readonly string _claimDirectBatch;
    private readonly string _claimDeferredBatch;
    private readonly string _completeDirectBatch;
    private readonly string _discardDirect;
    private readonly string _observeDirectBatch;
    private readonly string _failDirect;
    private readonly string _retryDirect;
    private readonly string _failDirectImmediately;
    private readonly string _failLocal;
    private readonly string _renew;
    private readonly string _complete;
    private readonly string _completeInTransaction;
    private readonly string _completeBatch;
    private readonly string _fail;
    private readonly string _retry;
    private readonly string _failImmediately;
    private readonly string _count;
    private readonly string _boundedCount;
    private readonly ScalarOperation<int> _failure = new(static value => (int)value!);
    private readonly ScalarOperation<bool> _mutation = new(static value => value is true);
    private readonly ScalarOperation<long?> _pendingCount = new(static value => (long?)value);
    private readonly ScalarOperation<long> _completedCount = new(static value => (long)value!);
    // SQL strings are fixed per store. Data-source commands own their connection and cannot be rebound.
    private readonly Dictionary<string, DispatchCommand> _standalone = new(ReferenceEqualityComparer.Instance);
    private readonly Dictionary<string, DispatchCommand> _enlisted = new(ReferenceEqualityComparer.Instance);
    private readonly List<Guid> _batchIds = [];
    private readonly List<Guid> _batchTokens = [];
    private readonly List<DurableOutboxRowBuffer> _rows = [];
    private readonly OutboxClaim[] _single = new OutboxClaim[1];

    /// <summary>Uses an application-owned data source and snapshots the schema/table prefix.</summary>
    public PostgreSqlOutboxStore(NpgsqlDataSource dataSource, PostgreSqlOutboxOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
        options ??= new();
        ArgumentNullException.ThrowIfNull(options.TablePrefix);
        var table = PostgreSqlOutboxSchema.QuoteIdentifier(options.Schema ?? "public") + "." +
            PostgreSqlOutboxSchema.QuoteIdentifier(options.TablePrefix + "outbox");
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxDispatchAttempts);
        var dead = PostgreSqlOutboxSchema.QuoteIdentifier(options.Schema ?? "public") + "." +
            PostgreSqlOutboxSchema.QuoteIdentifier(options.TablePrefix + "outbox_dead");

        static string Eligible(string now)
        {
            return $"status = 'pending' AND (deliver_at IS NULL OR deliver_at <= {now}) AND (claim_expires_at IS NULL OR claim_expires_at <= {now})";
        }

        static string Fenced(string now)
        {
            return $"id = @id AND claim_token = @token AND claim_expires_at > {now}";
        }

        var eligible = Eligible("@now");
        var fenced = Fenced("@now");
        _read = $"SELECT id, transport, message_type, destination, body, headers, ordering_key, deliver_at, created_at, lane, attempts, last_error, tenant_id, seq FROM {table} WHERE {eligible} AND lane IS NOT DISTINCT FROM @lane AND (@after IS NULL OR id > @after) ORDER BY id LIMIT @limit";
        _claim = $"UPDATE {table} SET claim_token = @token, claim_expires_at = @expires WHERE id = @id AND {eligible} RETURNING true";

        string ClaimBatch(string now, string expires, string attempts = "")
        {
            return $"UPDATE {table} AS row SET claim_token = claims.token, claim_expires_at = {expires} FROM unnest(@ids, @tokens) WITH ORDINALITY AS claims(id, token, ordinal) WHERE row.id = claims.id AND {Eligible(now)} AND lane IS NULL{attempts} RETURNING claims.ordinal";
        }

        _claimBatch = ClaimBatch("@now", "@expires");
        _claimDirectBatch = ClaimBatch("clock_timestamp()", "clock_timestamp() + @duration");
        _claimDeferredBatch = ClaimBatch("clock_timestamp()", "clock_timestamp() + @duration", " AND attempts = 0");
        _renew = $"UPDATE {table} SET claim_expires_at = GREATEST(claim_expires_at, @expires) WHERE {fenced} RETURNING true";
        _complete = $"DELETE FROM {table} WHERE {fenced} RETURNING true";
        _completeInTransaction = $"DELETE FROM {table} WHERE id = @id AND claim_token = @token AND claim_expires_at > clock_timestamp() RETURNING true";

        string CompleteBatchDelete(string now)
        {
            return $"DELETE FROM {table} AS row USING unnest(@ids, @tokens) AS claims(id, token) WHERE row.id = claims.id AND row.claim_token = claims.token AND row.claim_expires_at > {now}";
        }

        _completeBatch = $"WITH deleted AS ({CompleteBatchDelete("@now")} RETURNING row.id) SELECT count(*) FROM deleted";
        _completeDirectBatch = $"WITH deleted AS ({CompleteBatchDelete("clock_timestamp()")} RETURNING row.id) SELECT count(*) FROM deleted";
        // Sent history replaces the completion statements below, but the broker never confirmed a discarded message.
        _discardDirect = _completeDirectBatch;
        _observeDirectBatch = CompleteBatchDelete("clock_timestamp()") + " RETURNING row.id";

        if (options.RetainSentMessages)
        {
            var sent = PostgreSqlOutboxSchema.QuoteIdentifier(options.Schema ?? "public") + "." +
                PostgreSqlOutboxSchema.QuoteIdentifier(options.TablePrefix + "outbox_sent");
            _completeInTransaction = PostgreSqlSentSql.Complete($"DELETE FROM {table} AS row WHERE id = @id AND claim_token = @token AND claim_expires_at > clock_timestamp()", sent, "clock_timestamp()", false);
            _complete = PostgreSqlSentSql.Complete($"DELETE FROM {table} AS row WHERE {fenced}", sent, "@now", false);
            _completeBatch = PostgreSqlSentSql.Complete(CompleteBatchDelete("@now"), sent, "@now", true);
            _completeDirectBatch = PostgreSqlSentSql.Complete(CompleteBatchDelete("clock_timestamp()"), sent, "clock_timestamp()", true);
            _observeDirectBatch = PostgreSqlSentSql.Complete(CompleteBatchDelete("clock_timestamp()"), sent, "clock_timestamp()", true, returnIds: true);
        }

        _retry = PostgreSqlPoisonSql.Retry(table, fenced, "@now");
        _fail = PostgreSqlPoisonSql.Failure(table, dead, fenced, options.MaxDispatchAttempts);
        _failImmediately = PostgreSqlPoisonSql.Failure(table, dead, fenced, 1);
        // Internal dispatch follows the same database clock as maintenance and ordered lanes.
        // Public explicit-time operations retain their caller-controlled clock contract.
        var directFence = Fenced("clock_timestamp()");
        _failDirect = PostgreSqlPoisonSql.Failure(table, dead, directFence, options.MaxDispatchAttempts);
        _retryDirect = PostgreSqlPoisonSql.Retry(table, directFence, "clock_timestamp()");
        _failDirectImmediately = PostgreSqlPoisonSql.Failure(table, dead, directFence, 1);
        _failLocal = PostgreSqlPoisonSql.LocalFailure(table, dead, directFence);
        _count = $"SELECT count(*) FROM {table} WHERE {eligible}";
        _boundedCount = $"SELECT count(*) FROM (SELECT 1 FROM {table} WHERE {eligible} LIMIT @countLimit) AS pending";
    }

    /// <inheritdoc />
    public async ValueTask<int> ReadPendingAsync(OutboxReadRequest request, Memory<OutboxRecord> destination,
        CancellationToken cancellationToken)
    {
        if (request.Lane < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "Lane must not be negative.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (destination.IsEmpty)
        {
            return 0;
        }

        using var command = CreateCommand(_read);
        command.Set("now", NpgsqlDbType.TimestampTz, request.Now.ToUniversalTime());
        command.Set("lane", NpgsqlDbType.Integer, request.Lane);
        command.Set("after", NpgsqlDbType.Uuid, request.AfterId);
        command.Set("limit", NpgsqlDbType.Integer, destination.Length);
        return await ReadRowsAsync(command.Native, destination, cancellationToken).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> ReadRowsAsync(NpgsqlCommand command, Memory<OutboxRecord> destination,
        CancellationToken cancellationToken, bool includeOrderedSequence = false)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var count = 0;

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            if (_rows.Count == count)
            {
                _rows.Add(new());
            }

            var slot = _rows[count];
            var sequence = reader.GetInt64(13);
            var headers = slot.ReadHeaders(reader, includeOrderedSequence && !reader.IsDBNull(9) ? sequence : null);

            var message = new OutgoingMessage(reader.GetString(3), slot.ReadBody(reader), headers,
                reader.IsDBNull(6) ? null : new WireString(reader.GetString(6)),
                reader.IsDBNull(7) ? null : reader.GetFieldValue<DateTimeOffset>(7));
            destination.Span[count++] = new(reader.GetGuid(0), reader.GetString(1), reader.GetString(2), message,
                reader.GetFieldValue<DateTimeOffset>(8), reader.IsDBNull(9) ? null : reader.GetInt32(9), reader.GetInt32(10),
                reader.IsDBNull(11) ? null : reader.GetString(11), reader.IsDBNull(12) ? null : reader.GetString(12), sequence);
        }

        return count;
    }

    /// <inheritdoc />
    public ValueTask<bool> TryClaimAsync(OutboxClaim claim, DateTimeOffset now, DateTimeOffset expiresAt,
        CancellationToken cancellationToken)
    {
        Validate(claim, now, expiresAt);
        var command = CreateMutation(_claim, claim, now);
        command.Set("expires", NpgsqlDbType.TimestampTz, expiresAt.ToUniversalTime());
        return _mutation.Start(command, cancellationToken);
    }

    // Returned flags refer to input positions, regardless of PostgreSQL's result order.
    internal ValueTask ClaimBatchAsync(ReadOnlyMemory<OutboxClaim> claims, Memory<bool> claimed,
        DateTimeOffset now, DateTimeOffset expiresAt, CancellationToken cancellationToken)
    {
        foreach (var claim in claims.Span)
        {
            Validate(claim, now, expiresAt);
        }

        return ClaimBatchCoreAsync(_claimBatch, claims, claimed, now, expiresAt, null, cancellationToken);
    }

    internal ValueTask ClaimDirectBatchAsync(ReadOnlyMemory<OutboxClaim> claims, Memory<bool> claimed,
        NpgsqlInterval duration, CancellationToken cancellationToken, bool deferred = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(duration.Time, nameof(duration));

        foreach (var claim in claims.Span)
        {
            Validate(claim);
        }

        return ClaimBatchCoreAsync(deferred ? _claimDeferredBatch : _claimDirectBatch,
            claims, claimed, null, default, duration, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ClaimBatchCoreAsync(string sql, ReadOnlyMemory<OutboxClaim> claims, Memory<bool> claimed,
        DateTimeOffset? now, DateTimeOffset expiresAt, NpgsqlInterval? duration, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (claimed.Length != claims.Length)
        {
            throw new ArgumentException("One result slot is required per claim.", nameof(claimed));
        }

        claimed.Span.Clear();

        if (claims.IsEmpty)
        {
            return;
        }

        using var command = CreateBatchMutation(sql, claims, now);

        if (duration is { } claimDuration)
        {
            command.Set("duration", NpgsqlDbType.Interval, claimDuration);
        }
        else
        {
            command.Set("expires", NpgsqlDbType.TimestampTz, expiresAt.ToUniversalTime());
        }

        await using var reader = await command.Native.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            claimed.Span[(int)reader.GetInt64(0) - 1] = true;
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> RenewClaimAsync(OutboxClaim claim, DateTimeOffset now, DateTimeOffset expiresAt,
        CancellationToken cancellationToken)
    {
        Validate(claim, now, expiresAt);
        var command = CreateMutation(_renew, claim, now);
        command.Set("expires", NpgsqlDbType.TimestampTz, expiresAt.ToUniversalTime());
        return _mutation.Start(command, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> CompleteAsync(OutboxClaim claim, DateTimeOffset now, CancellationToken cancellationToken)
    {
        Validate(claim);
        return _mutation.Start(CreateMutation(_complete, claim, now), cancellationToken);
    }

    /// <summary>Deletes a claimed row inside the caller's native transaction, using the database wall clock for expiry.</summary>
    /// <remarks>
    /// Returns false for an absent row, expired claim or replaced token. The caller must roll back its business
    /// work when false is returned. Success is provisional until the caller commits; rollback restores the row.
    /// The transaction selects the database; this store's configured schema and prefix select the table in it.
    /// This method never commits, rolls back, disposes or retains the supplied transaction or connection.
    /// It does not establish ordered lane ownership. Await completion before reusing this store or transaction.
    /// </remarks>
    public ValueTask<bool> CompleteAsync(OutboxClaim claim, NpgsqlTransaction transaction,
        CancellationToken cancellationToken)
    {
        Validate(claim);
        ArgumentNullException.ThrowIfNull(transaction);
        cancellationToken.ThrowIfCancellationRequested();
        var connection = transaction.Connection
            ?? throw new InvalidOperationException("Outbox completion requires an active PostgreSQL transaction. Begin a new transaction before completing the row.");
        var command = BindCommand(_completeInTransaction, connection, transaction);
        command.Set("id", NpgsqlDbType.Uuid, claim.MessageId);
        command.Set("token", NpgsqlDbType.Uuid, claim.Token);
        return _mutation.Start(command, cancellationToken);
    }

    /// <summary>Deletes sent rows in one statement, fencing each row by its matching, live claim.</summary>
    /// <remarks>Returns the number deleted. Expired, absent and stale claims do not delete rows.</remarks>
    public ValueTask<long> CompleteBatchAsync(ReadOnlyMemory<OutboxClaim> claims, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (claims.IsEmpty)
        {
            return new(0L);
        }

        foreach (var claim in claims.Span)
        {
            Validate(claim);
        }

        return _completedCount.Start(CreateBatchMutation(_completeBatch, claims, now), cancellationToken);
    }

    internal ValueTask<long> CompleteDirectBatchAsync(ReadOnlyMemory<OutboxClaim> claims, CancellationToken cancellationToken,
        List<Guid>? settled = null)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (claims.IsEmpty)
        {
            return new(0L);
        }

        foreach (var claim in claims.Span)
        {
            Validate(claim);
        }

        return settled is null
            ? _completedCount.Start(CreateBatchMutation(_completeDirectBatch, claims, null), cancellationToken)
            : ReadCompletedIdsAsync(CreateBatchMutation(_observeDirectBatch, claims, null), settled, cancellationToken);
    }

    private static async ValueTask<long> ReadCompletedIdsAsync(DispatchCommand command, List<Guid> settled,
        CancellationToken cancellationToken)
    {
        var start = settled.Count;

        using (command)
        {
            await using var reader = await command.Native.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                settled.Add(reader.GetGuid(0));
            }
        }

        return settled.Count - start;
    }

    // The command copies the claim, so this store's single slot is free again once the call returns.
    internal ValueTask<long> CompleteDirectAsync(OutboxClaim claim, CancellationToken cancellationToken)
    {
        _single[0] = claim;
        return CompleteDirectBatchAsync(_single, cancellationToken);
    }

    /// <summary>Deletes a claimed row whose failed send was discarded, without recording it as sent.</summary>
    internal ValueTask<long> DiscardDirectAsync(OutboxClaim claim, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Validate(claim);
        _single[0] = claim;
        return _completedCount.Start(CreateBatchMutation(_discardDirect, _single, null), cancellationToken);
    }

    private DispatchCommand CreateBatchMutation(string sql, ReadOnlyMemory<OutboxClaim> claims, DateTimeOffset? now)
    {
        _batchIds.Clear();
        _batchTokens.Clear();

        foreach (var claim in claims.Span)
        {
            _batchIds.Add(claim.MessageId);
            _batchTokens.Add(claim.Token);
        }

        var command = CreateCommand(sql);
        command.Set("ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid, _batchIds);
        command.Set("tokens", NpgsqlDbType.Array | NpgsqlDbType.Uuid, _batchTokens);

        if (now is { } timestamp)
        {
            command.Set("now", NpgsqlDbType.TimestampTz, timestamp.ToUniversalTime());
        }

        return command;
    }

    /// <inheritdoc />
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<bool> RecordFailureAsync(OutboxClaim claim, string error, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        return await RecordDispatchFailureAsync(claim, error, now, cancellationToken).ConfigureAwait(false) != 0;
    }

    internal ValueTask<int> RecordDispatchFailureAsync(OutboxClaim claim, string error, DateTimeOffset? now,
        CancellationToken cancellationToken, bool permanent = false, bool retryable = false)
    {
        Validate(claim);
        ArgumentNullException.ThrowIfNull(error);
        var sql = now.HasValue
            ? permanent ? _failImmediately : retryable ? _retry : _fail
            : permanent ? _failDirectImmediately : retryable ? _retryDirect : _failDirect;
        var command = CreateMutation(sql, claim, now);
        command.Set("error", NpgsqlDbType.Text, error);
        return _failure.Start(command, cancellationToken);
    }

    // A local handler's Retry uses its consumer's attempt limit and delays the row's next attempt.
    internal ValueTask<int> RecordLocalFailureAsync(OutboxClaim claim, string error, int limit, NpgsqlInterval delay,
        CancellationToken cancellationToken)
    {
        Validate(claim);
        ArgumentNullException.ThrowIfNull(error);
        var command = CreateMutation(_failLocal, claim, null);
        command.Set("error", NpgsqlDbType.Text, error);
        command.Set("limit", NpgsqlDbType.Integer, limit);
        command.Set("delay", NpgsqlDbType.Interval, delay);
        return _failure.Start(command, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<long?> GetPendingCountAsync(DateTimeOffset now, CancellationToken cancellationToken)
    {
        var command = CreateCommand(_count);
        command.Set("now", NpgsqlDbType.TimestampTz, now.ToUniversalTime());
        return _pendingCount.Start(command, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<long?> GetPendingCountAsync(DateTimeOffset now, long countLimit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(countLimit);
        cancellationToken.ThrowIfCancellationRequested();
        var command = CreateCommand(_boundedCount);
        command.Set("now", NpgsqlDbType.TimestampTz, now.ToUniversalTime());
        command.Set("countLimit", NpgsqlDbType.Bigint, countLimit);
        return _pendingCount.Start(command, cancellationToken);
    }

    // Only the maintenance-owned store uses this scope. Public stores retain independent auto-committed claims.
    internal void UseDispatchTransaction(NpgsqlConnection? connection, NpgsqlTransaction? transaction)
    {
        _dispatchConnection = connection;
        _dispatchTransaction = transaction;
    }

    private DispatchCommand CreateCommand(string sql)
    {
        return BindCommand(sql, _dispatchConnection, _dispatchTransaction);
    }

    private DispatchCommand BindCommand(string sql, NpgsqlConnection? connection, NpgsqlTransaction? transaction)
    {
        var commands = connection is null ? _standalone : _enlisted;

        if (!commands.TryGetValue(sql, out var command))
        {
            command = new(connection is null ? _dataSource.CreateCommand(sql) : new NpgsqlCommand(sql));
            commands.Add(sql, command);
        }

        command.Bind(connection, transaction);
        return command;
    }

    private DispatchCommand CreateMutation(string sql, OutboxClaim claim, DateTimeOffset? now)
    {
        var command = CreateCommand(sql);
        command.Set("id", NpgsqlDbType.Uuid, claim.MessageId);
        command.Set("token", NpgsqlDbType.Uuid, claim.Token);

        if (now is { } timestamp)
        {
            command.Set("now", NpgsqlDbType.TimestampTz, timestamp.ToUniversalTime());
        }

        return command;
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
}
