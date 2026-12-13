using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Transactions;
using Microsoft.Data.SqlClient;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer;

/// <summary>Bounded SQL Server reads and atomic fenced mutations over an explicitly deployed outbox.</summary>
/// <remarks>
/// Instances are scoped and do not support concurrent operations. Finish using borrowed rows before the next read.
/// Native pooling owns connections; no enqueue, inbox, ordered ownership or workers are registered.
/// </remarks>
public sealed class SqlServerOutboxStore : IOutboxStore
{
    private const string Pending = "status = 'pending' AND (deliver_at IS NULL OR deliver_at <= @now) AND (claim_expires_at IS NULL OR claim_expires_at <= @now)";
    private const string DatabaseClock = "DECLARE @now datetimeoffset(7) = SYSUTCDATETIME(); ";
    private readonly string _connectionString;
    private readonly string _table;
    private readonly int _failureLimit;
    private readonly string _read;
    private SqlConnection? _dispatchConnection;
    private SqlTransaction? _dispatchTransaction;

    internal void UseDispatchTransaction(SqlConnection? connection, SqlTransaction? transaction)
    {
        _dispatchConnection = connection;
        _dispatchTransaction = transaction;
    }
    private readonly string _claim;
    private readonly string _renew;
    private readonly string _complete;
    private readonly string _fail;
    private readonly string _failOutcome;
    private readonly string _retry;
    private readonly string _count;
    private readonly string _boundedCount;
    private readonly string _batchComplete;
    private readonly byte[] _id = new byte[16];
    private readonly byte[] _token = new byte[16];
    // SqlParameter.Value accepts only object. Reuse exactly typed boxes at this native boundary;
    // instances are scoped and operations must not overlap. No per-operation value-type boxing.
    private readonly object _now = default(DateTimeOffset);
    private readonly object _expires = default(DateTimeOffset);
    private readonly object _lane = 0;
    private readonly object _limit = 0;
    private readonly object _countLimit = 0L;
    private readonly object _attempts = 0;
    private readonly Dictionary<string, DispatchCommand> _commands = new(ReferenceEqualityComparer.Instance);
    private SqlBatch? _batch;
    private readonly List<RowBuffer> _rows = [];
    private readonly List<ClaimBuffer> _batchClaims = [];

    /// <summary>Uses the native connection string unchanged and snapshots explicit schema identifiers.</summary>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public SqlServerOutboxStore(string connectionString, SqlServerOutboxOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _ = new SqlConnectionStringBuilder(connectionString);
        _connectionString = connectionString;
        options ??= new();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxDispatchAttempts);
        _failureLimit = options.MaxDispatchAttempts;
        var table = _table = SqlServerOutboxSchema.Table(options);
        var dead = SqlServerOutboxSchema.DeadTable(options);
        var fenced = "id = @id AND claim_token = @token AND claim_expires_at > @now";
        _read = $"SELECT TOP (@limit) id, transport, message_type, destination, body, headers, ordering_key, deliver_at, created_at, lane, attempts, last_error, tenant_id FROM {table} WHERE {Pending} AND (lane = @lane OR (lane IS NULL AND @lane IS NULL)) AND (@after IS NULL OR id > @after) ORDER BY id";
        // Report the DML row count explicitly so enabled triggers can run.
        _claim = ClaimSql("@expires");
        _renew = $"UPDATE {table} SET claim_expires_at = CASE WHEN claim_expires_at > @expires THEN claim_expires_at ELSE @expires END WHERE {fenced}; SELECT CAST(@@ROWCOUNT AS bit)";
        var delete = $"DELETE FROM {table} WHERE {fenced}";
        _complete = delete + "; SELECT CAST(@@ROWCOUNT AS bit)";
        _batchComplete = DatabaseClock + delete + "; SELECT CAST(@@ROWCOUNT AS bigint)";
        _fail = $"""
            SET XACT_ABORT ON;
            DECLARE @own bit = CASE WHEN @@TRANCOUNT = 0 THEN 1 ELSE 0 END;
            IF @own = 1 BEGIN TRANSACTION;
            DECLARE @changed int, @removed int = 0;
            DECLARE @snapshot TABLE (
                id binary(16) NOT NULL, lane int NULL, ordering_key nvarchar(max) NULL,
                transport nvarchar(max) NOT NULL, destination nvarchar(max) NOT NULL,
                message_type nvarchar(max) NOT NULL, headers varbinary(max) NOT NULL, body varbinary(max) NOT NULL,
                created_at datetimeoffset(7) NOT NULL, deliver_at datetimeoffset(7) NULL,
                attempts int NOT NULL, last_error nvarchar(max) NULL, tenant_id nvarchar(max) NULL,
                failed_at datetimeoffset(7) NOT NULL
            );
            UPDATE {table} SET attempts = attempts + 1, last_error = @error,
                status = CASE WHEN lane IS NOT NULL THEN 'parked' ELSE status END,
                claim_token = NULL, claim_expires_at = NULL
            OUTPUT inserted.id, inserted.lane, inserted.ordering_key, inserted.transport, inserted.destination,
                inserted.message_type, inserted.headers, inserted.body, inserted.created_at, inserted.deliver_at,
                inserted.attempts, inserted.last_error, inserted.tenant_id, SYSUTCDATETIME()
            INTO @snapshot (id, lane, ordering_key, transport, destination, message_type, headers, body,
                created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
            WHERE {fenced} AND attempts + 1 >= @maxAttempts;
            SET @changed = @@ROWCOUNT;
            IF @changed = 1
            BEGIN
                -- A repaired row can still have a dead snapshot under the same ID.
                MERGE {dead} WITH (HOLDLOCK) AS dead
                USING @snapshot AS snapshot ON dead.id = snapshot.id
                WHEN MATCHED THEN UPDATE SET lane = snapshot.lane, ordering_key = snapshot.ordering_key,
                    transport = snapshot.transport, destination = snapshot.destination, message_type = snapshot.message_type,
                    headers = snapshot.headers, body = snapshot.body, created_at = snapshot.created_at,
                    deliver_at = snapshot.deliver_at, attempts = snapshot.attempts, last_error = snapshot.last_error,
                    tenant_id = snapshot.tenant_id, failed_at = snapshot.failed_at
                WHEN NOT MATCHED THEN
                    INSERT (id, lane, ordering_key, transport, destination, message_type, headers, body,
                        created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
                    VALUES (snapshot.id, snapshot.lane, snapshot.ordering_key, snapshot.transport, snapshot.destination,
                        snapshot.message_type, snapshot.headers, snapshot.body, snapshot.created_at, snapshot.deliver_at,
                        snapshot.attempts, snapshot.last_error, snapshot.tenant_id, snapshot.failed_at);

                DELETE FROM {table} WHERE id = @id AND lane IS NULL;
                SET @removed = @@ROWCOUNT;
            END
            ELSE
            BEGIN
                UPDATE {table} SET attempts = attempts + 1, last_error = @error,
                    claim_token = NULL, claim_expires_at = NULL WHERE {fenced};
                SET @changed = @@ROWCOUNT;
            END;
            IF @own = 1 COMMIT;
            SELECT CAST(@changed AS bit);
            """;
        // Reports whether an unordered row moved to dead storage instead of whether the claim was current.
        _failOutcome = DatabaseClock + _fail.Replace("SELECT CAST(@changed AS bit);", "SELECT CAST(@removed AS bit);", StringComparison.Ordinal);
        _retry = DatabaseClock + SqlServerDispatchSql.Retry(table, fenced, "@now");
        _count = $"SELECT COUNT_BIG(*) FROM {table} WHERE {Pending}";
        _boundedCount = $"SELECT COUNT_BIG(*) FROM (SELECT TOP (@countLimit) 1 AS value FROM {table} WHERE {Pending}) AS pending";
    }

    /// <inheritdoc />
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<int> ReadPendingAsync(OutboxReadRequest request, Memory<OutboxRecord> destination,
        CancellationToken cancellationToken)
    {
        if (request.Lane < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "Lane must not be negative.");
        }

        CheckOperation(cancellationToken);

        if (destination.IsEmpty)
        {
            return 0;
        }

        using var ownedConnection = _dispatchConnection is null ? new SqlConnection(_connectionString) : null;
        var connection = _dispatchConnection ?? ownedConnection!;
        using var command = Bind(_read, connection);
        Unsafe.Unbox<DateTimeOffset>(_now) = request.Now.ToUniversalTime();
        Unsafe.Unbox<int>(_lane) = request.Lane.GetValueOrDefault();
        Unsafe.Unbox<int>(_limit) = destination.Length;
        command.Set("@now", SqlDbType.DateTimeOffset, _now);
        command.Set("@lane", SqlDbType.Int, request.Lane.HasValue ? _lane : null);

        if (request.AfterId is { } after)
        {
            after.TryWriteBytes(_id, bigEndian: true, out _);
        }

        command.Set("@after", SqlDbType.Binary, request.AfterId.HasValue ? _id : null, 16);
        command.Set("@limit", SqlDbType.Int, _limit);

        if (ownedConnection is not null)
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var reader = await command.Native.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await ReadRowsAsync(reader, destination, false, cancellationToken).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> ReadRowsAsync(SqlCommand command, Memory<OutboxRecord> destination,
        CancellationToken cancellationToken, bool includeOrderedSequence = false)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        // Ordered rows must reach fenced per-row failure handling even when stored headers are malformed.
        return await ReadRowsAsync(reader, destination, includeOrderedSequence, cancellationToken, includeOrderedSequence).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> ReadRecoveryAsync(SqlCommand command, Memory<OutboxRecord> destination, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await ReadRowsAsync(reader, destination, true, cancellationToken).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> ReadRowsAsync(SqlDataReader reader, Memory<OutboxRecord> destination,
        bool isolateMalformed, CancellationToken cancellationToken, bool includeOrderedSequence = false)
    {
        var count = 0;

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            if (_rows.Count == count)
            {
                _rows.Add(new());
            }

            var slot = _rows[count];
            reader.GetBytes(0, 0, _id, 0, 16);
            var id = new Guid(_id, bigEndian: true);

            try
            {
                var body = ReadBytes(reader, 4, ref slot.Body);
                var headers = DurableOutboxHeaderCodec.Read(ReadBytes(reader, 5, ref slot.Headers), ref slot.Entries);

                if (includeOrderedSequence)
                {
                    headers = OrderedSequenceHeader.Add(headers.Span, ref slot.OrderedEntries, slot.Sequence, reader.GetInt64(13));
                }

                var transport = reader.GetString(1);
                var messageType = reader.GetString(2);
                var destinationName = reader.GetString(3);

                if (isolateMalformed)
                {
                    if (string.IsNullOrWhiteSpace(transport))
                    {
                        throw new InvalidDataException("Outbox transport name is empty.");
                    }

                    if (string.IsNullOrWhiteSpace(messageType))
                    {
                        throw new InvalidDataException("Outbox message type is empty.");
                    }

                    if (string.IsNullOrWhiteSpace(destinationName))
                    {
                        throw new InvalidDataException("Outbox destination is empty.");
                    }
                }

                var message = new OutgoingMessage(destinationName, body, headers,
                    reader.IsDBNull(6) ? null : new WireString(reader.GetString(6)),
                    reader.IsDBNull(7) ? null : reader.GetDateTimeOffset(7));
                destination.Span[count++] = new(id, transport, messageType, message,
                    reader.GetDateTimeOffset(8), reader.IsDBNull(9) ? null : reader.GetInt32(9), reader.GetInt32(10),
                    reader.IsDBNull(11) ? null : reader.GetString(11), reader.IsDBNull(12) ? null : reader.GetString(12));
            }
            catch (InvalidDataException error) when (isolateMalformed)
            {
                // Routing stays on the durable row; a malformed projection is never sent.
                destination.Span[count++] = new(id, "", "", default, reader.GetDateTimeOffset(8),
                    reader.IsDBNull(9) ? null : reader.GetInt32(9), reader.GetInt32(10),
                    "Malformed outbox row: " + error.Message,
                    reader.IsDBNull(12) ? null : reader.GetString(12));
            }
        }

        return count;
    }

    internal string CreateDispatchClaimSql(TimeSpan duration)
    {
        // Older SQL Server versions take int DATEADD offsets. Split large durations and preserve 100 ns precision.
        var expires = duration.Days == 0 ? "@now" : FormattableString.Invariant($"DATEADD(day, {duration.Days}, @now)");
        var milliseconds = duration.Ticks % TimeSpan.TicksPerDay / TimeSpan.TicksPerMillisecond;
        var nanoseconds = duration.Ticks % TimeSpan.TicksPerMillisecond * 100;

        if (milliseconds != 0)
        {
            expires = FormattableString.Invariant($"DATEADD(millisecond, {milliseconds}, {expires})");
        }

        if (nanoseconds != 0)
        {
            expires = FormattableString.Invariant($"DATEADD(nanosecond, {nanoseconds}, {expires})");
        }

        return DatabaseClock + ClaimSql(expires);
    }

    private string ClaimSql(string expires)
    {
        return $"UPDATE {_table} SET claim_token = @token, claim_expires_at = {expires} WHERE id = @id AND {Pending}; SELECT CAST(@@ROWCOUNT AS bit)";
    }

    internal ValueTask<bool> ClaimForDispatchAsync(OutboxClaim claim, string claimSql, CancellationToken cancellationToken)
    {
        Validate(claim);
        return MutateAsync(claimSql, claim, null, null, null, cancellationToken);
    }

    internal ValueTask<bool> QuarantineAsync(OutboxClaim claim, string error, CancellationToken cancellationToken)
    {
        Validate(claim);
        ArgumentNullException.ThrowIfNull(error);
        return MutateAsync(_failOutcome, claim, null, null, error, cancellationToken, failureLimit: 1);
    }

    /// <inheritdoc />
    public ValueTask<bool> TryClaimAsync(OutboxClaim claim, DateTimeOffset now, DateTimeOffset expiresAt,
        CancellationToken cancellationToken)
    {
        Validate(claim, now, expiresAt);
        return MutateAsync(_claim, claim, now, expiresAt, null, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> RenewClaimAsync(OutboxClaim claim, DateTimeOffset now, DateTimeOffset expiresAt,
        CancellationToken cancellationToken)
    {
        Validate(claim, now, expiresAt);
        return MutateAsync(_renew, claim, now, expiresAt, null, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> CompleteAsync(OutboxClaim claim, DateTimeOffset now, CancellationToken cancellationToken)
    {
        Validate(claim);
        return MutateAsync(_complete, claim, now, null, null, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> RecordFailureAsync(OutboxClaim claim, string error, DateTimeOffset now, CancellationToken cancellationToken)
    {
        Validate(claim);
        ArgumentNullException.ThrowIfNull(error);
        return MutateAsync(_fail, claim, now, null, error, cancellationToken);
    }

    // Returns true when the row moved to dead storage.
    internal ValueTask<bool> RecordDispatchFailureAsync(OutboxClaim claim, string error,
        CancellationToken cancellationToken)
    {
        Validate(claim);
        ArgumentNullException.ThrowIfNull(error);
        return MutateAsync(_failOutcome, claim, null, null, error, cancellationToken);
    }

    internal ValueTask<bool> RecordRetryAsync(OutboxClaim claim, string error, CancellationToken cancellationToken)
    {
        Validate(claim);
        ArgumentNullException.ThrowIfNull(error);
        return MutateAsync(_retry, claim, null, null, error, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> MutateAsync(string sql, OutboxClaim claim, DateTimeOffset? now,
        DateTimeOffset? expiresAt, string? error, CancellationToken cancellationToken, int? failureLimit = null)
    {
        CheckOperation(cancellationToken);
        claim.MessageId.TryWriteBytes(_id, bigEndian: true, out _);
        claim.Token.TryWriteBytes(_token, bigEndian: true, out _);
        using var ownedConnection = _dispatchConnection is null ? new SqlConnection(_connectionString) : null;
        var connection = _dispatchConnection ?? ownedConnection!;
        using var command = Bind(sql, connection, dispatchClaim: now is null && error is null);
        command.Set("@id", SqlDbType.Binary, _id, 16);
        command.Set("@token", SqlDbType.Binary, _token, 16);

        if (now.HasValue)
        {
            Unsafe.Unbox<DateTimeOffset>(_now) = now.Value.ToUniversalTime();
            command.Set("@now", SqlDbType.DateTimeOffset, _now);
        }

        if (expiresAt.HasValue)
        {
            Unsafe.Unbox<DateTimeOffset>(_expires) = expiresAt.Value.ToUniversalTime();
            command.Set("@expires", SqlDbType.DateTimeOffset, _expires);
        }

        if (error is not null)
        {
            command.Set("@error", SqlDbType.NVarChar, error, -1);
            Unsafe.Unbox<int>(_attempts) = failureLimit ?? _failureLimit;
            command.Set("@maxAttempts", SqlDbType.Int, _attempts);
        }

        if (ownedConnection is not null)
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            return await command.Native.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
        }
        // SqlClient can report an attention acknowledgement after a blocked mutation as two synthetic errors.
        // Preserve cancellation without masking numbered database errors or matching localized messages.
        catch (SqlException exception) when (cancellationToken.IsCancellationRequested &&
            exception.Errors is [{ Number: 0, State: 0, Class: 11 }, { Number: 0, State: 0, Class: 11 }])
        {
            throw new OperationCanceledException("The SQL Server outbox mutation was canceled.", exception, cancellationToken);
        }
    }

    // Native RPC batches retain one independently fenced autocommit statement per row.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask ClaimBatchAsync(ReadOnlyMemory<OutboxClaim> claims, Memory<bool> claimed,
        string claimSql, CancellationToken cancellationToken)
    {
        CheckOperation(cancellationToken);

        if (claimed.Length < claims.Length)
        {
            throw new ArgumentException("The claim result buffer is too small.", nameof(claimed));
        }

        claimed.Span.Clear();

        if (claims.IsEmpty)
        {
            return;
        }

        using var ownedConnection = _dispatchConnection is null ? new SqlConnection(_connectionString) : null;
        var connection = _dispatchConnection ?? ownedConnection!;
        var batch = _batch ??= new();

        try
        {
            PrepareBatch(batch, claims.Span, claimSql);

            if (ownedConnection is not null)
            {
                await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            }

            batch.Connection = connection;
            batch.Transaction = _dispatchTransaction;
            await using var reader = await batch.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

            for (var i = 0; i < claims.Length; i++)
            {
                if (i != 0 && !await reader.NextResultAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidDataException("SQL Server did not return every batched claim result.");
                }

                if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidDataException("SQL Server returned an empty batched claim result.");
                }

                claimed.Span[i] = reader.GetBoolean(0);
            }
        }
        finally
        {
            batch.Transaction = null;
            batch.Connection = null;
            batch.BatchCommands.Clear();
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<long> CompleteBatchAsync(ReadOnlyMemory<OutboxClaim> claims,
        CancellationToken cancellationToken, List<Guid>? settled = null)
    {
        CheckOperation(cancellationToken);

        if (claims.IsEmpty)
        {
            return 0;
        }

        using var ownedConnection = _dispatchConnection is null ? new SqlConnection(_connectionString) : null;
        var connection = _dispatchConnection ?? ownedConnection!;
        var batch = _batch ??= new();

        try
        {
            PrepareBatch(batch, claims.Span, _batchComplete);

            if (ownedConnection is not null)
            {
                await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            }

            batch.Connection = connection;
            batch.Transaction = _dispatchTransaction;
            await using var reader = await batch.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            long completed = 0;

            for (var i = 0; i < claims.Length; i++)
            {
                if (i != 0 && !await reader.NextResultAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidDataException("SQL Server did not return every batched completion result.");
                }

                if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidDataException("SQL Server returned an empty batched completion result.");
                }

                var outcome = reader.GetInt64(0);
                completed += outcome;

                if (settled is not null && outcome == 1)
                {
                    settled.Add(claims.Span[i].MessageId);
                }
            }

            return completed;
        }
        finally
        {
            batch.Transaction = null;
            batch.Connection = null;
            batch.BatchCommands.Clear();
        }
    }

    private void PrepareBatch(SqlBatch batch, ReadOnlySpan<OutboxClaim> claims, string sql)
    {
        for (var i = 0; i < claims.Length; i++)
        {
            Validate(claims[i]);

            if (_batchClaims.Count == i)
            {
                _batchClaims.Add(new(sql));
            }

            var slot = _batchClaims[i];
            claims[i].MessageId.TryWriteBytes(slot.Id, bigEndian: true, out _);
            claims[i].Token.TryWriteBytes(slot.Token, bigEndian: true, out _);
            slot.Command.CommandText = sql;
            batch.BatchCommands.Add(slot.Command);
        }
    }

    private sealed class ClaimBuffer
    {
        internal readonly byte[] Id = new byte[16];
        internal readonly byte[] Token = new byte[16];
        internal readonly SqlBatchCommand Command;

        internal ClaimBuffer(string sql)
        {
            Command = new(sql);
            Command.Parameters.Add(new SqlParameter("@id", SqlDbType.Binary, 16) { Value = Id });
            Command.Parameters.Add(new SqlParameter("@token", SqlDbType.Binary, 16) { Value = Token });
        }
    }

    /// <inheritdoc />
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<long?> GetPendingCountAsync(DateTimeOffset now, CancellationToken cancellationToken)
    {
        CheckOperation(cancellationToken);
        using var ownedConnection = _dispatchConnection is null ? new SqlConnection(_connectionString) : null;
        var connection = _dispatchConnection ?? ownedConnection!;
        using var command = Bind(_count, connection);
        Unsafe.Unbox<DateTimeOffset>(_now) = now.ToUniversalTime();
        command.Set("@now", SqlDbType.DateTimeOffset, _now);

        if (ownedConnection is not null)
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        return (long)(await command.Native.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    /// <inheritdoc />
    public async ValueTask<long?> GetPendingCountAsync(DateTimeOffset now, long countLimit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(countLimit);
        CheckOperation(cancellationToken);
        using var ownedConnection = _dispatchConnection is null ? new SqlConnection(_connectionString) : null;
        var connection = _dispatchConnection ?? ownedConnection!;
        using var command = Bind(_boundedCount, connection);
        Unsafe.Unbox<DateTimeOffset>(_now) = now.ToUniversalTime();
        Unsafe.Unbox<long>(_countLimit) = countLimit;
        command.Set("@now", SqlDbType.DateTimeOffset, _now);
        command.Set("@countLimit", SqlDbType.BigInt, _countLimit);

        if (ownedConnection is not null)
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        return (long)(await command.Native.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    private static void CheckOperation(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (Transaction.Current is not null)
        {
            throw new InvalidOperationException("SQL Server outbox store operations require autocommit. Call outside an ambient TransactionScope.");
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

    private DispatchCommand Bind(string sql, SqlConnection connection, bool dispatchClaim = false)
    {
        // Dispatch claim SQL embeds a configurable lease duration. Keep only the latest variant.
        var key = dispatchClaim ? string.Empty : sql;

        if (!_commands.TryGetValue(key, out var command))
        {
            command = new();
            _commands.Add(key, command);
        }

        command.Native.CommandText = sql;
        command.Native.Connection = connection;
        command.Native.Transaction = _dispatchTransaction;
        return command;
    }

    private sealed class DispatchCommand : IDisposable
    {
        internal readonly SqlCommand Native = new();
        private int _next;
        private SqlParameter? _error;

        internal void Set(string name, SqlDbType type, object? value, int size = 0)
        {
            if (_next == Native.Parameters.Count)
            {
                var parameter = Native.Parameters.Add(name, type, size);

                if (name == "@error")
                {
                    _error = parameter;
                }
            }

            Native.Parameters[_next++].Value = value ?? DBNull.Value;
        }

        public void Dispose()
        {
            Native.Transaction = null;
            Native.Connection = null;
            _next = 0;

            if (_error is not null)
            {
                _error.Value = DBNull.Value;
            }
        }
    }

    private static ReadOnlyMemory<byte> ReadBytes(SqlDataReader reader, int ordinal, ref byte[] buffer)
    {
        var length = checked((int)reader.GetBytes(ordinal, 0, null, 0, 0));

        if (buffer.Length < length)
        {
            Array.Resize(ref buffer, length);
        }

        if (reader.GetBytes(ordinal, 0, buffer, 0, length) != length)
        {
            throw new InvalidDataException("Truncated SQL Server outbox payload.");
        }

        return buffer.AsMemory(0, length);
    }

    private sealed class RowBuffer
    {
        internal readonly byte[] Sequence = new byte[20];
        internal KeyValuePair<string, WireString>[] OrderedEntries = [];
        internal byte[] Body = [];
        internal byte[] Headers = [];
        internal KeyValuePair<string, WireString>[] Entries = [];
    }
}
