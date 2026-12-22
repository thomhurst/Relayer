using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer;

internal sealed class SqlServerDirectDispatcher : OutboxDirectDispatchWorker<OutboxDispatchBatch>
{
    private readonly SqlServerOutboxStore _store;
    private readonly string _claimSql;
    private readonly string _connectionString;
    private readonly SqlServerOutboxOptions _storeOptions;
    private readonly SqlServerSendFailures _failures;
    private long _recoveredCompletions;
    private List<Guid>? _recoveredIds;
    private long _recoveredPoison;
    private bool _recovering;
    private readonly string _schema;
    private readonly string _prefix;
    private readonly SqlServerDatabaseTarget _target;
    private readonly SqlServerOrderedDispatcher? _ordered;

    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    internal SqlServerDirectDispatcher(string connectionString, SqlServerOutboxOptions storeOptions,
        SqlServerDirectDispatchOptions options, IEnumerable<ITransport> transports, ILogger<SqlServerDirectDispatcher> logger,
        SqlServerOutboxStore? store = null, RelayerInstrumentation? instrumentation = null, SqlServerOrderedDispatcher? ordered = null, TimeProvider? timeProvider = null,
        IServiceScopeFactory? scopes = null)
        : base(options.QueueCapacity, options.BatchSize, options.ClaimDuration, transports, logger, instrumentation, timeProvider ?? TimeProvider.System)
    {
        _store = store ?? new(connectionString, storeOptions);
        _connectionString = connectionString;
        _storeOptions = storeOptions;
        _failures = new(storeOptions.RetrySendFailure, scopes, logger);
        _target = new(ValidateConnectionString(connectionString));
        _schema = storeOptions.Schema ?? "dbo";
        _prefix = storeOptions.TablePrefix;
        _claimSql = _store.CreateDispatchClaimSql(options.ClaimDuration);
        // An in-process ordered worker for the same tables is woken after commit instead of waiting for its poll.
        if (ordered is not null && ordered.Matches(_schema, _prefix))
        {
            _ordered = ordered;
        }
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        await SqlServerSentHistory.ValidateWorkerAsync(_connectionString, _storeOptions, cancellationToken).ConfigureAwait(false);
        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    internal void ValidateStore(string? schema, string prefix)
    {
        if (_schema != (schema ?? "dbo") || _prefix != prefix)
        {
            throw new InvalidOperationException("The SQL Server outbox and its direct dispatcher must use identical schema and table prefix settings.");
        }
    }

    internal static SqlConnectionStringBuilder ValidateConnectionString(string connectionString)
    {
        var target = new SqlConnectionStringBuilder(connectionString);

        if (string.IsNullOrWhiteSpace(target.InitialCatalog))
        {
            throw new ArgumentException("SQL Server direct dispatch requires an explicit Initial Catalog (Database) in its connection string so writer and dispatcher targets can be validated without opening a second pooled connection.", nameof(connectionString));
        }

        return target;
    }

    internal void ValidateConnection(SqlConnection writer)
    {
        if (!_target.Matches(writer))
        {
            throw new InvalidOperationException("The SQL Server outbox transaction and its direct dispatcher must use the same server and database. " +
                $"The transaction uses database '{writer.Database}' on '{writer.DataSource}'; the dispatcher uses '{_target.Database}' on '{_target.DataSource}'. " +
                "Set the same Data Source and Initial Catalog in both connection strings.");
        }
    }

    // Called only after durable commit. Queue pressure and shutdown cannot make a committed transaction fail.
    internal void Committed(List<BufferedOutboxMessage> rows, int count)
    {
        // Take moves unordered rows out of the source, so read ordered lanes first.
        _ordered?.Committed(rows, count);
        // The database decides when stored schedules are due during its fenced claim.
        OutboxDispatchBatch? batch = null;

        for (var i = 0; i < count; i++)
        {
            if (OutboxDispatchBatch.Eligible(rows[i]))
            {
                batch ??= RentBatch();
                batch.TakeRow(rows, i);
            }
        }

        if (batch is not null)
        {
            Enqueue(batch);
        }
    }

    protected override void LogFailure(Exception error)
    {
        DirectDispatchLog.Failed(_logger, error);
    }

    protected override OutboxDispatchBatch CreateBatch()
    {
        return new();
    }

    protected override int Count(OutboxDispatchBatch batch)
    {
        return batch.Count;
    }

    protected override void Append(OutboxDispatchBatch batch, OutboxDispatchBatch source)
    {
        batch.Append(source);
    }

    protected override void Sort(OutboxDispatchBatch batch)
    {
        batch.Sort();
    }

    protected override void Clear(OutboxDispatchBatch batch)
    {
        batch.Clear();
    }

    protected override (string Transport, string Destination) Endpoint(OutboxDispatchBatch batch, int offset)
    {
        return (batch.Rows[offset].Transport, batch.Rows[offset].Destination);
    }

    protected override void PrepareGroup(OutboxDispatchBatch batch, ref int offset, int limit, ref int count)
    {
        var first = batch.Rows[offset];

        while (offset < batch.Count && count < limit)
        {
            var row = batch.Rows[offset];

            if (row.Transport != first.Transport || row.Destination != first.Destination)
            {
                break;
            }

            offset++;
            _claims[count] = new(row.Id, Guid.NewGuid());
            _created[count] = row.CreatedAt;
            _messages[count++] = row.ToMessage();
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    protected override async ValueTask<int> SkipInvalidGroupAsync(OutboxDispatchBatch batch, int offset,
        Exception error, bool recovery, CancellationToken cancellationToken)
    {
        var first = batch.Rows[offset];
        // Fence and record invalid destinations independently, then continue unrelated groups.
        do
        {
            var id = batch.Rows[offset++].Id;

            if (!recovery)
            {
                continue;
            }

            var claim = new OutboxClaim(id, Guid.NewGuid());

            if (await ClaimForDispatchAsync(claim, cancellationToken).ConfigureAwait(false))
            {
                await RecordFailureAsync(claim, OutboxErrorText.Describe(error), cancellationToken).ConfigureAwait(false);
            }
        }
        while (offset < batch.Count && batch.Rows[offset].Transport == first.Transport &&
            batch.Rows[offset].Destination == first.Destination);

        return offset;
    }

    internal ValueTask<bool> ClaimForDispatchAsync(OutboxClaim claim, CancellationToken cancellationToken)
    {
        return _store.ClaimForDispatchAsync(claim, _claimSql, cancellationToken);
    }

    protected override ValueTask ClaimAsync(int count, DateTimeOffset now, DateTimeOffset expires, bool deferred,
        CancellationToken cancellationToken)
    {
        return _store.ClaimBatchAsync(_claims.AsMemory(0, count), _claimed.AsMemory(0, count), _claimSql, cancellationToken);
    }

    protected override ValueTask<long> CompleteAsync(int offset, int count, CancellationToken cancellationToken)
    {
        var claims = _claims.AsMemory(offset, count);

        if (_instrumentation?.Observer is null)
        {
            return _store.CompleteBatchAsync(claims, cancellationToken);
        }

        return _recovering
            ? _store.CompleteBatchAsync(claims, cancellationToken, _recoveredIds ??= [])
            : CompleteObservedAsync(claims, cancellationToken);
    }

    private async ValueTask<long> CompleteObservedAsync(ReadOnlyMemory<OutboxClaim> claims,
        CancellationToken cancellationToken)
    {
        var ids = new List<Guid>();

        try
        {
            return await _store.CompleteBatchAsync(claims, cancellationToken, ids).ConfigureAwait(false);
        }
        finally
        {
            _instrumentation?.ObserveOutboxSettlements(ids);
        }
    }

    // The base worker ignores the result; a stale claim is recovered after expiry either way.
    protected override async ValueTask<bool> RecordSendFailureAsync(OutboxDispatchBatch batch, int index, Exception error,
        CancellationToken cancellationToken, bool propagateDatabaseFailures, bool retryable = true)
    {
        var claim = _claims[index];
        var row = OutboxDispatchFailures.FindRow(batch.Rows, batch.Count, claim.MessageId);
        var action = await _failures.ClassifyAsync(error, row.Id, row.MessageType, row.Attempts + 1,
            row.TenantId, _messages[index], cancellationToken).ConfigureAwait(false);

        if (action == FailureAction.Retry)
        {
            return await _store.RecordRetryAsync(claim, OutboxErrorText.Describe(error), cancellationToken).ConfigureAwait(false);
        }

        if (action == FailureAction.Discard)
        {
            if (!await _store.DiscardAsync(claim, cancellationToken).ConfigureAwait(false))
            {
                return false;
            }

            Discarded(claim.MessageId);
            return true;
        }

        await RecordFailureAsync(claim, OutboxErrorText.Describe(error), cancellationToken, permanent: action == FailureAction.DeadLetter).ConfigureAwait(false);
        return true;
    }

    // An exhausted row moves to dead storage. Recovery records it once its transaction commits.
    private async ValueTask RecordFailureAsync(OutboxClaim claim, string error, CancellationToken cancellationToken, bool permanent = false)
    {
        var dead = permanent
            ? await _store.QuarantineAsync(claim, error, cancellationToken).ConfigureAwait(false)
            : await _store.RecordDispatchFailureAsync(claim, error, cancellationToken).ConfigureAwait(false);

        if (!dead)
        {
            return;
        }

        if (_recovering)
        {
            RecoveredQuarantine(claim.MessageId);
        }
        else
        {
            Poisoned(1);
            _instrumentation?.ObserveOutboxSettled(claim.MessageId);
        }
    }

    // A discarded row leaves the outbox like a sent one. Recovery reports it once its transaction commits.
    private void Discarded(Guid rowId)
    {
        if (_recovering)
        {
            _recoveredCompletions++;
            RecoveredSettlement(rowId);
        }
        else
        {
            _instrumentation?.AddOutboxPending(-1);
            _instrumentation?.ObserveOutboxSettled(rowId);
        }
    }

    private void Poisoned(long count)
    {
        if (_instrumentation is null)
        {
            return;
        }

        _instrumentation.AddOutboxPending(-count);

        for (var i = 0; i < count; i++)
        {
            _instrumentation.RecordOutboxPoison();
        }
    }

    protected override void Completed(long count, bool recovery, bool single = false)
    {
        if (recovery)
        {
            _recoveredCompletions += count;
        }
        else
        {
            base.Completed(count, recovery, single);
        }
    }

    // Recovery reads only unordered rows, so a quarantined row has moved to dead storage; it settles with the transaction.
    internal void RecoveredQuarantine(Guid rowId)
    {
        _recoveredPoison++;
        RecoveredSettlement(rowId);
    }

    private void RecoveredSettlement(Guid rowId)
    {
        if (_instrumentation?.Observer is not null)
        {
            (_recoveredIds ??= []).Add(rowId);
        }
    }

    // The maintenance worker owns this dispatcher and calls this once per transaction.
    internal void FinishRecovery(bool committed)
    {
        var completed = _recoveredCompletions;
        var poisoned = _recoveredPoison;
        _recoveredCompletions = 0;
        _recoveredPoison = 0;
        var ids = _recoveredIds;
        _recoveredIds = null;

        if (!committed)
        {
            return;
        }

        if (ids is not null)
        {
            _instrumentation?.ObserveOutboxSettlements(ids);
        }

        if (completed != 0)
        {
            _instrumentation?.AddOutboxPending(-completed);
        }

        if (poisoned != 0)
        {
            Poisoned(poisoned);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask DispatchRecoveredAsync(OutboxDispatchBatch batch, CancellationToken cancellationToken)
    {
        _recovering = true;

        try
        {
            await DispatchAsync(batch, cancellationToken, recovery: true).ConfigureAwait(false);
        }
        finally
        {
            _recovering = false;
        }
    }
}

internal static partial class DirectDispatchLog
{
    [LoggerMessage(2, LogLevel.Error, "Direct outbox dispatch failed. Durable rows remain available for recovery after claim expiry or failure recording.")]
    internal static partial void Failed(ILogger logger, Exception exception);
}
