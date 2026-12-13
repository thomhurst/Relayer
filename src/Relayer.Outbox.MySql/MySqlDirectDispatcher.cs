using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using Relayer.Transports;

namespace Relayer.Outbox.MySql;

internal sealed class MySqlDirectDispatcher : OutboxDirectDispatchWorker<OutboxDispatchBatch>
{
    private readonly MySqlOutboxStore _store;
    private readonly MySqlDirectDispatchOptions _options;
    private readonly MySqlConnector.MySqlConnectionStringBuilder _target;
    private string? _validatedWriterConnectionString;
    private readonly string _prefix;
    private readonly int? _orderedLaneCount;
    private readonly MySqlOrderedDispatcher? _ordered;

    internal MySqlDirectDispatcher(MySqlConnector.MySqlDataSource dataSource, MySqlOutboxOptions storeOptions,
        MySqlDirectDispatchOptions options, IEnumerable<ITransport> transports, ILogger<MySqlDirectDispatcher> logger,
        MySqlOutboxStore? store = null, RelayerInstrumentation? instrumentation = null, MySqlOrderedDispatcher? ordered = null)
        : base(options.QueueCapacity, options.BatchSize, options.ClaimDuration, transports, logger, instrumentation)
    {
        _store = store ?? new(dataSource, storeOptions);
        _target = ValidateDataSource(dataSource);
        _prefix = storeOptions.TablePrefix;
        _options = options;
        _orderedLaneCount = ordered?.Lanes;

        // An in-process ordered worker for the same tables is woken after commit instead of waiting for its poll.
        if (ordered is not null && ordered.Matches(_prefix))
        {
            _ordered = ordered;
        }
    }

    internal static MySqlConnector.MySqlConnectionStringBuilder ValidateDataSource(MySqlConnector.MySqlDataSource source)
    {
        MySqlOutboxStore.ValidateDataSource(source);
        var target = new MySqlConnector.MySqlConnectionStringBuilder(source.ConnectionString);

        if (string.IsNullOrWhiteSpace(target.Database))
        {
            throw new ArgumentException("MySQL direct dispatch requires an explicit Database in the data source connection string.", nameof(source));
        }

        return target;
    }

    internal void ValidateStore(MySqlOutboxOptions writer)
    {
        if (_prefix != writer.TablePrefix)
        {
            throw new InvalidOperationException("The MySQL outbox and its direct dispatcher must use identical table prefixes.");
        }

        if (_orderedLaneCount is { } orderedLaneCount)
        {
            MySqlOutbox.ValidateOrderedLanes(writer, orderedLaneCount);
        }
    }

    internal void ValidateConnection(MySqlConnector.MySqlConnection connection)
    {
        var connectionString = connection.ConnectionString;

        // ChangeDatabase can change the active database without changing the connection string.
        if (connectionString == Volatile.Read(ref _validatedWriterConnectionString) && connection.Database == _target.Database)
        {
            return;
        }

        var writer = new MySqlConnector.MySqlConnectionStringBuilder(connectionString);

        if (!StringComparer.OrdinalIgnoreCase.Equals(writer.Server, _target.Server) || writer.Port != _target.Port ||
            !StringComparer.Ordinal.Equals(connection.Database, _target.Database))
        {
            throw new InvalidOperationException("The MySQL outbox transaction and its direct dispatcher must use the same server, port and database.");
        }

        Volatile.Write(ref _validatedWriterConnectionString, connectionString);
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        await _store.ValidateDispatchSessionAsync(cancellationToken).ConfigureAwait(false);
        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    // Called only after durable commit. Queue pressure and shutdown cannot make a committed transaction fail.
    internal void Committed(List<BufferedOutboxMessage> rows, int count)
    {
        // Take moves unordered rows out of the source, so read ordered lanes first.
        _ordered?.Committed(rows, count);
        var now = DateTimeOffset.UtcNow;
        OutboxDispatchBatch? batch = null;

        for (var i = 0; i < count; i++)
        {
            if (OutboxDispatchBatch.Eligible(rows[i], now))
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
        // Recovery records invalid destinations; notifications leave them for inspection.
        do
        {
            var id = batch.Rows[offset++].Id;

            if (!recovery)
            {
                continue;
            }

            var claim = new OutboxClaim(id, Guid.NewGuid());
            var now = DateTimeOffset.UtcNow;

            if (await _store.TryClaimForDispatchAsync(claim, now, now + _options.ClaimDuration, cancellationToken).ConfigureAwait(false))
            {
                (await _store.RecordDispatchFailureAsync(claim, OutboxErrorText.Describe(error), now, cancellationToken).ConfigureAwait(false)).RecordTelemetry(_instrumentation, claim.MessageId);
            }
        }
        while (offset < batch.Count && batch.Rows[offset].Transport == first.Transport &&
            batch.Rows[offset].Destination == first.Destination);

        return offset;
    }

    protected override ValueTask ClaimAsync(int count, DateTimeOffset now, DateTimeOffset expires, bool deferred,
        CancellationToken cancellationToken)
    {
        return _store.ClaimBatchAsync(_claims.AsMemory(0, count), _claimed.AsMemory(0, count), now, expires, cancellationToken);
    }

    protected override ValueTask<long> CompleteAsync(int offset, int count, CancellationToken cancellationToken)
    {
        return _store.CompleteBatchAsync(_claims.AsMemory(offset, count), DateTimeOffset.UtcNow, cancellationToken,
            _instrumentation?.Observer);
    }

    protected override ValueTask<bool> RecordSendFailureAsync(OutboxDispatchBatch batch, int index, Exception error,
        CancellationToken cancellationToken, bool propagateDatabaseFailures, bool retryable = true)
    {
        return _store.RecordRetryAsync(_claims[index], OutboxErrorText.Describe(error), DateTimeOffset.UtcNow, cancellationToken);
    }

    internal ValueTask DispatchRecoveredAsync(OutboxDispatchBatch batch, CancellationToken cancellationToken)
    {
        return DispatchAsync(batch, cancellationToken, recovery: true);
    }

    public override void Dispose()
    {
        base.Dispose();
        _store.Dispose();
    }
}

internal static partial class DirectDispatchLog
{
    [LoggerMessage(2, LogLevel.Error, "Direct outbox dispatch failed. Durable rows remain available for recovery after claim expiry or failure recording.")]
    internal static partial void Failed(ILogger logger, Exception exception);
}
