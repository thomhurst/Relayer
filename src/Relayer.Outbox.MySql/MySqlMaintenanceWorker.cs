using System.Data;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using Relayer.Transports;

namespace Relayer.Outbox.MySql;

internal sealed partial class MySqlMaintenanceWorker : OutboxMaintenanceWorker
{
    // Keep the cutoff on the value side of the comparison for the retention indexes.
    private const string CutoffSql = """
        CASE WHEN @age <= TIMESTAMPDIFF(MICROSECOND, TIMESTAMP '1000-01-01 00:00:00', UTC_TIMESTAMP(6))
            THEN TIMESTAMPADD(MICROSECOND, -@age, UTC_TIMESTAMP(6))
        END
        """;

    private readonly MySqlDataSource _dataSource;
    private readonly MySqlMaintenanceOptions _options;
    private readonly MySqlOutboxOptions _settings;
    private readonly MySqlOutboxStore _store;
    private readonly MySqlDirectDispatcher _dispatcher;
    private readonly ILogger<MySqlMaintenanceWorker> _logger;
    private readonly RelayerInstrumentation? _instrumentation;
    private readonly Guid _owner = Guid.NewGuid();
    private readonly string _leases, _table, _dead, _inbox;
    private readonly string _acquire, _renew, _read, _highWater, _deleteDead, _deleteInbox, _deleteSent, _depth;
    private readonly string _sweeperResource, _cleanupResource;
    private readonly OutboxRecord[] _rows;
    private readonly List<BufferedOutboxMessage> _buffers = [];
    private readonly OutboxDispatchBatch _batch = new();
    private readonly byte[] _after = new byte[16], _through = new byte[16];
    private bool _hasAfter, _hasThrough;

    internal MySqlMaintenanceWorker(MySqlDataSource dataSource, MySqlMaintenanceOptions options,
        IEnumerable<ITransport> transports, ILogger<MySqlMaintenanceWorker> logger,
        ILogger<MySqlDirectDispatcher>? dispatchLogger = null, RelayerInstrumentation? instrumentation = null, TimeProvider? idleTimeProvider = null, string? storeName = null,
        IHostApplicationLifetime? hostLifetime = null, IServiceScopeFactory? scopes = null)
        : base(3, options.BatchSize, options.CleanupBatchLimit,
            (options.DeadRetention is not null ? 1 : 0) | (options.InboxRetention is not null ? 2 : 0) | (options.RetainSentMessages ? 4 : 0),
            options.SweepInterval, options.CleanupInterval, options.LeaseDuration, idleTimeProvider,
            storeName is null ? null : instrumentation?.TrackOutboxDepth("mysql", storeName), hostLifetime)
    {
        _dataSource = dataSource;
        var target = MySqlDirectDispatcher.ValidateDataSource(dataSource);
        _options = options;
        var settings = _settings = options.Validate();
        _store = new(dataSource, settings, Micros(options.ClaimDuration));
        _dispatcher = new(dataSource, settings, new()
        {
            BatchSize = options.BatchSize,
            QueueCapacity = 1,
            ClaimDuration = options.ClaimDuration
        }, transports, dispatchLogger ?? NullLogger<MySqlDirectDispatcher>.Instance, _store, instrumentation, scopes: scopes);
        _logger = logger;
        _instrumentation = instrumentation;
        _table = MySqlOutboxSchema.Table(settings);
        _leases = MySqlOutboxSchema.LeaseTable(settings);
        _dead = MySqlOutboxSchema.DeadTable(settings);
        _inbox = MySqlOutboxSchema.InboxTable(settings);
        _rows = new OutboxRecord[options.BatchSize];
        var resource = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(target.Database + ":" + _leases)));
        _sweeperResource = resource[..48] + ":sweeper";
        _cleanupResource = resource[..48] + ":cleanup";
        _highWater = $"SELECT HEX(id) FROM {_table} WHERE lane IS NULL AND status='pending' ORDER BY id DESC LIMIT 1";
        _renew = $"UPDATE {_leases} SET expires_at=TIMESTAMPADD(MICROSECOND,@duration,UTC_TIMESTAMP(6)) WHERE name=@name AND owner=@owner";
        _deleteDead = DeleteSql(_dead, "failed_at");
        _deleteInbox = DeleteSql(_inbox, "processed_at");
        _deleteSent = DeleteSql(MySqlOutboxSchema.SentTable(settings), "sent_at");
        _depth = $"SELECT (SELECT COUNT(*) FROM {_dead}), (SELECT COUNT(*) FROM {_table} WHERE status='parked')";
        _acquire = $"""
            INSERT INTO {_leases} (name,owner,expires_at) VALUES (@name,@owner,TIMESTAMPADD(MICROSECOND,@duration,UTC_TIMESTAMP(6)))
            ON DUPLICATE KEY UPDATE
                owner=IF(owner=@owner OR expires_at<=UTC_TIMESTAMP(6),@owner,owner),
                expires_at=IF(owner=@owner,TIMESTAMPADD(MICROSECOND,@duration,UTC_TIMESTAMP(6)),expires_at);
            SELECT owner=@owner FROM {_leases} WHERE name=@name;
            """;
        _read = $"""
            SELECT id, transport, message_type, destination, body, headers, ordering_key,
                deliver_at, created_at, lane, attempts, last_error, tenant_id
            FROM {_table} WHERE lane IS NULL AND status='pending'
                AND created_at <= ({CutoffSql})
                AND (deliver_at IS NULL OR deliver_at <= UTC_TIMESTAMP(6))
                AND (claim_expires_at IS NULL OR claim_expires_at <= UTC_TIMESTAMP(6))
                AND (@after IS NULL OR id > @after) AND id <= @through ORDER BY id LIMIT @limit
            """;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        await MySqlSentHistory.ValidateWorkerAsync(_dataSource, _settings, cancellationToken).ConfigureAwait(false);
        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override ValueTask<int> RecoverAsync(CancellationToken cancellationToken)
    {
        return SweepAsync(cancellationToken);
    }

    protected override ValueTask ReleaseMaintenanceAsync(CancellationToken cancellationToken)
    {
        return ReleaseAsync(cancellationToken);
    }

    protected override void ReportFailure(string job, Exception error)
    {
        Failed(_logger, job, error);
    }

    internal ValueTask<int> SweepAsync(CancellationToken cancellationToken = default)
    {
        return RunAsync(false, cancellationToken);
    }

    protected override ValueTask<int> DeleteRetentionBatchAsync(int table, CancellationToken cancellationToken)
    {
        return RunAsync(true, cancellationToken, table);
    }

    private async ValueTask<int> RunAsync(bool cleanup, CancellationToken cancellationToken, int cleanupTable = -1)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        var name = cleanup ? "cleanup" : "sweeper";
        var resource = cleanup ? _cleanupResource : _sweeperResource;
        await using var admission = new MySqlCommand("SELECT IF(@@SESSION.autocommit = 1, GET_LOCK(@resource,0), -1)", connection);
        admission.Parameters.AddWithValue("resource", resource);

        try
        {
            // Cancellation may arrive after MySQL acquired admission but before its reply arrives.
            // Always release, even when acquisition's outcome is unknown.
            var admitted = Convert.ToInt32(await admission.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false));

            if (admitted == -1)
            {
                throw new InvalidOperationException(MySqlDispatchMutations.AutocommitRequired);
            }

            if (admitted != 1)
            {
                return cleanup ? -1 : 0;
            }

            await using var acquire = new MySqlCommand(_acquire, connection);
            acquire.Parameters.AddWithValue("name", name);
            acquire.Parameters.AddWithValue("owner", _owner.ToString("N"));
            acquire.Parameters.AddWithValue("duration", Micros(_options.LeaseDuration));

            var leaseStarted = MaintenanceClock.GetTimestamp();

            if (Convert.ToInt32(await acquire.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false)) != 1)
            {
                return cleanup ? -1 : 0;
            }

            var count = cleanup ? await DeleteExpiredAsync(connection, cleanupTable, cancellationToken).ConfigureAwait(false)
                : await DispatchAsync(connection, cancellationToken).ConfigureAwait(false);

            if (ShouldRenew(count, MaintenanceClock.GetElapsedTime(leaseStarted), _options.LeaseDuration))
            {
                await using var renew = new MySqlCommand(_renew, connection);
                renew.Parameters.AddWithValue("duration", Micros(_options.LeaseDuration));
                renew.Parameters.AddWithValue("name", name);
                renew.Parameters.AddWithValue("owner", _owner.ToString("N"));
                await renew.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            return count;
        }
        catch when (!cleanup)
        {
            _hasAfter = _hasThrough = false;
            throw;
        }
        finally
        {
            // Named locks outlive transactions; explicitly release before returning a pooled session.
            // Cleanup must not replace a pass failure or inherit an unlimited command timeout.
            try
            {
                admission.CommandText = "SELECT RELEASE_LOCK(@resource)";
                admission.CommandTimeout = 3;
                // Use the native command timeout, whose cancellation/hard-timeout path breaks
                // an unresponsive session. A separate cancelled token could skip release entirely.
                await admission.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                ReleaseFailed(_logger, error);
            }
        }
    }

    private async ValueTask<int> DispatchAsync(MySqlConnection connection, CancellationToken cancellationToken)
    {
        if (!_hasThrough)
        {
            await using var boundary = new MySqlCommand(_highWater, connection);

            if (await boundary.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not string through)
            {
                return 0;
            }

            Convert.FromHexString(through).CopyTo(_through, 0);
            _hasThrough = true;
        }

        await using var command = new MySqlCommand(_read, connection);
        command.Parameters.AddWithValue("@limit", _rows.Length);
        command.Parameters.AddWithValue("age", Micros(_options.RecoveryDelay));
        command.Parameters.Add("@after", MySqlDbType.Binary, 16).Value = _hasAfter ? _after : DBNull.Value;
        command.Parameters.Add("@through", MySqlDbType.Binary, 16).Value = _through;
        var count = await _store.ReadRecoveryAsync(command, _rows, cancellationToken).ConfigureAwait(false);
        _store.RecoveryConnection = connection;

        try
        {
            if (count == 0)
            {
                _hasAfter = _hasThrough = false;
                return 0;
            }

            _rows[count - 1].Id.TryWriteBytes(_after, bigEndian: true, out _);
            _hasAfter = true;
            var valid = 0;

            for (var i = 0; i < count; i++)
            {
                var row = _rows[i];

                if (row.TransportName.Length == 0)
                {
                    var claim = new OutboxClaim(row.Id, Guid.NewGuid());
                    var now = DateTimeOffset.UtcNow;

                    if (await _store.TryClaimForDispatchAsync(claim, now, now + _options.ClaimDuration, cancellationToken).ConfigureAwait(false))
                    {
                        var outcome = await _store.QuarantineAsync(claim, row.LastError!, cancellationToken).ConfigureAwait(false);
                        outcome.RecordTelemetry(_instrumentation, claim.MessageId);

                        if (outcome.Accepted)
                        {
                            Quarantined(_logger, row.Id, row.LastError!);
                        }
                    }

                    continue;
                }

                if (valid == _buffers.Count)
                {
                    _buffers.Add(new());
                }

                _buffers[valid++].Copy(row, 1);
            }

            _batch.Take(_buffers, valid, default, recovered: true);
            await _dispatcher.DispatchRecoveredAsync(_batch, cancellationToken).ConfigureAwait(false);
            return count;
        }
        finally
        {
            _store.RecoveryConnection = null;
            _batch.Clear();
            Array.Clear(_rows, 0, count);
        }
    }

    private async ValueTask<int> DeleteExpiredAsync(MySqlConnection connection, int table, CancellationToken cancellationToken)
    {
        return table switch
        {
            0 => await DeleteAsync(_deleteDead, _options.DeadRetention.GetValueOrDefault(), connection, cancellationToken).ConfigureAwait(false),
            1 => await DeleteAsync(_deleteInbox, _options.InboxRetention.GetValueOrDefault(), connection, cancellationToken).ConfigureAwait(false),
            _ => await DeleteSentAsync(connection, cancellationToken).ConfigureAwait(false),
        };
    }

    private async ValueTask<int> DeleteSentAsync(MySqlConnection connection, CancellationToken cancellationToken)
    {
        // Gap locks could block or deadlock a worker that records a new send, and its messages would then be sent again.
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        var count = await DeleteAsync(_deleteSent, _options.SentRetention, connection, cancellationToken, transaction).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return count;
    }

    private async ValueTask<int> DeleteAsync(string sql, TimeSpan retention, MySqlConnection connection,
        CancellationToken cancellationToken, MySqlTransaction? transaction = null)
    {
        await using var command = new MySqlCommand(sql, connection, transaction);
        command.Parameters.AddWithValue("@limit", _options.BatchSize);
        command.Parameters.AddWithValue("age", Micros(retention));
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private string DeleteSql(string table, string column)
    {
        var preserve = column == "failed_at" ? $" AND NOT EXISTS (SELECT 1 FROM {_table} p WHERE p.id={table}.id AND p.status='parked')" : "";
        return $"DELETE FROM {table} WHERE {column} <= ({CutoffSql}){preserve} ORDER BY {column} LIMIT @limit";
    }

    private static long Micros(TimeSpan duration)
    {
        var (microseconds, remainingTicks) = Math.DivRem(duration.Ticks, TimeSpan.TicksPerMicrosecond);
        return microseconds + (remainingTicks > 0 ? 1 : 0);
    }

    internal async ValueTask ReleaseAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new MySqlCommand($"DELETE FROM {_leases} WHERE owner=@owner", connection);
        command.Parameters.AddWithValue("@owner", _owner.ToString("N"));
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override async ValueTask<(long Dead, long Parked)> CountDepthAsync(CancellationToken cancellationToken)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new MySqlCommand(_depth, connection);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    public override void Dispose()
    {
        _dispatcher.Dispose();
        base.Dispose();
    }

    [LoggerMessage(2, LogLevel.Error, "MySQL outbox row {MessageId} moved to dead storage: {Error}")]
    private static partial void Quarantined(ILogger logger, Guid messageId, string error);

    [LoggerMessage(3, LogLevel.Warning, "MySQL maintenance admission release failed. The original pass outcome is preserved.")]
    private static partial void ReleaseFailed(ILogger logger, Exception exception);

    [LoggerMessage(1, LogLevel.Error, "MySQL outbox {Job} failed. Durable rows remain available for the next pass.")]
    private static partial void Failed(ILogger logger, string job, Exception exception);
}
