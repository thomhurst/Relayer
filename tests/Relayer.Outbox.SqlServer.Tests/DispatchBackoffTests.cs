using System.Diagnostics.Metrics;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Relayer.Tests;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Outbox.SqlServer.Tests;

[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public sealed class DispatchBackoffTests(SqlServerFixture database)
{
    [Test]
    [MatrixDataSource]
    public async Task Native_outage_beyond_poison_budget_retains_deadlines_and_recovers_after_worker_replacement(
        [Matrix("direct", "maintenance", "ordered")] string mode, [Matrix(true, false)] bool configured)
    {
        var data = new StoreData(database, new()
        {
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("backoff") + "_",
            Lanes = 1,
            MaxDispatchAttempts = 2,
            RetrySendFailure = configured ? static error => error is IOException : null
        });
        await data.Create();
        var id = Guid.CreateVersion7();
        await data.Insert(id, DateTimeOffset.UtcNow.AddDays(-1), mode == "ordered" ? 0 : null, orderedHeaders: true);
        var transport = new Transport();
        using var ordered = Ordered(data, transport);
        int[] delays = [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300];

        for (var index = 0; index < delays.Length; index++)
        {
            // Every dispatch path computes the persisted retry deadline using SQL Server time.
            var before = await DatabaseTime();
            await Dispatch(mode, data, transport, ordered);
            var after = await DatabaseTime();
            var row = await Read(data);
            await Assert.That(row.Attempts).IsEqualTo(index + 1);
            await Assert.That(row.Error).IsEqualTo("System.IO.IOException: broker offline");
            await Assert.That(row.Status).IsEqualTo("pending");
            await Assert.That(row.Claimed).IsFalse();
            var delay = delays[index];
            var deadline = row.Due?.ToString("O") ?? "<null>";
            var clockSamples = $"Attempt {index + 1}, expected delay {delay}s, persisted deadline {deadline}, " +
                $"database UTC before dispatch {before:O}, after dispatch {after:O}";
            await Assert.That(row.Due >= before.AddSeconds(delay)).IsTrue().Because(clockSamples);
            await Assert.That(row.Due <= after.AddSeconds(delay)).IsTrue().Because(clockSamples);
            await Assert.That(await Count(SqlServerOutboxSchema.DeadTable(data.Options))).IsEqualTo(0L);

            // A fresh direct/maintenance worker or another lane pass respects the persisted deadline.
            // Large deadlines keep this deterministic even on a slow database.
            if (index == delays.Length - 1)
            {
                var calls = transport.Calls;
                await Dispatch(mode, data, transport, ordered);
                await Assert.That(transport.Calls).IsEqualTo(calls);
                await Assert.That(await Read(data)).IsEqualTo(row);
            }

            await data.Execute($"UPDATE {data.Table} SET deliver_at = DATEADD(second, -1, SYSUTCDATETIME())");
        }

        transport.Offline = false;
        // Replacement loses every in-memory buffer and counter. Only the persisted row survives.
        if (mode == "ordered")
        {
            await data.Execute($"UPDATE {SqlServerOutboxSchema.OrderedLeaseTable(data.Options)} SET expires_at = DATEADD(second, -1, SYSUTCDATETIME())");
        }

        using var replacement = Ordered(data, transport);
        await Dispatch(mode, data, transport, replacement);
        await Assert.That(await Count(data.Table)).IsEqualTo(0L);
        await Assert.That(await Count(SqlServerOutboxSchema.DeadTable(data.Options))).IsEqualTo(0L);
        await Assert.That(transport.Sent).IsEqualTo(1);
        await Assert.That(transport.LastDeliverAt).IsNull();
        await Assert.That(transport.LastBody).IsEquivalentTo(new byte[] { 0, 255, 1 }, CollectionOrdering.Matching);
    }

    [Test]
    [Arguments("direct", false)]
    [Arguments("maintenance", false)]
    [Arguments("ordered", false)]
    [Arguments("direct", true)]
    [Arguments("maintenance", true)]
    [Arguments("ordered", true)]
    public async Task Send_failure_that_RetrySendFailure_does_not_retry_exhausts_poison_budget(string mode, bool throwing)
    {
        var data = new StoreData(database, new()
        {
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("rejected") + "_",
            Lanes = 1,
            MaxDispatchAttempts = 2,
            RetrySendFailure = throwing ? static _ => throw new InvalidOperationException("predicate failed") : static _ => false
        });
        await data.Create();
        await data.Insert(Guid.CreateVersion7(), DateTimeOffset.UtcNow.AddDays(-1), mode == "ordered" ? 0 : null, orderedHeaders: true);
        var transport = new Transport();
        using var logs = new LogCapture();
        using var loggers = LoggerFactory.Create(logging => logging.AddProvider(logs));
        using var ordered = Ordered(data, transport, loggers);
        await Dispatch(mode, data, transport, ordered, loggers);
        await Assert.That((await Read(data)).Error).IsEqualTo("System.IO.IOException: broker offline");
        await Dispatch(mode, data, transport, ordered, loggers);

        if (mode == "ordered")
        {
            await Assert.That((await Read(data)).Status).IsEqualTo("parked");
        }
        else
        {
            await Assert.That(await Count(data.Table)).IsEqualTo(0L);
            await Assert.That(await Count(SqlServerOutboxSchema.DeadTable(data.Options))).IsEqualTo(1L);
        }

        (LogLevel, string?)[] expected = throwing
            ? [(LogLevel.Error, "predicate failed"), (LogLevel.Error, "predicate failed")]
            : [];
        await Assert.That(logs.Take("PredicateFailed").Select(static entry => (entry.Level, entry.Exception?.Message)))
            .IsEquivalentTo(expected);
    }

    [Test]
    [Arguments("direct")]
    [Arguments("maintenance")]
    public async Task Poisoned_unordered_row_is_subtracted_from_pending_and_counted_once(string mode)
    {
        var data = new StoreData(database, new()
        {
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("poison") + "_",
            MaxDispatchAttempts = 1,
            RetrySendFailure = static _ => false
        });
        await data.Create();
        await data.Insert(Guid.CreateVersion7(), DateTimeOffset.UtcNow.AddDays(-1));
        using var instrumentation = new RelayerInstrumentation();
        long pending = 0, poisoned = 0;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument == instrumentation.OutboxPending || instrument == instrumentation.OutboxPoison)
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
            Interlocked.Add(ref instrument == instrumentation.OutboxPending ? ref pending : ref poisoned, value));
        listener.Start();
        var transport = new Transport();

        if (mode == "maintenance")
        {
            using var worker = new SqlServerMaintenanceWorker(ConnectionString,
                new()
                {
                    TablePrefix = data.Options.TablePrefix,
                    RecoveryDelay = TimeSpan.Zero,
                    MaxDispatchAttempts = 1,
                    RetrySendFailure = data.Options.RetrySendFailure
                },
                [transport], NullLogger<SqlServerMaintenanceWorker>.Instance, instrumentation: instrumentation);

            try
            {
                await worker.SweepAsync();
            }
            finally
            {
                await worker.ReleaseAsync();
            }
        }
        else
        {
            await using var services = new ServiceCollection().AddLogging().AddSingleton<ITransport>(transport)
                .AddSingleton(instrumentation)
                .AddRelayerSqlServerDirectDispatch("poison", ConnectionString, data.Options).BuildServiceProvider();
            var direct = services.GetRequiredKeyedService<SqlServerDirectDispatcher>("poison");
            var records = new OutboxRecord[1];
            await Assert.That(await data.Store().ReadPendingAsync(new(null, DateTimeOffset.UtcNow), records, default)).IsEqualTo(1);
            var buffer = new BufferedOutboxMessage();
            buffer.Copy(records[0], 1, unordered: true);
            direct.Committed([buffer], 1);
            await direct.StartAsync(default);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await direct.StopAsync(timeout.Token);
        }

        await Assert.That(transport.Calls).IsEqualTo(1);
        await Assert.That(await Count(data.Table)).IsEqualTo(0L);
        await Assert.That(await Count(SqlServerOutboxSchema.DeadTable(data.Options))).IsEqualTo(1L);
        // This instrumentation did not count the commit, so the subtraction alone is visible.
        await Assert.That(Interlocked.Read(ref pending)).IsEqualTo(-1L);
        await Assert.That(Interlocked.Read(ref poisoned)).IsEqualTo(1L);
    }

    [Test]
    public async Task Retry_mutation_fences_expired_and_replaced_tokens_and_saturates_without_poison()
    {
        var data = new StoreData(database, new()
        {
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("fence") + "_",
            MaxDispatchAttempts = 1
        });
        await data.Create();
        var id = Guid.CreateVersion7();
        await data.Insert(id, DateTimeOffset.UtcNow);
        var store = data.Store();
        var now = DateTimeOffset.UtcNow;
        var first = new OutboxClaim(id, Guid.NewGuid());
        await Assert.That(await store.TryClaimAsync(first, now, now.AddMinutes(1), default)).IsTrue();
        await data.Execute($"UPDATE {data.Table} SET claim_expires_at = DATEADD(second, -1, SYSUTCDATETIME())");
        await Assert.That(await store.RecordRetryAsync(first, "offline", default)).IsFalse();
        var replacement = new OutboxClaim(id, Guid.NewGuid());
        await Assert.That(await store.TryClaimAsync(replacement, now.AddMinutes(2), now.AddMinutes(3), default)).IsTrue();
        await Assert.That(await store.RecordRetryAsync(first, "stale", default)).IsFalse();
        await data.Execute($"UPDATE {data.Table} SET attempts = 2147483647");
        var before = await DatabaseTime();
        await Assert.That(await store.RecordRetryAsync(replacement, "offline", default)).IsTrue();
        var after = await DatabaseTime();
        var row = await Read(data);
        await Assert.That(row.Attempts).IsEqualTo(30);
        await Assert.That(row.Due >= before.AddMinutes(5) && row.Due <= after.AddMinutes(5)).IsTrue();
        await Assert.That(row.Status).IsEqualTo("pending");
        await Assert.That(row.Claimed).IsFalse();
        await Assert.That(await store.RecordRetryAsync(replacement, "duplicate", default)).IsFalse();
        await Assert.That(await Read(data)).IsEqualTo(row);
        await Assert.That(await store.TryClaimAsync(new(id, Guid.NewGuid()), before.AddMinutes(4), after.AddMinutes(6), default)).IsFalse();
        await Assert.That(await Count(SqlServerOutboxSchema.DeadTable(data.Options))).IsEqualTo(0L);
        // Explicit low-level permanent failures still take the original poison transition.
        var permanent = new OutboxClaim(id, Guid.NewGuid());
        await Assert.That(await store.TryClaimAsync(permanent, now.AddMinutes(8), now.AddMinutes(9), default)).IsTrue();
        await Assert.That(await store.RecordFailureAsync(permanent, "permanent", now.AddMinutes(8), default)).IsTrue();
        await Assert.That(await Count(data.Table)).IsEqualTo(0L);
        await Assert.That(await Count(SqlServerOutboxSchema.DeadTable(data.Options))).IsEqualTo(1L);
    }

    [Test]
    public async Task Ordered_retry_rollback_and_stale_claims_cannot_change_a_new_owner()
    {
        var data = new StoreData(database, new()
        {
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("rollback") + "_"
        });
        await data.Create();
        var id = Guid.CreateVersion7();
        await data.Insert(id, DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        using var lane = new SqlServerOrderedLane(ConnectionString, data.Options, TimeSpan.FromSeconds(30), 1);
        var stale = new OutboxClaim(id, Guid.NewGuid());
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();

        await using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync())
        {
            await Assert.That(await lane.ClaimAsync(connection, transaction, stale, default)).IsTrue();
            await Assert.That(await lane.RetryAsync(connection, transaction, stale, "rolled back", default)).IsTrue();
            await transaction.RollbackAsync();
        }

        await Assert.That((await Read(data)).Attempts).IsEqualTo(0);

        await using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync())
        {
            var live = new OutboxClaim(id, Guid.NewGuid());
            await Assert.That(await lane.ClaimAsync(connection, transaction, live, default)).IsTrue();
            await Assert.That(await lane.RetryAsync(connection, transaction, stale, "stale", default)).IsFalse();
            await using var expire = new SqlCommand($"UPDATE {data.Table} SET claim_expires_at = DATEADD(second,-1,SYSUTCDATETIME())", connection, transaction);
            await expire.ExecuteNonQueryAsync();
            await Assert.That(await lane.RetryAsync(connection, transaction, live, "expired", default)).IsFalse();
            await transaction.CommitAsync();
        }

        await Assert.That((await Read(data)).Attempts).IsEqualTo(0);
        var transport = new Transport { Offline = false };
        using var worker = Ordered(data, transport);
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await Assert.That(await Count(data.Table)).IsEqualTo(0L);
    }

    private string ConnectionString => new SqlConnectionStringBuilder(database.ConnectionString) { InitialCatalog = "master" }.ConnectionString;

    private SqlServerOrderedDispatcher Ordered(StoreData data, Transport transport, ILoggerFactory? loggers = null)
    {
        return new(ConnectionString,
                new()
                {
                    TablePrefix = data.Options.TablePrefix,
                    Lanes = 1,
                    MaxDispatchAttempts = 2,
                    RetrySendFailure = data.Options.RetrySendFailure
                },
                [transport], (loggers ?? NullLoggerFactory.Instance).CreateLogger<SqlServerOrderedDispatcher>());
    }

    private async Task Dispatch(string mode, StoreData data, Transport transport, SqlServerOrderedDispatcher ordered,
        ILoggerFactory? loggers = null)
    {
        if (mode == "ordered")
        {
            await ordered.DispatchLaneAsync(0, default);
            return;
        }

        if (mode == "maintenance")
        {
            using var worker = new SqlServerMaintenanceWorker(ConnectionString,
                new()
                {
                    TablePrefix = data.Options.TablePrefix,
                    RecoveryDelay = TimeSpan.Zero,
                    MaxDispatchAttempts = 2,
                    RetrySendFailure = data.Options.RetrySendFailure
                },
                [transport], NullLogger<SqlServerMaintenanceWorker>.Instance,
                (loggers ?? NullLoggerFactory.Instance).CreateLogger<SqlServerDirectDispatcher>());

            try
            {
                await worker.SweepAsync();
            }
            finally
            {
                await worker.ReleaseAsync();
            }

            return;
        }
        // Use the actual commit-notification queue and drain it before inspecting durable state.
        await using var services = new ServiceCollection().AddLogging()
            .AddSingleton(loggers ?? NullLoggerFactory.Instance).AddSingleton<ITransport>(transport)
            .AddRelayerSqlServerDirectDispatch("retry", ConnectionString, data.Options).BuildServiceProvider();
        var direct = services.GetRequiredKeyedService<SqlServerDirectDispatcher>("retry");
        var records = new OutboxRecord[1];

        if (await data.Store().ReadPendingAsync(new(null, DateTimeOffset.MaxValue), records, default) == 1)
        {
            // Simulate replay of an old commit notification: its buffer has no retry deadline.
            // Only the database claim predicate can stop this stale buffer from sending too early.
            var record = records[0];
            record = record with
            {
                Message = new(record.Message.Destination, record.Message.Body, record.Message.Headers)
            };
            var buffer = new BufferedOutboxMessage();
            buffer.Copy(record, 1, unordered: true);
            direct.Committed([buffer], 1);
        }

        await direct.StartAsync(default);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await direct.StopAsync(timeout.Token);
    }

    private sealed record Row(int Attempts, string? Error, string Status, DateTimeOffset? Due, bool Claimed);

    private async Task<Row> Read(StoreData data)
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand($"SELECT attempts, last_error, status, deliver_at, claim_token FROM {data.Table}", connection);
        await using var reader = await command.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        return new(reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetDateTimeOffset(3), !reader.IsDBNull(4));
    }

    private async Task<DateTimeOffset> DatabaseTime()
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand("SELECT CONVERT(datetimeoffset, SYSUTCDATETIME())", connection);
        return (DateTimeOffset)(await command.ExecuteScalarAsync())!;
    }

    private async Task<long> Count(string table)
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand($"SELECT COUNT_BIG(*) FROM {table}", connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private sealed class Transport : ITransport
    {
        internal bool Offline
        {
            get; set;
        } = true;

        internal int Calls
        {
            get; private set;
        }

        internal int Sent
        {
            get; private set;
        }

        internal DateTimeOffset? LastDeliverAt
        {
            get; private set;
        }

        internal byte[]? LastBody
        {
            get; private set;
        }

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true,
                MaxBatchSize = 10
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken token)
        {
            Calls++;

            if (Offline)
            {
                return ValueTask.FromException(new IOException("broker offline"));
            }

            Sent++;
            LastDeliverAt = message.DeliverAt;
            LastBody = message.Body.ToArray();
            return ValueTask.CompletedTask;
        }

        public async ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token)
        {
            for (var i = 0; i < messages.Length; i++)
            {
                await SendAsync(messages.Span[i], token);
            }
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken token)
        {
            return new(new TopologyReport([]));
        }

        public Task StartAsync(CancellationToken token)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken token)
        {
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }
    }
}
