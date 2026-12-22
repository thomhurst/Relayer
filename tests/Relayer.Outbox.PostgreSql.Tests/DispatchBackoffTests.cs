using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Relayer.Tests;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql.Tests;

public class DispatchBackoffTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Outage_exceeding_poison_budget_persists_backoff_and_recovers_after_restart(bool ordered)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var options = new PostgreSqlOutboxOptions { Lanes = 1, MaxDispatchAttempts = 1 };
        var id = Guid.CreateVersion7();
        await PostgreSqlOutboxStoreTests.Insert(source, options, id, DateTimeOffset.UtcNow, lane: ordered ? 0 : null);

        if (!ordered)
        {
            await using var unordered = source.CreateCommand("UPDATE relayer_outbox SET ordering_key = NULL");
            await unordered.ExecuteNonQueryAsync();
        }

        var transport = new OutageTransport();
        var rows = new OutboxRecord[1];

        for (var attempt = 0; attempt < 12; attempt++)
        {
            // Advance database eligibility rather than sleeping. Each attempt uses a fresh worker,
            // proving that retries and ordered head barriers survive worker/process replacement.
            await using (var ready = source.CreateCommand("UPDATE relayer_outbox SET deliver_at = clock_timestamp(); UPDATE relayer_leases SET expires_at = clock_timestamp() - interval '1 second'"))
            {
                await ready.ExecuteNonQueryAsync();
            }

            var before = await DatabaseClock(source);
            await Dispatch();
            await using var state = source.CreateCommand("SELECT attempts, status, deliver_at, clock_timestamp(), claim_token IS NULL, (SELECT count(*) FROM relayer_outbox_dead) FROM relayer_outbox");
            await using var reader = await state.ExecuteReaderAsync();
            await Assert.That(await reader.ReadAsync()).IsTrue();
            await Assert.That(reader.GetInt32(0)).IsEqualTo(attempt + 1);
            await Assert.That(reader.GetString(1)).IsEqualTo("pending");
            var due = reader.GetDateTime(2);
            var after = reader.GetDateTime(3);
            var expected = Math.Min(300, Math.Pow(2, Math.Min(attempt, 9)));
            await Assert.That(due >= before.AddSeconds(expected) && due <= after.AddSeconds(expected)).IsTrue();
            await Assert.That(reader.GetBoolean(4)).IsTrue();
            await Assert.That(reader.GetInt64(5)).IsEqualTo(0L);
            await reader.DisposeAsync();
            // Test due-time fencing independently of test-runner scheduling pauses.
            await using (var future = source.CreateCommand("UPDATE relayer_outbox SET deliver_at = clock_timestamp() + interval '1 day'"))
            {
                await future.ExecuteNonQueryAsync();
            }

            await Dispatch();
            await Assert.That(transport.Attempts).IsEqualTo(attempt + 1);
        }

        transport.Failing = false;

        await using (var ready = source.CreateCommand("UPDATE relayer_outbox SET deliver_at = clock_timestamp(); UPDATE relayer_leases SET expires_at = clock_timestamp() - interval '1 second'"))
        {
            await ready.ExecuteNonQueryAsync();
        }

        await Dispatch();
        await using var remaining = source.CreateCommand("SELECT count(*) FROM relayer_outbox");
        await Assert.That((long)(await remaining.ExecuteScalarAsync())!).IsEqualTo(0L);
        await Assert.That(transport.Attempts).IsEqualTo(13);

        async Task Dispatch()
        {
            if (ordered)
            {
                using var worker = new PostgreSqlOrderedDispatcher(source, new()
                {
                    Lanes = 1,
                    MaxDispatchAttempts = 1
                }, [transport], NullLogger<PostgreSqlOrderedDispatcher>.Instance);
                await worker.DispatchLaneAsync(0, default);
            }
            else
            {
                var store = new PostgreSqlOutboxStore(source, options);
                var count = await store.ReadPendingAsync(new(null, await DatabaseClock(source)), rows, default);
                using var worker = new PostgreSqlDirectDispatcher(source, options, new(), [transport], NullLogger<PostgreSqlDirectDispatcher>.Instance);
                await worker.DispatchRecoveredAsync(rows.AsMemory(0, count), default);
            }
        }
    }

    [Test]
    public async Task Retry_is_fenced_rolls_back_and_saturates_without_poisoning()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var options = new PostgreSqlOutboxOptions { MaxDispatchAttempts = 1 };
        var id = Guid.CreateVersion7();
        await PostgreSqlOutboxStoreTests.Insert(source, options, id, DateTimeOffset.UtcNow);

        await using (var seed = source.CreateCommand("UPDATE relayer_outbox SET attempts = 30"))
        {
            await seed.ExecuteNonQueryAsync();
        }

        var store = new PostgreSqlOutboxStore(source, options);
        var claim = new OutboxClaim(id, Guid.NewGuid());
        var now = DateTimeOffset.UtcNow;
        await Assert.That(await store.TryClaimAsync(claim, now, now.AddMinutes(1), default)).IsTrue();
        await Assert.That(await store.RecordDispatchFailureAsync(new(id, Guid.NewGuid()), "stale", now, default, retryable: true)).IsEqualTo(0);
        await Assert.That(await store.RecordDispatchFailureAsync(claim, "expired", now.AddMinutes(2), default, retryable: true)).IsEqualTo(0);

        await using (var connection = await source.OpenConnectionAsync())
        await using (var transaction = await connection.BeginTransactionAsync())
        {
            store.UseDispatchTransaction(connection, transaction);
            await Assert.That(await store.RecordDispatchFailureAsync(claim, "rollback", now, default, retryable: true)).IsEqualTo(1);
            await transaction.RollbackAsync();
            store.UseDispatchTransaction(null, null);
        }

        await Assert.That(await store.RecordDispatchFailureAsync(claim, "retry", now, default, retryable: true)).IsEqualTo(1);
        await Assert.That(await store.RecordDispatchFailureAsync(claim, "replay", now, default, retryable: true)).IsEqualTo(0);
        var rows = new OutboxRecord[1];
        await Assert.That(await store.ReadPendingAsync(new(null, now.AddSeconds(299)), rows, default)).IsEqualTo(0);
        await Assert.That(await store.ReadPendingAsync(new(null, now.AddSeconds(301)), rows, default)).IsEqualTo(1);
        await Assert.That(rows[0].Attempts).IsEqualTo(30);
        await Assert.That(rows[0].LastError).IsEqualTo("retry");
    }

    [Test]
    [Arguments(false, FailureAction.DeadLetter)]
    [Arguments(true, FailureAction.DeadLetter)]
    [Arguments(false, FailureAction.Discard)]
    [Arguments(true, FailureAction.Discard)]
    [Arguments(false, FailureAction.Retry)]
    [Arguments(true, FailureAction.Retry)]
    public async Task Native_failures_use_scoped_classifier_and_fenced_outcome(bool ordered, FailureAction action)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var options = new PostgreSqlOutboxOptions { Lanes = 1, MaxDispatchAttempts = 1 };
        var id = Guid.CreateVersion7();
        await PostgreSqlOutboxStoreTests.Insert(source, options, id, DateTimeOffset.UtcNow, lane: ordered ? 0 : null);

        await using (var setup = source.CreateCommand("UPDATE relayer_outbox SET message_type = 'orders;v=3', ordering_key = CASE WHEN lane IS NULL THEN NULL ELSE ordering_key END"))
        {
            await setup.ExecuteNonQueryAsync();
        }

        var observation = new ClassificationObservation();
        var transport = new OutageTransport();
        var services = new ServiceCollection().AddLogging().AddSingleton<ITransport>(transport)
            .AddScoped<IFailureClassifier>(scope => new DispatchClassifier(observation, action, scope));

        if (ordered)
        {
            services.AddRelayerPostgreSqlOrderedDispatch("classified", source, new PostgreSqlOrderedDispatchOptions { Lanes = 1, MaxDispatchAttempts = 1 });
        }
        else
        {
            services.AddRelayerPostgreSqlDirectDispatch("classified", source, options);
        }

        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        if (ordered)
        {
            var worker = provider.GetRequiredKeyedService<PostgreSqlOrderedDispatcher>("classified");
            await worker.DispatchLaneAsync(0, default);
        }
        else
        {
            var store = new PostgreSqlOutboxStore(source, options);
            var rows = new OutboxRecord[1];
            var count = await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
            var worker = provider.GetRequiredKeyedService<PostgreSqlDirectDispatcher>("classified");
            await worker.DispatchRecoveredAsync(rows.AsMemory(0, count), default);
        }

        await Assert.That(observation.Id).IsEqualTo(id.ToString());
        await Assert.That(observation.Type).IsEqualTo(new MessageType("orders", 3));
        await Assert.That(observation.Attempt).IsEqualTo(1);
        await Assert.That(observation.ScopeMatches).IsTrue();
        await Assert.That(observation.Disposed).IsTrue();
        await using var state = source.CreateCommand("SELECT (SELECT count(*) FROM relayer_outbox), (SELECT count(*) FROM relayer_outbox_dead), (SELECT status FROM relayer_outbox LIMIT 1)");
        await using var reader = await state.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(action == FailureAction.Retry || (ordered && action == FailureAction.DeadLetter) ? 1L : 0L);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(action == FailureAction.DeadLetter ? 1L : 0L);

        if (action == FailureAction.Retry || (ordered && action == FailureAction.DeadLetter))
        {
            await Assert.That(reader.GetString(2)).IsEqualTo(action == FailureAction.Retry ? "pending" : "parked");
        }
    }

    [Test]
    [Arguments("direct")]
    [Arguments("maintenance")]
    [Arguments("ordered")]
    public async Task Discarded_send_leaves_no_sent_history_and_healthy_rows_are_recorded(string mode)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var ordered = mode == "ordered";
        var options = new PostgreSqlOutboxOptions { Lanes = 1, RetainSentMessages = true };
        var rejected = Guid.CreateVersion7();
        Guid[] healthy = [Guid.CreateVersion7(), Guid.CreateVersion7()];
        var created = DateTimeOffset.UtcNow.AddDays(-1);

        foreach (var id in new[] { healthy[0], rejected, healthy[1] })
        {
            await PostgreSqlOutboxStoreTests.Insert(source, options, id, created, lane: ordered ? 0 : null);
            created = created.AddSeconds(1);
        }

        await using (var setup = source.CreateCommand("UPDATE relayer_outbox SET ordering_key = CASE WHEN lane IS NULL THEN NULL ELSE ordering_key END, body = CASE WHEN id = @bad THEN decode('00', 'hex') ELSE decode('01', 'hex') END"))
        {
            setup.Parameters.AddWithValue("bad", rejected);
            await setup.ExecuteNonQueryAsync();
        }

        await using var provider = new ServiceCollection().AddSingleton<IFailureClassifier>(new FailureClassifierBuilder()
            .On<RejectedSendException>(FailureAction.Discard).Build()).BuildServiceProvider();
        var scopes = provider.GetRequiredService<IServiceScopeFactory>();
        var transport = new MixedBatchTransport(partiallySent: false);

        if (ordered)
        {
            using var worker = new PostgreSqlOrderedDispatcher(source, new()
            {
                Lanes = 1,
                RetainSentMessages = true
            }, [transport], NullLogger<PostgreSqlOrderedDispatcher>.Instance, scopes: scopes);
            await worker.DispatchLaneAsync(0, default);
        }
        else if (mode == "maintenance")
        {
            using var worker = new PostgreSqlMaintenanceWorker(source, new()
            {
                RecoveryDelay = TimeSpan.Zero,
                RetainSentMessages = true
            }, [transport], NullLogger<PostgreSqlMaintenanceWorker>.Instance, NullLogger<PostgreSqlDirectDispatcher>.Instance, scopes: scopes);
            await worker.SweepAsync(default);
        }
        else
        {
            var rows = new OutboxRecord[3];
            await Assert.That(await new PostgreSqlOutboxStore(source, options).ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(3);
            using var worker = new PostgreSqlDirectDispatcher(source, options, new(), [transport],
                NullLogger<PostgreSqlDirectDispatcher>.Instance, scopes: scopes);
            await worker.DispatchRecoveredAsync(rows, default);
        }

        await Assert.That(transport.HealthySends).IsEqualTo(2);
        await using var state = source.CreateCommand("SELECT (SELECT count(*) FROM relayer_outbox), (SELECT count(*) FROM relayer_outbox_dead), ARRAY(SELECT id FROM relayer_outbox_sent)");
        await using var reader = await state.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(0L);
        await Assert.That(reader.GetFieldValue<Guid[]>(2)).IsEquivalentTo(healthy);
    }

    [Test]
    [Arguments(FailureAction.Retry, true)]
    [Arguments(FailureAction.DeadLetter, true)]
    [Arguments(FailureAction.Discard, true)]
    [Arguments(FailureAction.Retry, false)]
    [Arguments(FailureAction.DeadLetter, false)]
    [Arguments(FailureAction.Discard, false)]
    public async Task Failed_ordered_send_is_logged_once_even_if_its_outcome_is_not_recorded(FailureAction action, bool recorded)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var options = new PostgreSqlOutboxOptions { Lanes = 1 };
        await PostgreSqlOutboxStoreTests.Insert(source, options, Guid.CreateVersion7(), DateTimeOffset.UtcNow, lane: 0);
        var logs = new LogCapture();
        await using var provider = new ServiceCollection().AddLogging(builder => builder.AddProvider(logs))
            .AddSingleton<IFailureClassifier>(new FaultyClassifier(() =>
            {
                if (!recorded)
                {
                    // End the worker's database session, so the statement that records the outcome fails.
                    using var terminate = source.CreateCommand("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()");
                    terminate.ExecuteNonQuery();
                }

                return action;
            })).BuildServiceProvider();
        using var worker = new PostgreSqlOrderedDispatcher(source, new()
        {
            Lanes = 1
        }, [new OutageTransport()],
            provider.GetRequiredService<ILogger<PostgreSqlOrderedDispatcher>>(), scopes: provider.GetRequiredService<IServiceScopeFactory>());

        if (recorded)
        {
            await worker.DispatchLaneAsync(0, default);
        }
        else
        {
            await Assert.That(async () => await worker.DispatchLaneAsync(0, default)).Throws<NpgsqlException>();
        }

        var entry = await Assert.That(logs.Take("DispatchFailed")).HasSingleItem();
        await Assert.That(entry!.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Exception).IsTypeOf<IOException>();
        await using var state = source.CreateCommand("SELECT count(*) FROM relayer_outbox WHERE attempts = 0");
        await Assert.That((long)(await state.ExecuteScalarAsync())!).IsEqualTo(recorded ? 0L : 1L);
    }

    [Test]
    [MatrixDataSource]
    public async Task Send_error_after_a_failed_batch_is_logged_only_when_the_message_is_discarded(
        [Matrix("direct", "maintenance")] string mode,
        [Matrix(FailureAction.Retry, FailureAction.DeadLetter, FailureAction.Discard)] FailureAction action)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var rejected = Guid.CreateVersion7();
        var created = DateTimeOffset.UtcNow.AddDays(-1);
        await PostgreSqlOutboxStoreTests.Insert(source, new(), rejected, created);
        await PostgreSqlOutboxStoreTests.Insert(source, new(), Guid.CreateVersion7(), created.AddSeconds(1));

        await using (var setup = source.CreateCommand("UPDATE relayer_outbox SET ordering_key = NULL, body = CASE WHEN id = @bad THEN decode('00', 'hex') ELSE decode('01', 'hex') END"))
        {
            setup.Parameters.AddWithValue("bad", rejected);
            await setup.ExecuteNonQueryAsync();
        }

        var logs = new LogCapture();
        await using var provider = new ServiceCollection().AddLogging(builder => builder.AddProvider(logs))
            .AddSingleton<IFailureClassifier>(new FaultyClassifier(() => action)).BuildServiceProvider();
        var scopes = provider.GetRequiredService<IServiceScopeFactory>();
        var logger = provider.GetRequiredService<ILogger<PostgreSqlDirectDispatcher>>();
        var transport = new MixedBatchTransport(partiallySent: false);

        if (mode == "maintenance")
        {
            using var worker = new PostgreSqlMaintenanceWorker(source, new()
            {
                RecoveryDelay = TimeSpan.Zero
            }, [transport], NullLogger<PostgreSqlMaintenanceWorker>.Instance, logger, scopes: scopes);
            await worker.SweepAsync(default);
        }
        else
        {
            var rows = new OutboxRecord[2];
            await Assert.That(await new PostgreSqlOutboxStore(source).ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(2);
            using var worker = new PostgreSqlDirectDispatcher(source, new(), new(), [transport], logger, scopes: scopes);
            await worker.DispatchRecoveredAsync(rows, default);
        }

        await Assert.That(transport.Batches).IsEqualTo(1);
        await Assert.That(transport.Singles).IsEqualTo(2);
        var entries = logs.Take("Failed", "Discarded");
        await Assert.That(entries.Count).IsEqualTo(action == FailureAction.Discard ? 2 : 1);
        await Assert.That(entries[0].Event).IsEqualTo("Failed");
        await Assert.That(entries[0].Exception).IsTypeOf<TimeoutException>();

        if (action == FailureAction.Discard)
        {
            await Assert.That(entries[1].Event).IsEqualTo("Discarded");
            await Assert.That(entries[1].Level).IsEqualTo(LogLevel.Error);
            await Assert.That(entries[1].Exception).IsTypeOf<RejectedSendException>();
            await Assert.That(entries[1].Message).Contains(rejected.ToString());
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Discard_with_an_expired_claim_changes_nothing(bool ordered)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var options = new PostgreSqlOutboxOptions { Lanes = 1, RetainSentMessages = true };
        var claim = new OutboxClaim(Guid.CreateVersion7(), Guid.NewGuid());
        await PostgreSqlOutboxStoreTests.Insert(source, options, claim.MessageId, DateTimeOffset.UtcNow.AddDays(-1), lane: ordered ? 0 : null);
        await SetClaim("- interval '1 second'");
        await Assert.That(await Discard()).IsFalse();
        await Assert.That(await Counts()).IsEqualTo((1L, 0L));

        // The same claim discards the row while it is live, so only its expiry stopped the first attempt.
        await SetClaim("+ interval '1 hour'");
        await Assert.That(await Discard()).IsTrue();
        await Assert.That(await Counts()).IsEqualTo((0L, 0L));

        async Task SetClaim(string offset)
        {
            await using var update = source.CreateCommand($"UPDATE relayer_outbox SET claim_token = @token, claim_expires_at = clock_timestamp() {offset}");
            update.Parameters.AddWithValue("token", claim.Token);
            await update.ExecuteNonQueryAsync();
        }

        async Task<bool> Discard()
        {
            if (!ordered)
            {
                return await new PostgreSqlOutboxStore(source, options).DiscardDirectAsync(claim, default) == 1;
            }

            using var lane = new PostgreSqlOrderedLane(source, options, TimeSpan.FromMinutes(1));
            await using var connection = await source.OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync();
            var discarded = await lane.DiscardAsync(connection, transaction, claim, default);
            await transaction.CommitAsync();
            return discarded;
        }

        async Task<(long Pending, long Sent)> Counts()
        {
            await using var state = source.CreateCommand("SELECT (SELECT count(*) FROM relayer_outbox), (SELECT count(*) FROM relayer_outbox_sent)");
            await using var reader = await state.ExecuteReaderAsync();
            await reader.ReadAsync();
            return (reader.GetInt64(0), reader.GetInt64(1));
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failed_native_batch_isolates_rejected_row_and_completes_healthy_row(bool partiallySent)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var rejected = Guid.CreateVersion7();
        var healthy = Guid.CreateVersion7();
        await PostgreSqlOutboxStoreTests.Insert(source, new(), rejected, DateTimeOffset.UtcNow);
        await PostgreSqlOutboxStoreTests.Insert(source, new(), healthy, DateTimeOffset.UtcNow);

        await using (var setup = source.CreateCommand("UPDATE relayer_outbox SET ordering_key = NULL, body = CASE WHEN id = @bad THEN decode('00', 'hex') ELSE decode('01', 'hex') END"))
        {
            setup.Parameters.AddWithValue("bad", rejected);
            await setup.ExecuteNonQueryAsync();
        }

        await using var provider = new ServiceCollection().AddSingleton<IFailureClassifier>(new FailureClassifierBuilder()
            .On<RejectedSendException>(FailureAction.DeadLetter).Build()).BuildServiceProvider();
        var transport = new MixedBatchTransport(partiallySent);
        var store = new PostgreSqlOutboxStore(source);
        var rows = new OutboxRecord[2];
        var count = await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
        using var worker = new PostgreSqlDirectDispatcher(source, new(), new()
        {
            BatchSize = 2
        }, [transport],
            NullLogger<PostgreSqlDirectDispatcher>.Instance, scopes: provider.GetRequiredService<IServiceScopeFactory>());
        await worker.DispatchRecoveredAsync(rows.AsMemory(0, count), default);
        await Assert.That(transport.Batches).IsEqualTo(1);
        await Assert.That(transport.Singles).IsEqualTo(2);
        await Assert.That(transport.HealthySends).IsEqualTo(partiallySent ? 2 : 1);
        await using var state = source.CreateCommand("SELECT (SELECT count(*) FROM relayer_outbox), (SELECT id FROM relayer_outbox_dead)");
        await using var reader = await state.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetGuid(1)).IsEqualTo(rejected);
    }

    [Test]
    public async Task Batch_outage_bounds_isolation_to_one_single_send_per_row_and_backs_off_every_row()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        for (var i = 0; i < 4; i++)
        {
            await PostgreSqlOutboxStoreTests.Insert(source, new(), Guid.CreateVersion7(), DateTimeOffset.UtcNow);
        }

        await using (var setup = source.CreateCommand("UPDATE relayer_outbox SET ordering_key = NULL"))
        {
            await setup.ExecuteNonQueryAsync();
        }

        var transport = new OutageTransport();
        var store = new PostgreSqlOutboxStore(source);
        var rows = new OutboxRecord[4];
        var count = await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
        await Assert.That(count).IsEqualTo(4);
        using var worker = new PostgreSqlDirectDispatcher(source, new(), new()
        {
            BatchSize = 4
        }, [transport],
            NullLogger<PostgreSqlDirectDispatcher>.Instance);
        var before = await DatabaseClock(source);
        await worker.DispatchRecoveredAsync(rows.AsMemory(0, count), default);
        await Assert.That(transport.Attempts).IsEqualTo(5); // One batch and at most one single native send per row.
        await using var state = source.CreateCommand("SELECT count(*), bool_and(attempts = 1 AND status = 'pending' AND deliver_at >= @before + interval '1 second' AND claim_token IS NULL), (SELECT count(*) FROM relayer_outbox_dead) FROM relayer_outbox");
        state.Parameters.AddWithValue("before", before);
        await using var reader = await state.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(4L);
        await Assert.That(reader.GetBoolean(1)).IsTrue();
        await Assert.That(reader.GetInt64(2)).IsEqualTo(0L);
    }

    [Test]
    [Arguments("direct", "classify")]
    [Arguments("ordered", "classify")]
    [Arguments("maintenance", "classify")]
    [Arguments("direct", "create")]
    [Arguments("ordered", "create")]
    [Arguments("maintenance", "create")]
    [Arguments("direct", "undefined")]
    [Arguments("ordered", "undefined")]
    [Arguments("maintenance", "undefined")]
    public async Task Failing_classifier_records_the_send_failure_and_keeps_other_rows_settled(string mode, string fault)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var ordered = mode == "ordered";
        var options = new PostgreSqlOutboxOptions { Lanes = 1, MaxDispatchAttempts = 1 };
        // An ordered batch stops at its failed row, so the rejected row follows the healthy one. Recovery must
        // continue past its failed row, so there the rejected row comes first.
        var healthy = Guid.CreateVersion7();
        var rejected = Guid.CreateVersion7();
        var created = DateTimeOffset.UtcNow.AddDays(-1);

        foreach (var id in ordered ? new[] { healthy, rejected } : [rejected, healthy])
        {
            await PostgreSqlOutboxStoreTests.Insert(source, options, id, created, lane: ordered ? 0 : null);
            created = created.AddSeconds(1);
        }

        await using (var setup = source.CreateCommand("UPDATE relayer_outbox SET ordering_key = CASE WHEN lane IS NULL THEN NULL ELSE ordering_key END, body = CASE WHEN id = @bad THEN decode('00', 'hex') ELSE decode('01', 'hex') END"))
        {
            setup.Parameters.AddWithValue("bad", rejected);
            await setup.ExecuteNonQueryAsync();
        }

        var logs = new LogCapture();
        var transport = new MixedBatchTransport(partiallySent: false);
        await using var provider = new ServiceCollection().AddLogging(builder => builder.AddProvider(logs))
            .AddScoped<IFailureClassifier>(_ => fault == "create"
                ? throw new InvalidOperationException("classifier failed")
                : new FaultyClassifier(() => fault == "undefined" ? (FailureAction)42 : throw new InvalidOperationException("classifier failed")))
            .BuildServiceProvider();
        var scopes = provider.GetRequiredService<IServiceScopeFactory>();
        var directLogger = provider.GetRequiredService<ILogger<PostgreSqlDirectDispatcher>>();
        var before = await DatabaseClock(source);

        if (ordered)
        {
            using var worker = new PostgreSqlOrderedDispatcher(source, new()
            {
                Lanes = 1,
                MaxDispatchAttempts = 1
            }, [transport],
                provider.GetRequiredService<ILogger<PostgreSqlOrderedDispatcher>>(), scopes: scopes);
            await worker.DispatchLaneAsync(0, default);
        }
        else if (mode == "maintenance")
        {
            using var worker = new PostgreSqlMaintenanceWorker(source, new()
            {
                RecoveryDelay = TimeSpan.Zero,
                MaxDispatchAttempts = 1
            }, [transport], NullLogger<PostgreSqlMaintenanceWorker>.Instance, directLogger, scopes: scopes);
            await worker.SweepAsync(default);
        }
        else
        {
            var rows = new OutboxRecord[2];
            await Assert.That(await new PostgreSqlOutboxStore(source, options).ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(2);
            using var worker = new PostgreSqlDirectDispatcher(source, options, new(), [transport], directLogger, scopes: scopes);
            await worker.DispatchRecoveredAsync(rows, default);
        }

        await Assert.That(transport.HealthySends).IsEqualTo(1);
        await Assert.That(logs.Take("ClassificationFailed").Select(static entry => (entry.Level, entry.Exception?.Message)))
            .IsEquivalentTo([(LogLevel.Error, (string?)(fault == "undefined" ? "IFailureClassifier returned an undefined FailureAction." : "classifier failed"))]);
        await using var state = source.CreateCommand("SELECT id, attempts, status, last_error, deliver_at >= @before + interval '1 second', claim_token IS NULL, (SELECT count(*) FROM relayer_outbox_dead) FROM relayer_outbox");
        state.Parameters.AddWithValue("before", before);
        await using var reader = await state.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        await Assert.That(reader.GetGuid(0)).IsEqualTo(rejected);
        await Assert.That(reader.GetInt32(1)).IsEqualTo(1);
        await Assert.That(reader.GetString(2)).IsEqualTo("pending");
        await Assert.That(reader.GetString(3)).Contains(nameof(RejectedSendException));
        await Assert.That(reader.GetBoolean(4)).IsTrue();
        await Assert.That(reader.GetBoolean(5)).IsTrue();
        await Assert.That(reader.GetInt64(6)).IsEqualTo(0L);
        await Assert.That(await reader.ReadAsync()).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Cancellation_while_classifying_stops_dispatch_without_recording_an_attempt(bool ordered)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var options = new PostgreSqlOutboxOptions { Lanes = 1 };
        await PostgreSqlOutboxStoreTests.Insert(source, options, Guid.CreateVersion7(), DateTimeOffset.UtcNow, lane: ordered ? 0 : null);

        if (!ordered)
        {
            await using var unordered = source.CreateCommand("UPDATE relayer_outbox SET ordering_key = NULL");
            await unordered.ExecuteNonQueryAsync();
        }

        using var stopping = new CancellationTokenSource();
        var logs = new LogCapture();
        await using var provider = new ServiceCollection().AddLogging(builder => builder.AddProvider(logs))
            .AddSingleton<IFailureClassifier>(new FaultyClassifier(() =>
            {
                stopping.Cancel();
                throw new OperationCanceledException(stopping.Token);
            })).BuildServiceProvider();
        var scopes = provider.GetRequiredService<IServiceScopeFactory>();
        var transport = new OutageTransport();

        await Assert.That(async () =>
        {
            if (ordered)
            {
                using var worker = new PostgreSqlOrderedDispatcher(source, new()
                {
                    Lanes = 1
                }, [transport],
                    provider.GetRequiredService<ILogger<PostgreSqlOrderedDispatcher>>(), scopes: scopes);
                await worker.DispatchLaneAsync(0, stopping.Token);
            }
            else
            {
                var rows = new OutboxRecord[1];
                await new PostgreSqlOutboxStore(source, options).ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
                using var worker = new PostgreSqlDirectDispatcher(source, options, new(), [transport],
                    provider.GetRequiredService<ILogger<PostgreSqlDirectDispatcher>>(), scopes: scopes);
                await worker.DispatchRecoveredAsync(rows, stopping.Token);
            }
        }).Throws<OperationCanceledException>();

        await Assert.That(transport.Attempts).IsEqualTo(1);
        await Assert.That(logs.Take("ClassificationFailed")).IsEmpty();
        await using var state = source.CreateCommand("SELECT attempts FROM relayer_outbox");
        await Assert.That((int)(await state.ExecuteScalarAsync())!).IsEqualTo(0);
    }

    [Test]
    public async Task Classifier_that_fails_to_dispose_keeps_its_decision()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await PostgreSqlOutboxStoreTests.Insert(source, new(), Guid.CreateVersion7(), DateTimeOffset.UtcNow);

        await using (var unordered = source.CreateCommand("UPDATE relayer_outbox SET ordering_key = NULL"))
        {
            await unordered.ExecuteNonQueryAsync();
        }

        var logs = new LogCapture();
        await using var provider = new ServiceCollection().AddLogging(builder => builder.AddProvider(logs))
            .AddScoped<IFailureClassifier, UndisposableClassifier>().BuildServiceProvider();
        var store = new PostgreSqlOutboxStore(source);
        var rows = new OutboxRecord[1];
        await Assert.That(await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(1);
        using var worker = new PostgreSqlDirectDispatcher(source, new(), new(), [new OutageTransport()],
            provider.GetRequiredService<ILogger<PostgreSqlDirectDispatcher>>(), scopes: provider.GetRequiredService<IServiceScopeFactory>());
        await worker.DispatchRecoveredAsync(rows, default);

        await Assert.That(logs.Take("ClassificationFailed").Count).IsEqualTo(1);
        await using var dead = source.CreateCommand("SELECT count(*) FROM relayer_outbox_dead");
        await Assert.That((long)(await dead.ExecuteScalarAsync())!).IsEqualTo(1L);
    }

    private sealed class UndisposableClassifier : IFailureClassifier, IDisposable
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            return FailureAction.DeadLetter;
        }

        public void Dispose()
        {
            throw new InvalidOperationException("dispose failed");
        }
    }

    // Due and retry times come from the database clock, which can differ from the test host's clock.
    internal static async Task<DateTime> DatabaseClock(NpgsqlDataSource source)
    {
        await using var clock = source.CreateCommand("SELECT clock_timestamp()");
        return (DateTime)(await clock.ExecuteScalarAsync())!;
    }

    private sealed class FaultyClassifier(Func<FailureAction> classify) : IFailureClassifier
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            return classify();
        }
    }

    private sealed class ClassificationObservation
    {
        internal string? Id;
        internal MessageType Type;
        internal int Attempt;
        internal bool ScopeMatches;
        internal bool Disposed;
    }

    private sealed class DispatchClassifier(ClassificationObservation observation, FailureAction action, IServiceProvider services)
        : IFailureClassifier, IDisposable
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            observation.Id = context.MessageId;
            observation.Type = context.MessageType;
            observation.Attempt = context.Attempt;
            observation.ScopeMatches = ReferenceEquals(context.Services, services);
            return action;
        }

        public void Dispose()
        {
            observation.Disposed = true;
        }
    }

    private sealed class RejectedSendException : Exception;

    private sealed class MixedBatchTransport(bool partiallySent) : ITransport
    {
        internal int Batches;
        internal int Singles;
        internal int HealthySends;

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true,
                MaxBatchSize = 2
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Singles++;

            if (message.Body.Span[0] == 0)
            {
                throw new RejectedSendException();
            }

            HealthySends++;
            return ValueTask.CompletedTask;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            Batches++;

            if (partiallySent)
            {
                HealthySends++;
            }

            // Differs from the error of a single send, so tests can tell which one was logged.
            throw new TimeoutException("batch failed");
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return new(new TopologyReport([]));
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }
    }

    private sealed class OutageTransport : ITransport
    {
        public bool Failing
        {
            get; set;
        } = true;

        public int Attempts
        {
            get; private set;
        }

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true,
                MaxBatchSize = 4
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Attempts++;

            if (Failing)
            {
                throw new IOException("broker unavailable");
            }

            return ValueTask.CompletedTask;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            return SendAsync(messages.Span[0], cancellationToken);
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return new(new TopologyReport([]));
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }
    }
}
