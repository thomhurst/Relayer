using System.Buffers;
using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Npgsql.Replication;
using Npgsql.Replication.PgOutput;
using NpgsqlTypes;
using Relayer.Tests;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql.Tests;

public class ChangeCaptureTests
{
    private const string SlotFeedback = "FROM pg_replication_slots s JOIN pg_stat_replication r ON r.pid = s.active_pid WHERE s.slot_name = @slot";

    [Test]
    public async Task Registration_validates_protocol_limits_and_duplicate_names()
    {
        await using var source = NpgsqlDataSource.Create("Host=unused");
        var services = new ServiceCollection().AddLogging();
        services.AddRelayerPostgreSqlChangeCapture("orders", source, () => new("Host=unused"), Options());
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["BatchSize"] = "7",
            ["ReconnectDelay"] = "00:00:02",
            ["IdleCheckpointInterval"] = "00:00:10",
            ["Schema"] = "custom"
        }).Build();
        var native = new PgOutputReplicationOptions("other", PgOutputProtocolVersion.V1, messages: true);
        services.AddRelayerPostgreSqlChangeCapture("other", source, () => new("Host=unused"), new("other"), native, configuration);
        configuration["BatchSize"] = "99";
        await using var provider = services.BuildServiceProvider();
        var settings = provider.GetRequiredService<IOptionsMonitor<PostgreSqlChangeCaptureOptions>>().Get("other");
        await Assert.That(settings.BatchSize).IsEqualTo(7);
        await Assert.That(settings.ReconnectDelay).IsEqualTo(TimeSpan.FromSeconds(2));
        await Assert.That(settings.IdleCheckpointInterval).IsEqualTo(TimeSpan.FromSeconds(10));
        await Assert.That(settings.Schema).IsEqualTo("custom");
        await Assert.That(settings.Replication).IsSameReferenceAs(native);
        await Assert.That(provider.GetServices<IHostedService>().Count()).IsEqualTo(2);
        await Assert.That(() => services.AddRelayerPostgreSqlChangeCapture("orders", source, () => new(), Options())).Throws<InvalidOperationException>();
        await Assert.That(() => new PostgreSqlChangeCaptureOptions
        {
            Slot = new("orders"),
            Replication = new("orders", PgOutputProtocolVersion.V2)
        }.Validate()).Throws<ArgumentException>();
        await Assert.That(() => Options(batchSize: 0).Validate()).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new PostgreSqlChangeCaptureOptions
        {
            Slot = new("orders"),
            Replication = new("orders", PgOutputProtocolVersion.V1),
            IdleCheckpointInterval = TimeSpan.FromSeconds(1)
        }.Validate()).Throws<ArgumentException>();
    }

    [Test]
    public async Task Registration_requires_a_reconnect_delay_of_at_least_one_millisecond()
    {
        await using var source = NpgsqlDataSource.Create("Host=unused");
        var services = new ServiceCollection();

        await Assert.That(() => Register(TimeSpan.FromTicks(1)))
            .Throws<ArgumentOutOfRangeException>()
            .WithMessageContaining("at least 1 millisecond");
        Register(TimeSpan.FromMilliseconds(1));

        void Register(TimeSpan delay)
        {
            services.AddRelayerPostgreSqlChangeCapture("orders", source, () => new("Host=unused"), new PostgreSqlChangeCaptureOptions
            {
                Slot = new("orders"),
                Replication = new("orders", PgOutputProtocolVersion.V1),
                ReconnectDelay = delay
            });
        }
    }

    [Test]
    [Arguments(null, false)]
    [Arguments("test_decoding", false)]
    [Arguments("pgoutput", true)]
    public async Task Startup_requires_a_persistent_pgoutput_slot(string? plugin, bool temporary)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Sql(source, "CREATE PUBLICATION orders FOR TABLE relayer_outbox WITH (publish = 'insert')");
        // A temporary slot lasts as long as the connection that created it.
        await using var owner = await source.OpenConnectionAsync();

        if (plugin is not null)
        {
            await using var create = new NpgsqlCommand($"SELECT pg_create_logical_replication_slot('{Slot}', '{plugin}', {temporary})", owner);
            await create.ExecuteNonQueryAsync();
        }

        using var worker = Worker(source, fixture.ConnectionString, new());
        await Assert.That(async () => await worker.StartAsync(default))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("requires an existing persistent pgoutput slot");
    }

    [Test]
    public async Task Startup_requires_an_insert_only_unfiltered_publication()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        using var worker = Worker(source, fixture.ConnectionString, new());
        await Provision(source, fixture.ConnectionString, "insert, update, delete, truncate");
        await AssertRejected();
        await Sql(source, "ALTER PUBLICATION orders SET (publish = 'insert'); ALTER PUBLICATION orders SET TABLE relayer_outbox WHERE (lane IS NULL)");
        await AssertRejected();

        async Task AssertRejected()
        {
            await Assert.That(async () => await worker.StartAsync(default))
                .Throws<InvalidOperationException>()
                .WithMessageContaining("must include the outbox table without a row filter and publish INSERT only");
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Hosted_capture_waits_for_startup_before_opening_replication(bool stopBeforeStartup)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var id = Id(1);
        await Insert(source, id);
        await Provision(source, fixture.ConnectionString);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var startup = new ObservedHostStartup();
        var replicationRequested = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var transport = new RecordingTransport((_, _) =>
        {
            if (!startup.IsStarted)
            {
                throw new InvalidOperationException("The transport is still starting.");
            }

            return ValueTask.CompletedTask;
        });
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton<IHostApplicationLifetime>(startup);
        services.AddSingleton<ITransport>(transport);
        services.AddRelayerPostgreSqlChangeCapture("orders", source, () =>
        {
            replicationRequested.TrySetResult();
            return new(fixture.ConnectionString);
        }, Options(retainSentMessages: true));
        await using var provider = services.BuildServiceProvider();
        var worker = (PostgreSqlChangeCaptureWorker)provider.GetRequiredService<IHostedService>();
        await worker.StartAsync(timeout.Token);

        try
        {
            await Task.WhenAny(startup.Observed, replicationRequested.Task).WaitAsync(timeout.Token);
            await Assert.That(replicationRequested.Task.IsCompleted).IsFalse();
            await Assert.That(transport.Ids.IsEmpty).IsTrue();
            await using var pending = source.CreateCommand(
                "SELECT count(*) FROM relayer_outbox WHERE status = 'pending' AND attempts = 0 AND claim_token IS NULL");
            await Assert.That((long)(await pending.ExecuteScalarAsync(timeout.Token))!).IsEqualTo(1L);

            if (stopBeforeStartup)
            {
                await worker.StopAsync(timeout.Token);
                await worker.ExecuteTask!.WaitAsync(timeout.Token);
                startup.SignalStarted();
                await Assert.That(replicationRequested.Task.IsCompleted).IsFalse();
                await Assert.That(transport.Ids.IsEmpty).IsTrue();
                await Assert.That((long)(await pending.ExecuteScalarAsync(timeout.Token))!).IsEqualTo(1L);
                return;
            }

            startup.SignalStarted();
            // Streaming begins after the initial catch-up transaction has settled the row.
            await Streaming(source, timeout.Token);
            await Assert.That(transport.Ids.ToArray()).IsEquivalentTo([id]);
            await Assert.That(await Count(source)).IsEqualTo(0L);
            await using var sent = source.CreateCommand("SELECT id FROM relayer_outbox_sent");
            await Assert.That((Guid)(await sent.ExecuteScalarAsync(timeout.Token))!).IsEqualTo(id);
        }
        finally
        {
            await StopAndWaitForSlotReleaseAsync(worker, source);
        }
    }

    [Test]
    public async Task Idle_checkpoint_advances_past_unpublished_writes()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Sql(source, "CREATE TABLE unrelated (value integer)");
        await Sql(source, "CREATE EXTENSION pg_walinspect");
        await Provision(source, fixture.ConnectionString);
        var pooled = new NpgsqlConnectionStringBuilder(fixture.ConnectionString) { Pooling = true, MaxPoolSize = 1 };
        await using var workerSource = NpgsqlDataSource.Create(pooled.ConnectionString);
        var transport = new RecordingTransport();
        using var worker = Worker(workerSource, fixture.ConnectionString, transport, idleCheckpointInterval: TimeSpan.FromMilliseconds(100));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await worker.StartAsync(timeout.Token);

        try
        {
            await Streaming(source, timeout.Token);
            var id = Id(1);
            await using var writer = await source.OpenConnectionAsync(timeout.Token);
            NpgsqlLogSequenceNumber outboxPosition;

            // Logical decoding can see COMMIT before a SQL snapshot sees the row.
            // Hold the worker's only SQL connection until the writer finishes committing.
            await using (await workerSource.OpenConnectionAsync(timeout.Token))
            {
                await using var transaction = await writer.BeginTransactionAsync(timeout.Token);
                var insertEnd = await Insert(writer, transaction, id);
                outboxPosition = await CommitAndGetEndAsync(writer, transaction, insertEnd, timeout.Token);
            }

            string Progress()
            {
                return $"Worker: {worker.ExecuteTask?.Status}, sends: [{string.Join(", ", transport.Ids)}]";
            }

            await Acknowledged(source, outboxPosition, timeout.Token, Progress);
            await Assert.That(transport.Ids.ToArray()).IsEquivalentTo([id]);

            await using var unrelated = await writer.BeginTransactionAsync(timeout.Token);
            await using var insert = new NpgsqlCommand("INSERT INTO unrelated VALUES (1); SELECT pg_current_wal_insert_lsn()", writer, unrelated);
            var unrelatedEnd = (NpgsqlLogSequenceNumber)(await insert.ExecuteScalarAsync(timeout.Token))!;
            var unrelatedPosition = await CommitAndGetEndAsync(writer, unrelated, unrelatedEnd, timeout.Token);
            await Acknowledged(source, unrelatedPosition, timeout.Token, Progress);
            await Assert.That(transport.Ids.ToArray()).IsEquivalentTo([id]);
        }
        finally
        {
            await StopAndWaitForSlotReleaseAsync(worker, source);
        }
    }

    [Test]
    public async Task Captures_commits_drains_pre_slot_backlog_and_preserves_ordered_and_future_rows()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        for (var i = 1; i <= 5; i++)
        {
            await Insert(source, Id(i));
        }

        await Insert(source, Id(6), lane: 0);
        await Insert(source, Id(7), future: true);
        await Provision(source, fixture.ConnectionString);
        var transport = new RecordingTransport();
        using var worker = Worker(source, fixture.ConnectionString, transport, retainSentMessages: true);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await worker.StartAsync(timeout.Token);

        try
        {
            await Until(async () => await Count(source) == 2, timeout.Token);
            await Streaming(source, timeout.Token);
            await Insert(source, Id(8), commit: false);
            var position = await Insert(source, Id(9));
            await Acknowledged(source, position, timeout.Token);
            await Assert.That(transport.Ids.Order().SequenceEqual(new[] { Id(1), Id(2), Id(3), Id(4), Id(5), Id(9) })).IsTrue();
            await Assert.That(transport.BatchSizes.All(static size => size <= 2)).IsTrue();
            await Assert.That(transport.BatchSizes.Count).IsGreaterThan(0);
            await Assert.That(await Count(source)).IsEqualTo(2L);
            await using var sent = source.CreateCommand("SELECT count(*) FROM relayer_outbox_sent");
            await Assert.That((long)(await sent.ExecuteScalarAsync(timeout.Token))!).IsEqualTo(6L);
        }
        finally
        {
            await worker.StopAsync(timeout.Token);
        }
    }

    [Test]
    public async Task Shutdown_after_native_acceptance_replays_same_identity_and_body_on_restart()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Sql(source, "CREATE EXTENSION pg_walinspect");
        await Provision(source, fixture.ConnectionString);
        var accepted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var transport = new RecordingTransport(async (_, token) =>
        {
            accepted.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, token);
        });
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        NpgsqlLogSequenceNumber commitEnd;

        using (var first = Worker(source, fixture.ConnectionString, transport, idleCheckpointInterval: TimeSpan.FromMilliseconds(100)))
        {
            await first.StartAsync(timeout.Token);

            try
            {
                await Streaming(source, timeout.Token);
                commitEnd = await CommitInsertAfterIdleCheckpoint(source, timeout.Token);
                await accepted.Task.WaitAsync(timeout.Token);
                // Force a marker behind the blocked commit and observe fresh feedback from this reader.
                await Sql(source, "SELECT pg_logical_emit_message(true, 'checkpoint-test', '')");
                await using var observer = await source.OpenConnectionAsync(timeout.Token);
                await using var feedback = new NpgsqlCommand($"SELECT r.reply_time {SlotFeedback}", observer);
                feedback.Parameters.AddWithValue("slot", Slot);
                var previous = await feedback.ExecuteScalarAsync(timeout.Token);
                feedback.CommandText = $"SELECT r.reply_time IS NOT NULL AND r.reply_time IS DISTINCT FROM @previous {SlotFeedback}";
                feedback.Parameters.AddWithValue("previous", NpgsqlDbType.TimestampTz, previous ?? DBNull.Value);
                await Until(async () => await feedback.ExecuteScalarAsync(timeout.Token) is true, timeout.Token);

                await using var checkpoint = source.CreateCommand($"SELECT confirmed_flush_lsn < @commit_end FROM pg_replication_slots WHERE slot_name = '{Slot}'");
                checkpoint.Parameters.AddWithValue("commit_end", NpgsqlDbType.PgLsn, commitEnd);
                await Assert.That(await checkpoint.ExecuteScalarAsync(timeout.Token) is true).IsTrue();
            }
            finally
            {
                await StopAndWaitForSlotReleaseAsync(first, source);
            }
        }

        await Assert.That(await Count(source)).IsEqualTo(1L);
        // No new insert wakes the replacement. Its startup scan recovers the rolled-back dispatch.
        var replay = new RecordingTransport();
        using var second = Worker(source, fixture.ConnectionString, replay);
        await second.StartAsync(timeout.Token);

        try
        {
            await Acknowledged(source, commitEnd, timeout.Token);
            await Assert.That(await Count(source)).IsEqualTo(0L);
            await Assert.That(transport.Ids.SequenceEqual([Id(1)])).IsTrue();
            await Assert.That(replay.Ids.SequenceEqual([Id(1)])).IsTrue();
            await Assert.That(transport.Bodies.Single().SequenceEqual(replay.Bodies.Single())).IsTrue();
        }
        finally
        {
            await second.StopAsync(timeout.Token);
        }
    }

    [Test]
    public async Task Failed_send_stays_durable_after_checkpoint_and_restart_recovers_without_new_insert()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Provision(source, fixture.ConnectionString);
        var transport = new RecordingTransport((_, _) => throw new InvalidOperationException("Broker unavailable"));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        using (var first = Worker(source, fixture.ConnectionString, transport))
        {
            await first.StartAsync(timeout.Token);

            try
            {
                await Streaming(source, timeout.Token);
                var position = await Insert(source, Id(1));
                await Acknowledged(source, position, timeout.Token);
                await using var attempts = source.CreateCommand("SELECT attempts FROM relayer_outbox");
                await Assert.That((int)(await attempts.ExecuteScalarAsync(timeout.Token))!).IsEqualTo(1);
            }
            finally
            {
                await StopAndWaitForSlotReleaseAsync(first, source);
            }
        }
        // Startup recovery must honor the persisted deadline. Simulate a later
        // restart explicitly; a quiet INSERT-only stream does not wake on UPDATE.
        await using (var retry = source.CreateCommand("UPDATE relayer_outbox SET deliver_at = clock_timestamp() - interval '1 second'"))
        {
            await retry.ExecuteNonQueryAsync(timeout.Token);
        }

        var replay = new RecordingTransport();
        using var second = Worker(source, fixture.ConnectionString, replay);
        await second.StartAsync(timeout.Token);

        try
        {
            await Until(async () => await Count(source) == 0, timeout.Token);
            await Assert.That(replay.Ids.SequenceEqual([Id(1)])).IsTrue();

            // Startup recovery deletes the row before Npgsql starts replication.
            // Wait for client feedback so cancellation cannot overtake START_REPLICATION.
            await using var observer = await source.OpenConnectionAsync(timeout.Token);
            await using var feedback = new NpgsqlCommand($"SELECT EXISTS (SELECT 1 {SlotFeedback} AND r.reply_time IS NOT NULL)", observer);
            feedback.Parameters.AddWithValue("slot", Slot);
            await Until(async () => await feedback.ExecuteScalarAsync(timeout.Token) is true, timeout.Token);
        }
        finally
        {
            await StopAndWaitForSlotReleaseAsync(second, source);
        }
    }

    // Replication slot names are unique per server, which every test shares.
    private static string Slot => TestContext.Current!.Isolation.GetIsolatedName("orders");

    private static PostgreSqlChangeCaptureOptions Options(int batchSize = 3, bool retainSentMessages = false,
        TimeSpan idleCheckpointInterval = default)
    {
        return new()
        {
            Slot = new(Slot),
            Replication = new("orders", PgOutputProtocolVersion.V1, messages: idleCheckpointInterval != TimeSpan.Zero ? true : null),
            IdleCheckpointInterval = idleCheckpointInterval,
            BatchSize = batchSize,
            RetainSentMessages = retainSentMessages
        };
    }

    [Test]
    [Arguments("claim")]
    [Arguments("completion")]
    [Arguments("failure")]
    public async Task Database_failure_propagates_without_checkpoint_and_restart_recovers(string phase)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Provision(source, fixture.ConnectionString);
        var operation = phase == "completion" ? "DELETE" : "UPDATE";
        var condition = phase == "failure" ? "WHEN (NEW.attempts > OLD.attempts)" : "";
        await Sql(source, $"""
            CREATE FUNCTION fail_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'dispatch database failure'; END; $$;
            CREATE TRIGGER fail_dispatch BEFORE {operation} ON relayer_outbox FOR EACH ROW {condition} EXECUTE FUNCTION fail_dispatch();
            """);
        var transport = phase == "failure"
            ? new RecordingTransport((_, _) => throw new InvalidOperationException("Broker unavailable"))
            : new RecordingTransport();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        NpgsqlLogSequenceNumber position;

        using (var first = Worker(source, fixture.ConnectionString, transport))
        {
            await first.StartAsync(timeout.Token);

            try
            {
                await Streaming(source, timeout.Token);
                position = await Insert(source, Id(1));
                // Either the worker faults or it incorrectly acknowledges the failed transaction.
                // Cancel the losing observer before disposing the data source.
                using var observed = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token);
                var acknowledged = Acknowledged(source, position, observed.Token);
                await Task.WhenAny(first.ExecuteTask!, acknowledged).WaitAsync(timeout.Token);
                await observed.CancelAsync();

                try
                {
                    await acknowledged;
                }
                catch (OperationCanceledException) when (observed.IsCancellationRequested)
                {
                }

                await Assert.That(first.ExecuteTask!.IsFaulted).IsTrue();
                await Assert.That(async () => await first.ExecuteTask!).Throws<PostgresException>();
                await using var checkpoint = source.CreateCommand($"SELECT confirmed_flush_lsn < @position FROM pg_replication_slots WHERE slot_name = '{Slot}'");
                checkpoint.Parameters.AddWithValue("position", NpgsqlDbType.PgLsn, position);
                await Assert.That(await checkpoint.ExecuteScalarAsync(timeout.Token) is true).IsTrue();
                await Assert.That(await Count(source)).IsEqualTo(1L);
            }
            finally
            {
                await first.StopAsync(timeout.Token);
            }
        }

        await WaitForSlotReleaseAsync(source, timeout.Token);
        await Sql(source, "DROP TRIGGER fail_dispatch ON relayer_outbox");
        var replay = new RecordingTransport();
        using var second = Worker(source, fixture.ConnectionString, replay);
        await second.StartAsync(timeout.Token);

        try
        {
            await Acknowledged(source, position, timeout.Token);
            await Assert.That(await Count(source)).IsEqualTo(0L);
            await Assert.That(replay.Ids.SequenceEqual([Id(1)])).IsTrue();
        }
        finally
        {
            await second.StopAsync(timeout.Token);
        }
    }

    [Test]
    public async Task Non_transient_replication_failure_stops_host()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Provision(source, fixture.ConnectionString);
        var invalid = new NpgsqlConnectionStringBuilder(fixture.ConnectionString) { Password = "invalid" };
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddRelayerPostgreSqlChangeCapture("orders", source, () => new(invalid.ConnectionString), Options());
        using var host = builder.Build();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping.Register(() => stopped.TrySetResult());
        await host.StartAsync(timeout.Token);

        try
        {
            await stopped.Task.WaitAsync(timeout.Token);
            var worker = (PostgreSqlChangeCaptureWorker)host.Services.GetServices<IHostedService>().Single();
            var failure = await Assert.That(async () => await worker.ExecuteTask!).Throws<PostgresException>();
            await Assert.That(failure!.SqlState).IsEqualTo(PostgresErrorCodes.InvalidPassword);
        }
        finally
        {
#if NET11_0_OR_GREATER
            // Hosting 11 propagates the observed background-service fault from StopAsync.
            var failure = await Assert.That(async () => await host.StopAsync(timeout.Token)).Throws<PostgresException>();
            await Assert.That(failure!.SqlState).IsEqualTo(PostgresErrorCodes.InvalidPassword);
#else
            await host.StopAsync(timeout.Token);
#endif
        }
    }

    [Test]
    public async Task Invalidated_slot_faults_live_worker_and_prevents_startup()
    {
        // The idle timeout is server-wide and must not invalidate other tests' slots.
        await using var server = new PostgreSqlServer(new DockerCommand().RunAsync,
            failure => throw new InvalidOperationException("Could not stop the dedicated PostgreSQL server.", failure));
        await server.StartAsync();
        await using var source = NpgsqlDataSource.Create(server.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Provision(source, server.ConnectionString);
        await Insert(source, Id(1));
        var recovering = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishRecovery = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var transport = new RecordingTransport(async (_, token) =>
        {
            recovering.TrySetResult();
            await finishRecovery.Task.WaitAsync(token);
        });
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        using var worker = Worker(source, server.ConnectionString, transport);

        // Hold catch-up before START_REPLICATION, after the slot has passed startup validation.
        await worker.StartAsync(timeout.Token);
        await recovering.Task.WaitAsync(timeout.Token);
        await Sql(source, "ALTER SYSTEM SET idle_replication_slot_timeout = '1s'");
        await Sql(source, "SELECT pg_reload_conf()");
        await using var observer = await source.OpenConnectionAsync(timeout.Token);
        await using var ready = new NpgsqlCommand("""
            SELECT current_setting('idle_replication_slot_timeout') <> '0'
                AND inactive_since < clock_timestamp() - interval '1 second'
            FROM pg_replication_slots
            WHERE slot_name = @slot
            """, observer);
        ready.Parameters.AddWithValue("slot", Slot);
        await Until(async () => await ready.ExecuteScalarAsync(timeout.Token) is true, timeout.Token);
        await Sql(source, "CHECKPOINT");
        await using var invalidation = source.CreateCommand(
            $"SELECT invalidation_reason FROM pg_replication_slots WHERE slot_name = '{Slot}'");
        await Assert.That((string?)await invalidation.ExecuteScalarAsync(timeout.Token)).IsEqualTo("idle_timeout");
        finishRecovery.TrySetResult();

        var failure = await Assert.That(async () => await worker.ExecuteTask!.WaitAsync(timeout.Token)).Throws<InvalidOperationException>();
        await Assert.That(failure!.Message).Contains("idle_timeout");
        using var replacement = Worker(source, server.ConnectionString, new());
        var startup = await Assert.That(() => replacement.StartAsync(timeout.Token)).Throws<InvalidOperationException>();
        await Assert.That(startup!.Message).Contains("idle_timeout");
    }

    [Test]
    [Arguments(19_000L, 2)]
    [Arguments(20_000L, 2)]
    public async Task Transient_native_disconnect_reconnects_to_persistent_slot_and_captures_new_commits(long ticks, int milliseconds)
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Provision(source, fixture.ConnectionString);
        var transport = new RecordingTransport();
        var clock = new RecordingTimerProvider();
        using var logs = new LogCapture();
        using var loggers = LoggerFactory.Create(logging => logging.AddProvider(logs));
        var interval = TimeSpan.FromTicks(ticks);
        var expectedPeriod = TimeSpan.FromMilliseconds(milliseconds);
        using var worker = new PostgreSqlChangeCaptureWorker(source,
            // Keep Npgsql's feedback timer from breaking the connector while the reader observes
            // pg_terminate_backend (npgsql/npgsql#6700). Only the replacement needs to acknowledge WAL.
            () => new(fixture.ConnectionString)
            {
                WalReceiverStatusInterval = clock.ReconnectDelay.Task.IsCompleted
                    ? TimeSpan.FromMilliseconds(25)
                    : Timeout.InfiniteTimeSpan
            },
            new()
            {
                Slot = new(Slot),
                Replication = new("orders", PgOutputProtocolVersion.V1, messages: true),
                ReconnectDelay = interval,
                IdleCheckpointInterval = interval
            },
            [transport], loggers.CreateLogger<PostgreSqlChangeCaptureWorker>(), NullLogger<PostgreSqlMaintenanceWorker>.Instance,
            NullLogger<PostgreSqlDirectDispatcher>.Instance, timeProvider: clock);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await worker.StartAsync(timeout.Token);

        try
        {
            await Streaming(source, timeout.Token);
            await Assert.That(await clock.CheckpointPeriod.Task.WaitAsync(timeout.Token)).IsEqualTo(expectedPeriod);
            int previous;

            await using (var command = source.CreateCommand($"SELECT active_pid FROM pg_replication_slots WHERE slot_name = '{Slot}'"))
            {
                previous = (int)(await command.ExecuteScalarAsync(timeout.Token))!;
            }

            await using (var kill = source.CreateCommand("SELECT pg_terminate_backend(@pid)"))
            {
                kill.Parameters.AddWithValue("pid", previous);
                await kill.ExecuteScalarAsync(timeout.Token);
            }

            // Wait for the replacement stream so startup recovery cannot dispatch the new row.
            await Assert.That(await clock.ReconnectDelay.Task.WaitAsync(timeout.Token)).IsEqualTo(expectedPeriod);
            // The worker logs the failure before it starts the reconnect delay.
            var disconnect = logs.Take("Reconnecting").FirstOrDefault();
            await Assert.That(disconnect?.Level).IsEqualTo(LogLevel.Error);
            await Assert.That(disconnect?.Exception).IsAssignableTo<NpgsqlException>();
            await Streaming(source, timeout.Token);
            await using var current = source.CreateCommand($"SELECT active_pid FROM pg_replication_slots WHERE slot_name = '{Slot}'");
            await Assert.That((int)(await current.ExecuteScalarAsync(timeout.Token))!).IsNotEqualTo(previous);

            await Insert(source, Id(1));
            // Insert returns a pre-commit LSN that an idle checkpoint can already have acknowledged.
            await using var marker = source.CreateCommand("SELECT pg_logical_emit_message(true, 'reconnect-test', '')");
            var position = (NpgsqlLogSequenceNumber)(await marker.ExecuteScalarAsync(timeout.Token))!;
            await Acknowledged(source, position, timeout.Token);
            await Assert.That(transport.Ids.SequenceEqual([Id(1)])).IsTrue();
        }
        finally
        {
            await StopAndWaitForSlotReleaseAsync(worker, source);
        }
    }

    [Test]
    public async Task Connection_broken_while_a_message_is_held_reconnects_and_captures_later_commits()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Provision(source, fixture.ConnectionString);
        var pooled = new NpgsqlConnectionStringBuilder(fixture.ConnectionString) { Pooling = true, MaxPoolSize = 1 };
        await using var workerSource = NpgsqlDataSource.Create(pooled.ConnectionString);
        var sending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var transport = new RecordingTransport(async (_, token) =>
        {
            sending.TrySetResult();
            await release.Task.WaitAsync(token);
        });
        var clock = new RecordingTimerProvider();
        var connections = new ConcurrentQueue<LogicalReplicationConnection>();
        using var worker = new PostgreSqlChangeCaptureWorker(workerSource,
            () =>
            {
                // The test breaks the first connection itself. Only the replacement acknowledges WAL on a timer.
                var connection = new LogicalReplicationConnection(fixture.ConnectionString)
                {
                    WalReceiverStatusInterval = connections.IsEmpty ? Timeout.InfiniteTimeSpan : TimeSpan.FromMilliseconds(25)
                };
                connections.Enqueue(connection);
                return connection;
            },
            Options(), [transport], NullLogger<PostgreSqlChangeCaptureWorker>.Instance,
            NullLogger<PostgreSqlMaintenanceWorker>.Instance, NullLogger<PostgreSqlDirectDispatcher>.Instance, timeProvider: clock);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await worker.StartAsync(timeout.Token);

        try
        {
            await Streaming(source, timeout.Token);
            await InsertVisibleToWorker(source, workerSource, Id(1), timeout.Token);
            // Dispatch runs inside the read loop, so the reader holds the commit message until the send returns.
            await sending.Task.WaitAsync(timeout.Token);
            await Sql(source, $"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '{Slot}'");
            await WaitForSlotReleaseAsync(source, timeout.Token);
            await BreakByStatusUpdate(connections.Single(), timeout.Token);
            release.SetResult();

            // A faulted worker completes first and rethrows its failure here.
            await (await Task.WhenAny(worker.ExecuteTask!, clock.ReconnectDelay.Task).WaitAsync(timeout.Token));
            await Assert.That(clock.ReconnectDelay.Task.IsCompleted).IsTrue();

            // Wait for the replacement stream so startup recovery cannot dispatch the new row.
            await Streaming(source, timeout.Token);
            var position = await InsertVisibleToWorker(source, workerSource, Id(2), timeout.Token);
            await Acknowledged(source, position, timeout.Token);
            await Assert.That(transport.Ids.SequenceEqual([Id(1), Id(2)])).IsTrue();
            await Assert.That(connections.Count).IsEqualTo(2);
        }
        finally
        {
            release.TrySetResult();
            await StopAndWaitForSlotReleaseAsync(worker, source);
        }
    }

    [Test]
    public async Task Null_reference_while_dispatching_faults_worker()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await Provision(source, fixture.ConnectionString);
        var failure = new NullReferenceException("dispatch failure");
        var failing = false;
        var builder = new NpgsqlDataSourceBuilder(fixture.ConnectionString);
        // The source is unpooled, so every dispatch opens a physical connection.
        builder.UsePhysicalConnectionInitializer(static _ =>
        {
        },
            _ => Volatile.Read(ref failing) ? Task.FromException(failure) : Task.CompletedTask);
        await using var workerSource = builder.Build();
        using var worker = Worker(workerSource, fixture.ConnectionString, new RecordingTransport());
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await worker.StartAsync(timeout.Token);

        try
        {
            await Streaming(source, timeout.Token);
            Volatile.Write(ref failing, true);
            await Insert(source, Id(1));
            var error = await Assert.That(async () => await worker.ExecuteTask!.WaitAsync(timeout.Token)).Throws<NullReferenceException>();
            await Assert.That(error).IsSameReferenceAs(failure);
            await Assert.That(await Count(source)).IsEqualTo(1L);
        }
        finally
        {
            await worker.StopAsync(timeout.Token);
        }
    }

    // Logical decoding can deliver a commit before a SQL snapshot sees its rows. Holding the
    // worker's only SQL connection delays its dispatch pass until the commit is visible.
    private static async Task<NpgsqlLogSequenceNumber> InsertVisibleToWorker(NpgsqlDataSource source,
        NpgsqlDataSource workerSource, Guid id, CancellationToken token)
    {
        await using var held = await workerSource.OpenConnectionAsync(token);
        return await Insert(source, id);
    }

    // Npgsql logs a failed status update instead of throwing, then rejects the next one because the connection is broken.
    private static async Task BreakByStatusUpdate(LogicalReplicationConnection connection, CancellationToken token)
    {
        while (true)
        {
            token.ThrowIfCancellationRequested();

            try
            {
                await connection.SendStatusUpdate(token);
            }
            catch (InvalidOperationException)
            {
                return;
            }
        }
    }

    private sealed class RecordingTimerProvider : TimeProvider
    {
        internal TaskCompletionSource<TimeSpan> CheckpointPeriod
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource<TimeSpan> ReconnectDelay
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            if (period == Timeout.InfiniteTimeSpan)
            {
                ReconnectDelay.TrySetResult(dueTime);
            }
            else
            {
                CheckpointPeriod.TrySetResult(period);
            }

            return TimeProvider.System.CreateTimer(callback, state, dueTime, period);
        }
    }

    private static PostgreSqlChangeCaptureWorker Worker(NpgsqlDataSource source, string connectionString,
        RecordingTransport transport, bool retainSentMessages = false, TimeSpan idleCheckpointInterval = default)
    {
        return new(source, () => new(connectionString) { WalReceiverStatusInterval = TimeSpan.FromMilliseconds(25) },
            Options(retainSentMessages: retainSentMessages, idleCheckpointInterval: idleCheckpointInterval), [transport],
            NullLogger<PostgreSqlChangeCaptureWorker>.Instance, NullLogger<PostgreSqlMaintenanceWorker>.Instance,
            NullLogger<PostgreSqlDirectDispatcher>.Instance);
    }

    private static async Task Provision(NpgsqlDataSource source, string connectionString, string publish = "insert")
    {
        await Sql(source, $"CREATE PUBLICATION orders FOR TABLE relayer_outbox WITH (publish = '{publish}')");
        await using var connection = new LogicalReplicationConnection(connectionString);
        await connection.Open();
        await connection.CreatePgOutputReplicationSlot(Slot);
    }

    private static async Task<NpgsqlLogSequenceNumber> CommitInsertAfterIdleCheckpoint(NpgsqlDataSource source, CancellationToken token)
    {
        await using var writer = await source.OpenConnectionAsync(token);
        await using var transaction = await writer.BeginTransactionAsync(token);
        var insertEnd = await Insert(writer, transaction, Id(1));

        // Force a marker acknowledgement between the row write and the transaction commit.
        await Acknowledged(source, insertEnd, token);
        return await CommitAndGetEndAsync(writer, transaction, insertEnd, token);
    }

    private static async Task<NpgsqlLogSequenceNumber> CommitAndGetEndAsync(NpgsqlConnection writer,
        NpgsqlTransaction transaction, NpgsqlLogSequenceNumber insertEnd, CancellationToken token)
    {
        await using var transactionId = new NpgsqlCommand("SELECT pg_current_xact_id()::xid", writer, transaction);
        var xid = (uint)(await transactionId.ExecuteScalarAsync(token))!;
        await transaction.CommitAsync(token);

        // Read the exact end LSN of this transaction even when other sessions write WAL concurrently.
        await using var commit = new NpgsqlCommand("""
            SELECT end_lsn
            FROM pg_get_wal_records_info(@insert_end, pg_current_wal_flush_lsn())
            WHERE xid = @xid AND resource_manager = 'Transaction' AND record_type = 'COMMIT'
            """, writer);
        commit.Parameters.AddWithValue("insert_end", NpgsqlDbType.PgLsn, insertEnd);
        commit.Parameters.AddWithValue("xid", NpgsqlDbType.Xid, xid);
        return (NpgsqlLogSequenceNumber)(await commit.ExecuteScalarAsync(token))!;
    }

    private static async Task<NpgsqlLogSequenceNumber> Insert(NpgsqlDataSource source, Guid id,
        bool commit = true, int? lane = null, bool future = false)
    {
        await using var connection = await source.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        var position = await Insert(connection, transaction, id, lane, future);

        if (commit)
        {
            await transaction.CommitAsync();
        }

        return position;
    }

    private static async Task<NpgsqlLogSequenceNumber> Insert(NpgsqlConnection connection, NpgsqlTransaction transaction,
        Guid id, int? lane = null, bool future = false)
    {
        var headers = new ArrayBufferWriter<byte>();
        OutboxHeaderCodec.Write(headers, [new("ce_id", new(id.ToString()))]);
        await using var command = new NpgsqlCommand("INSERT INTO relayer_outbox (id, transport, destination, message_type, headers, body, created_at, lane, deliver_at) VALUES (@id, 'events', 'orders', 'order;v=1', @headers, @body, clock_timestamp(), @lane, @due); SELECT pg_current_wal_insert_lsn()", connection, transaction);
        command.Parameters.AddWithValue("id", id);
        command.Parameters.AddWithValue("headers", headers.WrittenMemory.ToArray());
        command.Parameters.AddWithValue("body", new byte[] { 7, 8, 9 });
        command.Parameters.Add(new NpgsqlParameter<int?>("lane", NpgsqlDbType.Integer) { TypedValue = lane });
        command.Parameters.Add(new NpgsqlParameter<DateTimeOffset?>("due", NpgsqlDbType.TimestampTz) { TypedValue = future ? DateTimeOffset.UtcNow.AddDays(1) : null });
        return (NpgsqlLogSequenceNumber)(await command.ExecuteScalarAsync())!;
    }

    private static async Task Streaming(NpgsqlDataSource source, CancellationToken token)
    {
        // These test sources are unpooled. Reuse one connection while polling rather
        // than repeatedly opening backend sessions alongside the parallel test suite.
        await using var connection = await source.OpenConnectionAsync(token);
        await using var command = new NpgsqlCommand($"SELECT EXISTS (SELECT 1 FROM pg_replication_slots s JOIN pg_stat_replication r ON r.pid = s.active_pid WHERE s.slot_name = '{Slot}' AND r.state = 'streaming')", connection);
        await Until(async () => (bool)(await command.ExecuteScalarAsync(token))!, token);
    }

    private static async Task StopAndWaitForSlotReleaseAsync(PostgreSqlChangeCaptureWorker worker, NpgsqlDataSource source)
    {
        // The scenario deadline can expire before BackgroundService finishes stopping.
        // PostgreSQL can still own the slot after the replication socket closes.
        using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await worker.StopAsync(cleanup.Token);
        await worker.ExecuteTask!.WaitAsync(cleanup.Token);
        await WaitForSlotReleaseAsync(source, cleanup.Token);
    }

    private static async Task WaitForSlotReleaseAsync(NpgsqlDataSource source, CancellationToken token)
    {
        await using var connection = await source.OpenConnectionAsync(token);
        await using var command = new NpgsqlCommand($"SELECT NOT active FROM pg_replication_slots WHERE slot_name = '{Slot}'", connection);
        await Until(async () => await command.ExecuteScalarAsync(token) is true, token);
    }

    private static async Task Acknowledged(NpgsqlDataSource source, NpgsqlLogSequenceNumber position, CancellationToken token,
        Func<string>? progress = null)
    {
        NpgsqlLogSequenceNumber? confirmed = null;

        try
        {
            await using var connection = await source.OpenConnectionAsync(token);
            await using var command = new NpgsqlCommand($"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = '{Slot}'", connection);

            while (true)
            {
                confirmed = await command.ExecuteScalarAsync(token) as NpgsqlLogSequenceNumber?;

                if (confirmed >= position)
                {
                    return;
                }

                // The test worker reports replication status every 25 ms.
                await Task.Delay(TimeSpan.FromMilliseconds(25), token);
            }
        }
        catch (OperationCanceledException error) when (token.IsCancellationRequested && progress is not null)
        {
            throw new TimeoutException($"Waiting for {position}, last confirmed LSN: {confirmed?.ToString() ?? "unknown"}. {progress()}", error);
        }
    }

    private static async Task Until(Func<Task<bool>> condition, CancellationToken token)
    {
        while (!await condition())
        {
            token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    private static Guid Id(int i)
    {
        return Guid.Parse($"01900000-0000-7000-8000-{i:D12}");
    }

    private static async Task Sql(NpgsqlDataSource source, string sql)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<long> Count(NpgsqlDataSource source)
    {
        await using var command = source.CreateCommand("SELECT count(*) FROM relayer_outbox");
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private sealed class ObservedHostStartup : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _started = new();
        private readonly TaskCompletionSource _observed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal bool IsStarted => _started.IsCancellationRequested;

        internal Task Observed => _observed.Task;

        public CancellationToken ApplicationStarted
        {
            get
            {
                _observed.TrySetResult();
                return _started.Token;
            }
        }

        public CancellationToken ApplicationStopping => CancellationToken.None;

        public CancellationToken ApplicationStopped => CancellationToken.None;

        internal void SignalStarted()
        {
            _started.Cancel();
        }

        public void StopApplication()
        {
        }

        public void Dispose()
        {
            _started.Dispose();
        }
    }

    private sealed class RecordingTransport(Func<OutgoingMessage, CancellationToken, ValueTask>? send = null) : ITransport
    {
        public string Name => "events";

        internal ConcurrentQueue<Guid> Ids
        {
            get;
        } = new();

        internal ConcurrentQueue<byte[]> Bodies
        {
            get;
        } = new();

        internal ConcurrentQueue<int> BatchSizes
        {
            get;
        } = new();

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                MaxBatchSize = 2
            };
        }

        public async ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Ids.Enqueue(Guid.Parse(message.Headers.Span[0].Value.ToString()));
            Bodies.Enqueue(message.Body.ToArray());

            if (send is not null)
            {
                await send(message, cancellationToken);
            }
        }

        public async ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            BatchSizes.Enqueue(messages.Length);

            for (var i = 0; i < messages.Length; i++)
            {
                await SendAsync(messages.Span[i], cancellationToken);
            }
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
