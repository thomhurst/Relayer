using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql.Tests;

[ClassDataSource<PostgreSqlLocalSessionFixture>(Shared = SharedType.PerTestSession)]
public class LocalTransportTests(PostgreSqlLocalSessionFixture server)
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task One_message_batch_persists_its_producer_context(bool createSpans)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        using var tracing = new MessageTracing(Options.Create(new TracingOptions { CreateSpansForBatches = createSpans }), []);
        await using ITransport transport = new PostgreSqlLocalTransport("local", source, new(), ["work"], tracing);
        var spans = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = candidate => ReferenceEquals(candidate, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Add,
        };
        ActivitySource.AddActivityListener(listener);
        using var request = new Activity("request").SetIdFormat(ActivityIdFormat.W3C).Start();
        var id = Guid.CreateVersion7();
        KeyValuePair<string, WireString>[] headers = [new("ce_id", new(id.ToString())), new("ce_type", new("local.work;v=1"))];
        OutgoingMessage[] messages = [new("work", new byte[] { 1 }, headers)];

        await transport.SendBatchAsync(messages, default);

        var rows = new OutboxRecord[1];
        var store = new PostgreSqlOutboxStore(source);
        await Assert.That(await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(1);
        await Assert.That(rows[0].Id).IsEqualTo(id);
        var traceParent = rows[0].Message.Headers.ToArray().Single(header => header.Key == "traceparent").Value.ToString();
        var producer = spans.Single(span => span.Kind == ActivityKind.Producer);
        await Assert.That(traceParent).IsEqualTo(producer.Id);
        await Assert.That(producer.ParentSpanId).IsEqualTo(request.SpanId);
        var send = spans.Single(span => span.DisplayName == "send work");
        await Assert.That(send.GetTagItem("messaging.batch.message_count")).IsEqualTo(1);
        await Assert.That(spans.Count).IsEqualTo(createSpans ? 2 : 1);

        if (createSpans)
        {
            await Assert.That(send.Links.Single().Context.SpanId).IsEqualTo(producer.SpanId);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Local_completion_commits_business_work_and_deletion_together(bool recovered)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        await using var provider = Provider(source);
        var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
        var measurements = new ConcurrentQueue<(string Name, Dictionary<string, object?> Tags)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, capture) =>
        {
            if (ReferenceEquals(instrument.Meter.Scope, instrumentation))
            {
                capture.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, _, tags, _) => measurements.Enqueue((instrument.Name, tags.ToArray().ToDictionary(pair => pair.Key, pair => pair.Value))));
        listener.SetMeasurementEventCallback<double>((instrument, _, tags, _) => measurements.Enqueue((instrument.Name, tags.ToArray().ToDictionary(pair => pair.Key, pair => pair.Value))));
        listener.Start();
        var starters = provider.GetServices<IHostedService>().ToArray();
        // Compose the consumer; drive the same dispatcher deterministically below.
        foreach (var starter in starters)
        {
            if (starter is not PostgreSqlDirectDispatcher)
            {
                await starter.StartAsync(default);
            }
        }

        var transport = provider.GetServices<ITransport>().Single();
        await Enqueue(provider, source, new(7), commit: true);
        var store = new PostgreSqlOutboxStore(source);
        var rows = new OutboxRecord[4];
        var count = await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
        using var worker = new PostgreSqlDirectDispatcher(source, new()
        {
            MaxDispatchAttempts = 1
        }, new(), [transport], provider.GetRequiredService<Microsoft.Extensions.Logging.ILogger<PostgreSqlDirectDispatcher>>());

        if (recovered)
        {
            await using var connection = await source.OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync();
            store.UseDispatchTransaction(connection, transaction);
            using var recovery = new PostgreSqlDirectDispatcher(source, new()
            {
                MaxDispatchAttempts = 1
            }, new(), [transport], provider.GetRequiredService<Microsoft.Extensions.Logging.ILogger<PostgreSqlDirectDispatcher>>(), store);
            await recovery.DispatchRecoveredAsync(rows.AsMemory(0, count), default, propagateDatabaseFailures: true);
            await Assert.That(await Count(source, "local_business")).IsEqualTo(0L);
            await Assert.That(await Count(source, "relayer_outbox")).IsEqualTo(1L);
            await transaction.CommitAsync();
        }
        else
        {
            await worker.DispatchRecoveredAsync(rows.AsMemory(0, count), default);
        }

        await Assert.That(await Count(source, "local_business")).IsEqualTo(1L);
        await Assert.That(await Count(source, "relayer_outbox")).IsEqualTo(0L);

        foreach (var metric in new[] { "messaging.client.consumed.messages", "messaging.process.duration", "relayer.critical_time" })
        {
            var measurement = measurements.Single(item => item.Name == metric);
            await Assert.That(measurement.Tags["messaging.system"]).IsEqualTo("postgresql");
            await Assert.That(measurement.Tags["messaging.destination.name"]).IsEqualTo("work");
            await Assert.That(measurement.Tags["messaging.operation.name"]).IsEqualTo("process");
        }
    }

    [Test]
    [Arguments(DispositionKind.Redeliver)]
    [Arguments(DispositionKind.DeadLetter)]
    public async Task Unsupported_settlement_throws_in_handler_and_allows_completion(DispositionKind kind)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        var caughtInHandler = false;
        await using var provider = Provider(source, afterWrite: context =>
        {
            var settlement = context.Features.GetRequired<ISettlementFeature>();

            try
            {
                if (kind == DispositionKind.Redeliver)
                {
                    settlement.Retry(TimeSpan.FromSeconds(1));
                }
                else
                {
                    settlement.DeadLetter("Rejected");
                }
            }
            catch (NotSupportedException)
            {
                caughtInHandler = true;
                settlement.Complete();
            }
        });

        foreach (var starter in provider.GetServices<IHostedService>())
        {
            if (starter is not PostgreSqlDirectDispatcher)
            {
                await starter.StartAsync(default);
            }
        }

        var transport = provider.GetServices<ITransport>().Single();
        await Enqueue(provider, source, new(7), commit: true);
        await Attempt(null, source, transport, provider);

        await Assert.That(caughtInHandler).IsTrue();
        await Assert.That(await Count(source, "local_business")).IsEqualTo(1L);
        await Assert.That(await Count(source, "relayer_outbox")).IsEqualTo(0L);
        await Assert.That(await Count(source, "relayer_outbox_dead")).IsEqualTo(0L);
    }

    [Test]
    public async Task Idle_maintenance_stops_without_waiting_for_sweep_interval()
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await using var transport = new PostgreSqlLocalTransport("local", source, new(), ["work"]);
        using var worker = new PostgreSqlMaintenanceWorker(source, new()
        {
            SweepInterval = TimeSpan.FromHours(1)
        },
            [transport], NullLogger<PostgreSqlMaintenanceWorker>.Instance);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await worker.StartAsync(deadline.Token);

        try
        {
            // Cleanup's committed lease proves the worker passed the stop check and reached its idle boundary.
            while (true)
            {
                await using var command = source.CreateCommand("SELECT count(*) FROM relayer_leases WHERE name = 'cleanup'");

                if ((long)(await command.ExecuteScalarAsync(deadline.Token))! == 1)
                {
                    break;
                }

                await Task.Yield();
            }

            using var stopDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await worker.StopAsync(stopDeadline.Token);
            await Assert.That(worker.ExecuteTask!.IsCompletedSuccessfully).IsTrue();
            await Assert.That(await Count(source, "relayer_leases")).IsEqualTo(0L);
        }
        finally
        {
            await worker.StopAsync(deadline.Token);
        }
    }

    [Test]
    public async Task Idle_ordered_dispatch_stops_without_waiting_for_poll_interval()
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await using var transport = new PostgreSqlLocalTransport("local", source, new(), ["work"]);
        var clock = new IdlePollClock();
        using var worker = new PostgreSqlOrderedDispatcher(source,
            new()
            {
                Lanes = 1,
                PollInterval = TimeSpan.FromMinutes(1),
                LeaseDuration = TimeSpan.FromMinutes(10)
            },
            [transport], NullLogger<PostgreSqlOrderedDispatcher>.Instance, clock);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await worker.StartAsync(deadline.Token);

        try
        {
            // The timer never fires: only shutdown cancellation can complete this idle wait.
            await clock.FirstPoll.Task.WaitAsync(deadline.Token);
            using var stopDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await worker.StopAsync(stopDeadline.Token);
            await Assert.That(worker.ExecuteTask!.IsCompletedSuccessfully).IsTrue();
            await Assert.That(await Count(source, "relayer_leases")).IsEqualTo(0L);
        }
        finally
        {
            await worker.StopAsync(deadline.Token);
        }
    }

    private sealed class IdlePollClock : TimeProvider
    {
        internal TaskCompletionSource FirstPoll
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            FirstPoll.TrySetResult();
            return new SilentTimer();
        }

        private sealed class SilentTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                return true;
            }

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync()
            {
                return ValueTask.CompletedTask;
            }
        }
    }

    [Test]
    [Arguments(-10, false)]
    [Arguments(-11, false)]
    [Arguments(10, false)]
    [Arguments(-10, true)]
    [Arguments(-11, true)]
    [Arguments(10, true)]
    public async Task Follow_up_sends_require_successful_handler_and_scope_disposal(int value, bool ordered)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        await using var provider = Provider(source, ordered, failureAction: FailureAction.Retry);

        foreach (var starter in provider.GetServices<IHostedService>())
        {
            if (starter is not PostgreSqlDirectDispatcher)
            {
                await starter.StartAsync(default);
            }
        }

        var transport = provider.GetServices<ITransport>().Single();
        await Enqueue(provider, source, new(value), true);
        await using var original = source.CreateCommand("SELECT id FROM relayer_outbox");
        var parentId = (Guid)(await original.ExecuteScalarAsync())!;

        if (ordered)
        {
            using var worker = new PostgreSqlOrderedDispatcher(source, new()
            {
                Lanes = 1,
                MaxDispatchAttempts = 1
            }, [transport], provider.GetRequiredService<ILogger<PostgreSqlOrderedDispatcher>>());
            await worker.DispatchLaneAsync(0, default);
        }
        else
        {
            var rows = new OutboxRecord[1];
            var count = await new PostgreSqlOutboxStore(source).ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
            using var worker = new PostgreSqlDirectDispatcher(source, new()
            {
                MaxDispatchAttempts = 1
            }, new(), [transport], provider.GetRequiredService<ILogger<PostgreSqlDirectDispatcher>>());
            await worker.DispatchRecoveredAsync(rows.AsMemory(0, count), default);
        }

        await Assert.That(await Count(source, "local_business")).IsEqualTo(value > 0 ? 1L : 0L);
        await Assert.That(await Count(source, "relayer_outbox_dead")).IsEqualTo(value < 0 ? 1L : 0L);
        // Failed attempts must not leave child rows, including sends made during scope disposal.
        await using var children = source.CreateCommand("SELECT count(*) FROM relayer_outbox WHERE id <> @parent");
        children.Parameters.AddWithValue("parent", parentId);
        await Assert.That((long)(await children.ExecuteScalarAsync())!).IsEqualTo(value > 0 ? 1L : 0L);
    }

    [Test]
    public async Task Enqueue_rollback_never_invokes_the_consumer()
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await using var provider = Provider(source);
        await Enqueue(provider, source, new(1), commit: false);
        await Assert.That(await Count(source, "relayer_outbox")).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failed_business_changes_roll_back_and_poison_does_not_block_other_keys(bool ordered)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        await using var provider = Provider(source, ordered, failureAction: FailureAction.Retry);

        foreach (var starter in provider.GetServices<IHostedService>())
        {
            if (starter is not PostgreSqlDirectDispatcher)
            {
                await starter.StartAsync(default);
            }
        }

        var transport = provider.GetServices<ITransport>().Single();
        await Enqueue(provider, source, new(-1), true);
        await Enqueue(provider, source, new(9), true);

        if (ordered)
        {
            var clock = new IdlePollClock();
            using var worker = new PostgreSqlOrderedDispatcher(source, new()
            {
                Lanes = 1,
                MaxDispatchAttempts = 1,
                PollInterval = TimeSpan.FromMinutes(1),
                LeaseDuration = TimeSpan.FromMinutes(10)
            }, [transport], provider.GetRequiredService<ILogger<PostgreSqlOrderedDispatcher>>(), clock);
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await worker.StartAsync(deadline.Token);

            try
            {
                // The first idle poll must follow the park and the healthy key's committed work.
                await clock.FirstPoll.Task.WaitAsync(deadline.Token);
                await Assert.That(await Count(source, "local_business")).IsEqualTo(1L);
            }
            finally
            {
                await worker.StopAsync(deadline.Token);
            }
        }
        else
        {
            var store = new PostgreSqlOutboxStore(source, new()
            {
                MaxDispatchAttempts = 1
            });
            var rows = new OutboxRecord[4];
            var count = await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
            using var worker = new PostgreSqlDirectDispatcher(source, new()
            {
                MaxDispatchAttempts = 1
            }, new(), [transport], provider.GetRequiredService<Microsoft.Extensions.Logging.ILogger<PostgreSqlDirectDispatcher>>());
            await worker.DispatchRecoveredAsync(rows.AsMemory(0, count), default);
        }

        await Assert.That(await Count(source, "local_business")).IsEqualTo(1L);
        await Assert.That(await Count(source, "relayer_outbox_dead")).IsEqualTo(1L);
        await using var check = source.CreateCommand("SELECT value FROM local_business");
        await Assert.That((int)(await check.ExecuteScalarAsync())!).IsEqualTo(9);
    }

    [Test]
    [Arguments(false, FailureAction.Retry)]
    [Arguments(true, FailureAction.Retry)]
    [Arguments(false, FailureAction.Discard)]
    [Arguments(true, FailureAction.Discard)]
    public async Task Handler_failure_is_logged_at_error_once(bool ordered, FailureAction action)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        var logs = new ErrorLogs();
        await using var provider = Provider(source, ordered, failureAction: action, logs: logs);

        foreach (var starter in provider.GetServices<IHostedService>())
        {
            if (starter is not PostgreSqlDirectDispatcher)
            {
                await starter.StartAsync(default);
            }
        }

        var transport = provider.GetServices<ITransport>().Single();
        await Enqueue(provider, source, new(-1), true);
        using var worker = OrderedWorker(ordered, source, transport, provider);
        await Attempt(worker, source, transport, provider);
        await Assert.That(await Count(source, "relayer_outbox_dead")).IsEqualTo(action == FailureAction.Retry ? 1L : 0L);
        await Assert.That(await Count(source, "relayer_outbox WHERE status = 'pending'")).IsEqualTo(0L);
        await Assert.That(logs.Errors).Count().IsEqualTo(1);
        await Assert.That(logs.Errors.Single()).StartsWith("Message processing failed.");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Consumer_retry_schedule_delays_attempts_and_overrides_the_store_attempt_limit(bool ordered)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }
        // The store budget is one attempt; the consumer's schedule allows three.
        await using var provider = Provider(source, ordered, failureAction: FailureAction.Retry, consumerOptions: options =>
        {
            options.RedeliveryDelays = [TimeSpan.FromMinutes(1), TimeSpan.FromHours(1)];
            options.MaxAttempts = 3;
        });

        foreach (var starter in provider.GetServices<IHostedService>())
        {
            if (starter is not PostgreSqlDirectDispatcher)
            {
                await starter.StartAsync(default);
            }
        }

        var transport = provider.GetServices<ITransport>().Single();
        await Enqueue(provider, source, new(-1), true);
        using var worker = OrderedWorker(ordered, source, transport, provider);

        var attempt = await Attempt(worker, source, transport, provider);
        await Assert.That(await Pending(source, attempt, TimeSpan.FromMinutes(1))).IsEqualTo((1, true, true));
        attempt = await Attempt(worker, source, transport, provider);
        await Assert.That(await Pending(source, attempt, TimeSpan.FromHours(1))).IsEqualTo((2, true, true));
        await Attempt(worker, source, transport, provider);
        // The last attempt poisons: unordered rows move to the dead table, ordered keys park.
        await Assert.That(await Count(source, "relayer_outbox_dead")).IsEqualTo(1L);
        await Assert.That(await Count(source, "relayer_outbox WHERE status = 'pending'")).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Consumer_retry_schedule_rounds_up_to_PostgreSql_interval_precision(bool ordered)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        var settings = new NpgsqlConnectionStringBuilder(database.ConnectionString)
        {
            SearchPath = "public, pg_catalog",
            Timezone = "Europe/London"
        };
        await using var source = NpgsqlDataSource.Create(settings.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        // Freeze the database clock before a DST transition. A 24-hour interval and a calendar day then differ.
        await using (var command = source.CreateCommand("""
            CREATE TABLE local_business (value integer PRIMARY KEY);
            CREATE FUNCTION public.clock_timestamp() RETURNS timestamptz
            LANGUAGE sql IMMUTABLE AS $$ SELECT timestamptz '2026-03-28 12:00:00+00' $$;
            """))
        {
            await command.ExecuteNonQueryAsync();
        }

        (TimeSpan Delay, string Interval)[] schedule =
        [
            (TimeSpan.FromTicks(9), "1 microsecond"),
            (TimeSpan.Zero, "0 seconds"),
            (TimeSpan.FromTicks(TimeSpan.TicksPerMicrosecond), "1 microsecond"),
            (TimeSpan.FromTicks(TimeSpan.TicksPerDay - 1), "24 hours"),
            (TimeSpan.FromDays(1), "1 day"),
            (TimeSpan.MaxValue, "10675199 days 02:48:05.477581")
        ];
        await using var provider = Provider(source, ordered, failureAction: FailureAction.Retry, consumerOptions: options =>
        {
            options.RedeliveryDelays = Array.ConvertAll(schedule, static entry => entry.Delay);
            options.MaxAttempts = schedule.Length + 1;
        });

        foreach (var starter in provider.GetServices<IHostedService>())
        {
            if (starter is not PostgreSqlDirectDispatcher)
            {
                await starter.StartAsync(default);
            }
        }

        var transport = provider.GetServices<ITransport>().Single();
        await Enqueue(provider, source, new(-1), true);
        using var worker = OrderedWorker(ordered, source, transport, provider);
        await using var deadline = source.CreateCommand("""
            SELECT deliver_at = public.clock_timestamp() + CAST(@expected AS interval)
            FROM relayer_outbox
            """);
        var expected = deadline.Parameters.AddWithValue("expected", "");

        foreach (var (_, interval) in schedule)
        {
            await Attempt(worker, source, transport, provider);
            expected.Value = interval;
            await Assert.That(await deadline.ExecuteScalarAsync() is true).IsTrue()
                .Because($"The persisted delay should be {interval}.");
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Consumer_without_attempt_limit_never_poisons_retryable_failures(bool ordered)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        await using var provider = Provider(source, ordered, failureAction: FailureAction.Retry, consumerOptions: options => options.MaxAttempts = int.MaxValue);

        foreach (var starter in provider.GetServices<IHostedService>())
        {
            if (starter is not PostgreSqlDirectDispatcher)
            {
                await starter.StartAsync(default);
            }
        }

        var transport = provider.GetServices<ITransport>().Single();
        await Enqueue(provider, source, new(-1), true);
        using var worker = OrderedWorker(ordered, source, transport, provider);

        for (var attempt = 1; attempt <= 3; attempt++)
        {
            var window = await Attempt(worker, source, transport, provider);
            // Without delays the row is due again at once.
            await Assert.That(await Pending(source, window, TimeSpan.Zero)).IsEqualTo((attempt, true, true));
        }

        await Assert.That(await Count(source, "relayer_outbox_dead")).IsEqualTo(0L);
    }

    [Test]
    public async Task Negative_consumer_redelivery_delay_fails_startup()
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await using var provider = Provider(source, consumerOptions: options => options.RedeliveryDelays = [TimeSpan.FromSeconds(-1)]);
        await Assert.That(async () =>
        {
            foreach (var starter in provider.GetServices<IHostedService>())
            {
                if (starter is not PostgreSqlDirectDispatcher)
                {
                    await starter.StartAsync(default);
                }
            }
        }).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    [Arguments(0)]
    [Arguments(-1)]
    public async Task Non_positive_consumer_attempt_limit_fails_startup(int maxAttempts)
    {
        await using var source = NpgsqlDataSource.Create("Host=unused");
        await using var provider = Provider(source, consumerOptions: options => options.MaxAttempts = maxAttempts);
        await Assert.That(async () =>
        {
            foreach (var starter in provider.GetServices<IHostedService>())
            {
                if (starter is not PostgreSqlDirectDispatcher)
                {
                    await starter.StartAsync(default);
                }
            }
        }).Throws<ArgumentOutOfRangeException>().WithMessageContaining("PostgreSQL local consumer 'work': MaxAttempts must be positive.");
    }

    private static PostgreSqlOrderedDispatcher? OrderedWorker(bool ordered, NpgsqlDataSource source, ITransport transport, ServiceProvider provider)
    {
        return ordered ? new(source, new()
        {
            Lanes = 1,
            MaxDispatchAttempts = 1
        }, [transport], provider.GetRequiredService<ILogger<PostgreSqlOrderedDispatcher>>()) : null;
    }

    // Returns the database clock before and after the attempt; any failure is recorded between the two.
    internal static async Task<(DateTime Start, DateTime End)> Attempt(PostgreSqlOrderedDispatcher? ordered, NpgsqlDataSource source, ITransport transport, ServiceProvider provider)
    {
        // Make a delayed row due; the delay itself is asserted from the row before this runs.
        await using (var due = source.CreateCommand("UPDATE relayer_outbox SET deliver_at = NULL"))
        {
            await due.ExecuteNonQueryAsync();
        }

        var start = await DatabaseNow(source);
        // One ordered worker keeps its lane lease across attempts.
        if (ordered is not null)
        {
            await ordered.DispatchLaneAsync(0, default);
        }
        else
        {
            var rows = new OutboxRecord[1];
            var count = await new PostgreSqlOutboxStore(source, new()
            {
                MaxDispatchAttempts = 1
            }).ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
            using var worker = new PostgreSqlDirectDispatcher(source, new()
            {
                MaxDispatchAttempts = 1
            }, new(), [transport], provider.GetRequiredService<ILogger<PostgreSqlDirectDispatcher>>());
            await worker.DispatchRecoveredAsync(rows.AsMemory(0, count), default);
        }

        return (start, await DatabaseNow(source));
    }

    private static async Task<DateTime> DatabaseNow(NpgsqlDataSource source)
    {
        await using var command = source.CreateCommand("SELECT clock_timestamp()");
        return (DateTime)(await command.ExecuteScalarAsync())!;
    }

    // Attempts, whether the row is still pending, and whether it is due `delay` after a failure inside `attempt`.
    private static async Task<(int Attempts, bool Pending, bool DueAfterDelay)> Pending(NpgsqlDataSource source, (DateTime Start, DateTime End) attempt, TimeSpan delay)
    {
        await using var command = source.CreateCommand("SELECT attempts, status = 'pending', deliver_at BETWEEN @start + @delay AND @end + @delay FROM relayer_outbox");
        command.Parameters.AddWithValue("start", attempt.Start);
        command.Parameters.AddWithValue("end", attempt.End);
        command.Parameters.AddWithValue("delay", delay);
        await using var reader = await command.ExecuteReaderAsync();

        if (!await reader.ReadAsync())
        {
            throw new InvalidOperationException("The row is no longer in the outbox.");
        }

        return (reader.GetInt32(0), reader.GetBoolean(1), reader.GetBoolean(2));
    }

    [Test]
    public async Task Killed_consumer_rolls_back_business_work_and_another_process_completes_once()
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        await using var provider = Provider(source);
        await Enqueue(provider, source, new(42), true);

        using (var killed = StartProbe(database.ConnectionString, "block"))
        {
            var errors = killed.StandardError.ReadToEndAsync();

            try
            {
                var signal = await killed.StandardOutput.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(30));

                if (signal != "LOCAL_BUSINESS_WRITTEN")
                {
                    if (!killed.HasExited)
                    {
                        killed.Kill(entireProcessTree: true);
                    }

                    await killed.WaitForExitAsync();
                    throw new InvalidOperationException($"Local crash probe did not enter handler: {signal}; {await errors}");
                }

                killed.Kill(entireProcessTree: true);
                await killed.WaitForExitAsync();
            }
            finally
            {
                if (!killed.HasExited)
                {
                    killed.Kill(entireProcessTree: true);
                    await killed.WaitForExitAsync();
                }
            }
        }

        await Assert.That(await Count(source, "local_business")).IsEqualTo(0L);
        await Assert.That(await Count(source, "relayer_outbox")).IsEqualTo(1L);

        await using (var expire = source.CreateCommand("UPDATE relayer_outbox SET claim_expires_at = clock_timestamp() - interval '1 second' WHERE claim_token IS NOT NULL; UPDATE relayer_leases SET expires_at = clock_timestamp() - interval '1 second'"))
        {
            await expire.ExecuteNonQueryAsync();
        }

        using var recovered = StartProbe(database.ConnectionString, "complete");
        var recoveredErrors = recovered.StandardError.ReadToEndAsync();

        try
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(40));
            var output = recovered.StandardOutput.ReadToEndAsync(deadline.Token);
            await recovered.WaitForExitAsync(deadline.Token);
            await Assert.That(recovered.ExitCode).IsEqualTo(0);
            await Assert.That((await output).Contains("LOCAL_COMPLETED", StringComparison.Ordinal)).IsTrue();
            await Assert.That(await Count(source, "local_business")).IsEqualTo(1L);
            await Assert.That(await Count(source, "relayer_outbox")).IsEqualTo(0L);
        }
        catch (Exception error)
        {
            if (!recovered.HasExited)
            {
                recovered.Kill(entireProcessTree: true);
                await recovered.WaitForExitAsync();
            }

            error.Data["ProbeError"] = await recoveredErrors;
            throw;
        }
        finally
        {
            if (!recovered.HasExited)
            {
                recovered.Kill(entireProcessTree: true);
                await recovered.WaitForExitAsync();
            }
        }
    }

    private static System.Diagnostics.Process StartProbe(string connectionString, string mode)
    {
        var start = new System.Diagnostics.ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true, CreateNoWindow = true };
        start.ArgumentList.Add("exec");
        start.ArgumentList.Add("--runtimeconfig");
        start.ArgumentList.Add(Path.ChangeExtension(typeof(LocalTransportTests).Assembly.Location, ".runtimeconfig.json"));
        start.ArgumentList.Add("--depsfile");
        start.ArgumentList.Add(Path.ChangeExtension(typeof(LocalTransportTests).Assembly.Location, ".deps.json"));
        start.ArgumentList.Add(typeof(CrashProbeMarker).Assembly.Location);
        start.ArgumentList.Add("local");
        start.ArgumentList.Add(connectionString);
        start.ArgumentList.Add(mode);
        return System.Diagnostics.Process.Start(start)!;
    }

    [Test]
    public async Task Native_outbox_commit_hands_off_to_the_shared_direct_worker()
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        await using var provider = Provider(source, directHandoff: true);
        var services = provider.GetServices<IHostedService>().ToArray();

        foreach (var service in services)
        {
            await service.StartAsync(default);
        }

        try
        {
            await Enqueue(provider, source, new(77), true);
            // Stop drains the handoff queue: no sleeps or recovery polls make this test pass.
            await provider.GetRequiredKeyedService<PostgreSqlDirectDispatcher>("local").StopAsync(default);
            await Assert.That(await Count(source, "local_business")).IsEqualTo(1L);
            await Assert.That(await Count(source, "relayer_outbox")).IsEqualTo(0L);
        }
        finally
        {
            for (var index = services.Length - 1; index >= 0; index--)
            {
                await services[index].StopAsync(default);
            }
        }
    }

    [Test]
    [Arguments("expired")]
    [Arguments("stale")]
    public async Task Lost_claim_rolls_back_handler_business_work(string kind)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        await using var provider = Provider(source);

        foreach (var service in provider.GetServices<IHostedService>())
        {
            if (service is not PostgreSqlDirectDispatcher)
            {
                await service.StartAsync(default);
            }
        }

        await Enqueue(provider, source, new(kind == "expired" ? -2 : -3), true);
        var store = new PostgreSqlOutboxStore(source);
        var rows = new OutboxRecord[1];
        await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
        using var worker = new PostgreSqlDirectDispatcher(source, new()
        {
            MaxDispatchAttempts = 1
        }, new(), provider.GetServices<ITransport>(), provider.GetRequiredService<ILogger<PostgreSqlDirectDispatcher>>());
        await worker.DispatchRecoveredAsync(rows, default);
        await Assert.That(await Count(source, "local_business")).IsEqualTo(0L);
        await Assert.That(await Count(source, "relayer_outbox")).IsEqualTo(1L);
        await Assert.That(await Count(source, "relayer_outbox_dead")).IsEqualTo(0L);
    }

    [Test]
    public async Task Unsupported_envelopes_batch_handlers_and_missing_consumers_fail_at_startup()
    {
        await using var source = NpgsqlDataSource.Create("Host=unused");

        foreach (var kind in new[] { "raw", "batch", "missing", "failure" })
        {
            var services = new ServiceCollection().AddLogging();
            services.AddRelayer(builder =>
            {
                builder.AddMessageTypesFromThisAssembly();
                builder.PostgreSqlLocal("local", source, transport =>
                {
                    transport.Send<LocalWork>("work", route =>
                    {
                        if (kind == "raw")
                        {
                            route.SendOptions = new()
                            {
                                EnvelopeMode = MessageEnvelopeMode.Raw
                            };
                        }
                    });

                    if (kind != "missing")
                    {
                        transport.Consume("work", consumer =>
                        {
                            consumer.Handler<LocalHandler>();

                            if (kind == "batch")
                            {
                                consumer.Batch(2, TimeSpan.FromSeconds(1));
                            }

                            if (kind == "failure")
                            {
                                consumer.Failures(FailureOptions.None);
                            }
                        });
                    }
                });
            });
            services.AddSingleton(source);
            services.AddScoped<FailingCleanup>();
            services.AddRelayerPostgreSqlDirectDispatch("local", source);
            await using var provider = services.BuildServiceProvider();
            await Assert.ThrowsAsync<Exception>(async () =>
            {
                foreach (var service in provider.GetServices<IHostedService>())
                {
                    if (service is not PostgreSqlDirectDispatcher)
                    {
                        await service.StartAsync(default);
                    }
                }
            });
        }
    }

    [Test]
    [Arguments(false, FailureAction.Discard)]
    [Arguments(true, FailureAction.Discard)]
    [Arguments(false, FailureAction.DeadLetter)]
    [Arguments(true, FailureAction.DeadLetter)]
    public async Task Failure_classifier_discard_and_permanent_failure_roll_back_business_changes(bool ordered, FailureAction action)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        await using var provider = Provider(source, ordered, maxAttempts: 10, failureAction: action);

        foreach (var service in provider.GetServices<IHostedService>())
        {
            if (service is not PostgreSqlDirectDispatcher)
            {
                await service.StartAsync(default);
            }
        }

        await Enqueue(provider, source, new(-1), true);

        if (ordered)
        {
            using var worker = new PostgreSqlOrderedDispatcher(source, new()
            {
                Lanes = 1,
                MaxDispatchAttempts = 10
            }, provider.GetServices<ITransport>(), provider.GetRequiredService<ILogger<PostgreSqlOrderedDispatcher>>());
            await worker.DispatchLaneAsync(0, default);
        }
        else
        {
            var rows = new OutboxRecord[1];
            await new PostgreSqlOutboxStore(source).ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
            using var worker = new PostgreSqlDirectDispatcher(source, new(), new(), provider.GetServices<ITransport>(), provider.GetRequiredService<ILogger<PostgreSqlDirectDispatcher>>());
            await worker.DispatchRecoveredAsync(rows, default);
        }

        await Assert.That(await Count(source, "local_business")).IsEqualTo(0L);
        await Assert.That(await Count(source, "relayer_outbox_dead")).IsEqualTo(action == FailureAction.DeadLetter ? 1L : 0L);
        await Assert.That(await Count(source, "relayer_outbox")).IsEqualTo(action == FailureAction.DeadLetter && ordered ? 1L : 0L);
    }

    private sealed class FixedClassifier(FailureAction action) : IFailureClassifier
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            return action;
        }
    }

    [Test]
    public async Task Admission_bounds_attempts_without_claiming_or_queueing_work()
    {
        await using var source = NpgsqlDataSource.Create("Host=unused");
        await using var transport = new PostgreSqlLocalTransport("local", source, new(), ["work"]);
        transport.Register("work", static (_, _) => new(Disposition.SettledByHandler), concurrency: 2);
        var first = transport.TryEnter("work");
        var second = transport.TryEnter("work");
        await Assert.That(first is not null && second is not null).IsTrue();
        await Assert.That(transport.TryEnter("work") is null).IsTrue();
        first!.Exit();
        var replacement = transport.TryEnter("work");
        await Assert.That(replacement is not null).IsTrue();
        replacement!.Exit();
        second!.Exit();
    }

    [Test]
    public async Task Concurrent_send_waves_beyond_initial_capacity_keep_rows_distinct()
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        var connectionString = new NpgsqlConnectionStringBuilder(database.ConnectionString) { MaxPoolSize = 1 }.ConnectionString;
        await using var source = NpgsqlDataSource.Create(connectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        await using var transport = new PostgreSqlLocalTransport("local", source, new(), ["work"]);
        const int Concurrency = 33;

        for (var wave = 0; wave < 2; wave++)
        {
            // Holding the only native connection forces every send to rent its own state
            // before any of them can finish; there is no scheduler timing assumption.
            var blocker = await source.OpenConnectionAsync();
            var sends = new Task[Concurrency];

            try
            {
                for (var i = 0; i < Concurrency; i++)
                {
                    KeyValuePair<string, WireString>[] headers = [new("ce_id", new(Guid.CreateVersion7().ToString())), new("ce_type", new("local.work;v=1"))];
                    sends[i] = transport.SendAsync(new("work", new byte[] { (byte)(wave * Concurrency + i) }, headers), default).AsTask();
                }
            }
            finally
            {
                await blocker.DisposeAsync();
            }

            await Task.WhenAll(sends);
        }

        await using var check = source.CreateCommand("SELECT count(DISTINCT body) FROM relayer_outbox");
        await Assert.That((long)(await check.ExecuteScalarAsync())!).IsEqualTo(2L * Concurrency);
    }

    [Test]
    public async Task Completion_saturation_reuses_stores_after_all_borrowed_deliveries_finish()
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await using var transport = new PostgreSqlLocalTransport("local", source, new(), ["work"]);
        const int Concurrency = 65;
        var stores = new HashSet<PostgreSqlOutboxStore>();
        var firstWave = new HashSet<PostgreSqlOutboxStore>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var count = 0;
        transport.Register("work", async (delivery, _) =>
        {
            lock (stores)
            {
                if (!stores.Add(delivery.CompletionStore))
                {
                    throw new InvalidOperationException("A live completion store was shared.");
                }

                if (++count == Concurrency)
                {
                    entered.SetResult();
                }
            }

            await release.Task;
            return Disposition.SettledByHandler;
        }, Concurrency);

        for (var wave = 0; wave < 2; wave++)
        {
            var attempts = new Task[Concurrency];

            for (var i = 0; i < Concurrency; i++)
            {
                attempts[i] = transport.ConsumeAsync(new("work", default), new(Guid.CreateVersion7(), Guid.NewGuid()), 1, null, default).AsTask();
            }

            try
            {
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                release.TrySetResult();
                await Task.WhenAll(attempts);
            }

            if (wave == 0)
            {
                firstWave.UnionWith(stores);
            }
            else
            {
                await Assert.That(stores.SetEquals(firstWave)).IsTrue();
            }

            stores.Clear();
            count = 0;
            release = new(TaskCreationOptions.RunContinuationsAsynchronously);
            entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }

    internal static ServiceProvider Provider(NpgsqlDataSource source, bool ordered = false, bool directHandoff = false, int maxAttempts = 1, FailureAction? failureAction = null,
        Action<PostgreSqlLocalConsumerOptions>? consumerOptions = null, ILoggerProvider? logs = null, int concurrency = 1,
        Action<MessageContext>? afterWrite = null)
    {
        var services = new ServiceCollection().AddLogging(logging =>
        {
            logging.AddConsole();

            if (logs is not null)
            {
                logging.AddProvider(logs);
            }
        });
        services.AddSingleton(source);
        services.AddScoped<FailingCleanup>();
        services.AddSingleton<LocalAtLeastOnceTests.Probe>();

        if (afterWrite is not null)
        {
            services.AddSingleton(afterWrite);
        }

        if (failureAction is { } action)
        {
            services.AddSingleton<IFailureClassifier>(new FixedClassifier(action));
        }

        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.PostgreSqlLocal("local", source, transport =>
            {
                transport.Send<LocalWork>("work", route =>
                {
                    if (ordered)
                    {
                        route.OrderingKey(message => message.Value.ToString());
                    }
                });
                transport.Consume("work", consumer =>
                {
                    consumerOptions?.Invoke(consumer.Options);
                    consumer.Concurrency(concurrency);
                    consumer.Handler<LocalHandler>();
                });
            }, new()
            {
                Lanes = 1,
                MaxDispatchAttempts = maxAttempts
            });
        });

        if (directHandoff)
        {
            services.AddRelayerPostgreSqlOutbox("local", new()
            {
                Lanes = 1,
                MaxDispatchAttempts = maxAttempts
            });
        }
        else
        {
            services.AddRelayerPostgreSqlOutbox(new PostgreSqlOutboxOptions() { Lanes = 1, MaxDispatchAttempts = maxAttempts });
        }

        services.AddRelayerPostgreSqlDirectDispatch("local", source, new PostgreSqlOutboxOptions() { MaxDispatchAttempts = maxAttempts });
        return services.BuildServiceProvider();
    }

    internal static async Task Enqueue(ServiceProvider provider, NpgsqlDataSource source, LocalWork message, bool commit)
    {
        await using var scope = provider.CreateAsyncScope();
        var outbox = scope.ServiceProvider.GetRequiredService<PostgreSqlOutbox>();
        await using var transaction = await outbox.BeginTransactionAsync(source);
        await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(message);

        if (commit)
        {
            await transaction.CommitAsync();
        }
        else
        {
            await transaction.RollbackAsync();
        }
    }

    internal static async Task<long> Count(NpgsqlDataSource source, string table, CancellationToken cancellationToken = default)
    {
        await using var command = source.CreateCommand("SELECT count(*) FROM " + table);
        return (long)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private sealed class ErrorLogs : ILoggerProvider, ILogger
    {
        internal ConcurrentQueue<string> Errors
        {
            get;
        } = new();

        public ILogger CreateLogger(string categoryName)
        {
            return this;
        }

        public void Dispose()
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull
        {
            return null;
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return true;
        }

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Error)
            {
                Errors.Enqueue(formatter(state, exception));
            }
        }
    }

    public sealed class FailingCleanup(ISender sender) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await sender.SendWithoutOutboxAsync(new LocalWork(2000));
            throw new InvalidOperationException("scope cleanup failed");
        }
    }

    [Message("local.work")]
    public sealed record LocalWork(int Value);

    public sealed class LocalHandler(NpgsqlDataSource source, ISender sender, Action<MessageContext>? afterWrite = null) : IHandler<LocalWork>
    {
        public async ValueTask HandleAsync(LocalWork message, MessageContext context, CancellationToken cancellationToken)
        {
            var delivery = context.Features.GetRequired<NativeMessage<PostgreSqlLocalDelivery>>().Message;
            // At-least-once consumers have no delivery transaction and write through their own connection.
            if (delivery.OpenTransaction is null)
            {
                await context.Services.GetRequiredService<LocalAtLeastOnceTests.Probe>().ObserveAsync(source, message.Value, delivery, cancellationToken);
            }

            await using var own = delivery.OpenTransaction is null ? await source.OpenConnectionAsync(cancellationToken) : null;
            await using var command = new NpgsqlCommand("INSERT INTO local_business VALUES (@value)", own ?? delivery.Transaction.Connection, delivery.OpenTransaction);
            command.Parameters.AddWithValue("value", message.Value);
            await command.ExecuteNonQueryAsync(context.CancellationToken);
            afterWrite?.Invoke(context);

            if (message.Value is 10 or -10 or -11)
            {
                await sender.SendWithoutOutboxAsync(new LocalWork(1000), cancellationToken);

                if (message.Value == -11)
                {
                    context.Services.GetRequiredService<FailingCleanup>();
                }
            }

            if (message.Value is -2 or -3)
            {
                await using var fence = source.CreateCommand(message.Value == -2
                    ? "UPDATE relayer_outbox SET claim_expires_at = clock_timestamp() WHERE id = @id"
                    : "UPDATE relayer_outbox SET claim_token = @token WHERE id = @id");
                fence.Parameters.AddWithValue("id", delivery.Claim.MessageId);

                if (message.Value == -3)
                {
                    fence.Parameters.AddWithValue("token", Guid.NewGuid());
                }

                await fence.ExecuteNonQueryAsync(cancellationToken);
            }
            else if (message.Value < 0 && message.Value != -11)
            {
                throw new InvalidOperationException("poison");
            }
        }
    }
}
