using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics.Metrics;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer.Tests;

[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public sealed class OrderedDispatchTests(SqlServerFixture database)
{
    [Test]
    public async Task Probe_returns_only_assigned_due_heads_and_tracks_assignment_changes()
    {
        var data = new StoreData(database);
        await data.Create();
        using var lane = new SqlServerOrderedLane(database.ConnectionString, data.Options, TimeSpan.FromSeconds(30), 2);
        var now = DateTimeOffset.UtcNow;
        await data.Insert(Id(1), now, 0);
        await data.Insert(Id(2), now, 1, deliverAt: now.AddHours(1));
        await data.Insert(Id(3), now, 1);
        await data.Insert(Id(4), now, 2, expires: now.AddHours(1));
        await data.Insert(Id(5), now, 4);
        await data.Insert(Id(6), now, 5);
        bool[] assigned = [true, true, true, true, false, true];
        var ready = new bool[assigned.Length];

        await lane.FindReadyAsync(assigned, ready, default);
        await Assert.That(ready.SequenceEqual([true, false, false, false, false, true])).IsTrue();

        assigned[0] = false;
        assigned[4] = true;
        await lane.FindReadyAsync(assigned, ready, default);
        await Assert.That(ready.SequenceEqual([false, false, false, false, true, true])).IsTrue();

        Array.Clear(assigned);
        await lane.FindReadyAsync(assigned, ready, default);
        await Assert.That(ready.Contains(true)).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Hosted_worker_leaves_due_row_pending_until_startup(bool stopBeforeStartup)
    {
        var data = new StoreData(database);
        await data.Create();
        await data.Insert(Id(1), DateTimeOffset.UtcNow.AddMinutes(-1), 0, orderedHeaders: true);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var startup = new ObservedHostStartup();
        var earlySend = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var delivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var transport = new RecordingTransport((_, _) =>
        {
            if (!startup.IsStarted)
            {
                earlySend.TrySetResult();
                throw new InvalidOperationException("The transport is still starting.");
            }

            delivered.TrySetResult();
            return ValueTask.CompletedTask;
        });
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton<IHostApplicationLifetime>(startup);
        services.AddSingleton<ITransport>(transport);
        services.AddRelayerSqlServerOrderedDispatch("orders", database.ConnectionString, Options(data, maxAttempts: 1));
        await using var provider = services.BuildServiceProvider();
        var worker = (BackgroundService)provider.GetRequiredService<IHostedService>();
        await worker.StartAsync(timeout.Token);

        try
        {
            await Task.WhenAny(startup.Observed, earlySend.Task).WaitAsync(timeout.Token);
            await Assert.That(earlySend.Task.IsCompleted).IsFalse();
            await using var connection = await Open();
            await using var pending = new SqlCommand($"SELECT COUNT_BIG(*) FROM {data.Table} WHERE status = 'pending' AND attempts = 0", connection);
            await Assert.That((long)(await pending.ExecuteScalarAsync(timeout.Token))!).IsEqualTo(1L);

            if (stopBeforeStartup)
            {
                await worker.StopAsync(timeout.Token);
                await worker.ExecuteTask!.WaitAsync(timeout.Token);
                startup.Start();
                await Assert.That(delivered.Task.IsCompleted).IsFalse();
                await Assert.That((long)(await pending.ExecuteScalarAsync(timeout.Token))!).IsEqualTo(1L);
                return;
            }

            startup.Start();
            await delivered.Task.WaitAsync(timeout.Token);
            await using var remaining = new SqlCommand($"SELECT COUNT_BIG(*) FROM {data.Table}", connection);

            while ((long)(await remaining.ExecuteScalarAsync(timeout.Token))! != 0)
            {
                await Task.Delay(10, timeout.Token);
            }
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }
    }

    [Test]
    [Arguments("headers = 0x00")]
    [Arguments("destination = N' '")]
    public async Task Malformed_rows_count_attempts_and_park_only_the_original_key(string corruption)
    {
        var data = new StoreData(database);
        await data.Create();

        for (var i = 1; i <= 4; i++)
        {
            await data.Insert(Id(i), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        }
        // A valid predecessor must commit even when decoding a later row fails.
        await data.Execute($"UPDATE {data.Table} SET {corruption} WHERE seq = 2; " +
            $"UPDATE {data.Table} SET ordering_key = N'other' WHERE seq = 4");
        var transport = new RecordingTransport();
        using var worker = Worker(data, transport, maxAttempts: 2);
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await Assert.That(transport.Ids.SequenceEqual([Id(1), Id(4)])).IsTrue();
        await using var connection = await Open();
        await using var query = new SqlCommand($"SELECT attempts, last_error, status, ordering_key FROM {data.Table} WHERE seq = 2", connection);
        await using var reader = await query.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        await Assert.That(reader.GetInt32(0)).IsEqualTo(2);
        await Assert.That(reader.GetString(1).StartsWith("System.IO.InvalidDataException: Malformed outbox row:", StringComparison.Ordinal)).IsTrue();
        await Assert.That(reader.GetString(2)).IsEqualTo("parked");
        await Assert.That(reader.GetString(3)).IsEqualTo("customer-é");
        using var lane = new SqlServerOrderedLane(database.ConnectionString, data.Options, TimeSpan.FromSeconds(30), 2);
        var ready = new bool[1];
        await lane.FindReadyAsync([true], ready, default);
        await Assert.That(ready[0]).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Bulk_flush_preserves_send_order_and_sequential_commits_despite_reversed_UUIDs(bool synchronous)
    {
        var data = new StoreData(database, new()
        {
            Lanes = 1,
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("s") + "_"
        });
        await data.Create();
        await using var services = new ServiceCollection().AddRelayerSqlServerOutbox(data.Options).BuildServiceProvider();
        await using var scope = services.CreateAsyncScope();
        var outbox = scope.ServiceProvider.GetRequiredService<SqlServerOutbox>();
        var expected = new List<Guid>();

        for (var batch = 0; batch < 2; batch++)
        {
            await using var transaction = await outbox.BeginTransactionAsync(database.ConnectionString);

            for (var i = 0; i < 64; i++)
            {
                var id = Id(128 - (batch * 64 + i));
                expected.Add(id);
                await outbox.EnlistAsync(new(id, "events", "probe;v=1", new OutgoingMessage("orders", new byte[] { 1 },
                    new KeyValuePair<string, WireString>[] { new("ce_id", new(id.ToString())), new(OutboxHeaders.Sequence, new("spoofed")) }, new WireString("key")), DateTimeOffset.UtcNow), default);
            }

            if (synchronous)
            {
                transaction.Commit();
            }
            else
            {
                await transaction.CommitAsync();
            }
        }

        var transport = new RecordingTransport();
        using var worker = Worker(data, transport, batchSize: 128);
        // A bounded dispatch may stop at its admission deadline on a busy database.
        // Drain with a progress assertion; ordering must hold across batch boundaries too.
        var dispatched = 0;

        while (dispatched < expected.Count)
        {
            var sent = await worker.DispatchLaneAsync(0, default);
            await Assert.That(sent).IsGreaterThan(0);
            dispatched += sent;
        }

        await Assert.That(dispatched).IsEqualTo(128);
        await Assert.That(transport.Ids.SequenceEqual(expected)).IsTrue();
        await Assert.That(transport.Sequences.Count).IsEqualTo(128);
        var sequences = transport.Sequences.ToArray();
        await Assert.That(sequences.All(value => value > 0)).IsTrue();
        await Assert.That(sequences.SequenceEqual(sequences.Order())).IsTrue();
        await Assert.That(sequences.Distinct().Count()).IsEqualTo(128);
    }

    [Test]
    [Arguments("CUSTOMER-É")]
    [Arguments("customer-é ")]
    public async Task Poison_parks_its_key_and_ready_probe_uses_sequence_and_exact_key(string otherKey)
    {
        var data = new StoreData(database);
        await data.Create();
        await data.Insert(Id(3), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        await data.Insert(Id(2), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        await data.Insert(Id(1), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        // SQL equality normally ignores trailing spaces even under BIN2; keys must match exactly.
        await using (var change = await Open())
        await using (var routing = new SqlCommand($"UPDATE {data.Table} SET ordering_key = CASE WHEN id = @id THEN @other ELSE N'customer-é' END", change))
        {
            routing.Parameters.Add("@id", SqlDbType.Binary, 16).Value = Id(1).ToByteArray(bigEndian: true);
            routing.Parameters.Add("@other", SqlDbType.NVarChar, -1).Value = otherKey;
            await routing.ExecuteNonQueryAsync();
        }
        // A malformed persisted row is a permanent preparation failure, not a broker outage.
        await data.Execute($"UPDATE {data.Table} SET headers = 0x00 WHERE seq = 1");
        var transport = new RecordingTransport();
        using var worker = Worker(data, transport, maxAttempts: 1);
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);
        using var lane = new SqlServerOrderedLane(database.ConnectionString, data.Options, TimeSpan.FromSeconds(30), 1);
        var ready = new bool[1];
        await lane.FindReadyAsync([true], ready, default);
        await Assert.That(ready[0]).IsTrue();
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await Assert.That(transport.Ids.SequenceEqual([Id(1)])).IsTrue();
        await lane.FindReadyAsync([true], ready, default);
        await Assert.That(ready[0]).IsFalse();
        await using var connection = await Open();
        await using var query = new SqlCommand($"SELECT attempts, last_error, status FROM {data.Table} WHERE id = @id", connection);
        query.Parameters.Add("@id", SqlDbType.Binary, 16).Value = Id(3).ToByteArray(bigEndian: true);
        await using var reader = await query.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        await Assert.That(reader.GetInt32(0)).IsEqualTo(1);
        await Assert.That(reader.GetString(1).StartsWith("System.IO.InvalidDataException: Malformed outbox row:", StringComparison.Ordinal)).IsTrue();
        await Assert.That(reader.GetString(2)).IsEqualTo("parked");
    }

    [Test]
    public async Task Committed_park_raises_one_alert_and_keeps_the_row_pending_in_metrics()
    {
        var data = new StoreData(database);
        await data.Create();
        await data.Insert(Id(1), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        using var instrumentation = new RelayerInstrumentation();
        long pending = 0, alerts = 0, committedParks = 0;
        using var listener = new MeterListener();
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
        {
            if (instrument == instrumentation.OutboxPending)
            {
                pending += value;
                return;
            }

            alerts += value;
            // READPAST skips the row while its transaction is open, so only a committed park is counted.
            using var connection = new SqlConnection(database.ConnectionString);
            connection.Open();
            using var query = new SqlCommand($"SELECT COUNT_BIG(*) FROM {data.Table} WITH (READPAST) WHERE status = 'parked'", connection);
            committedParks = (long)query.ExecuteScalar();
        });
        listener.EnableMeasurementEvents(instrumentation.OutboxPending);
        listener.EnableMeasurementEvents(instrumentation.OutboxPoison);
        // Stands for the commit of the row.
        instrumentation.AddOutboxPending(1);
        var sends = 0;
        // The first failure is retryable; the second is unclassified and counts against the attempt limit.
        var transport = new RecordingTransport((_, _) => ValueTask.FromException(
            ++sends == 1 ? new IOException("broker offline") : new InvalidOperationException("rejected")));
        using var worker = new SqlServerOrderedDispatcher(database.ConnectionString, new()
        {
            TablePrefix = data.Options.TablePrefix,
            Lanes = 1,
            MaxDispatchAttempts = 1,
            RetrySendFailure = static error => error is IOException
        }, [transport], NullLogger<SqlServerOrderedDispatcher>.Instance, instrumentation: instrumentation);
        await using var connection = await Open();
        await using var state = new SqlCommand($"SELECT CONCAT(status, ':', attempts) FROM {data.Table}", connection);

        // A retry at the attempt limit is not a park.
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(0);
        await Assert.That(sends).IsEqualTo(1);
        await Assert.That((string?)await state.ExecuteScalarAsync()).IsEqualTo("pending:1");
        await Assert.That(alerts).IsEqualTo(0L);
        await Assert.That(pending).IsEqualTo(1L);

        await data.Execute($"UPDATE {data.Table} SET deliver_at = NULL");
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await Assert.That(sends).IsEqualTo(2);
        await Assert.That((string?)await state.ExecuteScalarAsync()).IsEqualTo("parked:2");
        await Assert.That(instrumentation.OutboxPoison.Name).IsEqualTo("relayer.outbox.dead_lettered");
        await Assert.That(alerts).IsEqualTo(1L);
        await Assert.That(committedParks).IsEqualTo(1L);
        await Assert.That(pending).IsEqualTo(1L);

        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(0);
        await Assert.That(sends).IsEqualTo(2);
        await Assert.That((string?)await state.ExecuteScalarAsync()).IsEqualTo("parked:2");
        await Assert.That(alerts).IsEqualTo(1L);
        await Assert.That(pending).IsEqualTo(1L);
    }

    [Test]
    public async Task Live_lane_owner_excludes_another_worker_then_expired_owner_is_fenced()
    {
        var data = new StoreData(database);
        await data.Create();
        await data.Insert(Id(1), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        var one = new RecordingTransport();
        var two = new RecordingTransport();
        using var first = Worker(data, one);
        using var second = Worker(data, two);
        await Assert.That(await first.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await data.Insert(Id(2), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        await Assert.That(await second.DispatchLaneAsync(0, default)).IsEqualTo(0);
        await data.Execute($"UPDATE {SqlServerOutboxSchema.OrderedLeaseTable(data.Options)} SET expires_at = DATEADD(second, -1, SYSUTCDATETIME())");
        await Assert.That(await second.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await data.Insert(Id(3), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        await Assert.That(await first.DispatchLaneAsync(0, default)).IsEqualTo(0);
        await Assert.That(one.Ids.SequenceEqual([Id(1)])).IsTrue();
        await Assert.That(two.Ids.SequenceEqual([Id(2)])).IsTrue();
    }

    [Test]
    public async Task Expiry_does_not_steal_a_lane_while_its_native_transaction_is_locked()
    {
        var data = new StoreData(database);
        await data.Create();
        var options = Options(data);
        using var first = new SqlServerLaneCoordinator(database.ConnectionString, options);
        using var second = new SqlServerLaneCoordinator(database.ConnectionString, options);
        await using var connection = await Open();
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync();
        await Assert.That(await first.AcquireAsync(connection, transaction, 0, default)).IsTrue();

        await using (var expire = new SqlCommand($"UPDATE {SqlServerOutboxSchema.OrderedLeaseTable(data.Options)} SET expires_at = DATEADD(second, -1, SYSUTCDATETIME())", connection, transaction))
        {
            await expire.ExecuteNonQueryAsync();
        }

        await using var rival = await Open();
        await using var rivalTransaction = (SqlTransaction)await rival.BeginTransactionAsync();
        using var cancellation = new CancellationTokenSource();
        var blocked = second.AcquireAsync(rival, rivalTransaction, 0, cancellation.Token).AsTask();
        await WaitForContention(data.Options.TablePrefix);
        cancellation.Cancel();
        var cancelled = false;

        try
        {
            await blocked;
        }
        catch (OperationCanceledException)
        {
            cancelled = true;
        }
        catch (SqlException error) when (cancellation.IsCancellationRequested && error.Message.Contains("Operation cancelled by user", StringComparison.Ordinal))
        {
            cancelled = true;
        }

        await Assert.That(cancelled).IsTrue();
        await transaction.CommitAsync();
        // Retry in a new transaction after cancellation. Expiry is now visible and takeover succeeds.
        await rivalTransaction.RollbackAsync();
        await using var retry = (SqlTransaction)await rival.BeginTransactionAsync();
        await Assert.That(await second.AcquireAsync(rival, retry, 0, default)).IsTrue();
        await retry.CommitAsync();
    }

    [Test]
    public async Task Concurrent_workers_never_overlap_native_sends_on_a_live_lane()
    {
        var data = new StoreData(database);
        await data.Create();
        await data.Insert(Id(1), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        await data.Insert(Id(2), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var one = new RecordingTransport(async (_, token) =>
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(token);
        });
        var two = new RecordingTransport();
        using var first = Worker(data, one, batchSize: 1);
        using var second = Worker(data, two, batchSize: 1);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var owner = first.DispatchLaneAsync(0, deadline.Token).AsTask();
        Task<int>? contender = null;

        try
        {
            await entered.Task.WaitAsync(deadline.Token);
            contender = second.DispatchLaneAsync(0, deadline.Token).AsTask();
            await WaitForContention(data.Options.TablePrefix);
            await Assert.That(two.Ids.Count).IsEqualTo(0);
        }
        finally
        {
            release.TrySetResult();
        }

        await Assert.That(await owner).IsEqualTo(1);
        await Assert.That(await contender!).IsEqualTo(0);
        await data.Execute($"UPDATE {SqlServerOutboxSchema.OrderedLeaseTable(data.Options)} SET expires_at = DATEADD(second, -1, SYSUTCDATETIME())");
        await Assert.That(await second.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await Assert.That(one.Ids.SequenceEqual([Id(1)])).IsTrue();
        await Assert.That(two.Ids.SequenceEqual([Id(2)])).IsTrue();
    }

    [Test]
    public async Task Membership_balances_lanes_and_releases_only_its_own_rows()
    {
        var data = new StoreData(database);
        await data.Create();
        var options = new SqlServerOrderedDispatchOptions { TablePrefix = data.Options.TablePrefix, Lanes = 8 };
        using var first = new SqlServerLaneCoordinator(database.ConnectionString, options);
        using var second = new SqlServerLaneCoordinator(database.ConnectionString, options);
        await first.RebalanceAsync(default);
        await second.RebalanceAsync(default);
        await first.RebalanceAsync(default);
        await Assert.That(first.Assigned.Count(value => value)).IsEqualTo(4);
        await Assert.That(second.Assigned.Count(value => value)).IsEqualTo(4);
        await Assert.That(first.Assigned.Zip(second.Assigned).All(pair => pair.First != pair.Second)).IsTrue();
        await first.ReleaseAsync(default);
        await second.RebalanceAsync(default);
        await Assert.That(second.Assigned.All(value => value)).IsTrue();
        await data.Execute($"UPDATE {SqlServerOutboxSchema.OrderedLeaseTable(data.Options)} SET expires_at = DATEADD(second, -1, SYSUTCDATETIME())");
        await first.RebalanceAsync(default);
        await Assert.That(first.Assigned.All(value => value)).IsTrue();
    }

    [Test]
    public async Task Shutdown_cancels_send_retains_rows_and_releases_membership_and_lane()
    {
        var data = new StoreData(database);
        await data.Create();
        await data.Insert(Id(1), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var transport = new RecordingTransport(async (_, token) =>
        {
            entered.SetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, token);
        });
        using var worker = Worker(data, transport);
        await worker.StartAsync(default);

        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
        }
        finally
        {
            using var shutdown = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await worker.StopAsync(shutdown.Token);
        }

        var healthy = new RecordingTransport();
        using var replacement = Worker(data, healthy);
        await Assert.That(await replacement.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await Assert.That(healthy.Ids.SequenceEqual([Id(1)])).IsTrue();
    }

    [Test]
    public async Task Expired_or_replaced_message_claim_cannot_complete_or_record_failure()
    {
        var data = new StoreData(database);
        await data.Create();
        await data.Insert(Id(1), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        using var lane = new SqlServerOrderedLane(database.ConnectionString, data.Options, TimeSpan.FromSeconds(30), 2);
        await using var connection = await Open();
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync();
        var claim = new OutboxClaim(Id(1), Guid.NewGuid());
        await Assert.That(await lane.ClaimAsync(connection, transaction, claim, default)).IsTrue();
        var wrong = new OutboxClaim(Id(1), Guid.NewGuid());
        await Assert.That(await lane.CompleteAsync(connection, transaction, wrong, default)).IsFalse();
        await Assert.That(await lane.FailAsync(connection, transaction, wrong, "wrong", default)).IsFalse();

        await using (var expire = new SqlCommand($"UPDATE {data.Table} SET claim_expires_at = DATEADD(second, -1, SYSUTCDATETIME())", connection, transaction))
        {
            await expire.ExecuteNonQueryAsync();
        }

        await Assert.That(await lane.CompleteAsync(connection, transaction, claim, default)).IsFalse();
        await Assert.That(await lane.FailAsync(connection, transaction, claim, "expired", default)).IsFalse();
        var next = new OutboxClaim(Id(1), Guid.NewGuid());
        await Assert.That(await lane.ClaimAsync(connection, transaction, next, default)).IsTrue();
        await Assert.That(await lane.CompleteAsync(connection, transaction, claim, default)).IsFalse();
        await Assert.That(await lane.CompleteAsync(connection, transaction, next, default)).IsTrue();
        await transaction.CommitAsync();
    }

    [Test]
    public async Task Named_options_bind_independently_and_fail_early()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Lanes"] = "8",
            ["BatchSize"] = "17",
            ["TablePrefix"] = "orders_"
        }).Build();
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton<ITransport>(new RecordingTransport());
        services.AddRelayerSqlServerOrderedDispatch("orders", "Server=unused", configuration);
        services.AddRelayerSqlServerOrderedDispatch("billing", "Server=unused", new SqlServerOrderedDispatchOptions { Lanes = 2 });
        await using var provider = services.BuildServiceProvider();
        var monitor = provider.GetRequiredService<IOptionsMonitor<SqlServerOrderedDispatchOptions>>();
        await Assert.That(monitor.Get("orders").Lanes).IsEqualTo(8);
        await Assert.That(monitor.Get("orders").BatchSize).IsEqualTo(17);
        await Assert.That(monitor.Get("billing").Lanes).IsEqualTo(2);
        await Assert.That(provider.GetServices<IHostedService>().Count()).IsEqualTo(2);
        await Assert.That(() => services.AddRelayerSqlServerOrderedDispatch("orders", "Server=unused")).Throws<InvalidOperationException>();
        await Assert.That(() => new SqlServerOrderedDispatchOptions { Lanes = 0 }.Validate()).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new SqlServerOrderedDispatchOptions { BatchSize = 0 }.Validate()).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new SqlServerOrderedDispatchOptions { LeaseDuration = TimeSpan.Zero }.Validate()).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new SqlServerOrderedDispatchOptions { PollInterval = TimeSpan.FromSeconds(10) }.Validate()).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new SqlServerOrderedDispatcher("Server=unused", new(), [], NullLogger<SqlServerOrderedDispatcher>.Instance)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Commit_signals_only_unscheduled_keyed_rows_on_owned_lanes()
    {
        var data = new StoreData(database);
        await data.Create();
        using var ordered = Worker(data, new RecordingTransport());
        // No lane is assigned before the first rebalance.
        ordered.Committed(Rows(Id(1)), 1);
        await Assert.That(ordered.Wake.Signalled).IsFalse();
        await ((IOrderedLaneWorker)ordered).RebalanceAsync(default);

        try
        {
            ordered.Committed(Rows(Id(2), DateTimeOffset.UtcNow.AddMinutes(1)), 1);
            ordered.Committed(Rows(Id(3), unordered: true), 1);
            await Assert.That(ordered.Wake.Signalled).IsFalse();
            ordered.Committed(Rows(Id(4)), 1);
            await Assert.That(ordered.Wake.Signalled).IsTrue();
        }
        finally
        {
            await ((IOrderedLaneWorker)ordered).ReleaseAsync(default);
        }
    }

    [Test]
    public async Task Committed_park_rescans_before_first_idle_poll()
    {
        var data = new StoreData(database);
        await data.Create();

        for (var i = 1; i <= 3; i++)
        {
            await data.Insert(Id(i), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        }

        await data.Execute($"UPDATE {data.Table} SET headers = 0x00 WHERE seq = 1; " +
            $"UPDATE {data.Table} SET ordering_key = N'other' WHERE seq = 3");
        var clock = new PollClock();
        var transport = new RecordingTransport();
        using var ordered = new SqlServerOrderedDispatcher(database.ConnectionString, Options(data, maxAttempts: 1), [transport],
            NullLogger<SqlServerOrderedDispatcher>.Instance, clock);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        await ordered.StartAsync(timeout.Token);

        try
        {
            await clock.FirstPoll.Task.WaitAsync(timeout.Token);
            await Assert.That(transport.Ids.SequenceEqual([Id(3)])).IsTrue();
            await using var connection = await Open();
            await using var query = new SqlCommand($"SELECT status FROM {data.Table} ORDER BY seq", connection);
            await using var reader = await query.ExecuteReaderAsync(timeout.Token);
            await Assert.That(await reader.ReadAsync(timeout.Token)).IsTrue();
            await Assert.That(reader.GetString(0)).IsEqualTo("parked");
            await Assert.That(await reader.ReadAsync(timeout.Token)).IsTrue();
            await Assert.That(reader.GetString(0)).IsEqualTo("pending");
            await Assert.That(await reader.ReadAsync(timeout.Token)).IsFalse();
        }
        finally
        {
            await ordered.StopAsync(timeout.Token);
        }
    }

    [Test]
    public async Task In_process_commit_wakes_an_idle_ordered_worker_before_its_poll()
    {
        var data = new StoreData(database);
        await data.Create();
        var delivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var clock = new PollClock();
        var transport = new RecordingTransport((_, _) =>
        {
            delivered.TrySetResult();
            return ValueTask.CompletedTask;
        });
        using var ordered = new SqlServerOrderedDispatcher(database.ConnectionString, Options(data), [transport],
            NullLogger<SqlServerOrderedDispatcher>.Instance, clock);
        // Direct dispatch requires an explicit catalog; the fixture's tables live in the login's default, master.
        var catalog = new SqlConnectionStringBuilder(database.ConnectionString) { InitialCatalog = "master" }.ConnectionString;
        using var direct = new SqlServerDirectDispatcher(catalog, data.Options, new(), [transport],
            NullLogger<SqlServerDirectDispatcher>.Instance, ordered: ordered);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        await ordered.StartAsync(timeout.Token);

        try
        {
            // The poll timer never fires, so only the commit handoff can start the next scan.
            await clock.FirstPoll.Task.WaitAsync(timeout.Token);
            await data.Insert(Id(1), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
            direct.Committed(Rows(Id(1)), 1);
            await delivered.Task.WaitAsync(timeout.Token);
        }
        finally
        {
            await ordered.StopAsync(timeout.Token);
        }

        await Assert.That(transport.Ids.SequenceEqual([Id(1)])).IsTrue();
    }

    private static List<SqlServerBufferedMessage> Rows(Guid id, DateTimeOffset? deliverAt = null, bool unordered = false)
    {
        var row = new SqlServerBufferedMessage();
        row.Copy(new OutboxRecord(id, "events", "order.placed.v1",
            new("orders", new byte[] { 1 }, orderingKey: new WireString("customer-é"), deliverAt: deliverAt), DateTimeOffset.UtcNow), 1, unordered);
        return [row];
    }

    private sealed class PollClock : TimeProvider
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

    private SqlServerOrderedDispatcher Worker(StoreData data, RecordingTransport transport, int batchSize = 100, int maxAttempts = 10)
    {
        return new(database.ConnectionString, Options(data, batchSize, maxAttempts), [transport], NullLogger<SqlServerOrderedDispatcher>.Instance);
    }

    private static SqlServerOrderedDispatchOptions Options(StoreData data, int batchSize = 100, int maxAttempts = 10)
    {
        return new()
        {
            Schema = data.Options.Schema,
            TablePrefix = data.Options.TablePrefix,
            Lanes = 1,
            BatchSize = batchSize,
            MaxDispatchAttempts = maxAttempts
        };
    }

    private async Task WaitForContention(string prefix)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        await using var connection = await Open();
        await using var query = new SqlCommand("SELECT COUNT_BIG(*) FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t WHERE r.wait_type LIKE 'LCK%' AND t.text LIKE @pattern", connection);
        query.Parameters.Add("@pattern", SqlDbType.NVarChar, -1).Value = "%" + prefix + "ordered_leases%";

        while ((long)(await query.ExecuteScalarAsync(deadline.Token))! == 0)
        {
            await Task.Delay(10, deadline.Token);
        }
    }

    private async Task<SqlConnection> Open()
    {
        var connection = new SqlConnection(database.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    private static Guid Id(int number)
    {
        return Guid.Parse($"01900000-0000-7000-8000-{number:x12}");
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

        internal void Start()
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
        internal Func<OutgoingMessage, CancellationToken, ValueTask>? Send
        {
            get; set;
        } = send;

        internal ConcurrentQueue<Guid> Ids
        {
            get;
        } = new();

        internal ConcurrentQueue<long> Sequences
        {
            get;
        } = new();

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true
            };
        }

        public async ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            if (Send is not null)
            {
                await Send(message, cancellationToken);
            }

            foreach (var header in message.Headers.Span)
            {
                if (header.Key == "ce_id")
                {
                    Ids.Enqueue(Guid.Parse(header.Value.ToString()));
                }

                if (header.Key == OutboxHeaders.Sequence)
                {
                    Sequences.Enqueue(long.Parse(header.Value.ToString(), System.Globalization.CultureInfo.InvariantCulture));
                }
            }
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token)
        {
            throw new NotSupportedException();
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
