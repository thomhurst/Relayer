using System.Transactions;
using Microsoft.Data.SqlClient;
using Relayer.Tool;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer.Tests;

// Each test owns its database, because snapshot isolation is a database setting.
[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public sealed class MessageLookupTests(SqlServerFixture fixture)
{
    private static readonly SqlServerOutboxOptions s_options = new() { Schema = "lookup]schema", TablePrefix = "test_", MaxDispatchAttempts = 1 };
    private static readonly string s_table = SqlServerOutboxSchema.Table(s_options);
    private static readonly string s_dead = SqlServerOutboxSchema.DeadTable(s_options);
    private static readonly string s_leases = SqlServerOutboxSchema.OrderedLeaseTable(s_options);
    private static readonly string s_inbox = SqlServerOutboxSchema.InboxTable(s_options);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reports_all_durable_states_and_receipts_without_mutating_rows(bool snapshot)
    {
        await using var database = await Create(snapshot);
        var data = new StoreData(database.ConnectionString, s_options);
        var now = DateTimeOffset.UtcNow;
        Guid pending = Guid.NewGuid(), scheduled = Guid.NewGuid(), claimed = Guid.NewGuid(), parked = Guid.NewGuid(),
            follower = Guid.NewGuid(), otherKey = Guid.NewGuid(), dead = Guid.NewGuid(), deadOrdered = Guid.NewGuid(), handled = Guid.NewGuid();
        await data.Insert(pending, now, lane: 2);
        await data.Insert(scheduled, now, lane: 2, deliverAt: now.AddHours(1));
        await data.Insert(claimed, now, expires: now.AddHours(1));
        await data.Insert(parked, now, lane: 2, status: "parked");
        await data.Insert(follower, now, lane: 2);
        await data.Insert(otherKey, now, lane: 2);
        await data.Insert(dead, now);
        await data.Insert(deadOrdered, now, lane: 2);
        await database.Execute($"""
            INSERT INTO {s_dead} (id, lane, transport, destination, message_type, headers, body, created_at, attempts, last_error, failed_at)
            SELECT id, lane, transport, destination, message_type, headers, body, created_at, 10, 'poison', SYSUTCDATETIME()
            FROM {s_table} WHERE id IN ({Stored(dead)}, {Stored(deadOrdered)}, {Stored(parked)});
            DELETE FROM {s_table} WHERE id IN ({Stored(dead)}, {Stored(deadOrdered)});
            UPDATE {s_table} SET attempts = 3, last_error = 'retry' WHERE id = {Stored(claimed)};
            UPDATE {s_table} SET ordering_key = N'customer-é ' WHERE id = {Stored(otherKey)};
            INSERT INTO {s_leases} VALUES ('lane:2', 'worker', DATEADD(hour, 1, SYSUTCDATETIME()));
            INSERT INTO {s_inbox} (consumer, message_id) VALUES ('consumer-b', '{handled}'), ('consumer-a', '{handled}'), ('consumer-a', '{pending}');
            """);
        var before = await Contents(database);
        var lookup = new SqlServerMessageLookup(database.ConnectionString, s_options);

        var ready = await lookup.FindAsync(pending);
        await Assert.That(ready.State).IsEqualTo("pending");
        await Assert.That(ready.Destination).IsEqualTo("orders");
        await Assert.That(ready.EarlierRows).IsEqualTo(0L);
        await Assert.That(ready.InboxReceipts.Single().Consumer).IsEqualTo("consumer-a");
        var future = await lookup.FindAsync(scheduled);
        await Assert.That(future.State).IsEqualTo("scheduled");
        await Assert.That(future.DeliverAt).IsEqualTo(now.AddHours(1));
        await Assert.That(future.Lane).IsEqualTo(2);
        await Assert.That(future.LaneOwner).IsEqualTo("worker");
        await Assert.That(future.LaneExpiresAt!.Value).IsGreaterThan(now);
        await Assert.That(future.EarlierRows).IsEqualTo(1L);
        var active = await lookup.FindAsync(claimed);
        await Assert.That(active.State).IsEqualTo("claimed");
        await Assert.That(Convert.ToHexString(active.ClaimToken!.Value.ToByteArray(bigEndian: true)))
            .IsEqualTo(await Text(database, $"SELECT CONVERT(varchar(32), claim_token, 2) FROM {s_table} WHERE id = {Stored(claimed)}"));
        await Assert.That(active.ClaimExpiresAt).IsEqualTo(now.AddHours(1));
        await Assert.That(active.Attempts).IsEqualTo(3);
        await Assert.That(active.LastError).IsEqualTo("retry");
        await Assert.That(active.Lane).IsNull();
        await Assert.That((await lookup.FindAsync(parked)).State).IsEqualTo("parked");
        await Assert.That((await lookup.FindAsync(follower)).State).IsEqualTo("parked");
        // SQL Server ignores trailing spaces when it compares strings, but the ordered worker treats these keys as different.
        await Assert.That((await lookup.FindAsync(otherKey)).State).IsEqualTo("pending");
        var failed = await lookup.FindAsync(dead);
        await Assert.That(failed.State).IsEqualTo("dead");
        await Assert.That(failed.Attempts).IsEqualTo(10);
        await Assert.That(failed.LastError).IsEqualTo("poison");
        await Assert.That(failed.FailedAt!.Value).IsGreaterThan(now.AddMinutes(-5));
        var failedOrdered = await lookup.FindAsync(deadOrdered);
        await Assert.That(failedOrdered.LaneOwner).IsEqualTo("worker");
        await Assert.That(failedOrdered.EarlierRows).IsNull();
        var missing = await lookup.FindAsync(handled);
        await Assert.That(missing.State).IsEqualTo("not present");
        await Assert.That(string.Join(",", missing.InboxReceipts.Select(receipt => receipt.Consumer))).IsEqualTo("consumer-a,consumer-b");
        await Assert.That(missing.InboxReceipts[0].ProcessedAt).IsGreaterThan(now.AddMinutes(-5));

        await Assert.That(await Contents(database)).IsEqualTo(before);
        await database.Execute($"UPDATE {s_table} SET claim_expires_at = DATEADD(hour, -1, SYSUTCDATETIME()) WHERE id = {Stored(claimed)}");
        await Assert.That((await lookup.FindAsync(claimed)).State).IsEqualTo("pending");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Moves_between_the_outbox_and_dead_tables_never_hide_the_message(bool snapshot)
    {
        await using var database = await Create(snapshot);
        var data = new StoreData(database.ConnectionString, s_options);
        var id = Guid.NewGuid();
        await data.Insert(id, DateTimeOffset.UtcNow);
        var manager = new SqlServerDeadLetterManager("store", database.ConnectionString, s_options);
        var lookup = new SqlServerMessageLookup(database.ConnectionString, s_options);
        using var stop = new CancellationTokenSource();

        var moves = Task.Run(async () =>
        {
            var store = data.Store();

            while (!stop.IsCancellationRequested)
            {
                var now = DateTimeOffset.UtcNow;
                var claim = new OutboxClaim(id, Guid.NewGuid());
                await Assert.That(await store.TryClaimAsync(claim, now, now.AddMinutes(1), default)).IsTrue();
                await Assert.That(await store.RecordFailureAsync(claim, "broker failed", now, default)).IsTrue();
                await Assert.That(await manager.RedriveAsync("store")).IsEqualTo(1);
            }
        });
        var states = new HashSet<string>();

        try
        {
            for (var i = 0; i < 500 || (states.Count < 2 && i < 5000); i++)
            {
                states.Add((await lookup.FindAsync(id)).State);
            }
        }
        finally
        {
            await stop.CancelAsync();
            await moves;
        }

        await Assert.That(states).DoesNotContain("not present");
        await Assert.That(states).Contains("dead");
    }

    // Random timing rarely hits the gap between the two reads, so this test pauses the lookup there.
    [Test]
    public async Task Redrive_between_the_locking_reads_does_not_hide_the_message()
    {
        await using var database = await Create(snapshot: false);
        var id = Guid.NewGuid();
        await InsertDead(database, id);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        await using var connection = await database.Open();
        await using var redrive = (SqlTransaction)await connection.BeginTransactionAsync(timeout.Token);

        await using (var pause = new SqlCommand($"UPDATE {s_dead} SET attempts = 2 WHERE id = {Stored(id)}", connection, redrive))
        {
            await pause.ExecuteNonQueryAsync(timeout.Token);
        }

        var lookup = new SqlServerMessageLookup(database.ConnectionString, s_options).FindAsync(id, timeout.Token).AsTask();
        await WaitUntilBlocked(database, connection, timeout.Token);

        await using (var move = new SqlCommand($"""
            INSERT INTO {s_table} (id, transport, destination, message_type, headers, body, created_at)
            SELECT id, transport, destination, message_type, headers, body, created_at FROM {s_dead} WHERE id = {Stored(id)};
            DELETE FROM {s_dead} WHERE id = {Stored(id)};
            """, connection, redrive))
        {
            await move.ExecuteNonQueryAsync(timeout.Token);
        }

        await redrive.CommitAsync(timeout.Token);
        await Assert.That((await lookup).State).IsEqualTo("pending");
    }

    // Only a lookup without snapshots takes locks that can deadlock with a worker.
    [Test]
    public async Task Lookup_chosen_as_the_deadlock_victim_finds_the_moved_message()
    {
        await using var database = await Create(snapshot: false);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await using var race = await DeadlockRace.StartAsync(database, timeout.Token);

        await race.DeadlockLookupAsync();
        await race.CommitMoveAsync();

        var found = await race.Lookup;
        await Assert.That(found.State).IsEqualTo("dead");
        await Assert.That(found.Destination).IsEqualTo("orders");
    }

    [Test]
    public async Task Lookup_stops_after_four_deadlocks_and_reports_the_sql_error()
    {
        await using var database = await Create(snapshot: false);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await using var race = await DeadlockRace.StartAsync(database, timeout.Token);

        for (var attempt = 1; attempt < 4; attempt++)
        {
            await race.DeadlockLookupAsync();
            await race.PrepareNextDeadlockAsync();
        }

        await race.DeadlockLookupAsync();

        // The worker still holds its locks, so a fifth attempt would wait here instead of failing.
        var error = await Assert.That(async () => await race.Lookup.WaitAsync(timeout.Token)).Throws<SqlException>();
        await Assert.That(error!.Number).IsEqualTo(1205);
    }

    [Test]
    public async Task Cancellation_stops_a_lookup_that_runs_again_after_a_deadlock()
    {
        await using var database = await Create(snapshot: false);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        using var cancellation = new CancellationTokenSource();
        await using var race = await DeadlockRace.StartAsync(database, timeout.Token, cancellation.Token);

        await race.DeadlockLookupAsync();
        await race.WaitUntilWorkerBlocksLookupAsync();
        await cancellation.CancelAsync();

        // The worker still holds its locks, so only cancellation can end the lookup.
        await Assert.That(async () => await race.Lookup.WaitAsync(timeout.Token)).Throws<OperationCanceledException>();
        await Assert.That(timeout.IsCancellationRequested).IsFalse();
    }

    [Test]
    public async Task Other_sql_errors_are_not_retried()
    {
        await using var database = await Create(snapshot: false);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await using var race = await DeadlockRace.StartAsync(database, timeout.Token);

        await race.KillLookupSessionAsync();
        await race.ReleaseGateAsync();

        // Nothing blocks a second attempt, so it would return a result.
        var error = await Assert.That(async () => await race.Lookup.WaitAsync(timeout.Token)).Throws<SqlException>();
        await Assert.That(error!.Number).IsNotEqualTo(1205);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Send_or_handler_in_progress_delays_only_a_lookup_of_the_message_being_sent(bool snapshot)
    {
        await using var database = await Create(snapshot);
        var data = new StoreData(database.ConnectionString, s_options);
        // A range lock on an absent ID would also cover the next one, so the message being sent has the highest ID.
        Guid absent = Id(1), dead = Id(2), waiting = Id(3), sending = Id(4);
        await data.Insert(sending, DateTimeOffset.UtcNow, lane: 0);
        await data.Insert(waiting, DateTimeOffset.UtcNow, lane: 0);
        await InsertDead(database, dead);
        var lookup = new SqlServerMessageLookup(database.ConnectionString, s_options);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        // The locks that an ordered worker and a consumer hold while they send and handle.
        await using var connection = await database.Open();
        await using var worker = (SqlTransaction)await connection.BeginTransactionAsync(timeout.Token);

        await using (var command = new SqlCommand($"""
            INSERT INTO {s_leases} VALUES ('lane:0', 'worker', DATEADD(minute, 1, SYSUTCDATETIME()));
            INSERT INTO {s_inbox} (consumer, message_id) VALUES ('consumer', '{waiting}');
            DELETE FROM {s_table} WHERE id = {Stored(sending)};
            """, connection, worker))
        {
            await command.ExecuteNonQueryAsync(timeout.Token);
        }

        var next = await lookup.FindAsync(waiting, timeout.Token);
        await Assert.That(next.State).IsEqualTo("pending");
        await Assert.That(next.InboxReceipts).IsEmpty();
        await Assert.That((await lookup.FindAsync(dead, timeout.Token)).State).IsEqualTo("dead");
        await Assert.That((await lookup.FindAsync(absent, timeout.Token)).State).IsEqualTo("not present");

        var current = lookup.FindAsync(sending, timeout.Token).AsTask();

        if (snapshot)
        {
            await Assert.That((await current).State).IsEqualTo("pending");
        }
        else
        {
            await WaitUntilBlocked(database, connection, timeout.Token);
        }

        await worker.RollbackAsync(timeout.Token);
        await Assert.That((await current).State).IsEqualTo("pending");
    }

    [Test]
    public async Task Command_locates_a_message_and_reports_a_missing_schema()
    {
        await using var database = await Create(snapshot: false);
        var data = new StoreData(database.ConnectionString, s_options);
        var id = Guid.NewGuid();
        await data.Insert(id, DateTimeOffset.UtcNow, lane: 3, deliverAt: DateTimeOffset.UtcNow.AddHours(1));

        var found = await Run(database.ConnectionString, "--id", id.ToString(), "--schema", s_options.Schema!, "--prefix", s_options.TablePrefix);
        await Assert.That(found.Error).IsEmpty();
        await Assert.That(found.Exit).IsEqualTo(0);
        await Assert.That(found.Output).Contains("State: scheduled");
        await Assert.That(found.Output).Contains("Destination: orders");
        await Assert.That(found.Output).Contains("Lane: 3;");

        var missing = await Run(database.ConnectionString, "--id", id.ToString());
        await Assert.That(missing.Exit).IsEqualTo(1);
        await Assert.That(missing.Error).Contains("SQL Server lookup failed.");
    }

    [Test]
    public async Task Invalid_calls_fail_before_connecting()
    {
        var lookup = new SqlServerMessageLookup("Server=unreachable.invalid");
        await Assert.That(async () => await lookup.FindAsync(Guid.Empty)).Throws<ArgumentException>();
        await Assert.That(() => new SqlServerMessageLookup(" ")).Throws<ArgumentException>();
        using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
        await Assert.That(async () => await lookup.FindAsync(Guid.NewGuid())).Throws<InvalidOperationException>();
    }

    private static async Task<(int Exit, string Output, string Error)> Run(string connectionString, params string[] options)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var exit = await RelayerCommand.RunAsync(["message", "locate", "--provider", "sqlserver", .. options], output, error,
            name => name == "RELAYER_SQLSERVER_CONNECTION_STRING" ? connectionString : null);
        return (exit, output.ToString(), error.ToString());
    }

    private async Task<SqlServerTestDatabase> Create(bool snapshot)
    {
        var database = new SqlServerTestDatabase(fixture, "lookup");
        await database.Create();
        await database.Execute($"ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION {(snapshot ? "ON" : "OFF")}");
        await database.Execute(SqlServerOutboxSchema.CreateScript(s_options));
        return database;
    }

    private static async Task WaitUntilBlocked(SqlServerTestDatabase database, SqlConnection owner, CancellationToken cancellationToken)
    {
        while (await database.Scalar($"SELECT COUNT_BIG(*) FROM sys.dm_exec_requests WHERE blocking_session_id = {owner.ServerProcessId}") == 0)
        {
            await Task.Delay(20, cancellationToken);
        }
    }

    private static Task InsertDead(SqlServerTestDatabase database, Guid id)
    {
        return database.Execute($"""
            INSERT INTO {s_dead} (id, transport, destination, message_type, headers, body, created_at, attempts, failed_at)
            VALUES ({Stored(id)}, 'events', 'orders', 'order.placed.v1', 0x00, 0x00, SYSUTCDATETIME(), 1, SYSUTCDATETIME())
            """);
    }

    private static Task<string> Contents(SqlServerTestDatabase database)
    {
        return Text(database, $"""
            SELECT CONCAT((SELECT * FROM {s_table} ORDER BY id FOR JSON PATH), (SELECT * FROM {s_dead} ORDER BY id FOR JSON PATH),
                (SELECT * FROM {s_leases} ORDER BY name FOR JSON PATH), (SELECT * FROM {s_inbox} ORDER BY consumer, message_id FOR JSON PATH))
            """);
    }

    private static async Task<string> Text(SqlServerTestDatabase database, string sql)
    {
        await using var connection = await database.Open();
        await using var command = new SqlCommand(sql, connection);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    private static Guid Id(int number)
    {
        return Guid.Parse($"01900000-0000-7000-8000-{number:x12}");
    }

    private static string Stored(Guid id)
    {
        return $"0x{id:N}";
    }

    // Controls each step of a lookup that deadlocks with a worker. The gate locks the dead table, so a lookup that waits
    // for it has already read the outbox and found nothing. The worker then adds the message to the outbox, as a redrive
    // and a claim would, and moves it to the dead table while the lookup holds its lock there.
    private sealed class DeadlockRace : IAsyncDisposable
    {
        private static readonly Guid s_message = Id(1);
        private readonly SqlServerTestDatabase _database;
        private readonly SqlConnection _gateConnection;
        private readonly SqlConnection _workerConnection;
        private readonly CancellationToken _timeout;
        private SqlTransaction? _gate;
        private SqlTransaction? _worker;

        private DeadlockRace(SqlServerTestDatabase database, SqlConnection gate, SqlConnection worker, CancellationToken timeout)
        {
            _database = database;
            _gateConnection = gate;
            _workerConnection = worker;
            _timeout = timeout;
        }

        public Task<SqlServerMessageLocation> Lookup
        {
            get; private set;
        } = null!;

        public static async Task<DeadlockRace> StartAsync(SqlServerTestDatabase database, CancellationToken timeout,
            CancellationToken lookupCancellation = default)
        {
            var race = new DeadlockRace(database, await database.Open(), await database.Open(), timeout);
            await race.CloseGateAsync();
            // When a pooled connection breaks while others are in use, SqlClient opens a spare in the background.
            // That login can take the database just before the test drops it, so the lookup does not use the pool.
            var connectionString = new SqlConnectionStringBuilder(database.ConnectionString) { Pooling = false }.ConnectionString;
            race.Lookup = new SqlServerMessageLookup(connectionString, s_options).FindAsync(s_message, lookupCancellation).AsTask();
            await WaitUntilBlocked(database, race._gateConnection, timeout);
            return race;
        }

        // Returns when the worker has its locks, which is only possible after SQL Server cancels the lookup.
        public async Task DeadlockLookupAsync()
        {
            _worker = (SqlTransaction)await _workerConnection.BeginTransactionAsync(_timeout);
            await ExecuteAsync(_worker, $"""
                INSERT INTO {s_table} (id, transport, destination, message_type, headers, body, created_at)
                VALUES ({Stored(s_message)}, 'events', 'orders', 'order.placed.v1', 0x00, 0x00, SYSUTCDATETIME());
                """);
            await _worker.SaveAsync("claimed", _timeout);
            await ReleaseGateAsync();
            await WaitUntilWorkerBlocksLookupAsync();
            await ExecuteAsync(_worker, $"""
                INSERT INTO {s_dead} (id, transport, destination, message_type, headers, body, created_at, attempts, failed_at)
                SELECT id, transport, destination, message_type, headers, body, created_at, 1, SYSUTCDATETIME()
                FROM {s_table} WHERE id = {Stored(s_message)};
                DELETE FROM {s_table} WHERE id = {Stored(s_message)};
                """);
        }

        // Undoes the move, so that the next attempt also finds nothing in the outbox and then waits for the gate.
        // The savepoint unlocks the dead table for the gate, while the outbox row still blocks the lookup.
        public async Task PrepareNextDeadlockAsync()
        {
            await _worker!.RollbackAsync("claimed", _timeout);
            await CloseGateAsync();
            await _worker.RollbackAsync(_timeout);
            await WaitUntilBlocked(_database, _gateConnection, _timeout);
        }

        public Task CommitMoveAsync()
        {
            return _worker!.CommitAsync(_timeout);
        }

        public Task WaitUntilWorkerBlocksLookupAsync()
        {
            return WaitUntilBlocked(_database, _workerConnection, _timeout);
        }

        public Task ReleaseGateAsync()
        {
            return _gate!.RollbackAsync(_timeout);
        }

        public Task KillLookupSessionAsync()
        {
            return _database.Execute($"""
                DECLARE @kill nvarchar(50) = (SELECT CONCAT('KILL ', session_id) FROM sys.dm_exec_requests
                    WHERE blocking_session_id = {_gateConnection.ServerProcessId});
                EXEC (@kill);
                """);
        }

        public async ValueTask DisposeAsync()
        {
            await _gateConnection.DisposeAsync();
            await _workerConnection.DisposeAsync();
        }

        private async Task CloseGateAsync()
        {
            _gate = (SqlTransaction)await _gateConnection.BeginTransactionAsync(_timeout);
            await ExecuteAsync(_gate, $"SELECT COUNT(*) FROM {s_dead} WITH (TABLOCKX, HOLDLOCK)");
        }

        private async Task ExecuteAsync(SqlTransaction transaction, string sql)
        {
            await using var command = new SqlCommand(sql, transaction.Connection, transaction);
            await command.ExecuteNonQueryAsync(_timeout);
        }
    }
}
