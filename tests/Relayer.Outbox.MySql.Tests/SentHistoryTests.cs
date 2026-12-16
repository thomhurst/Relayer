using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Relayer.Tool;
using Relayer.Transports;

namespace Relayer.Outbox.MySql.Tests;

public sealed class SentHistoryTests
{
    private static readonly MySqlOutboxOptions s_retained = new() { RetainSentMessages = true };

    [Test]
    [Arguments("direct", true)]
    [Arguments("ordered", true)]
    [Arguments("recovery", true)]
    [Arguments("direct", false)]
    [Arguments("ordered", false)]
    [Arguments("recovery", false)]
    public async Task Every_dispatch_path_records_a_sent_message_only_when_enabled(string path, bool retain)
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();

        if (!retain)
        {
            // A disabled worker must also run against a schema that predates the history table.
            await data.Execute("DROP TABLE relayer_sent");
        }

        var started = DateTimeOffset.UtcNow.AddMinutes(-5);
        var transport = new Transport();
        Guid[] ids = [Guid.CreateVersion7(), Guid.CreateVersion7(), Guid.CreateVersion7()];
        await Dispatch(data, transport, path, ids, retain);

        await Assert.That(transport.Sent).IsEqualTo(ids.Length);
        await Assert.That(await Count(data, "relayer_outbox")).IsEqualTo(0L);
        var lookup = new MySqlMessageLookup(data.Source, new()
        {
            RetainSentMessages = retain
        });

        foreach (var id in ids)
        {
            var found = await lookup.FindAsync(id);

            if (retain)
            {
                await Assert.That(found.State).IsEqualTo("sent");
                await Assert.That(found.Destination).IsEqualTo("orders");
                await Assert.That(found.SentAt!.Value).IsGreaterThan(started);
            }
            else
            {
                await Assert.That(found.State).IsEqualTo("not present");
                await Assert.That(found.SentAt).IsNull();
            }
        }

        if (retain)
        {
            await Assert.That(await Count(data, "relayer_sent")).IsEqualTo(3L);
        }
    }

    [Test]
    public async Task Lost_claim_records_nothing()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var id = Guid.CreateVersion7();
        await data.Insert(id, DateTimeOffset.UtcNow, lane: 0, expires: DateTimeOffset.UtcNow.AddMinutes(5));
        var lost = new OutboxClaim(id, Guid.NewGuid());

        using (var store = new MySqlOutboxStore(data.Source, s_retained))
        {
            await Assert.That(await store.CompleteAsync(lost, DateTimeOffset.UtcNow, default)).IsFalse();
            await Assert.That(await store.CompleteBatchAsync(new[] { lost }, DateTimeOffset.UtcNow, default)).IsEqualTo(0L);
        }

        using (var lane = new MySqlOrderedLane(data.Source, s_retained, TimeSpan.FromSeconds(30), 10))
        {
            await using var connection = await data.Source.OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync();
            await Assert.That(await lane.CompleteAsync(connection, transaction, lost, default)).IsFalse();
            await transaction.CommitAsync();
        }

        await Assert.That(await Count(data, "relayer_sent")).IsEqualTo(0L);
        await Assert.That(await Count(data, "relayer_outbox")).IsEqualTo(1L);
    }

    [Test]
    public async Task Public_completion_and_batches_record_only_current_claims()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        using var store = new MySqlOutboxStore(data.Source, s_retained);
        var claims = await Claim(data, store, 3);
        var now = DateTimeOffset.UtcNow;

        await Assert.That(await store.CompleteAsync(claims[0], now, default)).IsTrue();
        var stale = new OutboxClaim(claims[1].MessageId, Guid.NewGuid());
        await Assert.That(await store.CompleteBatchAsync(new[] { stale, claims[2] }, now, default)).IsEqualTo(1L);
        var lookup = new MySqlMessageLookup(data.Source, s_retained);
        await Assert.That((await lookup.FindAsync(claims[0].MessageId)).State).IsEqualTo("sent");
        await Assert.That((await lookup.FindAsync(claims[1].MessageId)).State).IsEqualTo("claimed");
        await Assert.That((await lookup.FindAsync(claims[2].MessageId)).State).IsEqualTo("sent");
        await Assert.That(await Count(data, "relayer_sent")).IsEqualTo(2L);
    }

    [Test]
    public async Task Claim_that_expires_between_the_statements_still_completes()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var id = Guid.CreateVersion7();
        await data.Insert(id, DateTimeOffset.UtcNow.AddMinutes(-1), lane: 0);
        // Recording the message moves this session's clock past the claim's expiry.
        await data.Execute("CREATE TRIGGER expire AFTER INSERT ON relayer_sent FOR EACH ROW SET SESSION timestamp = UNIX_TIMESTAMP() + 3600");
        using var lane = new MySqlOrderedLane(data.Source, s_retained, TimeSpan.FromMinutes(5), 10);
        await using var connection = await data.Source.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        var claim = new OutboxClaim(id, Guid.NewGuid());
        await Assert.That(await lane.ClaimAsync(connection, transaction, claim, default)).IsTrue();
        await Assert.That(await lane.CompleteAsync(connection, transaction, claim, default)).IsTrue();

        await using (var clock = new MySqlCommand("SELECT UTC_TIMESTAMP(6) > SYSDATE(6) + INTERVAL 30 MINUTE", connection, transaction))
        {
            await Assert.That(Convert.ToInt64(await clock.ExecuteScalarAsync())).IsEqualTo(1L);
        }

        await transaction.CommitAsync();
        await Assert.That(await Count(data, "relayer_sent")).IsEqualTo(1L);
        await Assert.That(await Count(data, "relayer_outbox")).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failure_between_the_insert_and_the_delete_changes_neither_table(bool batch)
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        using var store = new MySqlOutboxStore(data.Source, s_retained);
        var claims = await Claim(data, store, batch ? 3 : 1);
        await FailDelete(data, claims[^1].MessageId);

        await Assert.That(async () => batch
                ? await store.CompleteBatchAsync(claims, DateTimeOffset.UtcNow, default)
                : await store.CompleteAsync(claims[0], DateTimeOffset.UtcNow, default) ? 1 : 0)
            .Throws<MySqlException>().WithMessageContaining("delete failed");
        await Assert.That(await Count(data, "relayer_sent")).IsEqualTo(0L);
        await Assert.That(await Count(data, "relayer_outbox")).IsEqualTo((long)claims.Length);

        // The same claims complete once the failure is gone, so no transaction or command state is left behind.
        await data.Execute("DROP TRIGGER fail_delete");
        await Assert.That(await store.CompleteBatchAsync(claims, DateTimeOffset.UtcNow, default)).IsEqualTo((long)claims.Length);
        await Assert.That(await Count(data, "relayer_sent")).IsEqualTo((long)claims.Length);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Rolled_back_batch_reports_no_settled_message(bool retain)
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var options = new MySqlOutboxOptions { RetainSentMessages = retain };
        using var store = new MySqlOutboxStore(data.Source, options);
        var claims = await Claim(data, store, 2);
        using var mutations = new MySqlDispatchMutations(MySqlSentHistory.Complete(options, "id = @id AND claim_token = @token"), recordsHistory: retain);
        await using var connection = await data.Source.OpenConnectionAsync();
        var settled = new bool[2];
        await FailDelete(data, claims[1].MessageId);
        mutations.Prepare(claims, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow);
        await Assert.That(async () => await mutations.ExecuteAsync(connection, settled, default)).Throws<MySqlException>();
        await Assert.That(settled).DoesNotContain(true);

        await data.Execute("DROP TRIGGER fail_delete");
        mutations.Prepare(claims, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow);
        await Assert.That(await mutations.ExecuteAsync(connection, settled, default)).IsEqualTo(2L);
        await Assert.That(settled).DoesNotContain(false);
    }

    [Test]
    [Arguments("direct")]
    [Arguments("ordered")]
    [Arguments("recovery")]
    public async Task Message_sent_again_after_a_failed_completion_has_one_record(string path)
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var id = Guid.CreateVersion7();
        await FailDelete(data, id);
        var transport = new Transport();

        // The broker accepts the message, then its completion fails. The unordered workers log the failure and keep running.
        if (path == "ordered")
        {
            await Assert.That(() => Dispatch(data, transport, path, [id])).Throws<MySqlException>();
        }
        else
        {
            await Dispatch(data, transport, path, [id]);
        }

        await Assert.That(transport.Sent).IsEqualTo(1);
        await Assert.That(await Count(data, "relayer_sent")).IsEqualTo(0L);
        await Assert.That(await Count(data, "relayer_outbox")).IsEqualTo(1L);

        await data.Execute("""
            DROP TRIGGER fail_delete;
            DELETE FROM relayer_leases;
            UPDATE relayer_outbox SET claim_token = NULL, claim_expires_at = NULL, deliver_at = NULL, created_at = created_at - INTERVAL 1 DAY;
            """);
        await Dispatch(data, transport, path == "direct" ? "recovery" : path, []);
        await Assert.That(transport.Sent).IsEqualTo(2);
        await Assert.That(await Count(data, "relayer_sent")).IsEqualTo(1L);
        await Assert.That(await Count(data, "relayer_outbox")).IsEqualTo(0L);
    }

    [Test]
    public async Task Lookup_prefers_the_current_row_and_then_the_latest_record_of_a_reused_id()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        using var store = new MySqlOutboxStore(data.Source, s_retained);
        var lookup = new MySqlMessageLookup(data.Source, s_retained);
        var id = Guid.CreateVersion7();
        await data.Execute($"INSERT INTO relayer_sent (id, destination, sent_at) VALUES ({Stored(id)}, 'before', '2026-01-02 03:04:05')");
        await Assert.That((await lookup.FindAsync(id)).SentAt).IsEqualTo(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));

        var now = DateTimeOffset.UtcNow;
        await data.Insert(id, now);
        await Assert.That((await lookup.FindAsync(id)).State).IsEqualTo("pending");
        var claim = new OutboxClaim(id, Guid.NewGuid());
        await Assert.That(await store.TryClaimAsync(claim, now, now.AddMinutes(5), default)).IsTrue();
        // An ID that the application reuses must not make the completion fail after the send.
        await Assert.That(await store.CompleteAsync(claim, now, default)).IsTrue();
        var found = await lookup.FindAsync(id);
        await Assert.That(found.State).IsEqualTo("sent");
        await Assert.That(found.Destination).IsEqualTo("orders");
        await Assert.That(found.SentAt!.Value).IsGreaterThan(now.AddMinutes(-5));
        await Assert.That(await Count(data, "relayer_sent")).IsEqualTo(1L);

        await data.Execute($"""
            INSERT INTO relayer_dead (id, transport, destination, message_type, headers, body, created_at, attempts, failed_at)
            VALUES ({Stored(id)}, 'events', 'orders', 'order', X'', X'', UTC_TIMESTAMP(6), 1, UTC_TIMESTAMP(6))
            """);
        var dead = await lookup.FindAsync(id);
        await Assert.That(dead.State).IsEqualTo("dead");
        await Assert.That(dead.SentAt).IsNull();
    }

    [Test]
    public async Task Cleanup_deletes_expired_records_in_bounded_batches_only_when_enabled()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        await data.Execute("""
            INSERT INTO relayer_sent (id, destination, sent_at)
            SELECT UUID_TO_BIN(UUID()), 'orders', UTC_TIMESTAMP(6) - INTERVAL age.days DAY
            FROM (VALUES ROW(1), ROW(3), ROW(4), ROW(5), ROW(6), ROW(7)) AS age(days)
            """);

        using (var disabled = Maintenance(data, new(), retain: false, TimeSpan.FromDays(2)))
        {
            await Assert.That(await disabled.CleanupAsync()).IsEqualTo(0);
        }

        await data.Execute("DELETE FROM relayer_leases");
        using var worker = Maintenance(data, new(), retain: true, TimeSpan.FromDays(2));
        await Assert.That(await worker.CleanupAsync()).IsEqualTo(4);
        await Assert.That(worker.CleanupPending).IsTrue();
        await Assert.That(await worker.CleanupAsync()).IsEqualTo(1);
        await Assert.That(worker.CleanupPending).IsFalse();
        await Assert.That(await Count(data, "relayer_sent")).IsEqualTo(1L);
    }

    [Test]
    [Arguments("direct")]
    [Arguments("ordered")]
    [Arguments("recovery")]
    public async Task Startup_rejects_an_unusable_history_table_before_dispatch(string path)
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        await data.Insert(Guid.CreateVersion7(), DateTimeOffset.UtcNow.AddDays(-1), path == "ordered" ? 0 : null);
        var transport = new Transport();
        // A worker that can use every other table, but cannot write to the history table, must not send first.
        var user = "relayer_" + Guid.NewGuid().ToString("N")[..16];
        await data.Execute($"""
            CREATE USER '{user}' IDENTIFIED BY 'relayer-test';
            GRANT SELECT, INSERT, UPDATE, DELETE ON relayer_outbox TO '{user}';
            GRANT SELECT ON relayer_sent TO '{user}';
            """);

        await using (var restricted = new MySqlDataSource(new MySqlConnectionStringBuilder(data.Source.ConnectionString)
        {
            UserID = user,
            Password = "relayer-test",
            AllowPublicKeyRetrieval = true
        }.ConnectionString))
        {
            using var worker = Worker(restricted, transport, path);
            await Assert.That(() => worker.StartAsync(default)).Throws<MySqlException>().WithMessageContaining("relayer_sent");
        }

        await data.Execute($"DROP USER '{user}'; DROP TABLE relayer_sent");

        using (var worker = Worker(data.Source, transport, path))
        {
            await Assert.That(() => worker.StartAsync(default)).Throws<InvalidOperationException>()
                .WithMessageContaining("MySqlOutboxSchema.CreateScript");
        }

        await Assert.That(transport.Sent).IsEqualTo(0);
        // Rerunning the script adds the table to a database that already has the others.
        await data.Execute(MySqlOutboxSchema.CreateScript(data.Options));

        using (var worker = Worker(data.Source, transport, path))
        {
            await worker.StartAsync(default);
            await worker.StopAsync(default);
        }
    }

    [Test]
    public async Task Command_reports_a_sent_message_and_a_missing_history_table()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var id = Guid.CreateVersion7();
        await data.Execute($"INSERT INTO relayer_sent (id, destination, sent_at) VALUES ({Stored(id)}, 'orders', '2026-01-02 03:04:05')");

        var sent = await Locate(data, id, "--sent-history");
        await Assert.That(sent.Error).IsEmpty();
        await Assert.That(sent.Exit).IsEqualTo(0);
        await Assert.That(sent.Output).Contains("State: sent");
        await Assert.That(sent.Output).Contains("Destination: orders");
        await Assert.That(sent.Output).Contains("Sent: 2026-01-02T03:04:05");
        await Assert.That((await Locate(data, id)).Output).Contains("State: not present");

        await data.Execute("DROP TABLE relayer_sent");
        await Assert.That((await Locate(data, id)).Exit).IsEqualTo(0);
        var missing = await Locate(data, id, "--sent-history");
        await Assert.That(missing.Exit).IsEqualTo(1);
        await Assert.That(missing.Error).Contains("MySqlOutboxSchema.CreateScript");
    }

    private static async Task<(int Exit, string Output, string Error)> Locate(MySqlFixture data, Guid id, params string[] options)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var exit = await RelayerCommand.RunAsync(["message", "locate", "--provider", "mysql", "--id", id.ToString(), .. options],
            output, error, name => name == "RELAYER_MYSQL_CONNECTION_STRING" ? data.Source.ConnectionString : null);
        return (exit, output.ToString(), error.ToString());
    }

    private static async Task<OutboxClaim[]> Claim(MySqlFixture data, MySqlOutboxStore store, int count)
    {
        var now = DateTimeOffset.UtcNow;
        var claims = new OutboxClaim[count];

        for (var i = 0; i < count; i++)
        {
            claims[i] = new(Guid.CreateVersion7(), Guid.NewGuid());
            await data.Insert(claims[i].MessageId, now);
            await Assert.That(await store.TryClaimAsync(claims[i], now, now.AddMinutes(5), default)).IsTrue();
        }

        return claims;
    }

    private static Task FailDelete(MySqlFixture data, Guid id)
    {
        return data.Execute($"""
            CREATE TRIGGER fail_delete BEFORE DELETE ON relayer_outbox FOR EACH ROW
            IF OLD.id = {Stored(id)} THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'delete failed'; END IF
            """);
    }

    private static async Task Dispatch(MySqlFixture data, Transport transport, string path, Guid[] ids, bool retain = true)
    {
        if (path == "direct")
        {
            await Commit(data, transport, ids, retain);
            return;
        }

        foreach (var id in ids)
        {
            await data.Insert(id, DateTimeOffset.UtcNow.AddDays(-1), path == "ordered" ? 0 : null);
        }

        using var worker = Worker(data.Source, transport, path, retain);

        if (worker is MySqlOrderedDispatcher ordered)
        {
            await ordered.DispatchLaneAsync(0, default);
        }
        else
        {
            await ((MySqlMaintenanceWorker)worker).SweepAsync();
        }
    }

    // Commits through the registered outbox, so the hosted worker receives the rows directly.
    private static async Task Commit(MySqlFixture data, Transport transport, Guid[] ids, bool retain)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton<ITransport>(transport);
        services.AddRelayerMySqlOutbox(new MySqlOutboxOptions { DispatchStoreName = "store" });
        services.AddRelayerMySqlDirectDispatch("store", data.Source, new MySqlOutboxOptions { RetainSentMessages = retain });
        await using var provider = services.BuildServiceProvider();
        var worker = provider.GetRequiredKeyedService<MySqlDirectDispatcher>("store");
        await worker.StartAsync(default);

        await using (var scope = provider.CreateAsyncScope())
        {
            var outbox = scope.ServiceProvider.GetRequiredService<MySqlOutbox>();
            await using var transaction = await outbox.BeginTransactionAsync(data.Source);

            foreach (var id in ids)
            {
                await outbox.EnlistAsync(new(id, "events", "order.placed.v1", new OutgoingMessage("orders", new byte[] { 1 }), DateTimeOffset.UtcNow), default);
            }

            await transaction.CommitAsync();
        }

        // Stopping drains the queued commit.
        await worker.StopAsync(default);
    }

    private static BackgroundService Worker(MySqlDataSource source, Transport transport, string path, bool retain = true)
    {
        return path switch
        {
            "direct" => new MySqlDirectDispatcher(source, new() { RetainSentMessages = retain }, new(), [transport], NullLogger<MySqlDirectDispatcher>.Instance),
            "ordered" => new MySqlOrderedDispatcher(source, new()
            {
                Lanes = 1,
                RetainSentMessages = retain
            }, [transport], NullLogger<MySqlOrderedDispatcher>.Instance),
            _ => Maintenance(source, transport, retain, TimeSpan.FromDays(7))
        };
    }

    private static MySqlMaintenanceWorker Maintenance(MySqlFixture data, Transport transport, bool retain, TimeSpan retention)
    {
        return Maintenance(data.Source, transport, retain, retention);
    }

    private static MySqlMaintenanceWorker Maintenance(MySqlDataSource source, Transport transport, bool retain, TimeSpan retention)
    {
        return new(source, new()
        {
            RetainSentMessages = retain,
            SentRetention = retention,
            RecoveryDelay = TimeSpan.Zero,
            BatchSize = 4,
            CleanupBatchLimit = 1
        }, [transport], NullLogger<MySqlMaintenanceWorker>.Instance);
    }

    private static async Task<long> Count(MySqlFixture data, string table)
    {
        await using var command = data.Source.CreateCommand($"SELECT COUNT(*) FROM {table}");
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static string Stored(Guid id)
    {
        return $"X'{id:N}'";
    }

    private sealed class Transport : ITransport
    {
        private int _sent;

        internal int Sent => Volatile.Read(ref _sent);

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true,
                MaxBatchSize = 10
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _sent);
            return ValueTask.CompletedTask;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            Interlocked.Add(ref _sent, messages.Length);
            return ValueTask.CompletedTask;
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

// Registration and validation only; no test here opens a connection.
public sealed class SentHistoryRegistrationTests
{
    [Test]
    public async Task Workers_on_the_same_tables_must_agree()
    {
        await using var source = new MySqlDataSource("Server=unused;Database=orders");
        await using var sameTarget = new MySqlDataSource("Server=UNUSED;Database=orders;User ID=worker");
        await using var otherDatabase = new MySqlDataSource("Server=unused;Database=billing");
        await using var otherServer = new MySqlDataSource("Server=other;Database=orders");
        await using var otherPort = new MySqlDataSource("Server=unused;Port=3307;Database=orders");

        IServiceCollection Direct()
        {
            return new ServiceCollection().AddRelayerMySqlDirectDispatch("orders", source, new MySqlOutboxOptions { RetainSentMessages = true });
        }

        await Assert.That(() => Direct().AddRelayerMySqlMaintenance("orders", sameTarget))
            .Throws<InvalidOperationException>().WithMessageContaining("RetainSentMessages");
        await Assert.That(() => Direct().AddRelayerMySqlOrderedDispatch("orders", source))
            .Throws<InvalidOperationException>().WithMessageContaining("RetainSentMessages");

        // Other tables, or another database, are another store.
        var services = Direct()
            .AddRelayerMySqlMaintenance("orders", source, new MySqlMaintenanceOptions { RetainSentMessages = true })
            .AddRelayerMySqlMaintenance("prefix", source, new MySqlMaintenanceOptions { TablePrefix = "other_" })
            .AddRelayerMySqlMaintenance("database", otherDatabase)
            .AddRelayerMySqlMaintenance("server", otherServer)
            .AddRelayerMySqlMaintenance("port", otherPort);
        await Assert.That(services.Count(static descriptor => descriptor.ServiceType == typeof(MySqlMaintenanceWorker))).IsEqualTo(5);
    }

    [Test]
    public async Task Options_bind_from_configuration_and_retention_must_be_positive()
    {
        await using var source = new MySqlDataSource("Server=unused;Database=orders");
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["RetainSentMessages"] = "true",
            ["SentRetention"] = "2.00:00:00"
        }).Build();
        await using var provider = new ServiceCollection().AddLogging()
            .AddRelayerMySqlOutbox(configuration)
            .AddRelayerMySqlOrderedDispatch("orders", source, configuration)
            .AddRelayerMySqlMaintenance("orders", source, configuration)
            .BuildServiceProvider();
        await Assert.That(provider.GetRequiredService<IOptionsMonitor<MySqlOutboxOptions>>().CurrentValue.RetainSentMessages).IsTrue();
        await Assert.That(provider.GetRequiredService<IOptionsMonitor<MySqlOrderedDispatchOptions>>().Get("orders").RetainSentMessages).IsTrue();
        var maintenance = provider.GetRequiredService<IOptionsMonitor<MySqlMaintenanceOptions>>().Get("orders");
        await Assert.That(maintenance.RetainSentMessages).IsTrue();
        await Assert.That(maintenance.SentRetention).IsEqualTo(TimeSpan.FromDays(2));
        await Assert.That(new MySqlMaintenanceOptions().RetainSentMessages).IsFalse();
        await Assert.That(() => new MySqlMaintenanceOptions { SentRetention = TimeSpan.Zero }.Validate())
            .Throws<ArgumentOutOfRangeException>().WithMessageContaining("SentRetention");
    }
}
