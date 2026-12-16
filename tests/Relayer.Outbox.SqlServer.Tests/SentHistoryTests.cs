using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Relayer.Tool;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer.Tests;

[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public sealed class SentHistoryTests(SqlServerFixture database)
{
    private string ConnectionString => new SqlConnectionStringBuilder(database.ConnectionString) { InitialCatalog = "master" }.ConnectionString;

    [Test]
    [Arguments("direct", true)]
    [Arguments("ordered", true)]
    [Arguments("recovery", true)]
    [Arguments("direct", false)]
    [Arguments("ordered", false)]
    [Arguments("recovery", false)]
    public async Task Every_dispatch_path_records_a_sent_message_only_when_enabled(string path, bool retain)
    {
        var data = Data(retain);
        await data.Create();

        if (!retain)
        {
            // A disabled worker must also run against a schema that predates the history table.
            await data.Execute($"DROP TABLE {Sent(data)}");
        }

        var started = DateTimeOffset.UtcNow.AddMinutes(-5);
        var transport = new Transport();
        Guid[] ids = [Guid.CreateVersion7(), Guid.CreateVersion7(), Guid.CreateVersion7()];
        await Dispatch(data, transport, path, ids);

        await Assert.That(transport.Sent).IsEqualTo(ids.Length);
        await Assert.That(await Count(data.Table)).IsEqualTo(0L);
        var lookup = new SqlServerMessageLookup(ConnectionString, data.Options);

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
            await Assert.That(await Count(Sent(data))).IsEqualTo(3L);
        }
    }

    [Test]
    public async Task Lost_claim_records_nothing()
    {
        var data = Data();
        await data.Create();
        var id = Guid.CreateVersion7();
        await data.Insert(id, DateTimeOffset.UtcNow, lane: 0, expires: DateTimeOffset.UtcNow.AddMinutes(5));
        var lost = new OutboxClaim(id, Guid.NewGuid());
        await Assert.That(await data.Store().CompleteAsync(lost, DateTimeOffset.UtcNow, default)).IsFalse();
        await Assert.That(await data.Store().CompleteBatchAsync(new[] { lost }, default)).IsEqualTo(0L);

        using (var lane = new SqlServerOrderedLane(ConnectionString, data.Options, TimeSpan.FromSeconds(30), 10))
        {
            await using var connection = new SqlConnection(ConnectionString);
            await connection.OpenAsync();
            await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync();
            await Assert.That(await lane.CompleteAsync(connection, transaction, lost, default)).IsFalse();
            await transaction.CommitAsync();
        }

        await Assert.That(await Count(Sent(data))).IsEqualTo(0L);
        await Assert.That(await Count(data.Table)).IsEqualTo(1L);
    }

    [Test]
    public async Task Public_completion_and_batches_record_only_current_claims()
    {
        var data = Data();
        await data.Create();
        var store = data.Store();
        var now = DateTimeOffset.UtcNow;
        var claims = new List<OutboxClaim>();

        for (var i = 0; i < 3; i++)
        {
            var claim = new OutboxClaim(Guid.CreateVersion7(), Guid.NewGuid());
            await data.Insert(claim.MessageId, now);
            await Assert.That(await store.TryClaimAsync(claim, now, now.AddMinutes(5), default)).IsTrue();
            claims.Add(claim);
        }

        await Assert.That(await store.CompleteAsync(claims[0], now, default)).IsTrue();
        var stale = new OutboxClaim(claims[1].MessageId, Guid.NewGuid());
        await Assert.That(await store.CompleteBatchAsync(new[] { stale, claims[2] }, default)).IsEqualTo(1L);
        var lookup = new SqlServerMessageLookup(ConnectionString, data.Options);
        await Assert.That((await lookup.FindAsync(claims[0].MessageId)).SentAt).IsEqualTo(now);
        await Assert.That((await lookup.FindAsync(claims[1].MessageId)).State).IsEqualTo("claimed");
        await Assert.That((await lookup.FindAsync(claims[2].MessageId)).State).IsEqualTo("sent");
        await Assert.That(await Count(Sent(data))).IsEqualTo(2L);
    }

    [Test]
    [Arguments("ordered")]
    [Arguments("recovery")]
    public async Task Message_sent_again_after_a_rolled_back_pass_has_one_record(string path)
    {
        var data = Data();
        await data.Create();
        Guid[] ids = [Guid.CreateVersion7(), Guid.CreateVersion7()];
        using var stop = new CancellationTokenSource();
        var interrupted = new Transport();
        // The broker accepts the first message, then the pass dies while it sends the second one.
        interrupted.Send = () =>
        {
            if (interrupted.Sent == 1)
            {
                stop.Cancel();
                stop.Token.ThrowIfCancellationRequested();
            }
        };

        await Assert.ThrowsAsync<OperationCanceledException>(() => Dispatch(data, interrupted, path, ids, stop.Token));
        await Assert.That(interrupted.Sent).IsEqualTo(1);
        await Assert.That(await Count(Sent(data))).IsEqualTo(0L);

        var transport = new Transport();
        await Dispatch(data, transport, path, []);
        await Assert.That(transport.Sent).IsEqualTo(2);
        await Assert.That(await Count(Sent(data))).IsEqualTo(2L);
        await Assert.That(await Count($"(SELECT DISTINCT id FROM {Sent(data)}) AS ids")).IsEqualTo(2L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Lookup_prefers_the_current_row_and_then_the_latest_record_of_a_reused_id(bool snapshot)
    {
        await using var isolated = new SqlServerTestDatabase(database, "sent");
        await isolated.Create();
        await isolated.Execute($"ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION {(snapshot ? "ON" : "OFF")}");
        var options = new SqlServerOutboxOptions { Schema = "sent]'schema", TablePrefix = "test_", RetainSentMessages = true };
        var data = new StoreData(isolated.ConnectionString, options);
        await data.Create();
        var store = data.Store();
        var lookup = new SqlServerMessageLookup(isolated.ConnectionString, options);
        var id = Guid.CreateVersion7();
        var first = DateTimeOffset.UtcNow;

        for (var sends = 1; sends <= 2; sends++)
        {
            var now = first.AddSeconds(sends);
            await data.Insert(id, now);
            await Assert.That((await lookup.FindAsync(id)).State).IsEqualTo("pending");
            var claim = new OutboxClaim(id, Guid.NewGuid());
            await Assert.That(await store.TryClaimAsync(claim, now, now.AddMinutes(5), default)).IsTrue();
            // An ID that the application reuses must not make the completion fail after the send.
            await Assert.That(await store.CompleteAsync(claim, now, default)).IsTrue();
            var found = await lookup.FindAsync(id);
            await Assert.That(found.State).IsEqualTo("sent");
            await Assert.That(found.SentAt).IsEqualTo(now);
        }

        await data.Execute($"""
            INSERT INTO {SqlServerOutboxSchema.DeadTable(options)} (id, transport, destination, message_type, headers, body, created_at, attempts, failed_at)
            VALUES (0x{id:N}, 'events', 'orders', 'order', 0x, 0x, SYSUTCDATETIME(), 1, SYSUTCDATETIME())
            """);
        await Assert.That((await lookup.FindAsync(id)).State).IsEqualTo("dead");
    }

    [Test]
    public async Task Cleanup_deletes_expired_records_in_bounded_batches_only_when_enabled()
    {
        var data = Data();
        await data.Create();
        await data.Execute($"""
            INSERT INTO {Sent(data)} (id, destination, sent_at)
            SELECT CONVERT(binary(16), NEWID()), 'orders', DATEADD(day, -age.days, SYSUTCDATETIME())
            FROM (VALUES (1), (3), (4), (5), (6), (7)) AS age(days)
            """);

        using (var disabled = Maintenance(Data(retain: false), new(), retention: TimeSpan.FromDays(2)))
        {
            await Assert.That(await disabled.CleanupAsync()).IsEqualTo(0);
        }

        await data.Execute($"DELETE FROM {SqlServerOutboxSchema.LeaseTable(data.Options)}");
        using var worker = Maintenance(data, new(), retention: TimeSpan.FromDays(2));
        await Assert.That(await worker.CleanupAsync()).IsEqualTo(4);
        await Assert.That(worker.CleanupPending).IsTrue();
        await Assert.That(await worker.CleanupAsync()).IsEqualTo(1);
        await Assert.That(worker.CleanupPending).IsFalse();
        await Assert.That(await Count(Sent(data))).IsEqualTo(1L);
    }

    [Test]
    [Arguments("direct")]
    [Arguments("ordered")]
    [Arguments("recovery")]
    public async Task Startup_rejects_an_unusable_history_table_before_dispatch(string path)
    {
        var data = Data();
        await data.Create();
        await data.Insert(Guid.CreateVersion7(), DateTimeOffset.UtcNow.AddDays(-1), path == "ordered" ? 0 : null, orderedHeaders: true);
        var transport = new Transport();
        // SQL Server rejects the completion while the history table has a trigger, so the worker must not send first.
        await data.Execute($"CREATE TRIGGER [dbo].[{data.Options.TablePrefix}audit] ON {Sent(data)} AFTER INSERT AS RETURN;");

        using (var worker = Worker(data, transport, path))
        {
            await Assert.That(() => worker.StartAsync(default)).Throws<SqlException>().WithMessageContaining("trigger");
        }

        await data.Execute($"DROP TABLE {Sent(data)}");

        using (var worker = Worker(data, transport, path))
        {
            await Assert.That(() => worker.StartAsync(default)).Throws<InvalidOperationException>()
                .WithMessageContaining("SqlServerOutboxSchema.CreateScript");
        }

        await Assert.That(transport.Sent).IsEqualTo(0);
        // Rerunning the script adds the table to a database that already has the others.
        await data.Create();

        using (var worker = Worker(data, transport, path))
        {
            await worker.StartAsync(default);
            await worker.StopAsync(default);
        }
    }

    [Test]
    public async Task Command_reports_a_sent_message_and_a_missing_history_table()
    {
        var data = Data();
        await data.Create();
        var id = Guid.CreateVersion7();
        await data.Execute($"INSERT INTO {Sent(data)} (id, destination, sent_at) VALUES (0x{id:N}, 'orders', '2026-01-02T03:04:05Z')");

        var sent = await Locate(data, id, "--sent-history");
        await Assert.That(sent.Error).IsEmpty();
        await Assert.That(sent.Exit).IsEqualTo(0);
        await Assert.That(sent.Output).Contains("State: sent");
        await Assert.That(sent.Output).Contains("Destination: orders");
        await Assert.That(sent.Output).Contains("Sent: 2026-01-02T03:04:05");
        await Assert.That((await Locate(data, id)).Output).Contains("State: not present");

        await data.Execute($"DROP TABLE {Sent(data)}");
        await Assert.That((await Locate(data, id)).Exit).IsEqualTo(0);
        var missing = await Locate(data, id, "--sent-history");
        await Assert.That(missing.Exit).IsEqualTo(1);
        await Assert.That(missing.Error).Contains("SqlServerOutboxSchema.CreateScript");
    }

    private async Task<(int Exit, string Output, string Error)> Locate(StoreData data, Guid id, params string[] options)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var exit = await RelayerCommand.RunAsync(
            ["message", "locate", "--provider", "sqlserver", "--id", id.ToString(), "--prefix", data.Options.TablePrefix, .. options],
            output, error, name => name == "RELAYER_SQLSERVER_CONNECTION_STRING" ? ConnectionString : null);
        return (exit, output.ToString(), error.ToString());
    }

    private async Task Dispatch(StoreData data, Transport transport, string path, Guid[] ids, CancellationToken cancellationToken = default)
    {
        if (path == "direct")
        {
            await Commit(data, transport, ids);
            return;
        }

        foreach (var id in ids)
        {
            await data.Insert(id, DateTimeOffset.UtcNow.AddDays(-1), path == "ordered" ? 0 : null, orderedHeaders: true);
        }

        using var worker = Worker(data, transport, path);

        if (worker is SqlServerOrderedDispatcher ordered)
        {
            await ordered.DispatchLaneAsync(0, cancellationToken);
        }
        else
        {
            await ((SqlServerMaintenanceWorker)worker).SweepAsync(cancellationToken);
        }
    }

    // Commits through the registered outbox, so the hosted worker receives the rows directly.
    private async Task Commit(StoreData data, Transport transport, Guid[] ids)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton<ITransport>(transport);
        services.AddRelayerSqlServerOutbox(new SqlServerOutboxOptions { TablePrefix = data.Options.TablePrefix, DispatchStoreName = "store" });
        services.AddRelayerSqlServerDirectDispatch("store", ConnectionString, data.Options);
        await using var provider = services.BuildServiceProvider();
        var worker = provider.GetRequiredKeyedService<SqlServerDirectDispatcher>("store");
        await worker.StartAsync(default);

        await using (var scope = provider.CreateAsyncScope())
        {
            var outbox = scope.ServiceProvider.GetRequiredService<SqlServerOutbox>();
            await using var transaction = await outbox.BeginTransactionAsync(ConnectionString);

            foreach (var id in ids)
            {
                await outbox.EnlistAsync(new(id, "events", "order.placed.v1", new OutgoingMessage("orders", new byte[] { 1 }), DateTimeOffset.UtcNow), default);
            }

            await transaction.CommitAsync();
        }

        // Stopping drains the queued commit.
        await worker.StopAsync(default);
    }

    private BackgroundService Worker(StoreData data, Transport transport, string path)
    {
        return path switch
        {
            "direct" => new SqlServerDirectDispatcher(ConnectionString, data.Options, new(), [transport], NullLogger<SqlServerDirectDispatcher>.Instance),
            "ordered" => new SqlServerOrderedDispatcher(ConnectionString, new()
            {
                TablePrefix = data.Options.TablePrefix,
                Lanes = 1,
                RetainSentMessages = data.Options.RetainSentMessages
            }, [transport], NullLogger<SqlServerOrderedDispatcher>.Instance),
            _ => Maintenance(data, transport, TimeSpan.FromDays(7))
        };
    }

    private SqlServerMaintenanceWorker Maintenance(StoreData data, Transport transport, TimeSpan retention)
    {
        return new(ConnectionString, new()
        {
            TablePrefix = data.Options.TablePrefix,
            RetainSentMessages = data.Options.RetainSentMessages,
            SentRetention = retention,
            RecoveryDelay = TimeSpan.Zero,
            BatchSize = 4,
            CleanupBatchLimit = 1
        }, [transport], NullLogger<SqlServerMaintenanceWorker>.Instance);
    }

    private StoreData Data(bool retain = true)
    {
        return new(ConnectionString, new()
        {
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("h") + "_",
            RetainSentMessages = retain
        });
    }

    private static string Sent(StoreData data)
    {
        return SqlServerOutboxSchema.SentTable(data.Options);
    }

    private async Task<long> Count(string source)
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand($"SELECT COUNT_BIG(*) FROM {source}", connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private sealed class Transport : ITransport
    {
        private int _sent;

        internal int Sent => Volatile.Read(ref _sent);

        internal Action? Send
        {
            get; set;
        }

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true,
                MaxBatchSize = 1
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Send?.Invoke();
            Interlocked.Increment(ref _sent);
            return ValueTask.CompletedTask;
        }

        public async ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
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

// Registration and validation only; no test here opens a connection.
public sealed class SentHistoryRegistrationTests
{
    private const string ConnectionString = "Server=unused;Database=orders";

    [Test]
    public async Task Workers_on_the_same_tables_must_agree()
    {
        static IServiceCollection Direct()
        {
            return new ServiceCollection().AddRelayerSqlServerDirectDispatch("orders", ConnectionString, new SqlServerOutboxOptions { RetainSentMessages = true });
        }

        await Assert.That(() => Direct().AddRelayerSqlServerMaintenance("orders", "Server=UNUSED;Database=orders"))
            .Throws<InvalidOperationException>().WithMessageContaining("RetainSentMessages");
        await Assert.That(() => Direct().AddRelayerSqlServerOrderedDispatch("orders", ConnectionString, new SqlServerOrderedDispatchOptions { Schema = "dbo" }))
            .Throws<InvalidOperationException>().WithMessageContaining("RetainSentMessages");

        // Other tables, or another database, are another store.
        var services = Direct()
            .AddRelayerSqlServerMaintenance("orders", ConnectionString, new SqlServerMaintenanceOptions { RetainSentMessages = true })
            .AddRelayerSqlServerMaintenance("prefix", ConnectionString, new SqlServerMaintenanceOptions { TablePrefix = "other_" })
            .AddRelayerSqlServerMaintenance("schema", ConnectionString, new SqlServerMaintenanceOptions { Schema = "other" })
            .AddRelayerSqlServerMaintenance("database", "Server=unused;Database=billing")
            .AddRelayerSqlServerMaintenance("server", "Server=other;Database=orders");
        await Assert.That(services.Count(static descriptor => descriptor.ServiceType == typeof(SqlServerMaintenanceWorker))).IsEqualTo(5);
    }

    [Test]
    public async Task Options_bind_from_configuration_and_retention_must_be_positive()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["RetainSentMessages"] = "true",
            ["SentRetention"] = "2.00:00:00"
        }).Build();
        await using var provider = new ServiceCollection().AddLogging()
            .AddRelayerSqlServerOutbox(configuration)
            .AddRelayerSqlServerOrderedDispatch("orders", ConnectionString, configuration)
            .AddRelayerSqlServerMaintenance("orders", ConnectionString, configuration)
            .BuildServiceProvider();
        await Assert.That(provider.GetRequiredService<IOptionsMonitor<SqlServerOutboxOptions>>().CurrentValue.RetainSentMessages).IsTrue();
        await Assert.That(provider.GetRequiredService<IOptionsMonitor<SqlServerOrderedDispatchOptions>>().Get("orders").RetainSentMessages).IsTrue();
        var maintenance = provider.GetRequiredService<IOptionsMonitor<SqlServerMaintenanceOptions>>().Get("orders");
        await Assert.That(maintenance.RetainSentMessages).IsTrue();
        await Assert.That(maintenance.SentRetention).IsEqualTo(TimeSpan.FromDays(2));
        await Assert.That(new SqlServerMaintenanceOptions().RetainSentMessages).IsFalse();
        await Assert.That(() => new SqlServerMaintenanceOptions { SentRetention = TimeSpan.Zero }.Validate())
            .Throws<ArgumentOutOfRangeException>().WithMessageContaining("SentRetention");
    }
}
