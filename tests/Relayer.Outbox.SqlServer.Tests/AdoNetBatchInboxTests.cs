using System.Collections.Concurrent;
using System.Data.Common;
using System.Text;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Pipeline;
using Relayer.TestFixtures;

namespace Relayer.Outbox.SqlServer.Tests;

[InheritsTests]
[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public class AdoNetBatchInboxTests(SqlServerFixture server) : BatchInboxContractTests
{
    protected override async Task<BatchInboxFixture> CreateFixtureAsync()
    {
        return await StartAsync();
    }

    protected override BatchInboxFixture CreateUnusedFixture()
    {
        return new Database("Server=unused", started: false);
    }

    private async Task<Database> StartAsync()
    {
        var database = new Database(server.ConnectionString, started: true);
        await database.ExecuteAsync(SqlServerOutboxSchema.CreateScript(database.Options) +
            $"CREATE TABLE {database.Table("orders")} (message_id uniqueidentifier NOT NULL)");
        return database;
    }

    [Test]
    public async Task Entity_framework_boundary_rejects_batches_at_startup()
    {
        await using var database = new Database("Server=unused", started: false)
        {
            EntityFrameworkCore = true
        };
        await Assert.That(() => new Consumer(database)).Throws<InvalidOperationException>().WithMessageContaining("on PostgreSQL only");
    }

    [Test]
    public async Task Batches_that_both_find_no_row_repeat_the_insert_and_handle_every_message_once()
    {
        await using var database = await StartAsync();
        await using var first = new Consumer(database);
        await using var second = new Consumer(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ids = Ids(5);

        // A shared key range lets both batches check for their rows, and holds both at the insert.
        await using var blocker = await database.LockEmptyInboxAsync();
        var deliveries = Task.WhenAll(first.DeliverAsync([ids[3], ids[1], ids[0], ids[2]], deadline.Token),
            second.DeliverAsync([ids[1], ids[4], ids[2]], deadline.Token));

        try
        {
            await database.WaitForContentionAsync(deadline.Token, waiters: 2);
        }
        finally
        {
            await blocker.DisposeAsync();
            await deliveries;
        }

        await Assert.That(first.Errors.Concat(second.Errors)).IsEmpty();
        await Assert.That(first.Control.Batches.Concat(second.Control.Batches).SelectMany(static batch => batch)).IsEquivalentTo(ids);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((5L, 5L, 5L));
    }

    [Test]
    public async Task Repeated_insert_keeps_only_the_locks_of_its_own_rows()
    {
        await using var database = await StartAsync();
        await using var first = new Consumer(database);
        await using var second = new Consumer(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ids = Ids(3);
        var locks = new ConcurrentQueue<(int Messages, int Keys)>();
        first.Control.AfterSave = second.Control.AfterSave = async (batch, services) =>
            locks.Enqueue((batch.Count, await database.CountInboxKeyLocksAsync(database.CurrentTransaction(services))));

        await using var blocker = await database.LockEmptyInboxAsync();
        var deliveries = Task.WhenAll(first.DeliverAsync([ids[0], ids[1]], deadline.Token), second.DeliverAsync([ids[1], ids[2]], deadline.Token));

        try
        {
            await database.WaitForContentionAsync(deadline.Token, waiters: 2);
        }
        finally
        {
            await blocker.DisposeAsync();
            await deliveries;
        }

        // Each row has a key in the primary key and one in the retention index. A leftover lock on the message of the
        // other batch could deadlock with a third batch.
        await Assert.That(locks).IsEquivalentTo(new[] { (2, 4), (1, 2) });
    }

    [Test]
    public async Task Racing_batches_handle_every_message_once_without_a_deadlock()
    {
        await using var database = await StartAsync();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ids = Ids(120);
        var consumers = Enumerable.Range(0, 8).Select(_ => new Consumer(database)).ToArray();

        await Task.WhenAll(consumers.Select((consumer, seed) => Task.Run(async () =>
        {
            var random = new Random(seed);

            for (var start = 0; start < ids.Length; start += 10)
            {
                // Every consumer takes the same messages in its own order, so most batches race for new keys.
                var batch = ids[start..(start + 10)];
                random.Shuffle(batch);
                await consumer.DeliverAsync(batch, deadline.Token);
            }
        })));

        await Assert.That(consumers.SelectMany(static consumer => consumer.RawErrors)).IsEmpty();
        await Assert.That(consumers.SelectMany(static consumer => consumer.Control.Batches).SelectMany(static batch => batch)).IsEquivalentTo(ids);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((120L, 120L, 120L));

        foreach (var consumer in consumers)
        {
            await consumer.DisposeAsync();
        }
    }

    [Test]
    public async Task Other_insert_errors_go_to_the_failure_policy()
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database);
        var ids = Ids(2);
        // A duplicate key error that no repeat can solve must not repeat forever.
        await database.ExecuteAsync($"ALTER TABLE {database.Table("inbox")} ADD CONSTRAINT [{database.Options.TablePrefix}one] UNIQUE (consumer)");
        await consumer.DeliverAsync(ids);
        await Assert.That(consumer.Errors.Count).IsEqualTo(2);
        await Assert.That(consumer.RawErrors.All(static item => item.Error is SqlException { Number: 2627 })).IsTrue();
        await Assert.That(consumer.Control.Batches).IsEmpty();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((0L, 0L, 0L));
    }

    [Test]
    public async Task Batches_of_different_sizes_reuse_one_consumer()
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database);
        var ids = Ids(16);
        // The ID buffer keeps old values behind a smaller batch. They must not be recorded.
        await consumer.DeliverAsync(ids[..2]);
        await consumer.DeliverAsync(ids[2..15]);
        await consumer.DeliverAsync(ids[15..]);
        await Assert.That(consumer.Errors).IsEmpty();
        await Assert.That(consumer.Control.Batches.Select(static batch => batch.Length).SequenceEqual([2, 13, 1])).IsTrue();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((16L, 16L, 16L));
    }

    private sealed class EmptyContext(DbContextOptions<EmptyContext> options) : DbContext(options);

    private sealed class Database(string connectionString, bool started) : BatchInboxFixture
    {
        internal bool EntityFrameworkCore;

        private readonly string _prefix = TestContext.Current!.Isolation.GetIsolatedName("batch") + "_";

        internal SqlServerOutboxOptions Options => new() { TablePrefix = _prefix };

        // SQL Server rolls the transaction back after a conversion error outside TRY.
        public override Task EndTransactionAsync(DbTransaction transaction)
        {
            return RunFailingAsync(transaction, "SELECT CONVERT(int, 'x')");
        }

        public override string StockTable => Table("stock");

        internal string Table(string name)
        {
            return $"[dbo].[{_prefix}{name}]";
        }

        public override void AddOutbox(IServiceCollection services)
        {
            services.AddRelayerSqlServerOutbox(Options);
            services.AddDbContext<EmptyContext>(options => options.UseSqlServer(connectionString));
        }

        public override ConsumePipelineBuilder AddBoundary(ConsumePipelineBuilder builder, bool inbox = true)
        {
            return EntityFrameworkCore ? builder.SqlServerEntityFrameworkCore<EmptyContext>("orders", inbox) : builder.SqlServer("orders", connectionString, inbox);
        }

        public override DbTransaction CurrentTransaction(IServiceProvider services)
        {
            return services.GetRequiredService<SqlServerOutbox>().CurrentTransaction!;
        }

        public override Task SaveOrdersAsync(DbTransaction transaction, Guid[] ids)
        {
            var values = new StringBuilder().AppendJoin(", ", ids.Select(static id => $"('{id}')"));
            return RunAsync(transaction, $"INSERT INTO {Table("orders")} VALUES {values}");
        }

        public override Task RejectOutboxRowsAsync(bool reject)
        {
            return ExecuteAsync($"ALTER TABLE {Table("outbox")} " + (reject ? $"WITH NOCHECK ADD CONSTRAINT [{_prefix}reject] CHECK (attempts < 0)" : $"DROP CONSTRAINT [{_prefix}reject]"));
        }

        public override async Task ExecuteAsync(string sql)
        {
            await using var connection = await OpenAsync();
            await using var command = new SqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync();
        }

        public override async Task<(long Orders, long Inbox, long Outbox)> ReadStateAsync()
        {
            await using var connection = await OpenAsync();
            await using var command = new SqlCommand($"SELECT {Count("orders")}, {Count("inbox")}, {Count("outbox")}", connection);
            await using var reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));

            string Count(string table)
            {
                return $"(SELECT COUNT_BIG(*) FROM {Table(table)} WITH (READPAST))";
            }
        }

        public override Task<IAsyncDisposable> HoldRecordAsync(Guid id)
        {
            return HoldAsync($"INSERT INTO {Table("inbox")} (consumer, message_id) VALUES (N'orders', '{id}')");
        }

        internal Task<IAsyncDisposable> LockEmptyInboxAsync()
        {
            return HoldAsync($"SELECT COUNT(*) FROM {Table("inbox")} WITH (HOLDLOCK, INDEX(1))");
        }

        internal async Task<int> CountInboxKeyLocksAsync(DbTransaction transaction)
        {
            await using var command = transaction.Connection!.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "SELECT COUNT(*) FROM sys.dm_tran_locks l JOIN sys.partitions p ON p.hobt_id = l.resource_associated_entity_id " +
            $"WHERE l.request_session_id = @@SPID AND l.resource_type = 'KEY' AND l.resource_database_id = DB_ID() AND p.object_id = OBJECT_ID(N'{Table("inbox")}')";
            return (int)(await command.ExecuteScalarAsync())!;
        }

        private async Task<IAsyncDisposable> HoldAsync(string sql)
        {
            // Disposing the connection rolls the transaction back.
            var connection = await OpenAsync(pooling: false);
            await RunAsync(await connection.BeginTransactionAsync(), sql);
            return connection;
        }

        public override async Task WaitForContentionAsync(CancellationToken cancellationToken, int waiters = 1)
        {
            await using var connection = await OpenAsync();
            await using var command = new SqlCommand("SELECT COUNT(*) FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t " +
                "WHERE r.wait_type LIKE 'LCK%' AND CHARINDEX(@table, t.text) > 0", connection);
            command.Parameters.AddWithValue("@table", Table("inbox"));

            while ((int)(await command.ExecuteScalarAsync(cancellationToken))! < waiters)
            {
                await Task.Delay(10, cancellationToken);
            }
        }

        private async Task<SqlConnection> OpenAsync(bool pooling = true)
        {
            var connection = new SqlConnection(new SqlConnectionStringBuilder(connectionString) { Pooling = pooling }.ConnectionString);
            await connection.OpenAsync();
            return connection;
        }

        public override async ValueTask DisposeAsync()
        {
            if (started)
            {
                await ExecuteAsync($"DROP TABLE IF EXISTS {Table("orders")}, {Table("stock")}, {Table("inbox")}, {Table("outbox")}");
            }
        }
    }
}
