using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using Relayer.Pipeline;
using Relayer.TestFixtures;

namespace Relayer.Outbox.MySql.Tests;

[InheritsTests]
public class AdoNetBatchInboxTests : BatchInboxContractTests
{
    protected override async Task<BatchInboxFixture> CreateFixtureAsync()
    {
        return await StartAsync();
    }

    protected override BatchInboxFixture CreateUnusedFixture()
    {
        return new Database(null);
    }

    internal static async Task<Database> StartAsync(string settings = "", IsolationLevel isolationLevel = IsolationLevel.Unspecified)
    {
        var server = new MySqlFixture();

        try
        {
            await server.StartAsync();
            await server.Execute("CREATE TABLE orders (message_id BINARY(16) NOT NULL) ENGINE=InnoDB; " +
                "CREATE TABLE deadlock (id INT PRIMARY KEY) ENGINE=InnoDB");
            return new(server, settings, isolationLevel);
        }
        catch
        {
            await server.DisposeAsync();
            throw;
        }
    }

    [Test]
    [Arguments(IsolationLevel.RepeatableRead)]
    [Arguments(IsolationLevel.ReadCommitted)]
    public async Task Racing_batches_handle_every_message_once_without_a_deadlock(IsolationLevel isolationLevel)
    {
        await using var database = await StartAsync(isolationLevel: isolationLevel);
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
    public async Task Batch_locks_only_the_records_of_its_own_messages()
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database);
        var ids = Ids(5);
        await consumer.DeliverAsync([ids[1], ids[3]]);
        var locks = new ConcurrentQueue<string>();
        consumer.Control.AfterSave = async (_, services) =>
        {
            foreach (var mode in await database.ReadInboxLocksAsync(database.CurrentTransaction(services)))
            {
                locks.Enqueue(mode);
            }
        };
        // One message was handled before. A gap lock on its key would stop other batches from recording new messages.
        await consumer.DeliverAsync([ids[4], ids[1], ids[2]]);
        await Assert.That(consumer.Control.Batches.Last().SequenceEqual([ids[4], ids[2]])).IsTrue();
        await Assert.That(locks).IsNotEmpty();
        await Assert.That(locks.All(static mode => mode.Contains("REC_NOT_GAP", StringComparison.Ordinal))).IsTrue();
        await Assert.That(locks.Count).IsEqualTo(3);
    }

    [Test]
    public async Task Existing_record_with_the_same_timestamp_is_still_a_duplicate()
    {
        await using var database = await StartAsync();
        var ids = Ids(3);
        const long Marker = 1_797_925_167_432_370;
        await database.ExecuteAsync("INSERT INTO relayer_inbox (consumer, message_id, processed_at) VALUES " +
            $"('orders', {Literal(ids[0])}, TIMESTAMPADD(MICROSECOND, {Marker}, '1970-01-01')), ('orders', {Literal(ids[1])}, '2026-01-02')");
        var sql = MySqlInbox.InsertBatchSql(new());
        // Replaces the random marker of the first statement.
        sql = $"DO LAST_INSERT_ID({Marker})" + sql[sql.IndexOf(';')..];
        await using var connection = await database.Source.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await using var command = new MySqlCommand(sql, connection, transaction);
        command.Parameters.AddWithValue("consumer", "orders"u8.ToArray());
        command.Parameters.AddWithValue("ids", $"[\"{ids[0]:N}\",\"{ids[2]:N}\",\"{ids[1]:N}\",\"{ids[2]:N}\"]");
        var inserted = new HashSet<Guid>();
        var id = new byte[16];

        await using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                reader.GetBytes(0, 0, id, 0, id.Length);
                inserted.Add(new Guid(id, bigEndian: true));
            }
        }

        await Assert.That(inserted).IsEquivalentTo([ids[2]]);
        // Other records keep their time, which retention uses.
        command.CommandText = $"SELECT COUNT(*) FROM relayer_inbox WHERE message_id = {Literal(ids[1])} AND processed_at = '2026-01-02'";
        await Assert.That(await command.ExecuteScalarAsync()).IsEqualTo(1L);
    }

    [Test]
    public async Task Insert_errors_go_to_the_failure_policy()
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database);
        // INSERT IGNORE would hide this error, and the messages would complete without their work.
        await database.ExecuteAsync("ALTER TABLE relayer_inbox ADD CONSTRAINT refuse CHECK (consumer <> 'orders')");
        await consumer.DeliverAsync(Ids(2));
        await Assert.That(consumer.RawErrors.Count).IsEqualTo(2);
        await Assert.That(consumer.RawErrors.All(static item => item.Error is MySqlException)).IsTrue();
        await Assert.That(consumer.Control.Batches).IsEmpty();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((0L, 0L, 0L));
    }

    [Test]
    [Arguments("")]
    [Arguments(";UseAffectedRows=true;GuidFormat=Char36;DateTimeKind=Utc")]
    public async Task Batches_of_different_sizes_reuse_one_consumer_with_any_connection_settings(string settings)
    {
        await using var database = await StartAsync(settings);
        await using var consumer = new Consumer(database);
        var ids = Ids(16);
        // The ID buffer keeps old values behind a smaller batch. They must not be recorded.
        await consumer.DeliverAsync(ids[..2]);
        await consumer.DeliverAsync(ids[2..15]);
        await consumer.DeliverAsync(ids[14..]);
        await Assert.That(consumer.Errors).IsEmpty();
        await Assert.That(consumer.Control.Batches.Select(static batch => batch.Length).SequenceEqual([2, 13, 1])).IsTrue();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((16L, 16L, 16L));
    }

    private static string Literal(Guid id)
    {
        return $"X'{id:N}'";
    }

    internal sealed class Database : BatchInboxFixture
    {
        private readonly MySqlFixture? _server;
        private readonly IsolationLevel _isolationLevel;

        internal Database(MySqlFixture? server, string settings = "", IsolationLevel isolationLevel = IsolationLevel.Unspecified)
        {
            _server = server;
            _isolationLevel = isolationLevel;
            ConnectionString = server is null ? "Server=unused" : server.ConnectionString + settings;
            Source = new(ConnectionString);
        }

        internal string ConnectionString
        {
            get;
        }

        internal MySqlDataSource Source
        {
            get;
        }

        public override string StockTable => "stock";

        // MySqlConnector does not report that MySQL ended the transaction. The outgoing messages reveal it (#2253).
        public override bool DetectsEndedTransactionWithoutSends => false;

        public override void AddOutbox(IServiceCollection services)
        {
            services.AddRelayerMySqlOutbox(new MySqlOutboxOptions());
        }

        public override ConsumePipelineBuilder AddBoundary(ConsumePipelineBuilder builder, bool inbox = true)
        {
            return builder.MySql(Source, "orders", inbox, _isolationLevel);
        }

        public override DbTransaction CurrentTransaction(IServiceProvider services)
        {
            return services.GetRequiredService<MySqlOutbox>().CurrentTransaction!;
        }

        public override Task SaveOrdersAsync(DbTransaction transaction, Guid[] ids)
        {
            var values = new StringBuilder().AppendJoin(", ", ids.Select(static id => $"({Literal(id)})"));
            return RunAsync(transaction, $"INSERT INTO orders VALUES {values}");
        }

        public override Task EndTransactionAsync(DbTransaction transaction)
        {
            return Deadlock.EndTransactionAsync(Source, sql => RunAsync(transaction, sql), "deadlock");
        }

        public override Task RejectOutboxRowsAsync(bool reject)
        {
            return ExecuteAsync(reject ? "CREATE TRIGGER reject BEFORE INSERT ON relayer_outbox FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'rejected'" : "DROP TRIGGER reject");
        }

        public override async Task ExecuteAsync(string sql)
        {
            await using var command = Source.CreateCommand(sql);
            await command.ExecuteNonQueryAsync();
        }

        public override async Task<(long Orders, long Inbox, long Outbox)> ReadStateAsync()
        {
            await using var command = Source.CreateCommand(
                "SELECT (SELECT COUNT(*) FROM orders), (SELECT COUNT(*) FROM relayer_inbox), (SELECT COUNT(*) FROM relayer_outbox)");
            await using var reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
        }

        public override async Task<IAsyncDisposable> HoldRecordAsync(Guid id)
        {
            var connection = await Source.OpenConnectionAsync();
            var transaction = await connection.BeginTransactionAsync();
            await using var command = new MySqlCommand($"INSERT INTO relayer_inbox (consumer, message_id) VALUES ('orders', {Literal(id)})", connection, transaction);
            await command.ExecuteNonQueryAsync();
            // Disposing the connection rolls the transaction back.
            return connection;
        }

        internal async Task<List<string>> ReadInboxLocksAsync(DbTransaction transaction)
        {
            await using var command = transaction.Connection!.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = """
                SELECT l.LOCK_MODE FROM performance_schema.data_locks l JOIN performance_schema.threads t ON t.THREAD_ID = l.THREAD_ID
                WHERE t.PROCESSLIST_ID = CONNECTION_ID() AND l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'relayer_inbox' AND l.LOCK_TYPE = 'RECORD'
                """;
            await using var reader = await command.ExecuteReaderAsync();
            var modes = new List<string>();

            while (await reader.ReadAsync())
            {
                modes.Add(reader.GetString(0));
            }

            return modes;
        }

        public override async Task WaitForContentionAsync(CancellationToken cancellationToken, int waiters = 1)
        {
            await using var connection = await Source.OpenConnectionAsync(cancellationToken);
            await using var command = new MySqlCommand("SELECT COUNT(DISTINCT w.REQUESTING_ENGINE_TRANSACTION_ID) FROM performance_schema.data_lock_waits w " +
                "JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID " +
                "WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'relayer_inbox'", connection);

            while ((long)(await command.ExecuteScalarAsync(cancellationToken))! < waiters)
            {
                await Task.Delay(10, cancellationToken);
            }
        }

        public override async ValueTask DisposeAsync()
        {
            await Source.DisposeAsync();

            if (_server is not null)
            {
                await _server.DisposeAsync();
            }
        }
    }
}
