using System.Buffers;
using System.Collections.Concurrent;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.PostgreSql.Tests;
using Relayer.Serialization;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Outbox.SqlServer.Tests;

[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public class EntityFrameworkCoreOutboxTests(SqlServerFixture fixture)
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Implicit_saves_store_business_data_and_messages_in_one_transaction(bool synchronous)
    {
        await using var database = new Database(fixture);
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        using (var selection = db.EnlistRelayerOutbox())
        {
            db.Add(new Order { Id = 1 });
            await selection.EnqueueAsync(new Probe(1), options =>
            {
                options.OrderingKey = "café-漢字-😀";
                options.Headers["custom"] = "é";
            });
            await sender.SendAsync(new Probe(2));
            await Assert.That(await database.Messages()).IsEqualTo(0L);
            await Save(db, synchronous);
            await Assert.That(await database.Messages()).IsEqualTo(2L);
            await Assert.That(await database.Orders()).IsEqualTo(1L);
            // One bulk copy writes the whole unit.
            await Assert.That(await database.Scalar($"SELECT COUNT_BIG(*) FROM {Database.BatchLog}")).IsEqualTo(1L);

            // A save without business changes still commits its messages.
            await selection.EnqueueAsync(new Probe(3));
            await Save(db, synchronous);
            await Assert.That(await database.Messages()).IsEqualTo(3L);

            // SQL Server rejects the business row, so neither row may remain.
            await selection.EnqueueAsync(new Probe(4));
            db.Add(new Order { Id = -1 });
            await Assert.That(async () => await Save(db, synchronous)).Throws<DbUpdateException>();
        }

        await Assert.That(await database.Messages()).IsEqualTo(3L);
        await Assert.That(await database.Orders()).IsEqualTo(1L);
        await Assert.That(provider.GetRequiredService<Transport>().Received.Count).IsEqualTo(0);

        // The existing SQL Server store reads the rows back unchanged.
        var rows = new OutboxRecord[2];
        var store = new SqlServerOutboxStore(database.ConnectionString, Database.StoreOptions);
        await Assert.That(await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(2);
        await Assert.That(rows.Select(static row => row.Message.Body.Span[0]).ToArray()).IsEquivalentTo(new byte[] { 2, 3 });
        // The store reuses row memory, so read the ordered row on its own.
        var lane = (int)await database.Scalar($"SELECT CAST(lane AS bigint) FROM {Database.Table} WHERE lane IS NOT NULL");
        await Assert.That(await store.ReadPendingAsync(new(lane, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(1);
        var ordered = rows[0];
        await Assert.That(ordered.Message.Body.Span[0]).IsEqualTo((byte)1);
        await Assert.That(ordered.Message.OrderingKey.ToString()).IsEqualTo("café-漢字-😀");
        await Assert.That(lane is >= 0 and < 8).IsTrue();
        await Assert.That(ordered.Id.Version).IsEqualTo(7);
        await Assert.That(ordered.MessageType).IsEqualTo("ef.probe;v=1");
        await Assert.That(Header(ordered, "custom")).IsEqualTo("é");
        await Assert.That(Header(ordered, "ce_id")).IsEqualTo(ordered.Id.ToString("D"));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Explicit_rollback_stores_neither_and_commit_stores_both(bool synchronous)
    {
        await using var database = new Database(fixture);
        await database.Start();
        await using var provider = database.Services();

        foreach (var commit in new[] { false, true })
        {
            await using var scope = provider.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            await using var transaction = synchronous ? db.Database.BeginTransaction() : await db.Database.BeginTransactionAsync();
            await sender.SendAsync(new Probe(1), static options => options.OrderingKey = "customer");
            db.Add(new Order { Id = 1 });
            await Save(db, synchronous);
            // Sends after the final save join the same commit.
            await sender.SendAsync(new Probe(2), static options => options.OrderingKey = "customer");

            if (commit)
            {
                await Commit(transaction, synchronous);
                continue;
            }

            if (synchronous)
            {
                transaction.Rollback();
            }
            else
            {
                await transaction.RollbackAsync();
            }

            await Assert.That(await database.Messages()).IsEqualTo(0L);
            await Assert.That(await database.Orders()).IsEqualTo(0L);
        }

        await Assert.That(await database.Orders()).IsEqualTo(1L);
        await Assert.That(await database.Bodies()).IsEquivalentTo(new byte[] { 1, 2 }, CollectionOrdering.Matching);
        await Assert.That(await database.Scalar($"SELECT COUNT_BIG(*) FROM {Database.BatchLog}")).IsEqualTo(1L);
    }

    [Test]
    public async Task Failed_outbox_insert_rolls_back_business_data()
    {
        await using var database = new Database(fixture);
        await database.Start();
        await database.Execute($"ALTER TABLE {Database.Table} ADD CONSTRAINT reject_messages CHECK (message_type = 'never')");
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();

        using (var selection = db.EnlistRelayerOutbox())
        {
            await selection.EnqueueAsync(new Probe(1));
            db.Add(new Order { Id = 1 });
            await Assert.That(async () => await db.SaveChangesAsync()).Throws<SqlException>();
        }

        await Assert.That(await database.Orders()).IsEqualTo(0L);
        await database.Execute($"ALTER TABLE {Database.Table} DROP CONSTRAINT reject_messages");
        db.ChangeTracker.Clear();

        // The same context can run a new unit, without the failed unit's message.
        await using var transaction = await db.Database.BeginTransactionAsync();
        db.Add(new Order { Id = 2 });
        await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(2));
        await db.SaveChangesAsync();
        await transaction.CommitAsync();
        await Assert.That(await database.Orders()).IsEqualTo(1L);
        await Assert.That(await database.Bodies()).IsEquivalentTo(new byte[] { 2 });
    }

    [Test]
    public async Task Failed_save_keeps_messages_covered_by_the_previous_save()
    {
        await using var database = new Database(fixture);
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await using var transaction = await db.Database.BeginTransactionAsync();
        await sender.SendAsync(new Probe(1));
        db.Add(new Order { Id = 1 });
        await db.SaveChangesAsync();
        await sender.SendAsync(new Probe(2));
        db.Add(new Order { Id = -1 });
        await Assert.That(async () => await db.SaveChangesAsync()).Throws<DbUpdateException>();
        db.ChangeTracker.Clear();
        await sender.SendAsync(new Probe(3));
        db.Add(new Order { Id = 3 });
        await db.SaveChangesAsync();
        await transaction.CommitAsync();
        await Assert.That(await database.Orders()).IsEqualTo(2L);
        await Assert.That(await database.Bodies()).IsEquivalentTo(new byte[] { 1, 3 });
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Retrying_strategy_stores_each_message_once(bool synchronous)
    {
        await using var database = new Database(fixture);
        await database.Start();
        await using var provider = database.Services(retries: true);
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();

        using (var selection = db.EnlistRelayerOutbox())
        {
            await selection.EnqueueAsync(new Probe(9));
            db.Add(new Order { Id = 9 });
            await Assert.That(async () => await Save(db, synchronous)).Throws<InvalidOperationException>()
                .WithMessageContaining("explicit transaction");
        }

        await Assert.That(await database.Messages()).IsEqualTo(0L);
        var attempts = 0;
        await db.Database.CreateExecutionStrategy().ExecuteAsync(async () =>
        {
            await using var attempt = provider.CreateAsyncScope();
            var attemptDb = attempt.ServiceProvider.GetRequiredService<OrdersContext>();
            await using var transaction = synchronous ? attemptDb.Database.BeginTransaction() : await attemptDb.Database.BeginTransactionAsync();
            await attempt.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(1));
            attemptDb.Add(new Order { Id = 1 });
            await Save(attemptDb, synchronous);

            if (++attempts == 1)
            {
                // The SQL Server retrying strategy treats a timeout as transient.
                throw new TimeoutException("Retry this complete unit after rollback.");
            }

            await Commit(transaction, synchronous);
        });
        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(await database.Messages()).IsEqualTo(1L);
        await Assert.That(await database.Orders()).IsEqualTo(1L);
    }

    [Test]
    public async Task Contexts_sharing_a_transaction_store_messages_in_send_order()
    {
        await using var database = new Database(fixture);
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var audit = scope.ServiceProvider.GetRequiredService<AuditContext>();
        await using var transaction = await db.Database.BeginTransactionAsync();
        audit.Database.SetDbConnection(db.Database.GetDbConnection());
        await audit.Database.UseTransactionAsync(transaction.GetDbTransaction());

        for (byte i = 1; i <= 4; i++)
        {
            using var selection = i % 2 == 0 ? audit.EnlistRelayerOutbox() : db.EnlistRelayerOutbox();
            await selection.EnqueueAsync(new Probe(i), static options => options.OrderingKey = "customer");
        }

        await transaction.CommitAsync();
        await Assert.That(await database.Bodies()).IsEquivalentTo(new byte[] { 1, 2, 3, 4 }, CollectionOrdering.Matching);
        await Assert.That(await database.Scalar($"SELECT COUNT_BIG(*) FROM {Database.BatchLog}")).IsEqualTo(1L);
    }

    [Test]
    public async Task Commit_wakes_the_direct_and_ordered_workers()
    {
        await using var database = new Database(fixture);
        await database.Start();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddDbContext<OrdersContext>(options => options.UseSqlServer(database.ConnectionString));
        builder.Services.AddDbContext<AuditContext>(options => options.UseSqlServer(database.ConnectionString));
        // Polling and recovery stay idle for the whole test, so only the commit can wake a worker.
        EntityFrameworkCoreOutboxOptions writer = new()
        {
            Schema = Database.StoreOptions.Schema,
            TablePrefix = Database.StoreOptions.TablePrefix,
            Lanes = Database.StoreOptions.Lanes,
            LeaseDuration = TimeSpan.FromHours(1)
        };
        SqlServerOrderedDispatchOptions ordered = new()
        {
            PollInterval = TimeSpan.FromMinutes(15)
        };
        SqlServerMaintenanceOptions maintenance = new()
        {
            RecoveryDelay = TimeSpan.FromHours(1)
        };
        Database.Register(builder.Services, relayer =>
        {
            relayer.UseSqlServerOutbox<OrdersContext>(database.ConnectionString, writer, orderedDispatch: ordered, maintenance: maintenance);
            relayer.UseSqlServerOutbox<AuditContext>(database.ConnectionString, writer, orderedDispatch: ordered, maintenance: maintenance);
        });
        using var host = builder.Build();
        // The second context joins the first context's store and workers.
        await Assert.That(host.Services.GetServices<IHostedService>().OfType<SqlServerDirectDispatcher>().Count()).IsEqualTo(1);
        await host.StartAsync();

        try
        {
            IOrderedLaneWorker lanes = host.Services.GetRequiredKeyedService<SqlServerOrderedDispatcher>("default");
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));

            while (!Enumerable.Range(0, lanes.Lanes).All(lanes.IsAssigned))
            {
                await Task.Delay(20, timeout.Token);
            }

            await using (var scope = host.Services.CreateAsyncScope())
            {
                var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
                using var selection = db.EnlistRelayerOutbox();
                db.Add(new Order { Id = 1 });
                await selection.EnqueueAsync(new Probe(1));
                await selection.EnqueueAsync(new Probe(2), static options => options.OrderingKey = "customer");
                await selection.EnqueueAsync(new Probe(3), static options => options.OrderingKey = "customer");
                await db.SaveChangesAsync(timeout.Token);
            }

            var transport = host.Services.GetRequiredService<Transport>();

            for (var i = 0; i < 3; i++)
            {
                await transport.Signal.WaitAsync(timeout.Token);
            }

            var received = transport.Received.ToArray();
            await Assert.That(received).IsEquivalentTo(new byte[] { 1, 2, 3 });
            await Assert.That(Array.IndexOf(received, (byte)2)).IsLessThan(Array.IndexOf(received, (byte)3));

            while (await database.Messages() != 0)
            {
                await Task.Delay(20, timeout.Token);
            }
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Test]
    public async Task Context_for_another_database_cannot_commit_messages()
    {
        await using var database = new Database(fixture);
        await database.Start();
        var services = new ServiceCollection().AddLogging();
        services.AddDbContext<OrdersContext>(options => options.UseSqlServer(database.ConnectionString));
        Database.Register(services, relayer => relayer.UseSqlServerOutbox<OrdersContext>(
            new SqlConnectionStringBuilder(database.ConnectionString) { InitialCatalog = "Elsewhere" }.ConnectionString,
            new()
            {
                Schema = Database.StoreOptions.Schema,
                TablePrefix = Database.StoreOptions.TablePrefix
            }));
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        using var selection = db.EnlistRelayerOutbox();
        db.Add(new Order { Id = 1 });
        await selection.EnqueueAsync(new Probe(1));
        var error = await Assert.That(async () => await db.SaveChangesAsync()).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains("'Elsewhere'");
        await Assert.That(error.Message).Contains("Set the same Data Source and Initial Catalog");
        await Assert.That(await database.Orders()).IsEqualTo(0L);
        await Assert.That(await database.Messages()).IsEqualTo(0L);
    }

    [Test]
    public async Task Migration_creates_the_same_schema_as_the_SQL_Server_script()
    {
        await using var scripted = new Database(fixture);
        await scripted.Start(withTrigger: false);
        await using var migrated = new SqlServerTestDatabase(fixture, "efmigrated");
        await migrated.Create();
        var options = new DbContextOptionsBuilder<MigrationContext>().UseSqlServer(migrated.ConnectionString).Options;

        await using (var db = new MigrationContext(options))
        {
            await db.Database.MigrateAsync();
            // A database that was deployed before sent history existed gets the table from the next migration.
            await migrated.Execute($"DROP TABLE {SqlServerOutboxSchema.SentTable(Database.StoreOptions)}");
            // Replaying a generated idempotent script must otherwise leave the deployed schema unchanged.
            var script = db.GetService<IMigrator>().GenerateScript(options: MigrationsSqlGenerationOptions.Idempotent);
            await migrated.Execute("DELETE FROM [__EFMigrationsHistory]");

            foreach (var batch in script.ReplaceLineEndings("\n").Split("\nGO\n", StringSplitOptions.RemoveEmptyEntries))
            {
                if (!string.IsNullOrWhiteSpace(batch))
                {
                    // Plain ADO.NET has no GO batches and each Execute opens a new session, so drop EF's script-wide transaction.
                    await migrated.Execute(batch.Replace("BEGIN TRANSACTION;", "", StringComparison.Ordinal).Replace("COMMIT;", "", StringComparison.Ordinal) + "\nSELECT 1;");
                }
            }
        }

        const string Shape = """
            SELECT STRING_AGG(CAST(entry AS nvarchar(max)), NCHAR(10)) WITHIN GROUP (ORDER BY entry) FROM (
                SELECT CONCAT('column ', OBJECT_NAME(c.object_id), '.', c.name, ' ', TYPE_NAME(c.user_type_id), ' ', c.max_length, ' ',
                    c.is_nullable, ' ', c.collation_name) COLLATE DATABASE_DEFAULT AS entry
                FROM sys.columns c JOIN sys.tables t ON t.object_id = c.object_id
                WHERE t.schema_id = SCHEMA_ID(N'messaging')
                UNION ALL
                SELECT CONCAT('index ', OBJECT_NAME(i.object_id), '.', IIF(i.is_primary_key = 1, 'primary', i.name), ' ', i.is_unique, ' ', i.filter_definition) COLLATE DATABASE_DEFAULT
                FROM sys.indexes i JOIN sys.tables t ON t.object_id = i.object_id
                WHERE t.schema_id = SCHEMA_ID(N'messaging')
                UNION ALL
                SELECT CONCAT('sequence ', name) COLLATE DATABASE_DEFAULT FROM sys.sequences WHERE schema_id = SCHEMA_ID(N'messaging')) AS shape
            """;
        var expected = await Read(scripted.ConnectionString);
        await Assert.That(expected).Contains("column ef_outbox.ordering_key");
        await Assert.That(expected).Contains("sequence ef_outbox_sequence");
        await Assert.That(await Read(migrated.ConnectionString)).IsEqualTo(expected);

        static async Task<string> Read(string connectionString)
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await using var command = new SqlCommand(Shape, connection);
            return (string)(await command.ExecuteScalarAsync())!;
        }
    }

    private static async Task Save(DbContext db, bool synchronous)
    {
        if (synchronous)
        {
            db.SaveChanges();
        }
        else
        {
            await db.SaveChangesAsync();
        }
    }

    private static async Task Commit(IDbContextTransaction transaction, bool synchronous)
    {
        if (synchronous)
        {
            transaction.Commit();
        }
        else
        {
            await transaction.CommitAsync();
        }
    }

    private static string? Header(OutboxRecord row, string name)
    {
        foreach (var header in row.Message.Headers.Span)
        {
            if (header.Key == name)
            {
                return header.Value.ToString();
            }
        }

        return null;
    }

    private sealed class Database(SqlServerFixture fixture) : IAsyncDisposable
    {
        private readonly SqlServerTestDatabase _database = new(fixture, "ef");

        internal static SqlServerOutboxOptions StoreOptions => new() { Schema = "messaging", TablePrefix = "ef_", Lanes = 8 };

        internal const string Table = "[messaging].[ef_outbox]";

        internal const string BatchLog = "[messaging].[batch_log]";

        internal string ConnectionString => _database.ConnectionString;

        internal async Task Start(bool withTrigger = true)
        {
            await _database.Create();
            await _database.Execute(SqlServerOutboxSchema.CreateScript(StoreOptions) +
                "CREATE TABLE [orders] ([Id] int PRIMARY KEY CHECK ([Id] > 0));");

            if (withTrigger)
            {
                await _database.Execute($"CREATE TABLE {BatchLog} (rows_inserted bigint NOT NULL);");
                await _database.Execute($"CREATE TRIGGER [messaging].[insert_log] ON {Table} AFTER INSERT AS BEGIN SET NOCOUNT ON; INSERT INTO {BatchLog} SELECT COUNT_BIG(*) FROM inserted; END");
            }
        }

        internal static void Register(IServiceCollection services, Action<IRelayerBuilder>? configure = null)
        {
            services.AddSingleton<Transport>();
            services.AddSingleton<ITransport>(static provider => provider.GetRequiredService<Transport>());
            services.AddSingleton<IMessageSerializer, Serializer>();
            services.AddRelayer(builder =>
            {
                builder.Infrastructure().MessageTypes.Add<Probe>("ef.probe");
                builder.AddTransport<Empty, Empty>("events", transport => transport.Send<Probe>("destination"));
                configure?.Invoke(builder);
            });
        }

        internal ServiceProvider Services(bool retries = false)
        {
            var services = new ServiceCollection();
            Register(services);
            services.AddRelayerSqlServerEntityFrameworkCoreOutbox();
            EntityFrameworkCoreOutboxOptions writer = new()
            {
                Schema = StoreOptions.Schema,
                TablePrefix = StoreOptions.TablePrefix,
                Lanes = StoreOptions.Lanes
            };
            services.AddDbContext<OrdersContext>((provider, options) => options.UseSqlServer(ConnectionString, native =>
            {
                if (retries)
                {
                    native.EnableRetryOnFailure(1, TimeSpan.Zero, null);
                }
            }).AddRelayerSqlServerOutbox(provider, writer));
            services.AddDbContext<AuditContext>((provider, options) => options.UseSqlServer(ConnectionString).AddRelayerSqlServerOutbox(provider, writer));
            return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        }

        internal Task Execute(string sql)
        {
            return _database.Execute(sql);
        }

        internal Task<long> Scalar(string sql)
        {
            return _database.Scalar(sql);
        }

        internal Task<long> Messages()
        {
            return Scalar($"SELECT COUNT_BIG(*) FROM {Table}");
        }

        internal Task<long> Orders()
        {
            return Scalar("SELECT COUNT_BIG(*) FROM [orders]");
        }

        // Message payloads in stored sequence order.
        internal async Task<byte[]> Bodies()
        {
            await using var connection = await _database.Open();
            await using var command = new SqlCommand($"SELECT body FROM {Table} ORDER BY seq", connection);
            await using var reader = await command.ExecuteReaderAsync();
            List<byte> bodies = [];

            while (await reader.ReadAsync())
            {
                bodies.Add(reader.GetFieldValue<byte[]>(0)[0]);
            }

            return [.. bodies];
        }

        public ValueTask DisposeAsync()
        {
            return _database.DisposeAsync();
        }
    }

    public abstract class OrderModel(DbContextOptions options) : DbContext(options)
    {
        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder)
        {
            configurationBuilder.Conventions.Add(static _ => new InitializeRelationalModel());
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Order>().ToTable("orders").Property(static order => order.Id).ValueGeneratedNever();
        }
    }

    public sealed class OrdersContext(DbContextOptions<OrdersContext> options) : OrderModel(options);

    public sealed class AuditContext(DbContextOptions<AuditContext> options) : OrderModel(options);

    public sealed class Order
    {
        public int Id
        {
            get; set;
        }
    }

    public sealed class MigrationContext(DbContextOptions<MigrationContext> options) : DbContext(options);

    [DbContext(typeof(MigrationContext))]
    [Migration("20260101000000_CreateOutbox")]
    public sealed class CreateOutbox : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateRelayerSqlServerSchema(Database.StoreOptions);
        }
    }

    [Message("ef.probe")]
    public sealed record Probe(byte Value);

    public sealed class Empty;

    private sealed class Serializer : IMessageSerializer
    {
        public string ContentType => "application/test";

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            destination.GetSpan(1)[0] = ((Probe)(object)message!).Value;
            destination.Advance(1);
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            throw new NotSupportedException();
        }
    }

    internal sealed class Transport : ITransport
    {
        public ConcurrentQueue<byte> Received
        {
            get;
        } = new();

        public SemaphoreSlim Signal
        {
            get;
        } = new(0);

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Received.Enqueue(message.Body.Span[0]);
            Signal.Release();
            return default;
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
            return default;
        }
    }
}
