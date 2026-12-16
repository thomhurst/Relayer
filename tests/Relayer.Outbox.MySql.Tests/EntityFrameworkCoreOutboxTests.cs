using System.Buffers;
using System.Collections.Concurrent;
using System.Globalization;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MySqlConnector;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.PostgreSql.Tests;
using Relayer.Serialization;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Outbox.MySql.Tests;

public class EntityFrameworkCoreOutboxTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Implicit_saves_store_business_data_and_messages_in_one_transaction(bool synchronous)
    {
        await using var database = new Database();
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

            // A save without business changes still commits its messages.
            await selection.EnqueueAsync(new Probe(3));
            await Save(db, synchronous);
            await Assert.That(await database.Messages()).IsEqualTo(3L);

            // MySQL rejects the business row, so neither row may remain.
            await selection.EnqueueAsync(new Probe(4));
            db.Add(new Order { Id = -1 });
            await Assert.That(async () => await Save(db, synchronous)).Throws<DbUpdateException>();
        }

        await Assert.That(await database.Messages()).IsEqualTo(3L);
        await Assert.That(await database.Orders()).IsEqualTo(1L);
        await Assert.That(provider.GetRequiredService<Transport>().Received.Count).IsEqualTo(0);

        // The existing MySQL store reads the rows back unchanged.
        var rows = new OutboxRecord[2];
        using var store = new MySqlOutboxStore(database.Source, Database.StoreOptions);
        await Assert.That(await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(2);
        await Assert.That(rows.Select(static row => row.Message.Body.Span[0]).ToArray()).IsEquivalentTo(new byte[] { 2, 3 });
        // The store reuses row memory, so read the ordered row on its own.
        var lane = (int)await database.Scalar($"SELECT lane FROM {Database.Table} WHERE lane IS NOT NULL");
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
        await using var database = new Database();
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
    }

    [Test]
    public async Task Failed_outbox_insert_rolls_back_business_data()
    {
        await using var database = new Database();
        await database.Start();
        await database.Execute($"ALTER TABLE {Database.Table} ADD CONSTRAINT reject_messages CHECK (message_type = 'never')");
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();

        using (var selection = db.EnlistRelayerOutbox())
        {
            await selection.EnqueueAsync(new Probe(1));
            db.Add(new Order { Id = 1 });
            await Assert.That(async () => await db.SaveChangesAsync()).Throws<MySqlException>();
        }

        await Assert.That(await database.Orders()).IsEqualTo(0L);
        await database.Execute($"ALTER TABLE {Database.Table} DROP CHECK reject_messages");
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
        await using var database = new Database();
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
        await using var database = new Database();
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
                // The MySQL retrying strategy treats a timeout as transient.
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
        await using var database = new Database();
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
    }

    [Test]
    public async Task Commit_wakes_the_direct_and_ordered_workers()
    {
        await using var database = new Database();
        await database.Start();
        // EF Core and the workers share one data source, as the guide shows. The provider requires user variables.
        await using var source = new MySqlDataSource(database.ConnectionString + ";Allow User Variables=true");
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddDbContext<OrdersContext>(options => options.UseMySql(source, Database.Version));
        builder.Services.AddDbContext<AuditContext>(options => options.UseMySql(source, Database.Version));
        // Polling and recovery stay idle for the whole test, so only the commit can wake a worker.
        EntityFrameworkCoreOutboxOptions writer = new()
        {
            TablePrefix = Database.StoreOptions.TablePrefix,
            Lanes = Database.StoreOptions.Lanes,
            LeaseDuration = TimeSpan.FromHours(1)
        };
        MySqlOrderedDispatchOptions ordered = new()
        {
            PollInterval = TimeSpan.FromMinutes(15)
        };
        MySqlMaintenanceOptions maintenance = new()
        {
            RecoveryDelay = TimeSpan.FromHours(1)
        };
        Database.Register(builder.Services, relayer =>
        {
            relayer.UseMySqlOutbox<OrdersContext>(source, writer, orderedDispatch: ordered, maintenance: maintenance);
            relayer.UseMySqlOutbox<AuditContext>(source, writer, orderedDispatch: ordered, maintenance: maintenance);
        });
        using var host = builder.Build();
        // The second context joins the first context's store and workers.
        await Assert.That(host.Services.GetServices<IHostedService>().OfType<MySqlDirectDispatcher>().Count()).IsEqualTo(1);
        await host.StartAsync();

        try
        {
            IOrderedLaneWorker lanes = host.Services.GetRequiredKeyedService<MySqlOrderedDispatcher>("default");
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
        await using var database = new Database();
        await database.Start();
        await using var elsewhere = new MySqlDataSource(new MySqlConnectionStringBuilder(database.ConnectionString) { Database = "elsewhere" }.ConnectionString);
        var services = new ServiceCollection().AddLogging();
        services.AddDbContext<OrdersContext>(options => options.UseMySql(database.ConnectionString, Database.Version));
        Database.Register(services, relayer => relayer.UseMySqlOutbox<OrdersContext>(elsewhere,
            new()
            {
                TablePrefix = Database.StoreOptions.TablePrefix
            }));
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        using var selection = db.EnlistRelayerOutbox();
        db.Add(new Order { Id = 1 });
        await selection.EnqueueAsync(new Probe(1));
        var error = await Assert.That(async () => await db.SaveChangesAsync()).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains("'elsewhere'");
        await Assert.That(error.Message).Contains("Set the same Server, Port and Database");
        await Assert.That(await database.Orders()).IsEqualTo(0L);
        await Assert.That(await database.Messages()).IsEqualTo(0L);
    }

    [Test]
    public async Task Deadlocked_save_prevents_the_unit_from_committing()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        await using var transaction = await db.Database.BeginTransactionAsync();
        await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(1));
        db.Add(new Order { Id = 1 });
        await db.SaveChangesAsync();

        // InnoDB rolls back the transaction that changed fewer rows, so the larger one always survives.
        await using var connection = await database.Source.OpenConnectionAsync();
        await using var larger = await connection.BeginTransactionAsync();
        await using var fill = new MySqlCommand("INSERT INTO orders VALUES (2), (3), (4), (5), (6), (7), (8), (9)", connection, larger);
        await fill.ExecuteNonQueryAsync();
        await using var wait = new MySqlCommand("INSERT INTO orders VALUES (1)", connection, larger);
        var waiting = wait.ExecuteNonQueryAsync();
        db.Add(new Order { Id = 2 });
        await Assert.That(async () => await db.SaveChangesAsync()).Throws<Exception>();
        await waiting;
        await larger.RollbackAsync();

        // MySQL already rolled back the whole transaction. Writing messages now would store them without the business data.
        await Assert.That(async () => await transaction.CommitAsync()).Throws<InvalidOperationException>()
            .WithMessageContaining("retry the complete unit");
        await Assert.That(await database.Orders()).IsEqualTo(0L);
        await Assert.That(await database.Messages()).IsEqualTo(0L);
    }

    [Test]
    public async Task Context_can_select_its_connection_string_after_enlisting()
    {
        await using var database = new Database();
        await database.Start();
        var services = new ServiceCollection();
        Database.Register(services);
        services.AddRelayerMySqlEntityFrameworkCoreOutbox();
        services.AddDbContext<OrdersContext>((provider, options) => options.UseMySql(Database.Version)
            .AddRelayerMySqlOutbox(provider, Database.Writer));
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        using var selection = db.EnlistRelayerOutbox();
        db.Database.SetConnectionString(database.ConnectionString);
        db.Add(new Order { Id = 1 });
        await selection.EnqueueAsync(new Probe(1));
        await db.SaveChangesAsync();
        await Assert.That(await database.Orders()).IsEqualTo(1L);
        await Assert.That(await database.Messages()).IsEqualTo(1L);
    }

    [Test]
    public async Task Migration_creates_the_same_schema_as_the_MySQL_script()
    {
        await using var scripted = new Database();
        await scripted.Start();
        await using var migrated = new MySqlFixture();
        await migrated.StartAsync();
        var options = new DbContextOptionsBuilder<MigrationContext>().UseMySql((await MySqlSession.Current).Server.ConnectionString + ";Database=" + migrated.Database, Database.Version).Options;

        await using (var db = new MigrationContext(options))
        {
            await db.Database.MigrateAsync();
            // A database that was deployed before sent history existed gets the table from the next migration.
            await migrated.Execute("DROP TABLE ef_sent");
            // Replaying the migration must otherwise leave the deployed schema unchanged.
            await migrated.Execute("DELETE FROM `__EFMigrationsHistory`");
            await db.Database.MigrateAsync();
            await Assert.That(db.GetService<IMigrator>().GenerateScript(options: MigrationsSqlGenerationOptions.Idempotent))
                .Contains("CREATE TABLE IF NOT EXISTS `ef_outbox`");
        }

        foreach (var table in new[] { "ef_outbox", "ef_dead", "ef_leases", "ef_inbox", "ef_sent" })
        {
            await Assert.That(await Read(migrated.Source, table)).IsEqualTo(await Read(scripted.Source, table));
        }

        static async Task<string> Read(MySqlDataSource source, string table)
        {
            await using var command = source.CreateCommand($"SHOW CREATE TABLE `{table}`");
            await using var reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            return reader.GetString(1);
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

    private sealed class Database : IAsyncDisposable
    {
        private readonly MySqlFixture _database = new();

        internal static ServerVersion Version => new MySqlServerVersion(new Version(8, 4, 0));

        internal static MySqlOutboxOptions StoreOptions => new() { TablePrefix = "ef_", Lanes = 8 };

        internal static EntityFrameworkCoreOutboxOptions Writer => new() { TablePrefix = StoreOptions.TablePrefix, Lanes = StoreOptions.Lanes };

        internal const string Table = "`ef_outbox`";

        internal MySqlDataSource Source => _database.Source;

        internal string ConnectionString
        {
            get; private set;
        } = "";

        internal async Task Start()
        {
            await _database.StartAsync();
            ConnectionString = (await MySqlSession.Current).Server.ConnectionString + ";Database=" + _database.Database;
            await Execute(MySqlOutboxSchema.CreateScript(StoreOptions) +
                "CREATE TABLE orders (Id int PRIMARY KEY, CHECK (Id > 0));");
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
            services.AddRelayerMySqlEntityFrameworkCoreOutbox();
            services.AddDbContext<OrdersContext>((provider, options) => options.UseMySql(ConnectionString, Version, native =>
            {
                if (retries)
                {
                    native.EnableRetryOnFailure(1, TimeSpan.Zero, null);
                }
            }).AddRelayerMySqlOutbox(provider, Writer));
            services.AddDbContext<AuditContext>((provider, options) => options.UseMySql(ConnectionString, Version).AddRelayerMySqlOutbox(provider, Writer));
            return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        }

        internal Task Execute(string sql)
        {
            return _database.Execute(sql);
        }

        internal async Task<long> Scalar(string sql)
        {
            await using var command = Source.CreateCommand(sql);
            return Convert.ToInt64(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        }

        internal Task<long> Messages()
        {
            return Scalar($"SELECT COUNT(*) FROM {Table}");
        }

        internal Task<long> Orders()
        {
            return Scalar("SELECT COUNT(*) FROM orders");
        }

        // Message payloads in stored sequence order.
        internal async Task<byte[]> Bodies()
        {
            await using var command = Source.CreateCommand($"SELECT body FROM {Table} ORDER BY seq");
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
            migrationBuilder.CreateRelayerMySqlSchema(Database.StoreOptions);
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
