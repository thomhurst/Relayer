using System.Data;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Pipeline;
using Relayer.TestFixtures;

namespace Relayer.Outbox.SqlServer.Tests;

[InheritsTests]
[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public class EntityFrameworkCoreBatchInboxTests(SqlServerFixture server) : EntityFrameworkCoreBatchInboxContractTests
{
    protected override async Task<EntityFrameworkCoreFixture> StartAsync()
    {
        return await StartAsync(multipleActiveResultSets: false);
    }

    protected override EntityFrameworkCoreFixture CreateUnused()
    {
        const string Unused = "Server=unused";
        return new Database(new(Unused, started: false), Unused);
    }

    private async Task<Database> StartAsync(bool multipleActiveResultSets)
    {
        // Snapshot isolation is a database setting, and EF Core caches one table name for the model.
        var owner = new SqlServerTestDatabase(server, "efbatch");

        try
        {
            await owner.Create();
            await owner.Execute("ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON; " + EntityFrameworkCoreFixture.CreateInvoices);
            var connectionString = new SqlConnectionStringBuilder(owner.ConnectionString)
            {
                MultipleActiveResultSets = multipleActiveResultSets
            }.ConnectionString;
            return new Database(await AdoNetBatchInboxTests.StartAsync(owner.ConnectionString), connectionString, owner);
        }
        catch
        {
            await owner.DisposeAsync();
            throw;
        }
    }

    [Test]
    [Arguments(IsolationLevel.RepeatableRead)]
    [Arguments(IsolationLevel.Serializable)]
    [Arguments(IsolationLevel.Snapshot)]
    public Task Batch_waits_for_an_open_batch_and_skips_its_messages(IsolationLevel isolationLevel)
    {
        return WaitsForAnOpenBatchAndSkipsItsMessagesAsync(isolationLevel);
    }

    [Test]
    [Arguments(0)]
    [Arguments(1)]
    public async Task Snapshot_update_conflict_goes_to_the_failure_policy(int retries)
    {
        await using var database = await StartAsync();
        database.IsolationLevel = IsolationLevel.Snapshot;
        await database.ExecuteAsync("CREATE TABLE [counter] (id int PRIMARY KEY, quantity int NOT NULL); INSERT INTO [counter] VALUES (1, 10)");
        await using var consumer = new Consumer(database, retries: retries);
        consumer.Control.AfterSave = async (_, services) =>
        {
            if (consumer.Control.Batches.Count == 1)
            {
                // Commits after this transaction's snapshot, so the next statement conflicts.
                await database.ExecuteAsync("UPDATE [counter] SET quantity = 20");
            }

            await RunAsync(database.CurrentTransaction(services), "UPDATE [counter] SET quantity = quantity - 1");
        };
        var ids = Ids(2);
        await consumer.DeliverAsync(ids);

        if (retries == 0)
        {
            await Assert.That(consumer.Control.Batches.Count).IsEqualTo(1);
            await Assert.That(consumer.RawErrors.Count).IsEqualTo(2);
            await Assert.That(consumer.RawErrors.All(static item => (item.Error as SqlException ?? item.Error.InnerException) is SqlException { Number: 3960 })).IsTrue();
            await Assert.That(await database.ReadStateAsync()).IsEqualTo((0L, 0L, 0L));
            await consumer.DeliverAsync(ids);
        }

        await Assert.That(consumer.Control.Batches.Count).IsEqualTo(2);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((2L, 2L, 2L));
    }

    [Test]
    public async Task Repeated_insert_works_with_multiple_active_result_sets()
    {
        // EF Core creates no savepoints on such a connection. The inbox insert uses one inside its own SQL batch.
        await using var database = await StartAsync(multipleActiveResultSets: true);
        await using var first = new Consumer(database);
        await using var second = new Consumer(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ids = Ids(5);

        // Both batches check for their rows, then wait at the insert. The loser rolls back to the savepoint.
        await using var blocker = await database.Store.LockEmptyInboxAsync();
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

        await Assert.That(first.RawErrors.Concat(second.RawErrors)).IsEmpty();
        await Assert.That(first.Control.Batches.Concat(second.Control.Batches).SelectMany(static batch => batch)).IsEquivalentTo(ids);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((5L, 5L, 5L));
    }

    private sealed class Database(AdoNetBatchInboxTests.Database store, string connectionString, SqlServerTestDatabase? owner = null) : EntityFrameworkCoreFixture(store)
    {
        private readonly EntityFrameworkCoreOutboxOptions _options = new() { TablePrefix = store.Options.TablePrefix };

        internal AdoNetBatchInboxTests.Database Store => store;

        protected override void UseProvider(DbContextOptionsBuilder options, bool retries)
        {
            options.UseSqlServer(connectionString, native =>
            {
                if (retries)
                {
                    native.EnableRetryOnFailure();
                }
            });
        }

        protected override void AddOutboxServices(IServiceCollection services)
        {
            services.AddRelayerSqlServerEntityFrameworkCoreOutbox();
        }

        protected override void UseOutbox(DbContextOptionsBuilder options, IServiceProvider services)
        {
            options.AddRelayerSqlServerOutbox(services, _options);
        }

        protected override ConsumePipelineBuilder AddConsumer(ConsumePipelineBuilder builder, bool inbox)
        {
            return builder.SqlServerEntityFrameworkCore<OrdersContext>("orders", inbox, Outbox ? null : _options, IsolationLevel);
        }

        protected override IConsumeMiddleware CreateSagaBoundary(IServiceProvider services)
        {
            return SqlServerEntityFrameworkCoreConsumerExtensions.Create<OrdersContext>(services, "orders", requireOutbox: true);
        }

        public override async ValueTask DisposeAsync()
        {
            await base.DisposeAsync();

            if (owner is not null)
            {
                using (var pool = new SqlConnection(connectionString))
                {
                    SqlConnection.ClearPool(pool);
                }

                await owner.DisposeAsync();
            }
        }
    }
}
