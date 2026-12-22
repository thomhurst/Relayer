using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql.Tests;

[InheritsTests]
public class EntityFrameworkCoreBatchInboxTests : BatchInboxContractTests
{
    protected override async Task<BatchInboxFixture> CreateFixtureAsync()
    {
        return await StartAsync();
    }

    protected override BatchInboxFixture CreateUnusedFixture()
    {
        return new Database("Host=unused", server: null);
    }

    [Test]
    public async Task Retried_batch_does_not_see_the_tracked_entities_of_the_failed_attempt()
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database, retries: 1);
        var ids = Ids(2);
        var tracked = new ConcurrentQueue<int>();
        consumer.Control.AfterSave = async (batch, services) =>
        {
            var context = services.GetRequiredService<OrdersContext>();
            tracked.Enqueue(context.ChangeTracker.Entries().Count());

            foreach (var item in batch)
            {
                context.Invoices.Add(new Invoice { Id = Guid.Parse(item.Context.MessageId) });
            }

            await context.SaveChangesAsync();

            if (tracked.Count == 1)
            {
                // Neither the saved entities nor this unsaved one may reach the next attempt.
                context.Invoices.Add(new Invoice { Id = Guid.CreateVersion7() });
                batch.Items[1].Fail(new ApplicationException("first attempt"));
            }
        };
        await consumer.DeliverAsync(ids);
        await Assert.That(tracked.SequenceEqual([0, 0])).IsTrue();
        await Assert.That(await database.ReadInvoicesAsync()).IsEquivalentTo(ids);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((2L, 2L, 2L));
        await Assert.That(consumer.Settled.All(static item => item.Kind == DispositionKind.Complete)).IsTrue();
    }

    [Test]
    public async Task Handler_that_ends_the_transaction_fails_the_batch()
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database);
        consumer.Control.AfterSave = static async (_, services) =>
            await services.GetRequiredService<OrdersContext>().Database.RollbackTransactionAsync();
        await consumer.DeliverAsync(Ids(2));
        await Assert.That(consumer.Errors.Count).IsEqualTo(2);
        await Assert.That(consumer.Errors.All(static item => item.Error.Message.Contains("ended or replaced", StringComparison.Ordinal))).IsTrue();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((0L, 0L, 0L));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Context_without_the_outbox_deduplicates_only_with_the_option(bool inbox)
    {
        await using var database = await StartAsync();
        database.Outbox = false;
        await using var consumer = new Consumer(database, inbox);
        consumer.Control.Send = false;
        var ids = Ids(2);
        await consumer.DeliverAsync(ids);
        await consumer.DeliverAsync(ids);
        await Assert.That(consumer.Errors).IsEmpty();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(inbox ? (2L, 2L, 0L) : (4L, 0L, 0L));
    }

    [Test]
    [Arguments(0)]
    [Arguments(1)]
    public async Task Serializable_conflict_goes_to_the_failure_policy_and_loses_no_message(int retries)
    {
        await using var database = await StartAsync();
        database.IsolationLevel = IsolationLevel.Serializable;
        await using var first = new Consumer(database);
        await using var second = new Consumer(database, retries: retries);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        first.Control.AfterSave = async (_, _) =>
        {
            entered.SetResult();
            await release.Task.WaitAsync(deadline.Token);
        };
        var ids = Ids(2);
        var initial = first.DeliverAsync([ids[0]], deadline.Token);

        try
        {
            await entered.Task.WaitAsync(deadline.Token);
            var waiting = second.DeliverAsync(ids, deadline.Token);
            // The commit happens after the second snapshot, so PostgreSQL rejects the insert instead of skipping the row.
            await database.WaitForContentionAsync(deadline.Token);
            release.SetResult();
            await initial;
            await waiting;
        }
        finally
        {
            release.TrySetResult();
        }

        if (retries == 0)
        {
            await Assert.That(second.Errors.Count).IsEqualTo(2);
            await Assert.That(second.Errors.All(static item => IsSerializationFailure(item.Error))).IsTrue();
            await Assert.That(second.Control.Batches).IsEmpty();
            await second.DeliverAsync(ids, deadline.Token);
        }

        await Assert.That(second.Control.Batches.Single()).IsEquivalentTo([ids[1]]);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((2L, 2L, 2L));
    }

    [Test]
    [Arguments(null)]
    [Arguments(IsolationLevel.Serializable)]
    public async Task Retrying_execution_strategy_fails_at_startup(IsolationLevel? isolationLevel)
    {
        await using var database = new Database("Host=unused", server: null)
        {
            NativeRetries = true,
            IsolationLevel = isolationLevel
        };
        await Assert.That(() => new Consumer(database)).Throws<InvalidOperationException>().WithMessageContaining("without EnableRetryOnFailure");
    }

    [Test]
    public async Task Saga_boundary_fails_at_startup()
    {
        await using var database = new Database("Host=unused", server: null)
        {
            Saga = true
        };
        await Assert.That(() => new Consumer(database)).Throws<InvalidOperationException>().WithMessageContaining("Sagas handle one message at a time");
    }

    private static bool IsSerializationFailure(Exception? error)
    {
        while (error is not null and not PostgresException)
        {
            error = error.InnerException;
        }

        return error is PostgresException { SqlState: PostgresErrorCodes.SerializationFailure };
    }

    private static async Task<Database> StartAsync()
    {
        var database = await PostgreSqlBatchInboxFixture.StartAsync(static (connection, server) => new Database(connection, server));
        await database.ExecuteAsync("CREATE TABLE invoices (\"Id\" uuid PRIMARY KEY)");
        return database;
    }

    private sealed class Database(string connectionString, PostgreSqlFixture? server) : PostgreSqlBatchInboxFixture(connectionString, server)
    {
        private static readonly EntityFrameworkCoreOutboxOptions s_options = new() { Schema = Options.Schema, TablePrefix = Options.TablePrefix };

        internal bool Outbox = true;
        internal bool NativeRetries;
        internal bool Saga;
        internal IsolationLevel? IsolationLevel;

        public override bool OutboxEnablesInbox => true;

        public override void AddOutbox(IServiceCollection services)
        {
            services.AddRelayerEntityFrameworkCoreOutbox();
            services.AddDbContext<OrdersContext>((provider, options) =>
            {
                options.UseNpgsql(Source, native =>
                {
                    if (NativeRetries)
                    {
                        native.EnableRetryOnFailure();
                    }
                });

                if (Outbox)
                {
                    options.AddRelayerOutbox(provider, s_options);
                }
            });
        }

        public override ConsumePipelineBuilder AddBoundary(ConsumePipelineBuilder builder, bool inbox = true)
        {
            return Saga ? builder.Use(static services => EntityFrameworkCoreConsumerExtensions.Create<OrdersContext>(services, "orders", requireOutbox: true)) : builder.EntityFrameworkCore<OrdersContext>("orders", inbox, Outbox ? null : s_options, IsolationLevel);
        }

        public override DbTransaction CurrentTransaction(IServiceProvider services)
        {
            return services.GetRequiredService<OrdersContext>().Database.CurrentTransaction!.GetDbTransaction();
        }

        internal async Task<List<Guid>> ReadInvoicesAsync()
        {
            await using var command = Source.CreateCommand("SELECT \"Id\" FROM invoices");
            await using var reader = await command.ExecuteReaderAsync();
            var ids = new List<Guid>();

            while (await reader.ReadAsync())
            {
                ids.Add(reader.GetGuid(0));
            }

            return ids;
        }
    }

    private sealed class OrdersContext(DbContextOptions<OrdersContext> options) : DbContext(options)
    {
        internal DbSet<Invoice> Invoices => Set<Invoice>();

        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder)
        {
            configurationBuilder.Conventions.Add(static _ => new InitializeRelationalModel());
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Invoice>().ToTable("invoices").Property(static invoice => invoice.Id).ValueGeneratedNever();
        }
    }

    private sealed class Invoice
    {
        public Guid Id
        {
            get; init;
        }
    }
}
