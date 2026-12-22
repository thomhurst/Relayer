using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.PostgreSql.Tests;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.TestFixtures;

// Adds the rules that only the EF Core boundary has. Providers own their registration and native options.
[InheritsTests]
public abstract class EntityFrameworkCoreBatchInboxContractTests : BatchInboxContractTests
{
    protected abstract Task<EntityFrameworkCoreFixture> StartAsync();

    protected abstract EntityFrameworkCoreFixture CreateUnused();

    protected sealed override async Task<BatchInboxFixture> CreateFixtureAsync()
    {
        return await StartAsync();
    }

    protected sealed override BatchInboxFixture CreateUnusedFixture()
    {
        return CreateUnused();
    }

    /// <summary>Runs the boundary of a DbContext against the database of the ADO.NET fixture.</summary>
    public abstract class EntityFrameworkCoreFixture(BatchInboxFixture store) : BatchInboxFixture
    {
        internal const string CreateInvoices = "CREATE TABLE invoices (id varchar(36) NOT NULL PRIMARY KEY)";

        internal bool Outbox = true;
        internal bool NativeRetries;
        internal bool Saga;
        internal IsolationLevel? IsolationLevel;

        protected abstract void UseProvider(DbContextOptionsBuilder options, bool retries);

        protected abstract void AddOutboxServices(IServiceCollection services);

        protected abstract void UseOutbox(DbContextOptionsBuilder options, IServiceProvider services);

        protected abstract ConsumePipelineBuilder AddConsumer(ConsumePipelineBuilder builder, bool inbox);

        protected abstract IConsumeMiddleware CreateSagaBoundary(IServiceProvider services);

        public sealed override bool OutboxEnablesInbox => true;

        public sealed override void AddOutbox(IServiceCollection services)
        {
            AddOutboxServices(services);
            services.AddDbContext<OrdersContext>((provider, options) =>
            {
                UseProvider(options, NativeRetries);

                if (Outbox)
                {
                    UseOutbox(options, provider);
                }
            });
        }

        public sealed override ConsumePipelineBuilder AddBoundary(ConsumePipelineBuilder builder, bool inbox = true)
        {
            return Saga ? builder.Use(CreateSagaBoundary) : AddConsumer(builder, inbox);
        }

        public sealed override DbTransaction CurrentTransaction(IServiceProvider services)
        {
            return services.GetRequiredService<OrdersContext>().Database.CurrentTransaction!.GetDbTransaction();
        }

        internal async Task<List<Guid>> ReadInvoicesAsync()
        {
            var options = new DbContextOptionsBuilder<OrdersContext>();
            UseProvider(options, retries: false);
            await using var context = new OrdersContext(options.Options);
            return [.. (await context.Invoices.Select(static invoice => invoice.Id).ToListAsync()).Select(Guid.Parse)];
        }

        public sealed override string StockTable => store.StockTable;

        public sealed override bool DetectsEndedTransactionWithoutSends => store.DetectsEndedTransactionWithoutSends;

        public sealed override Task SaveOrdersAsync(DbTransaction transaction, Guid[] ids)
        {
            return store.SaveOrdersAsync(transaction, ids);
        }

        public sealed override Task EndTransactionAsync(DbTransaction transaction)
        {
            return store.EndTransactionAsync(transaction);
        }

        public sealed override Task RejectOutboxRowsAsync(bool reject)
        {
            return store.RejectOutboxRowsAsync(reject);
        }

        public sealed override Task ExecuteAsync(string sql)
        {
            return store.ExecuteAsync(sql);
        }

        public sealed override Task<(long Orders, long Inbox, long Outbox)> ReadStateAsync()
        {
            return store.ReadStateAsync();
        }

        public sealed override Task<IAsyncDisposable> HoldRecordAsync(Guid id)
        {
            return store.HoldRecordAsync(id);
        }

        public sealed override Task WaitForContentionAsync(CancellationToken cancellationToken, int waiters = 1)
        {
            return store.WaitForContentionAsync(cancellationToken, waiters);
        }

        public override ValueTask DisposeAsync()
        {
            return store.DisposeAsync();
        }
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
                context.Invoices.Add(new Invoice { Id = item.Context.MessageId });
            }

            await context.SaveChangesAsync();

            if (tracked.Count == 1)
            {
                // Neither the saved entities nor this unsaved one may reach the next attempt.
                context.Invoices.Add(new Invoice { Id = Guid.CreateVersion7().ToString("D") });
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
    public async Task Conflict_at_an_explicit_isolation_level_goes_to_the_failure_policy_without_an_immediate_retry()
    {
        await using var database = await StartAsync();
        database.IsolationLevel = IsolationLevel.Serializable;
        var stock = database.StockTable;
        await database.ExecuteAsync($"CREATE TABLE {stock} (id int PRIMARY KEY, quantity int NOT NULL); INSERT INTO {stock} VALUES (1, 0), (2, 0)");
        await using var first = new Consumer(database);
        await using var second = new Consumer(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var holding = 0;
        var bothHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        first.Control.AfterSave = (_, services) => Update(services, 1, 2);
        second.Control.AfterSave = (_, services) => Update(services, 2, 1);
        var ids = Ids(4);
        await Task.WhenAll(first.DeliverAsync(ids[..2], deadline.Token), second.DeliverAsync(ids[2..], deadline.Token));
        await Assert.That(first.Control.Batches.Count + second.Control.Batches.Count).IsEqualTo(2);
        await Assert.That(first.Errors.Count + second.Errors.Count).IsEqualTo(2);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((2L, 2L, 2L));

        // Redelivery handles only the batch that rolled back.
        await first.DeliverAsync(ids, deadline.Token);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((4L, 4L, 4L));

        async ValueTask Update(IServiceProvider services, int one, int other)
        {
            var transaction = database.CurrentTransaction(services);
            await RunAsync(transaction, $"UPDATE {stock} SET quantity = quantity + 1 WHERE id = {one}");

            if (Interlocked.Increment(ref holding) == 2)
            {
                bothHold.SetResult();
            }

            await bothHold.Task.WaitAsync(deadline.Token);
            await RunAsync(transaction, $"UPDATE {stock} SET quantity = quantity + 1 WHERE id = {other}");
        }
    }

    [Test]
    [Arguments(null)]
    [Arguments(IsolationLevel.Serializable)]
    public async Task Retrying_execution_strategy_fails_at_startup(IsolationLevel? isolationLevel)
    {
        await using var database = CreateUnused();
        database.NativeRetries = true;
        database.IsolationLevel = isolationLevel;
        await Assert.That(() => new Consumer(database)).Throws<InvalidOperationException>().WithMessageContaining("without EnableRetryOnFailure");
    }

    [Test]
    public async Task Saga_boundary_fails_at_startup()
    {
        await using var database = CreateUnused();
        database.Saga = true;
        await Assert.That(() => new Consumer(database)).Throws<InvalidOperationException>().WithMessageContaining("Sagas handle one message at a time");
    }

    /// <summary>For databases whose inbox insert reads the latest commit at every isolation level.</summary>
    protected async Task WaitsForAnOpenBatchAndSkipsItsMessagesAsync(IsolationLevel isolationLevel)
    {
        await using var database = await StartAsync();
        database.IsolationLevel = isolationLevel;
        await using var first = new Consumer(database);
        await using var second = new Consumer(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        first.Control.AfterSave = async (_, _) =>
        {
            entered.SetResult();
            await release.Task.WaitAsync(deadline.Token);
        };
        var ids = Ids(4);
        var initial = first.DeliverAsync(ids[..3], deadline.Token);

        try
        {
            await entered.Task.WaitAsync(deadline.Token);
            var waiting = second.DeliverAsync([ids[3], ids[2], ids[1]], deadline.Token);
            await database.WaitForContentionAsync(deadline.Token);
            release.SetResult();
            await initial;
            await waiting;
        }
        finally
        {
            release.TrySetResult();
        }

        await Assert.That(first.RawErrors.Concat(second.RawErrors)).IsEmpty();
        await Assert.That(second.Control.Batches.Single()).IsEquivalentTo([ids[3]]);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((4L, 4L, 4L));
    }

    internal sealed class OrdersContext(DbContextOptions<OrdersContext> options) : DbContext(options)
    {
        internal DbSet<Invoice> Invoices => Set<Invoice>();

        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder)
        {
            configurationBuilder.Conventions.Add(static _ => new InitializeRelationalModel());
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Invoice>().ToTable("invoices").Property(static invoice => invoice.Id).HasColumnName("id").ValueGeneratedNever();
        }
    }

    internal sealed class Invoice
    {
        public required string Id
        {
            get; init;
        }
    }
}
