using System.Data;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Pipeline;

namespace Relayer.Outbox.PostgreSql.Tests;

[InheritsTests]
public class EntityFrameworkCoreBatchInboxTests : EntityFrameworkCoreBatchInboxContractTests
{
    protected override async Task<EntityFrameworkCoreFixture> StartAsync()
    {
        var store = await PostgreSqlBatchInboxFixture.StartAsync();
        await store.ExecuteAsync(EntityFrameworkCoreFixture.CreateInvoices);
        return new Database(store);
    }

    protected override EntityFrameworkCoreFixture CreateUnused()
    {
        return new Database(new("Host=unused", server: null));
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

    private static bool IsSerializationFailure(Exception? error)
    {
        while (error is not null and not PostgresException)
        {
            error = error.InnerException;
        }

        return error is PostgresException { SqlState: PostgresErrorCodes.SerializationFailure };
    }

    private sealed class Database(PostgreSqlBatchInboxFixture store) : EntityFrameworkCoreFixture(store)
    {
        private static readonly EntityFrameworkCoreOutboxOptions s_options = new()
        {
            Schema = PostgreSqlBatchInboxFixture.Options.Schema,
            TablePrefix = PostgreSqlBatchInboxFixture.Options.TablePrefix
        };

        protected override void UseProvider(DbContextOptionsBuilder options, bool retries)
        {
            options.UseNpgsql(store.Source, native =>
            {
                if (retries)
                {
                    native.EnableRetryOnFailure();
                }
            });
        }

        protected override void AddOutboxServices(IServiceCollection services)
        {
            services.AddRelayerEntityFrameworkCoreOutbox();
        }

        protected override void UseOutbox(DbContextOptionsBuilder options, IServiceProvider services)
        {
            options.AddRelayerOutbox(services, s_options);
        }

        protected override ConsumePipelineBuilder AddConsumer(ConsumePipelineBuilder builder, bool inbox)
        {
            return builder.EntityFrameworkCore<OrdersContext>("orders", inbox, Outbox ? null : s_options, IsolationLevel);
        }

        protected override IConsumeMiddleware CreateSagaBoundary(IServiceProvider services)
        {
            return EntityFrameworkCoreConsumerExtensions.Create<OrdersContext>(services, "orders", requireOutbox: true);
        }
    }
}
