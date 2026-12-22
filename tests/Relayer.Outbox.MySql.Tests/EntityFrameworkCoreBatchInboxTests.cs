using System.Data;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Pipeline;
using Relayer.TestFixtures;

namespace Relayer.Outbox.MySql.Tests;

[InheritsTests]
public class EntityFrameworkCoreBatchInboxTests : EntityFrameworkCoreBatchInboxContractTests
{
    protected override async Task<EntityFrameworkCoreFixture> StartAsync()
    {
        var store = await AdoNetBatchInboxTests.StartAsync();
        await store.ExecuteAsync(EntityFrameworkCoreFixture.CreateInvoices);
        return new Database(store);
    }

    protected override EntityFrameworkCoreFixture CreateUnused()
    {
        return new Database(new(null));
    }

    [Test]
    [Arguments(IsolationLevel.ReadCommitted)]
    [Arguments(IsolationLevel.RepeatableRead)]
    [Arguments(IsolationLevel.Serializable)]
    public Task Batch_waits_for_an_open_batch_and_skips_its_messages(IsolationLevel isolationLevel)
    {
        return WaitsForAnOpenBatchAndSkipsItsMessagesAsync(isolationLevel);
    }

    private sealed class Database(AdoNetBatchInboxTests.Database store) : EntityFrameworkCoreFixture(store)
    {
        private static readonly EntityFrameworkCoreOutboxOptions s_options = new();

        protected override void UseProvider(DbContextOptionsBuilder options, bool retries)
        {
            options.UseMySql(store.ConnectionString, new MySqlServerVersion(new Version(8, 4, 0)), native =>
            {
                if (retries)
                {
                    native.EnableRetryOnFailure();
                }
            });
        }

        protected override void AddOutboxServices(IServiceCollection services)
        {
            services.AddRelayerMySqlEntityFrameworkCoreOutbox();
        }

        protected override void UseOutbox(DbContextOptionsBuilder options, IServiceProvider services)
        {
            options.AddRelayerMySqlOutbox(services, s_options);
        }

        protected override ConsumePipelineBuilder AddConsumer(ConsumePipelineBuilder builder, bool inbox)
        {
            return builder.MySqlEntityFrameworkCore<OrdersContext>("orders", inbox, Outbox ? null : s_options, IsolationLevel);
        }

        protected override IConsumeMiddleware CreateSagaBoundary(IServiceProvider services)
        {
            return MySqlEntityFrameworkCoreConsumerExtensions.Create<OrdersContext>(services, "orders", requireOutbox: true);
        }
    }
}
