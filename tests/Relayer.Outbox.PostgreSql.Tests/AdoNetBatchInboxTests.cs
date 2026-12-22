using System.Data.Common;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Pipeline;

namespace Relayer.Outbox.PostgreSql.Tests;

[InheritsTests]
public class AdoNetBatchInboxTests : BatchInboxContractTests
{
    protected override async Task<BatchInboxFixture> CreateFixtureAsync()
    {
        return await PostgreSqlBatchInboxFixture.StartAsync(static (connection, server) => new Database(connection, server));
    }

    protected override BatchInboxFixture CreateUnusedFixture()
    {
        return new Database("Host=unused", server: null);
    }

    private sealed class Database(string connectionString, PostgreSqlFixture? server) : PostgreSqlBatchInboxFixture(connectionString, server)
    {
        public override void AddOutbox(IServiceCollection services)
        {
            services.AddRelayerPostgreSqlOutbox(Options);
        }

        public override ConsumePipelineBuilder AddBoundary(ConsumePipelineBuilder builder, bool inbox = true)
        {
            return builder.PostgreSql(Source, "orders", inbox);
        }

        public override DbTransaction CurrentTransaction(IServiceProvider services)
        {
            return services.GetRequiredService<PostgreSqlOutbox>().CurrentTransaction!;
        }
    }
}
