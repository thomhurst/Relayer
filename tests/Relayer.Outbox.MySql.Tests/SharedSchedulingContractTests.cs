using Microsoft.Extensions.DependencyInjection;
using Relayer.TestFixtures;

namespace Relayer.Outbox.MySql.Tests;

[InheritsTests]
public sealed class SharedSchedulingContractTests : OutboxSchedulingContractTests
{
    protected override async Task<SchedulingFixture> CreateFixtureAsync()
    {
        var fixture = new Fixture();
        await fixture.StartAsync();
        return fixture;
    }

    private sealed class Fixture : SchedulingFixture
    {
        private readonly MySqlFixture _primary = new();
        private readonly MySqlFixture _other = new();

        internal async Task StartAsync()
        {
            await _primary.StartAsync();
            await _other.StartAsync();
        }

        public override void AddOutbox(IServiceCollection services)
        {
            services.AddRelayerMySqlOutbox(new MySqlOutboxOptions { Lanes = Lanes });
        }

        public override void AddWorker(IServiceCollection services, bool ordered, string? prefix = null, int lanes = Lanes)
        {
            var tablePrefix = prefix ?? _primary.Options.TablePrefix;

            if (ordered)
            {
                services.AddRelayerMySqlOrderedDispatch("due", _primary.Source, new MySqlOrderedDispatchOptions { TablePrefix = tablePrefix, Lanes = lanes });
            }
            else
            {
                services.AddRelayerMySqlMaintenance("due", _primary.Source, new MySqlMaintenanceOptions { TablePrefix = tablePrefix, RecoveryDelay = TimeSpan.Zero });
            }
        }

        public override string Registration(bool ordered)
        {
            return ordered ? "AddRelayerMySqlOrderedDispatch" : "AddRelayerMySqlMaintenance";
        }

        public override async Task CommitAsync(IServiceProvider scope, bool otherDatabase, Func<ValueTask> send)
        {
            await using var transaction = await scope.GetRequiredService<MySqlOutbox>().BeginTransactionAsync((otherDatabase ? _other : _primary).Source);
            await send();
            await transaction.CommitAsync();
        }

        public override ValueTask<int> DispatchAsync(IServiceProvider provider, bool ordered)
        {
            return ordered
                ? provider.GetRequiredKeyedService<MySqlOrderedDispatcher>("due").DispatchLaneAsync(0, default)
                : provider.GetRequiredKeyedService<MySqlMaintenanceWorker>("due").SweepAsync();
        }

        public override Task MakeDueAsync()
        {
            return _primary.Execute("UPDATE relayer_outbox SET created_at=UTC_TIMESTAMP(6) - INTERVAL 1 DAY, deliver_at=UTC_TIMESTAMP(6) - INTERVAL 1 SECOND");
        }

        public override Task<long> CountAsync(bool otherDatabase)
        {
            return Scalar(otherDatabase ? _other : _primary, "SELECT COUNT(*) FROM relayer_outbox");
        }

        public override Task<long> CountScheduledAsync()
        {
            return Scalar(_primary, "SELECT COUNT(*) FROM relayer_outbox WHERE deliver_at IS NOT NULL");
        }

        private static async Task<long> Scalar(MySqlFixture database, string sql)
        {
            await using var command = database.Source.CreateCommand(sql);
            return (long)(await command.ExecuteScalarAsync())!;
        }

        public override async ValueTask DisposeAsync()
        {
            await _primary.DisposeAsync();
            await _other.DisposeAsync();
        }
    }
}
