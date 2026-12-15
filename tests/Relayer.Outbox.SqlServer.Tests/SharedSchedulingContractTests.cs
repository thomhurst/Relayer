using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.TestFixtures;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer.Tests;

[InheritsTests]
[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public sealed class SharedSchedulingContractTests(SqlServerFixture server) : OutboxSchedulingContractTests
{
    protected override async Task<SchedulingFixture> CreateFixtureAsync()
    {
        var fixture = new SqlServerSchedulingFixture(server);
        await fixture.StartAsync();
        return fixture;
    }

    // An ordered worker can rely on the login's default database. Relayer cannot compare that with a writer.
    [Test]
    public async Task Ordered_worker_without_an_initial_catalog_matches_no_writer()
    {
        var worker = new SqlServerSchedulingWorker("Server=unused", null, "relayer_", 32);
        await using var writer = new SqlConnection("Server=unused");
        await Assert.That(worker.MatchesStore("dbo", "relayer_", 32)).IsTrue();
        await Assert.That(worker.MatchesDatabase(writer)).IsFalse();
    }
}

[InheritsTests]
[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public sealed class EntityFrameworkCoreSchedulingTests(SqlServerFixture server) : OutboxSchedulingContractTests
{
    protected override async Task<SchedulingFixture> CreateFixtureAsync()
    {
        return await StartAsync();
    }

    private async Task<EntityFrameworkCoreFixture> StartAsync()
    {
        var fixture = new EntityFrameworkCoreFixture(server);
        await fixture.StartAsync();
        return fixture;
    }

    [Test]
    public async Task Implicit_save_rejects_a_database_change_after_a_scheduled_enqueue()
    {
        await using var fixture = await StartAsync();
        var services = new ServiceCollection().AddLogging();
        fixture.AddOutbox(services);
        fixture.AddWorker(services, ordered: false);
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<SchedulingContext>();
        using var selection = context.EnlistRelayerOutbox();
        await scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>().EnlistAsync(
            new(Guid.CreateVersion7(), "events", "schedule.probe;v=1",
                new("orders", default, deliverAt: DateTimeOffset.UtcNow.AddDays(1)), DateTimeOffset.UtcNow), default);

        context.Database.SetConnectionString(fixture.OtherConnectionString);
        await Assert.That(async () => await context.SaveChangesAsync()).Throws<InvalidOperationException>()
            .WithMessageContaining("Register AddRelayerSqlServerMaintenance");
        await Assert.That(await fixture.CountAsync(true)).IsEqualTo(0L);
    }

    private sealed class EntityFrameworkCoreFixture(SqlServerFixture server) : SqlServerSchedulingFixture(server)
    {
        public override void AddOutbox(IServiceCollection services)
        {
            services.AddRelayerSqlServerEntityFrameworkCoreOutbox(new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?> { ["Lanes"] = "1" }).Build());
            services.AddDbContext<SchedulingContext>((provider, options) =>
                options.UseSqlServer(PrimaryConnectionString).AddRelayerSqlServerOutbox(provider));
        }

        public override async Task CommitAsync(IServiceProvider scope, bool otherDatabase, Func<ValueTask> send)
        {
            var context = scope.GetRequiredService<SchedulingContext>();
            context.Database.SetConnectionString(otherDatabase ? OtherConnectionString : PrimaryConnectionString);
            using var selection = context.EnlistRelayerOutbox();
            await send();
            await context.SaveChangesAsync();
        }
    }

    public sealed class SchedulingContext(DbContextOptions<SchedulingContext> options) : DbContext(options);
}

internal class SqlServerSchedulingFixture(SqlServerFixture server) : OutboxSchedulingContractTests.SchedulingFixture
{
    private readonly SqlServerTestDatabase _primary = new(server, "schedule");
    private readonly SqlServerTestDatabase _other = new(server, "elsewhere");

    internal string PrimaryConnectionString => _primary.ConnectionString;

    internal string OtherConnectionString => _other.ConnectionString;

    internal async Task StartAsync()
    {
        var script = SqlServerOutboxSchema.CreateScript(new());
        await _primary.Create();
        await _primary.Execute(script);
        await _other.Create();
        await _other.Execute(script);
    }

    public override void AddOutbox(IServiceCollection services)
    {
        services.AddRelayerSqlServerOutbox(new SqlServerOutboxOptions { Lanes = 1 });
    }

    public override void AddWorker(IServiceCollection services, bool ordered, string? prefix = null, int lanes = 1)
    {
        if (ordered)
        {
            services.AddRelayerSqlServerOrderedDispatch("due", PrimaryConnectionString, new SqlServerOrderedDispatchOptions { TablePrefix = prefix ?? "relayer_", Lanes = lanes });
        }
        else
        {
            services.AddRelayerSqlServerMaintenance("due", PrimaryConnectionString, new SqlServerMaintenanceOptions { TablePrefix = prefix ?? "relayer_", RecoveryDelay = TimeSpan.Zero });
        }
    }

    public override string Registration(bool ordered)
    {
        return ordered ? "AddRelayerSqlServerOrderedDispatch" : "AddRelayerSqlServerMaintenance";
    }

    public override async Task CommitAsync(IServiceProvider scope, bool otherDatabase, Func<ValueTask> send)
    {
        await using var transaction = await scope.GetRequiredService<SqlServerOutbox>()
            .BeginTransactionAsync(otherDatabase ? OtherConnectionString : PrimaryConnectionString);
        await send();
        await transaction.CommitAsync();
    }

    public override ValueTask<int> DispatchAsync(IServiceProvider provider, bool ordered)
    {
        return ordered
            ? provider.GetRequiredKeyedService<SqlServerOrderedDispatcher>("due").DispatchLaneAsync(0, default)
            : provider.GetRequiredKeyedService<SqlServerMaintenanceWorker>("due").SweepAsync();
    }

    public override Task MakeDueAsync()
    {
        return _primary.Execute("UPDATE [relayer_outbox] SET created_at=DATEADD(day,-1,SYSUTCDATETIME()), deliver_at=DATEADD(second,-1,SYSUTCDATETIME())");
    }

    public override Task<long> CountAsync(bool otherDatabase)
    {
        return (otherDatabase ? _other : _primary).Scalar("SELECT COUNT_BIG(*) FROM [relayer_outbox]");
    }

    public override Task<long> CountScheduledAsync()
    {
        return _primary.Scalar("SELECT COUNT_BIG(*) FROM [relayer_outbox] WHERE deliver_at IS NOT NULL");
    }

    public override async ValueTask DisposeAsync()
    {
        await _primary.DisposeAsync();
        await _other.DisposeAsync();
    }
}
