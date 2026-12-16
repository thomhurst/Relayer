using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer.Tests;

// Registration and validation only; no test here opens a connection.
public class EntityFrameworkCoreRegistrationTests
{
    private const string ConnectionString = "Server=unused;Database=orders;Encrypt=False";

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Another_provider_is_rejected_with_the_fix(bool providerFirst)
    {
        await using var provider = new ServiceCollection().AddRelayerSqlServerEntityFrameworkCoreOutbox().BuildServiceProvider();
        using var scope = provider.CreateScope();
        var builder = new DbContextOptionsBuilder();

        if (providerFirst)
        {
            builder.UseNpgsql("Host=unused");
            await Assert.That(() => builder.AddRelayerSqlServerOutbox(scope.ServiceProvider))
                .Throws<InvalidOperationException>().WithMessageContaining("Configure UseSqlServer");
        }
        else
        {
            builder.AddRelayerSqlServerOutbox(scope.ServiceProvider).UseNpgsql("Host=unused");
            await Assert.That(() =>
                {
                    using var db = new DbContext(builder.Options);
                    _ = db.Model;
                }).Throws<InvalidOperationException>().WithMessageContaining("Configure UseSqlServer");
        }
    }

    [Test]
    public async Task PostgreSql_outbox_names_the_SQL_Server_package()
    {
        await using var provider = new ServiceCollection().AddRelayerEntityFrameworkCoreOutbox().BuildServiceProvider();
        using var scope = provider.CreateScope();
        var builder = new DbContextOptionsBuilder().UseSqlServer(ConnectionString);
        await Assert.That(() => builder.AddRelayerOutbox(scope.ServiceProvider)).Throws<InvalidOperationException>()
            .WithMessageContaining("For SQL Server, use Relayer.Outbox.SqlServer.EntityFrameworkCore");
    }

    [Test]
    public async Task Migration_requires_the_SQL_Server_provider()
    {
        var other = new MigrationBuilder("Npgsql.EntityFrameworkCore.PostgreSQL");
        await Assert.That(() => other.CreateRelayerSqlServerSchema()).Throws<InvalidOperationException>()
            .WithMessageContaining("CreateRelayerPostgreSqlSchema");
        await Assert.That(other.Operations.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Composed_registration_applies_the_store_settings_to_every_worker()
    {
        Func<Exception, bool> retry = static error => error is TimeoutException;
        await using var provider = Compose(relayer => relayer.UseSqlServerOutbox<OrdersContext>(ConnectionString,
            new()
            {
                DispatchStoreName = "orders",
                Schema = "messaging",
                TablePrefix = "orders_",
                Lanes = 16,
                MaxDispatchAttempts = 4
            },
            orderedDispatch: new()
            {
                RetrySendFailure = retry,
                RetainSentMessages = true,
                BatchSize = 7
            },
            maintenance: new()
            {
                RetrySendFailure = retry,
                RetainSentMessages = true,
                SentRetention = TimeSpan.FromDays(2),
                BatchSize = 9
            }));
        var ordered = provider.GetRequiredService<IOptionsMonitor<SqlServerOrderedDispatchOptions>>().Get("orders");
        var maintenance = provider.GetRequiredService<IOptionsMonitor<SqlServerMaintenanceOptions>>().Get("orders");
        await Assert.That((ordered.Schema, ordered.TablePrefix, ordered.Lanes, ordered.MaxDispatchAttempts, ordered.BatchSize))
            .IsEqualTo(("messaging", "orders_", 16, 4, 7));
        await Assert.That((maintenance.Schema, maintenance.TablePrefix, maintenance.MaxDispatchAttempts, maintenance.BatchSize))
            .IsEqualTo(("messaging", "orders_", 4, 9));
        await Assert.That(ReferenceEquals(ordered.RetrySendFailure, retry)).IsTrue();
        await Assert.That(ReferenceEquals(maintenance.RetrySendFailure, retry)).IsTrue();
        await Assert.That(ordered.RetainSentMessages).IsTrue();
        await Assert.That((maintenance.RetainSentMessages, maintenance.SentRetention)).IsEqualTo((true, TimeSpan.FromDays(2)));
        // Registration rejects workers that disagree, so every worker of this store now retains history.
        await Assert.That(provider.GetServices<SqlServerSentHistory>().Count(static worker => worker.Retain)).IsEqualTo(3);
        var workers = provider.GetServices<IHostedService>().ToArray();
        await Assert.That(workers.OfType<SqlServerDirectDispatcher>().Count()).IsEqualTo(1);
        await Assert.That(workers.OfType<SqlServerOrderedDispatcher>().Count()).IsEqualTo(1);
        await Assert.That(workers.OfType<SqlServerMaintenanceWorker>().Count()).IsEqualTo(1);
        using var scope = provider.CreateScope();
        await Assert.That(scope.ServiceProvider.GetRequiredService<DbContextOptions<OrdersContext>>().HasRelayerOutbox()).IsTrue();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>();

        using (scope.ServiceProvider.GetRequiredService<OrdersContext>().EnlistRelayerOutbox())
        {
            await Assert.That(outbox.IsActive).IsTrue();
            // The composed workers deliver scheduled sends for the context's database.
            await Assert.That(outbox.SupportsScheduling).IsTrue();
            await Assert.That(outbox.SupportsOrderedScheduling).IsTrue();
        }

        await Assert.That(outbox.IsActive).IsFalse();
        // Startup validation reads the composed defaults before any context is selected.
        await Assert.That(outbox.SupportsScheduling).IsTrue();
        await Assert.That(outbox.SupportsOrderedScheduling).IsTrue();
    }

    [Test]
    public async Task Composed_registration_rejects_settings_the_workers_cannot_share()
    {
        await Assert.That(() => Compose(relayer => relayer.UseSqlServerOutbox<OrdersContext>("Server=unused")))
            .Throws<ArgumentException>().WithMessageContaining("Initial Catalog");
        await Assert.That(() => Compose(relayer => relayer.UseSqlServerOutbox<OrdersContext>(ConnectionString, orderedDispatch: new() { Lanes = 4 })))
            .Throws<ArgumentException>().WithMessageContaining("Set Lanes on EntityFrameworkCoreOutboxOptions");
        await Assert.That(() => Compose(relayer => relayer.UseSqlServerOutbox<OrdersContext>(ConnectionString,
            maintenance: new()
            {
                RetrySendFailure = static _ => true
            }))).Throws<ArgumentException>().WithMessageContaining("RetrySendFailure");
        await Assert.That(() => Compose(relayer => relayer.UseSqlServerOutbox<OrdersContext>(ConnectionString,
            maintenance: new()
            {
                RetainSentMessages = true
            }))).Throws<ArgumentException>().WithMessageContaining("RetainSentMessages");
        await Assert.That(() => Compose(relayer => relayer.UseSqlServerOutbox<OrdersContext>(ConnectionString)
            .UseSqlServerOutbox<AuditContext>("Server=unused;Database=audit"))).Throws<InvalidOperationException>()
            .WithMessageContaining("different connection string");
    }

    [Test]
    public async Task Options_bind_from_configuration_and_validate()
    {
        static ServiceProvider Configure(string lanes)
        {
            var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Schema"] = "messaging",
                ["Lanes"] = lanes
            }).Build();
            return new ServiceCollection().AddRelayerSqlServerEntityFrameworkCoreOutbox(configuration).BuildServiceProvider();
        }

        await using var valid = Configure("8");
        var options = valid.GetRequiredService<IOptions<EntityFrameworkCoreOutboxOptions>>().Value;
        await Assert.That((options.Schema, options.Lanes)).IsEqualTo(("messaging", 8));
        await using var invalid = Configure("0");
        await Assert.That(() => invalid.GetRequiredService<IOptions<EntityFrameworkCoreOutboxOptions>>().Value).Throws<OptionsValidationException>();
    }

    [Test]
    public async Task Unregistered_dispatch_store_is_rejected()
    {
        await using var provider = new ServiceCollection().AddRelayerSqlServerEntityFrameworkCoreOutbox().BuildServiceProvider();
        using var scope = provider.CreateScope();
        await Assert.That(() => new DbContextOptionsBuilder().UseSqlServer(ConnectionString)
            .AddRelayerSqlServerOutbox(scope.ServiceProvider, new()
            {
                DispatchStoreName = "missing"
            }))
            .Throws<InvalidOperationException>().WithMessageContaining("UseSqlServerOutbox");
    }

    private static ServiceProvider Compose(Action<IRelayerBuilder> configure)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddDbContext<OrdersContext>(static options => options.UseSqlServer(ConnectionString));
        services.AddDbContext<AuditContext>(static options => options.UseSqlServer(ConnectionString));
        services.AddSingleton<ITransport>(new EntityFrameworkCoreOutboxTests.Transport());
        services.AddRelayer(configure);
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    public sealed class OrdersContext(DbContextOptions<OrdersContext> options) : DbContext(options);

    public sealed class AuditContext(DbContextOptions<AuditContext> options) : DbContext(options);
}
