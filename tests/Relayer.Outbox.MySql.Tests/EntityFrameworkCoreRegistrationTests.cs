using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Transports;

namespace Relayer.Outbox.MySql.Tests;

// Registration and validation only; no test here opens a connection.
public class EntityFrameworkCoreRegistrationTests
{
    private const string ConnectionString = "Server=unused;Database=orders";

    private static readonly ServerVersion s_version = new MySqlServerVersion(new Version(8, 4, 0));

    [Test]
    public async Task Another_driver_is_rejected_with_the_fix()
    {
        await using var provider = new ServiceCollection().AddRelayerMySqlEntityFrameworkCoreOutbox().BuildServiceProvider();
        using var scope = provider.CreateScope();
        using var other = new SqlConnection();

        // A supplied connection identifies the driver when the options are built.
        await Assert.That(() => new DbContextOptionsBuilder().UseSqlServer(other).AddRelayerMySqlOutbox(scope.ServiceProvider))
            .Throws<InvalidOperationException>().WithMessageContaining("Microsoft.Data.SqlClient.SqlConnection");

        // A connection string does not, so the first use of the context reports it, before opening a connection.
        using var db = new DbContext(new DbContextOptionsBuilder().UseSqlServer("Server=unused").AddRelayerMySqlOutbox(scope.ServiceProvider).Options);
        var error = await Assert.That(() => db.EnlistRelayerOutbox()).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains("'Microsoft.EntityFrameworkCore.SqlServer'");
        await Assert.That(error.Message).Contains("Configure UseMySql from Microting.EntityFrameworkCore.MySql");
        await Assert.That(error.Message).Contains("MySql.EntityFrameworkCore uses the MySql.Data driver");
        await Assert.That(async () => await db.SaveChangesAsync()).Throws<InvalidOperationException>().WithMessageContaining("requires an EF Core provider that uses MySqlConnector");
    }

    [Test]
    public async Task Migration_requires_a_MySQL_provider()
    {
        var other = new MigrationBuilder("Npgsql.EntityFrameworkCore.PostgreSQL");
        await Assert.That(() => other.CreateRelayerMySqlSchema()).Throws<InvalidOperationException>()
            .WithMessageContaining("CreateRelayerPostgreSqlSchema");
        await Assert.That(other.Operations.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Composed_registration_applies_the_store_settings_to_every_worker()
    {
        await using var source = new MySqlDataSource(ConnectionString);
        await using var provider = Compose(relayer => relayer.UseMySqlOutbox<OrdersContext>(source,
            new()
            {
                DispatchStoreName = "orders",
                TablePrefix = "orders_",
                Lanes = 16,
                LeaseDuration = TimeSpan.FromSeconds(45),
                MaxDispatchAttempts = 4
            },
            orderedDispatch: new()
            {
                RetainSentMessages = true,
                BatchSize = 7
            },
            maintenance: new()
            {
                RetainSentMessages = true,
                SentRetention = TimeSpan.FromDays(2),
                BatchSize = 9
            }));
        var ordered = provider.GetRequiredService<IOptionsMonitor<MySqlOrderedDispatchOptions>>().Get("orders");
        var maintenance = provider.GetRequiredService<IOptionsMonitor<MySqlMaintenanceOptions>>().Get("orders");
        await Assert.That((ordered.TablePrefix, ordered.Lanes, ordered.LeaseDuration, ordered.MaxDispatchAttempts, ordered.BatchSize))
            .IsEqualTo(("orders_", 16, TimeSpan.FromSeconds(45), 4, 7));
        await Assert.That((maintenance.TablePrefix, maintenance.MaxDispatchAttempts, maintenance.BatchSize)).IsEqualTo(("orders_", 4, 9));
        await Assert.That(ordered.RetainSentMessages).IsTrue();
        await Assert.That((maintenance.RetainSentMessages, maintenance.SentRetention)).IsEqualTo((true, TimeSpan.FromDays(2)));
        // Registration rejects workers that disagree, so every worker of this store now retains history.
        await Assert.That(provider.GetServices<MySqlSentHistory>().Count(static worker => worker.Retain)).IsEqualTo(3);
        var workers = provider.GetServices<IHostedService>().ToArray();
        await Assert.That(workers.OfType<MySqlDirectDispatcher>().Count()).IsEqualTo(1);
        await Assert.That(workers.OfType<MySqlOrderedDispatcher>().Count()).IsEqualTo(1);
        await Assert.That(workers.OfType<MySqlMaintenanceWorker>().Count()).IsEqualTo(1);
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
        await using var source = new MySqlDataSource(ConnectionString);
        await using var withoutDatabase = new MySqlDataSource("Server=unused");
        await using var other = new MySqlDataSource("Server=unused;Database=audit");
        await Assert.That(() => Compose(relayer => relayer.UseMySqlOutbox<OrdersContext>(withoutDatabase)))
            .Throws<ArgumentException>().WithMessageContaining("explicit Database");
        await Assert.That(() => Compose(relayer => relayer.UseMySqlOutbox<OrdersContext>(source, orderedDispatch: new() { Lanes = 4 })))
            .Throws<ArgumentException>().WithMessageContaining("Set Lanes on EntityFrameworkCoreOutboxOptions");
        await Assert.That(() => Compose(relayer => relayer.UseMySqlOutbox<OrdersContext>(source, new() { Schema = "messaging" })))
            .Throws<ArgumentException>().WithMessageContaining("Remove Schema 'messaging'");
        await Assert.That(() => Compose(relayer => relayer.UseMySqlOutbox<OrdersContext>(source, maintenance: new() { RetainSentMessages = true })))
            .Throws<ArgumentException>().WithMessageContaining("RetainSentMessages");
        await Assert.That(() => Compose(relayer => relayer.UseMySqlOutbox<OrdersContext>(source)
            .UseMySqlOutbox<AuditContext>(other))).Throws<InvalidOperationException>()
            .WithMessageContaining("different MySqlDataSource");
    }

    [Test]
    public async Task Options_bind_from_configuration_and_validate()
    {
        static ServiceProvider Configure(string lanes)
        {
            var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["TablePrefix"] = "orders_",
                ["Lanes"] = lanes
            }).Build();
            return new ServiceCollection().AddRelayerMySqlEntityFrameworkCoreOutbox(configuration).BuildServiceProvider();
        }

        await using var valid = Configure("8");
        var options = valid.GetRequiredService<IOptions<EntityFrameworkCoreOutboxOptions>>().Value;
        await Assert.That((options.TablePrefix, options.Lanes)).IsEqualTo(("orders_", 8));
        await using var invalid = Configure("0");
        await Assert.That(() => invalid.GetRequiredService<IOptions<EntityFrameworkCoreOutboxOptions>>().Value).Throws<OptionsValidationException>();
    }

    [Test]
    public async Task Unregistered_dispatch_store_is_rejected()
    {
        await using var provider = new ServiceCollection().AddRelayerMySqlEntityFrameworkCoreOutbox().BuildServiceProvider();
        using var scope = provider.CreateScope();
        await Assert.That(() => new DbContextOptionsBuilder().UseMySql(ConnectionString, s_version)
            .AddRelayerMySqlOutbox(scope.ServiceProvider, new()
            {
                DispatchStoreName = "missing"
            }))
            .Throws<InvalidOperationException>().WithMessageContaining("UseMySqlOutbox");
    }

    private static ServiceProvider Compose(Action<IRelayerBuilder> configure)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddDbContext<OrdersContext>(static options => options.UseMySql(ConnectionString, s_version));
        services.AddDbContext<AuditContext>(static options => options.UseMySql(ConnectionString, s_version));
        services.AddSingleton<ITransport>(new EntityFrameworkCoreOutboxTests.Transport());
        services.AddRelayer(configure);
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    public sealed class OrdersContext(DbContextOptions<OrdersContext> options) : DbContext(options);

    public sealed class AuditContext(DbContextOptions<AuditContext> options) : DbContext(options);
}
