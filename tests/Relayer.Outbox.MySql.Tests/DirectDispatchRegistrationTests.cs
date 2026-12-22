using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Relayer.Transports;

namespace Relayer.Outbox.MySql.Tests;

public sealed class DirectDispatchRegistrationTests
{
    private const string ConnectionString = "Server=localhost;Database=orders";

    [Test]
    public async Task Validated_writer_cache_rechecks_changed_connection_settings()
    {
        using var source = new MySqlConnector.MySqlDataSource(ConnectionString);
        await using var provider = new ServiceCollection().AddLogging()
            .AddRelayerMySqlDirectDispatch("store", source).BuildServiceProvider();
        var dispatcher = provider.GetRequiredKeyedService<MySqlDirectDispatcher>("store");
        using var writer = new MySqlConnector.MySqlConnection(ConnectionString + ";User ID=writer");
        dispatcher.ValidateConnection(writer);
        var before = GC.GetAllocatedBytesForCurrentThread();
        dispatcher.ValidateConnection(writer);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
        writer.ConnectionString = "Server=other;Database=orders";
        await Assert.That(() => dispatcher.ValidateConnection(writer)).Throws<InvalidOperationException>();
        writer.ConnectionString = "Server=localhost;Database=other";
        await Assert.That(() => dispatcher.ValidateConnection(writer)).Throws<InvalidOperationException>();
    }

    [Test]
    [Arguments(false, 1L)]
    [Arguments(true, 1L)]
    [Arguments(false, TimeSpan.TicksPerMicrosecond - 1)]
    [Arguments(true, TimeSpan.TicksPerMicrosecond - 1)]
    [Arguments(false, long.MaxValue)]
    [Arguments(true, long.MaxValue)]
    public async Task Claim_duration_outside_the_mysql_range_fails_at_registration(bool fromConfiguration, long ticks)
    {
        var error = await Assert.That(() => RegisterWithClaimDuration(fromConfiguration, TimeSpan.FromTicks(ticks)))
            .Throws<ArgumentOutOfRangeException>().WithMessageContaining("at least 1 microsecond and at most 1000000 days");
        await Assert.That(error!.ParamName).IsEqualTo("ClaimDuration");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public void One_microsecond_is_accepted_at_registration(bool fromConfiguration)
    {
        RegisterWithClaimDuration(fromConfiguration, TimeSpan.FromMicroseconds(1));
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task MySql_outbox_validation_composes_with_application_validation(bool applicationFirst, bool invalidLanes)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Lanes"] = invalidLanes ? "0" : "16",
            ["TablePrefix"] = invalidLanes ? "orders_" : "other_"
        }).Build();
        var services = new ServiceCollection();

        void AddApplicationValidator()
        {
            services.AddOptions<MySqlOutboxOptions>().Validate(
                options => options.TablePrefix == "orders_", "Use the orders_ prefix.");
        }

        if (applicationFirst)
        {
            AddApplicationValidator();
        }

        services.AddRelayerMySqlOutbox(configuration);
        services.AddRelayerMySqlOutbox();

        if (!applicationFirst)
        {
            AddApplicationValidator();
        }

        await using var provider = services.BuildServiceProvider();
        var expectedError = invalidLanes ? "Lanes must be positive." : "Use the orders_ prefix.";
#if NET11_0_OR_GREATER
        await Assert.That(async () => await provider.GetRequiredService<IAsyncStartupValidator>().ValidateAsync(default))
            .Throws<OptionsValidationException>().WithMessageContaining(expectedError);
#else
        await Assert.That(() => provider.GetRequiredService<IStartupValidator>().Validate())
            .Throws<OptionsValidationException>().WithMessageContaining(expectedError);
#endif
        await Assert.That(provider.GetServices<IValidateOptions<MySqlOutboxOptions>>().Count()).IsEqualTo(2);
    }

    [Test]
    public async Task Keyed_enlistment_coexists_with_the_default_outbox()
    {
        var services = new ServiceCollection();
        services.AddKeyedScoped<IOutboxEnlistment, IndependentEnlistment>("independent");
        services.AddRelayerMySqlOutbox();

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var enlistment = scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>();
        var keyed = scope.ServiceProvider.GetRequiredKeyedService<IOutboxEnlistment>("independent");

        await Assert.That(enlistment).IsTypeOf<MySqlOutbox>();
        await Assert.That(keyed).IsTypeOf<IndependentEnlistment>();
    }

    [Test]
    public async Task Registration_rejects_a_different_unkeyed_enlistment()
    {
        var services = new ServiceCollection();
        services.AddScoped<IOutboxEnlistment, IndependentEnlistment>();

        await Assert.That(() => services.AddRelayerMySqlOutbox()).ThrowsExactly<InvalidOperationException>()
            .WithMessageContaining("A different IOutboxEnlistment is already registered.");
    }

    [Test]
    public async Task Named_workers_bind_immutable_options_and_register_hosted_services()
    {
        using var source = new MySqlConnector.MySqlDataSource(ConnectionString);
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["QueueCapacity"] = "3",
            ["BatchSize"] = "7",
            ["ClaimDuration"] = "00:02:00"
        }).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddRelayerMySqlDirectDispatch("first", source, configuration);
        services.AddRelayerMySqlDirectDispatch("second", source, dispatchOptions: new()
        {
            BatchSize = 2
        });
        await using var provider = services.BuildServiceProvider();
        var monitor = provider.GetRequiredService<IOptionsMonitor<MySqlDirectDispatchOptions>>();
        await Assert.That(monitor.Get("first").QueueCapacity).IsEqualTo(3);
        await Assert.That(monitor.Get("first").BatchSize).IsEqualTo(7);
        await Assert.That(monitor.Get("first").ClaimDuration).IsEqualTo(TimeSpan.FromMinutes(2));
        await Assert.That(monitor.Get("second").BatchSize).IsEqualTo(2);
        await Assert.That(monitor.Get("second").ClaimDuration).IsEqualTo(TimeSpan.FromSeconds(30));
        await Assert.That(provider.GetServices<IHostedService>().Count()).IsEqualTo(2);
        using var scope = provider.CreateScope();
        await Assert.That(scope.ServiceProvider.GetRequiredKeyedService<IOutboxStore>("first")).IsNotNull();
    }

    [Test]
    public async Task Duplicate_names_invalid_limits_and_implicit_database_fail_at_registration()
    {
        using var source = new MySqlConnector.MySqlDataSource(ConnectionString);
        var services = new ServiceCollection();
        services.AddRelayerMySqlDirectDispatch("store", source);
        await Assert.That(() => services.AddRelayerMySqlDirectDispatch("store", source)).Throws<InvalidOperationException>();
        await Assert.That(() => new ServiceCollection().AddRelayerMySqlDirectDispatch("store", source,
            dispatchOptions: new()
            {
                QueueCapacity = 0
            })).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new ServiceCollection().AddRelayerMySqlDirectDispatch("store", source,
            dispatchOptions: new()
            {
                BatchSize = 0
            })).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new ServiceCollection().AddRelayerMySqlDirectDispatch("store", source,
            dispatchOptions: new()
            {
                ClaimDuration = TimeSpan.Zero
            })).Throws<ArgumentOutOfRangeException>();
        using var noDatabase = new MySqlConnector.MySqlDataSource("Server=localhost");
        await Assert.That(() => new ServiceCollection().AddRelayerMySqlDirectDispatch("store", noDatabase))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task Missing_worker_and_mismatched_prefix_fail_before_transaction()
    {
        using var source = new MySqlConnector.MySqlDataSource(ConnectionString);
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddRelayerMySqlOutbox(new MySqlOutboxOptions { DispatchStoreName = "store", TablePrefix = "writer" });
        services.AddRelayerMySqlDirectDispatch("store", source, new MySqlOutboxOptions { TablePrefix = "dispatcher" });
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        await Assert.That(() => scope.ServiceProvider.GetRequiredService<MySqlOutbox>()).Throws<InvalidOperationException>();
        var missing = new ServiceCollection();
        missing.AddRelayerMySqlOutbox(new MySqlOutboxOptions { DispatchStoreName = "missing" });
        await using var missingProvider = missing.BuildServiceProvider();
        using var missingScope = missingProvider.CreateScope();
        await Assert.That(() => missingScope.ServiceProvider.GetRequiredService<MySqlOutbox>()).Throws<InvalidOperationException>();
    }

    private static void RegisterWithClaimDuration(bool fromConfiguration, TimeSpan duration)
    {
        using var source = new MySqlConnector.MySqlDataSource(ConnectionString);
        var services = new ServiceCollection();

        if (fromConfiguration)
        {
            var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ClaimDuration"] = duration.ToString("c")
            }).Build();
            services.AddRelayerMySqlDirectDispatch("store", source, configuration);
        }
        else
        {
            services.AddRelayerMySqlDirectDispatch("store", source, dispatchOptions: new()
            {
                ClaimDuration = duration
            });
        }
    }

    private sealed class IndependentEnlistment : IOutboxEnlistment
    {
        public bool IsActive => false;

        public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }
    }
}
