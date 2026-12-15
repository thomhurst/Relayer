using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Relayer.Outbox.MySql;
using Relayer.Transports;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Registers scoped MySQL EF Core transaction enlistment. Dispatch is configured separately.</summary>
public static class MySqlEntityFrameworkCoreOutboxExtensions
{
    /// <summary>Adds the scoped send enlistment shared by all participating MySQL DbContexts.</summary>
    public static IServiceCollection AddRelayerMySqlEntityFrameworkCoreOutbox(this IServiceCollection services)
    {
        OutboxRegistration.AddServices<MySqlOptionsValidator>(services, static provider =>
        {
            // Startup validation reads these defaults. A selected DbContext reports its own database's workers.
            var (unordered, ordered) = MySqlOutboxConfiguration.GetRegisteredScheduling(
                provider.GetRequiredService<OutboxScheduling<MySqlConnection>>(),
                provider.GetRequiredService<IOptionsMonitor<EntityFrameworkCoreOutboxOptions>>().CurrentValue);
            return new(unordered, ordered, provider.GetService<RelayerInstrumentation>());
        });
        services.TryAddSingleton<MySqlOutboxConfiguration.SqlCache>();
        services.TryAddSingleton<OutboxScheduling<MySqlConnection>>();
        return services;
    }

    /// <summary>Binds immutable options explicitly through the Options pattern, including startup validation and reload for new scopes.</summary>
    public static IServiceCollection AddRelayerMySqlEntityFrameworkCoreOutbox(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        services.AddRelayerMySqlEntityFrameworkCoreOutbox();
        OutboxRegistration.BindConfiguration(services, configuration);
        return services;
    }

    /// <summary>Installs interceptors on a non-pooled MySQL DbContext. Use the same scoped provider as ISender.</summary>
    /// <remarks>The context needs an EF Core provider that uses MySqlConnector, such as Microting.EntityFrameworkCore.MySql.</remarks>
    public static TBuilder AddRelayerMySqlOutbox<TBuilder>(this TBuilder builder,
        IServiceProvider services, EntityFrameworkCoreOutboxOptions? options = null)
        where TBuilder : DbContextOptionsBuilder
    {
        return OutboxRegistration.AddInterceptors(builder, services, options, Configure);
    }

    private static MySqlOutboxConfiguration Configure(IServiceProvider services, EntityFrameworkCoreOutboxOptions options)
    {
        MySqlDirectDispatcher? dispatcher = null;

        if (options.DispatchStoreName is { } name)
        {
            dispatcher = services.GetKeyedService<MySqlDirectDispatcher>(name)
                ?? throw new InvalidOperationException($"MySQL dispatch store '{name}' is not registered. Call UseMySqlOutbox or AddRelayerMySqlDirectDispatch with this name.");
        }

        return new(options, dispatcher, services.GetService<MySqlOutboxConfiguration.SqlCache>(),
            services.GetService<OutboxScheduling<MySqlConnection>>());
    }

    private sealed class MySqlOptionsValidator : OutboxOptionsValidator
    {
        protected override void Validate(EntityFrameworkCoreOutboxOptions options)
        {
            MySqlOutboxConfiguration.ValidateOptions(options);
        }
    }
}
