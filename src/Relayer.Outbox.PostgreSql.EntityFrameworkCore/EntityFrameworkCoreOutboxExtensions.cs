using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Relayer.Outbox.PostgreSql;
using Relayer.Transports;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Registers scoped EF Core transaction enlistment. Dispatch is configured separately.</summary>
public static class EntityFrameworkCoreOutboxExtensions
{
    /// <summary>Adds the scoped send enlistment shared by all participating DbContexts.</summary>
    public static IServiceCollection AddRelayerEntityFrameworkCoreOutbox(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        OutboxRegistration.AddServices<PostgreSqlOptionsValidator>(services, static provider =>
        {
            var capabilities = provider.GetRequiredService<DefaultOutboxCapabilities>().Get();
            return new(capabilities.Scheduling, capabilities.OrderedScheduling, provider.GetService<RelayerInstrumentation>());
        });
        services.TryAddSingleton<DefaultOutboxCapabilities>();
        services.TryAddSingleton<PostgreSqlOutboxConfiguration.SqlCache>();
        return services;
    }

    /// <summary>Binds immutable options explicitly through the Options pattern, including startup validation and reload for new scopes.</summary>
    public static IServiceCollection AddRelayerEntityFrameworkCoreOutbox(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        services.AddRelayerEntityFrameworkCoreOutbox();
        OutboxRegistration.BindConfiguration(services, configuration);
        return services;
    }

    /// <summary>Installs interceptors on a non-pooled PostgreSQL DbContext. Use the same scoped provider as ISender.</summary>
    public static TBuilder AddRelayerOutbox<TBuilder>(this TBuilder builder,
        IServiceProvider services, EntityFrameworkCoreOutboxOptions? options = null)
        where TBuilder : DbContextOptionsBuilder
    {
        return OutboxRegistration.AddInterceptors(builder, services, options, Configure);
    }

    private static PostgreSqlOutboxConfiguration Configure(IServiceProvider services, EntityFrameworkCoreOutboxOptions options)
    {
        PostgreSqlDirectDispatcher? dispatcher = null;
        IEnumerable<PostgreSqlSchedulingRegistration> workers = services.GetServices<PostgreSqlSchedulingRegistration>();

        if (options.DispatchStoreName is { } name)
        {
            dispatcher = services.GetKeyedService<PostgreSqlDirectDispatcher>(name);

            if (dispatcher is null && services.GetService<PostgreSqlTenantDispatcher>() is { } catalog)
            {
                dispatcher = catalog.GetDispatcher(name, out var catalogWorkers);
                workers = catalogWorkers;
            }

            if (dispatcher is null)
            {
                throw new InvalidOperationException($"PostgreSQL dispatch store '{name}' is not registered.");
            }
        }

        return new(options, dispatcher, workers, services.GetService<PostgreSqlLocalStore[]>(),
            services.GetRequiredService<PostgreSqlOutboxConfiguration.SqlCache>());
    }

    /// <summary>Returns whether the outbox is configured. Retained for callers compiled against this declaring type.</summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public static bool HasRelayerOutbox(DbContextOptions options)
    {
        return DbContextOutboxExtensions.HasRelayerOutbox(options);
    }

    /// <summary>Selects the context that owns sends. Retained for callers compiled against the disposable return type.</summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public static IDisposable EnlistRelayerOutbox(DbContext context)
    {
        return DbContextOutboxExtensions.EnlistRelayerOutbox(context);
    }

    private sealed class PostgreSqlOptionsValidator : OutboxOptionsValidator
    {
        protected override void Validate(EntityFrameworkCoreOutboxOptions options)
        {
            PostgreSqlOutboxConfiguration.ValidateOptions(options);
        }
    }
}
