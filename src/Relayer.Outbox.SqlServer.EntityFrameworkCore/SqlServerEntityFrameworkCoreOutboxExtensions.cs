using System.Diagnostics.CodeAnalysis;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Relayer.Outbox.SqlServer;
using Relayer.Transports;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Registers scoped SQL Server EF Core transaction enlistment. Dispatch is configured separately.</summary>
public static class SqlServerEntityFrameworkCoreOutboxExtensions
{
    /// <summary>Adds the scoped send enlistment shared by all participating SQL Server DbContexts.</summary>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public static IServiceCollection AddRelayerSqlServerEntityFrameworkCoreOutbox(this IServiceCollection services)
    {
        OutboxRegistration.AddServices<SqlServerOptionsValidator>(services, static provider =>
        {
            // Startup validation reads these defaults. A selected DbContext reports its own database's workers.
            var (unordered, ordered) = SqlServerOutboxConfiguration.GetRegisteredScheduling(
                provider.GetRequiredService<OutboxScheduling<SqlConnection>>(),
                provider.GetRequiredService<IOptionsMonitor<EntityFrameworkCoreOutboxOptions>>().CurrentValue);
            return new(unordered, ordered, provider.GetService<RelayerInstrumentation>());
        });
        services.TryAddSingleton<SqlServerOutboxBatch.CompletedReads>();
        services.TryAddSingleton<SqlServerOutboxConfiguration.SqlCache>();
        services.TryAddSingleton<OutboxScheduling<SqlConnection>>();
        return services;
    }

    /// <summary>Binds immutable options explicitly through the Options pattern, including startup validation and reload for new scopes.</summary>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public static IServiceCollection AddRelayerSqlServerEntityFrameworkCoreOutbox(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        services.AddRelayerSqlServerEntityFrameworkCoreOutbox();
        OutboxRegistration.BindConfiguration(services, configuration);
        return services;
    }

    /// <summary>Installs interceptors on a non-pooled SQL Server DbContext. Use the same scoped provider as ISender.</summary>
    public static TBuilder AddRelayerSqlServerOutbox<TBuilder>(this TBuilder builder,
        IServiceProvider services, EntityFrameworkCoreOutboxOptions? options = null)
        where TBuilder : DbContextOptionsBuilder
    {
        return OutboxRegistration.AddInterceptors(builder, services, options, Configure);
    }

    private static SqlServerOutboxConfiguration Configure(IServiceProvider services, EntityFrameworkCoreOutboxOptions options)
    {
        SqlServerDirectDispatcher? dispatcher = null;

        if (options.DispatchStoreName is { } name)
        {
            dispatcher = services.GetKeyedService<SqlServerDirectDispatcher>(name)
                ?? throw new InvalidOperationException($"SQL Server dispatch store '{name}' is not registered. Call UseSqlServerOutbox or AddRelayerSqlServerDirectDispatch with this name.");
        }

        return new(options, dispatcher, services.GetService<SqlServerOutboxBatch.CompletedReads>(),
            services.GetService<SqlServerOutboxConfiguration.SqlCache>(),
            services.GetService<OutboxScheduling<SqlConnection>>());
    }

    private sealed class SqlServerOptionsValidator : OutboxOptionsValidator
    {
        protected override void Validate(EntityFrameworkCoreOutboxOptions options)
        {
            SqlServerOutboxConfiguration.ValidateOptions(options);
        }
    }
}
