using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using Relayer.Transports;

namespace Relayer.Outbox.MySql;

/// <summary>Registers explicitly named MySQL durable read/claim stores.</summary>
public static partial class MySqlOutboxServiceCollectionExtensions
{
    /// <summary>Registers a scoped keyed store. The data source remains application-owned.</summary>
    /// <remarks>Does not create tables, register an enlistment or start workers.</remarks>
    public static IServiceCollection AddRelayerMySqlOutboxStore(this IServiceCollection services,
        string name, MySqlDataSource dataSource, MySqlOutboxOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(dataSource);
        MySqlOutboxStore.ValidateDataSource(dataSource);
        options ??= new();
        var snapshot = new MySqlOutboxOptions { MaxDispatchAttempts = options.MaxDispatchAttempts, TablePrefix = options.TablePrefix, RetainSentMessages = options.RetainSentMessages };
        _ = MySqlOutboxSchema.Table(snapshot);

        foreach (var descriptor in services)
        {
            if (descriptor.ServiceType == typeof(IOutboxStore) && Equals(descriptor.ServiceKey, name))
            {
                throw new InvalidOperationException($"Outbox store '{name}' is already registered.");
            }
        }

        services.AddKeyedScoped<IOutboxStore>(name, (_, _) => new MySqlOutboxStore(dataSource, snapshot));
        return services;
    }

    /// <summary>Registers a keyed manager for inspecting, redriving and purging one durable outbox store.</summary>
    /// <remarks>
    /// Redrive restores pending rows for existing dispatchers. Purge discards dead rows and releases their key barriers.
    /// The data source remains application-owned.
    /// </remarks>
    public static IServiceCollection AddRelayerMySqlDeadLetters(this IServiceCollection services,
        string storeName, MySqlDataSource dataSource, MySqlOutboxOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(storeName);
        ArgumentNullException.ThrowIfNull(dataSource);
        options ??= new();
        MySqlOutbox.ValidateOptions(options);
        services.AddKeyedSingleton<IDeadLetterManager>(storeName, (provider, _) => new MySqlDeadLetterManager(storeName,
            dataSource, options, provider.GetService<RelayerInstrumentation>()));
        return services;
    }
}
