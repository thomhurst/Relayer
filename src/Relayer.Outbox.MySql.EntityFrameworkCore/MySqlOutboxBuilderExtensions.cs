using System.Diagnostics.CodeAnalysis;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using Relayer.Outbox.MySql;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Composes EF Core enlistment and MySQL dispatch with durable recovery.</summary>
public static class MySqlOutboxBuilderExtensions
{
    /// <summary>Enlists one scoped DbContext and registers direct dispatch, ordered dispatch and recovery.</summary>
    /// <remarks>
    /// Register the context with AddDbContext separately, using an EF Core provider that uses MySqlConnector and the same server,
    /// port and database as <paramref name="dataSource"/>. The application owns the data source, and its connection string must name the database.
    /// Call again for another context with the same data source and options to enlist it in the same store and workers.
    /// Deploy the outbox schema before starting the host. For independent worker deployment, use the individual registrations instead.
    /// The worker options tune direct dispatch, ordered dispatch and maintenance. Table prefix, lanes, the ordered
    /// lease duration and the attempt limit come from <paramref name="options"/>; leave them unset on the worker options.
    /// Set RetainSentMessages to the same value on the ordered dispatch and maintenance options; it then applies to direct dispatch.
    /// </remarks>
    public static IRelayerBuilder UseMySqlOutbox<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors |
            DynamicallyAccessedMemberTypes.NonPublicConstructors | DynamicallyAccessedMemberTypes.PublicProperties)] TContext>(this IRelayerBuilder builder,
        MySqlDataSource dataSource, EntityFrameworkCoreOutboxOptions? options = null,
        MySqlDirectDispatchOptions? directDispatch = null, MySqlOrderedDispatchOptions? orderedDispatch = null,
        MySqlMaintenanceOptions? maintenance = null)
        where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(dataSource);
        options ??= new();

        if (options.TenantBinding is not null)
        {
            throw new ArgumentException("Configure tenant-bound outboxes in the authorized scoped native store factory instead.", nameof(options));
        }

        var name = options.DispatchStoreName ?? "default";
        var writer = OutboxComposition.CreateWriter(options, name);
        var orderedSettings = orderedDispatch ?? new();
        var maintenanceSettings = maintenance ?? new();
        MySqlOrderedDispatchOptions orderedDefaults = new();
        MySqlMaintenanceOptions maintenanceDefaults = new();
        OutboxComposition.RejectStoreSetting(orderedSettings.TablePrefix, orderedDefaults.TablePrefix, writer.TablePrefix, nameof(orderedDispatch), nameof(orderedSettings.TablePrefix));
        OutboxComposition.RejectStoreSetting(orderedSettings.Lanes, orderedDefaults.Lanes, writer.Lanes, nameof(orderedDispatch), nameof(orderedSettings.Lanes));
        OutboxComposition.RejectStoreSetting(orderedSettings.LeaseDuration, orderedDefaults.LeaseDuration, writer.LeaseDuration, nameof(orderedDispatch), nameof(orderedSettings.LeaseDuration));
        OutboxComposition.RejectStoreSetting(orderedSettings.MaxDispatchAttempts, orderedDefaults.MaxDispatchAttempts, writer.MaxDispatchAttempts, nameof(orderedDispatch), nameof(orderedSettings.MaxDispatchAttempts));
        OutboxComposition.RejectStoreSetting(maintenanceSettings.TablePrefix, maintenanceDefaults.TablePrefix, writer.TablePrefix, nameof(maintenance), nameof(maintenanceSettings.TablePrefix));
        OutboxComposition.RejectStoreSetting(maintenanceSettings.MaxDispatchAttempts, maintenanceDefaults.MaxDispatchAttempts, writer.MaxDispatchAttempts, nameof(maintenance), nameof(maintenanceSettings.MaxDispatchAttempts));

        var retainSent = maintenanceSettings.RetainSentMessages;

        if (orderedSettings.RetainSentMessages != retainSent)
        {
            throw new ArgumentException("Set RetainSentMessages to the same value on the ordered dispatch and maintenance options.", nameof(maintenance));
        }

        var store = new MySqlOutboxOptions
        {
            TablePrefix = writer.TablePrefix,
            Lanes = writer.Lanes,
            MaxDispatchAttempts = writer.MaxDispatchAttempts,
            RetainSentMessages = retainSent
        };
        var ordered = new MySqlOrderedDispatchOptions
        {
            TablePrefix = writer.TablePrefix,
            Lanes = writer.Lanes,
            LeaseDuration = writer.LeaseDuration,
            MaxDispatchAttempts = writer.MaxDispatchAttempts,
            PollInterval = orderedSettings.PollInterval,
            BatchSize = orderedSettings.BatchSize,
            RetainSentMessages = retainSent
        };
        var recovery = new MySqlMaintenanceOptions
        {
            TablePrefix = writer.TablePrefix,
            MaxDispatchAttempts = writer.MaxDispatchAttempts,
            RetainSentMessages = retainSent,
            BatchSize = maintenanceSettings.BatchSize,
            CleanupBatchLimit = maintenanceSettings.CleanupBatchLimit,
            RecoveryDelay = maintenanceSettings.RecoveryDelay,
            SweepInterval = maintenanceSettings.SweepInterval,
            LeaseDuration = maintenanceSettings.LeaseDuration,
            ClaimDuration = maintenanceSettings.ClaimDuration,
            CleanupInterval = maintenanceSettings.CleanupInterval,
            DeadRetention = maintenanceSettings.DeadRetention,
            InboxRetention = maintenanceSettings.InboxRetention,
            SentRetention = maintenanceSettings.SentRetention
        };
        // Validate before mutating the service collection.
        _ = new MySqlOutboxConfiguration(writer);
        _ = ordered.Validate();
        _ = recovery.Validate();
        _ = MySqlDirectDispatcher.ValidateDataSource(dataSource);
        var services = builder.Services;
        var composed = new ComposedStore(name, dataSource, writer.TablePrefix, writer.Lanes,
            writer.LeaseDuration, writer.MaxDispatchAttempts, directDispatch, orderedDispatch, maintenance);

        foreach (var descriptor in services)
        {
            if (descriptor.ImplementationInstance is not ComposedStore existing || existing.Name != name)
            {
                continue;
            }

            if (existing != composed)
            {
                throw new InvalidOperationException($"MySQL outbox store '{name}' is already composed with a different MySqlDataSource or options. " +
                    "Pass the same data source and options to share the store, or set a distinct DispatchStoreName and separate store tables.");
            }

            Enlist();
            return builder;
        }

        services.AddSingleton(composed);
        services.AddRelayerMySqlEntityFrameworkCoreOutbox();
        OutboxComposition.AddDefaults(services, writer);
        services.AddRelayerMySqlDirectDispatch(name, dataSource, store, directDispatch);
        services.AddRelayerMySqlOrderedDispatch(name, dataSource, ordered);
        services.AddRelayerMySqlMaintenance(name, dataSource, recovery);
        Enlist();
        return builder;

        void Enlist()
        {
            services.ConfigureDbContext<TContext>((provider, native) => native.AddRelayerMySqlOutbox(provider, writer), ServiceLifetime.Scoped);
        }
    }

    // Store identity for composed registrations; the data source and worker options compare by reference.
    private sealed record ComposedStore(string Name, MySqlDataSource DataSource, string TablePrefix,
        int Lanes, TimeSpan LeaseDuration, int MaxDispatchAttempts, MySqlDirectDispatchOptions? DirectDispatch,
        MySqlOrderedDispatchOptions? OrderedDispatch, MySqlMaintenanceOptions? Maintenance);
}
