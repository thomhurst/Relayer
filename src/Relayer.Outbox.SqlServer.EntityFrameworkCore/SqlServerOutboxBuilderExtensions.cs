using System.Diagnostics.CodeAnalysis;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.SqlServer;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Composes EF Core enlistment and SQL Server dispatch with durable recovery.</summary>
public static class SqlServerOutboxBuilderExtensions
{
    /// <summary>Enlists one scoped DbContext and registers direct dispatch, ordered dispatch and recovery.</summary>
    /// <remarks>
    /// Register the context with AddDbContext and UseSqlServer separately, for the same server and database as
    /// <paramref name="connectionString"/>. The connection string must name the database (Initial Catalog).
    /// Call again for another context with the same connection string and options to enlist it in the same store and workers.
    /// Deploy the outbox schema before starting the host. For independent worker deployment, use the individual registrations instead.
    /// The worker options tune direct dispatch, ordered dispatch and maintenance. Schema, table prefix, lanes, the ordered
    /// lease duration and the attempt limit come from <paramref name="options"/>; leave them unset on the worker options.
    /// Failed sends follow the registered IFailureClassifier. To override it, set RetrySendFailure to the same delegate on the
    /// ordered dispatch and maintenance options; direct dispatch uses it too.
    /// RetainSentMessages must also match on those options, and it then applies to direct dispatch.
    /// </remarks>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public static IRelayerBuilder UseSqlServerOutbox<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors |
            DynamicallyAccessedMemberTypes.NonPublicConstructors | DynamicallyAccessedMemberTypes.PublicProperties)] TContext>(this IRelayerBuilder builder,
        string connectionString, EntityFrameworkCoreOutboxOptions? options = null,
        SqlServerDirectDispatchOptions? directDispatch = null, SqlServerOrderedDispatchOptions? orderedDispatch = null,
        SqlServerMaintenanceOptions? maintenance = null)
        where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        options ??= new();

        if (options.TenantBinding is not null)
        {
            throw new ArgumentException("Configure tenant-bound outboxes in the authorized scoped native store factory instead.", nameof(options));
        }

        var name = options.DispatchStoreName ?? "default";
        var writer = OutboxComposition.CreateWriter(options, name);
        var orderedSettings = orderedDispatch ?? new();
        var maintenanceSettings = maintenance ?? new();
        SqlServerOrderedDispatchOptions orderedDefaults = new();
        SqlServerMaintenanceOptions maintenanceDefaults = new();
        OutboxComposition.RejectStoreSetting(orderedSettings.Schema, orderedDefaults.Schema, writer.Schema, nameof(orderedDispatch), nameof(orderedSettings.Schema));
        OutboxComposition.RejectStoreSetting(orderedSettings.TablePrefix, orderedDefaults.TablePrefix, writer.TablePrefix, nameof(orderedDispatch), nameof(orderedSettings.TablePrefix));
        OutboxComposition.RejectStoreSetting(orderedSettings.Lanes, orderedDefaults.Lanes, writer.Lanes, nameof(orderedDispatch), nameof(orderedSettings.Lanes));
        OutboxComposition.RejectStoreSetting(orderedSettings.LeaseDuration, orderedDefaults.LeaseDuration, writer.LeaseDuration, nameof(orderedDispatch), nameof(orderedSettings.LeaseDuration));
        OutboxComposition.RejectStoreSetting(orderedSettings.MaxDispatchAttempts, orderedDefaults.MaxDispatchAttempts, writer.MaxDispatchAttempts, nameof(orderedDispatch), nameof(orderedSettings.MaxDispatchAttempts));
        OutboxComposition.RejectStoreSetting(maintenanceSettings.Schema, maintenanceDefaults.Schema, writer.Schema, nameof(maintenance), nameof(maintenanceSettings.Schema));
        OutboxComposition.RejectStoreSetting(maintenanceSettings.TablePrefix, maintenanceDefaults.TablePrefix, writer.TablePrefix, nameof(maintenance), nameof(maintenanceSettings.TablePrefix));
        OutboxComposition.RejectStoreSetting(maintenanceSettings.MaxDispatchAttempts, maintenanceDefaults.MaxDispatchAttempts, writer.MaxDispatchAttempts, nameof(maintenance), nameof(maintenanceSettings.MaxDispatchAttempts));
        var retrySendFailure = maintenanceSettings.RetrySendFailure;

        if (orderedSettings.RetrySendFailure != retrySendFailure)
        {
            throw new ArgumentException("Set RetrySendFailure to the same delegate on the ordered dispatch and maintenance options.", nameof(maintenance));
        }

        var retainSent = maintenanceSettings.RetainSentMessages;

        if (orderedSettings.RetainSentMessages != retainSent)
        {
            throw new ArgumentException("Set RetainSentMessages to the same value on the ordered dispatch and maintenance options.", nameof(maintenance));
        }

        var store = new SqlServerOutboxOptions
        {
            Schema = writer.Schema,
            TablePrefix = writer.TablePrefix,
            Lanes = writer.Lanes,
            MaxDispatchAttempts = writer.MaxDispatchAttempts,
            RetrySendFailure = retrySendFailure,
            RetainSentMessages = retainSent
        };
        var ordered = new SqlServerOrderedDispatchOptions
        {
            Schema = writer.Schema,
            TablePrefix = writer.TablePrefix,
            Lanes = writer.Lanes,
            LeaseDuration = writer.LeaseDuration,
            MaxDispatchAttempts = writer.MaxDispatchAttempts,
            PollInterval = orderedSettings.PollInterval,
            BatchSize = orderedSettings.BatchSize,
            RetrySendFailure = retrySendFailure,
            RetainSentMessages = retainSent
        };
        var recovery = new SqlServerMaintenanceOptions
        {
            Schema = writer.Schema,
            TablePrefix = writer.TablePrefix,
            MaxDispatchAttempts = writer.MaxDispatchAttempts,
            RetrySendFailure = retrySendFailure,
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
        _ = new SqlServerOutboxConfiguration(writer);
        _ = ordered.Validate();
        _ = recovery.Validate();
        _ = SqlServerDirectDispatcher.ValidateConnectionString(connectionString);
        var services = builder.Services;
        var composed = new ComposedStore(name, connectionString, writer.Schema, writer.TablePrefix, writer.Lanes,
            writer.LeaseDuration, writer.MaxDispatchAttempts, directDispatch, orderedDispatch, maintenance);

        foreach (var descriptor in services)
        {
            if (descriptor.ImplementationInstance is not ComposedStore existing || existing.Name != name)
            {
                continue;
            }

            if (existing != composed)
            {
                throw new InvalidOperationException($"SQL Server outbox store '{name}' is already composed with a different connection string or options. " +
                    "Pass the same connection string and options to share the store, or set a distinct DispatchStoreName and separate store tables.");
            }

            Enlist();
            return builder;
        }

        services.AddSingleton(composed);
        services.AddRelayerSqlServerEntityFrameworkCoreOutbox();
        OutboxComposition.AddDefaults(services, writer);
        services.AddRelayerSqlServerDirectDispatch(name, connectionString, store, directDispatch);
        services.AddRelayerSqlServerOrderedDispatch(name, connectionString, ordered);
        services.AddRelayerSqlServerMaintenance(name, connectionString, recovery);
        Enlist();
        return builder;

        void Enlist()
        {
            services.ConfigureDbContext<TContext>((provider, native) => native.AddRelayerSqlServerOutbox(provider, writer), ServiceLifetime.Scoped);
        }
    }

    // Store identity for composed registrations; worker options compare by reference.
    private sealed record ComposedStore(string Name, string ConnectionString, string? Schema, string TablePrefix,
        int Lanes, TimeSpan LeaseDuration, int MaxDispatchAttempts, SqlServerDirectDispatchOptions? DirectDispatch,
        SqlServerOrderedDispatchOptions? OrderedDispatch, SqlServerMaintenanceOptions? Maintenance);
}
