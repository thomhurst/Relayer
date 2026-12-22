using System.Data;
using Microsoft.EntityFrameworkCore;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Configures a consumer's explicit database unit of work.</summary>
public static class EntityFrameworkCoreConsumerExtensions
{
    /// <summary>Wraps handling in one PostgreSQL transaction. Inbox is automatic with AddRelayerOutbox, otherwise opt in.</summary>
    /// <remarks>
    /// Register first, before other middleware. Handlers save changes but must not commit, roll back or replace this transaction.
    /// Request retry or dead-letter before returning from handling. Before commit the boundary requests completion
    /// if no outcome is pending; further settlement requests, including during scope disposal, throw.
    /// With AddRelayerTenancy, the application authorizes and selects its native scoped DbContext on delivery;
    /// provider and transaction settings are validated in that scope instead of resolving a startup context.
    /// Retrying EF execution strategies replay the complete inner pipeline in a fresh scope per attempt.
    /// An explicit isolation level enables up to three immediate PostgreSQL conflict retries when no native retry strategy is configured.
    /// Use a stable consumer identity across replicas and restarts.
    /// On a batch consumer, one transaction surrounds each handler call, and the boundary must be the only middleware.
    /// When one message of a batch fails, the whole batch rolls back and every message in it follows the failure policy,
    /// which also handles conflicts of an explicit isolation level. Retrying EF execution strategies fail startup there.
    /// </remarks>
    public static ConsumePipelineBuilder EntityFrameworkCore<TContext>(this ConsumePipelineBuilder builder,
        string consumer, bool inbox = false, EntityFrameworkCoreOutboxOptions? options = null,
        IsolationLevel? isolationLevel = null) where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumer);
        return builder.Use(services => Create<TContext>(services, consumer, inbox, options, isolationLevel: isolationLevel));
    }

    /// <summary>Attaches the existing transaction and optional inbox boundary to a fluent consumer declaration. Register first.</summary>
    public static IConsumerBuilder EntityFrameworkCore<TContext>(this IConsumerBuilder builder,
        string consumer, bool inbox = false, EntityFrameworkCoreOutboxOptions? options = null,
        IsolationLevel? isolationLevel = null) where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumer);
        return builder.ConfigurePipeline(pipeline => pipeline.EntityFrameworkCore<TContext>(consumer, inbox, options, isolationLevel));
    }

    internal static IConsumeMiddleware Create<TContext>(IServiceProvider services, string consumer,
        bool inbox = false, EntityFrameworkCoreOutboxOptions? options = null, bool requireOutbox = false,
        IsolationLevel? isolationLevel = null) where TContext : DbContext
    {
        return ConsumerComposition.Create<TContext>(services, consumer, inbox,
            new PostgreSqlOutboxConfiguration(options ?? new()), options is not null, requireOutbox, isolationLevel);
    }
}
