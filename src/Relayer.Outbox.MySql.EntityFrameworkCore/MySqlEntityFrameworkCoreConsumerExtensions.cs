using System.Data;
using Microsoft.EntityFrameworkCore;
using Relayer.Outbox.MySql;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Configures a consumer's MySQL EF Core unit of work.</summary>
public static class MySqlEntityFrameworkCoreConsumerExtensions
{
    /// <summary>Wraps handling in one MySQL transaction. Inbox is automatic with AddRelayerMySqlOutbox, otherwise opt in.</summary>
    /// <remarks>
    /// Register first, before other middleware. Handlers save changes but must not commit, roll back or replace this transaction.
    /// Request retry or dead-letter before returning from handling. Before commit the boundary requests completion
    /// if no outcome is pending; further settlement requests, including during scope disposal, throw.
    /// Retrying EF execution strategies, such as EnableRetryOnFailure, replay the complete inner pipeline in a fresh scope per attempt.
    /// The transaction uses Repeatable Read unless you pass an isolation level. An explicit isolation level enables up to three
    /// immediate retries of deadlocks when no native retry strategy is configured.
    /// The EF Core provider must use MySqlConnector. Use a stable consumer identity across replicas and restarts, at most 768 UTF-8 bytes.
    /// On a batch consumer, one transaction surrounds each handler call, and the boundary must be the only middleware.
    /// When one message of a batch fails, the whole batch rolls back and every message in it follows the failure policy,
    /// which also handles conflicts of an explicit isolation level. Retrying EF execution strategies fail startup there.
    /// </remarks>
    public static ConsumePipelineBuilder MySqlEntityFrameworkCore<TContext>(this ConsumePipelineBuilder builder,
        string consumer, bool inbox = false, EntityFrameworkCoreOutboxOptions? options = null,
        IsolationLevel? isolationLevel = null) where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        ValidateConsumer(consumer);
        return builder.Use(services => Create<TContext>(services, consumer, inbox, options, isolationLevel: isolationLevel));
    }

    /// <summary>Attaches the MySQL transaction and optional inbox boundary to a fluent consumer declaration. Register first.</summary>
    public static IConsumerBuilder MySqlEntityFrameworkCore<TContext>(this IConsumerBuilder builder,
        string consumer, bool inbox = false, EntityFrameworkCoreOutboxOptions? options = null,
        IsolationLevel? isolationLevel = null) where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        ValidateConsumer(consumer);
        return builder.ConfigurePipeline(pipeline => pipeline.MySqlEntityFrameworkCore<TContext>(consumer, inbox, options, isolationLevel));
    }

    internal static void ValidateConsumer(string consumer)
    {
        _ = MySqlInbox.EncodeConsumer(consumer);
    }

    internal static IConsumeMiddleware Create<TContext>(IServiceProvider services, string consumer,
        bool inbox = false, EntityFrameworkCoreOutboxOptions? options = null, bool requireOutbox = false,
        IsolationLevel? isolationLevel = null) where TContext : DbContext
    {
        return ConsumerComposition.Create<TContext>(services, consumer, inbox,
            new MySqlOutboxConfiguration(options ?? new()), options is not null, requireOutbox, isolationLevel);
    }
}
