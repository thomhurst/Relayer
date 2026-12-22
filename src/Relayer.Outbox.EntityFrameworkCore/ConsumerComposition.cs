using System.Data;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Transports;

namespace Relayer.Outbox.EntityFrameworkCore;

// Composition shared by every provider's consumer registration.
internal static class ConsumerComposition
{
    internal static IConsumeMiddleware Create<TContext>(IServiceProvider services, string consumer, bool inbox,
        OutboxConfiguration fallback, bool explicitOptions, bool requireOutbox, IsolationLevel? isolationLevel) where TContext : DbContext
    {
        var instrumentation = services.GetRequiredService<RelayerInstrumentation>();

        // A tenant exists only in a delivery scope. Native AddDbContext factories may reject an unset
        // tenant, so do not invoke them during composition. Fixed-store consumers retain early validation.
        if (services.GetService<TenantContext>() is not null)
        {
            var scoped = new EntityFrameworkCoreConsumer<TContext>(consumer, inbox, false, fallback,
                instrumentation, isolationLevel, scopedValidation: true, explicitOptions: explicitOptions,
                requireOutbox: requireOutbox);
            return new RetryingEntityFrameworkCoreConsumer<TContext>(scoped, consumer, conflictRetries: isolationLevel is not null);
        }

        var context = services.GetRequiredService<TContext>();
        var settings = OutboxConfiguration.ValidateConsumer(context, inbox, fallback, explicitOptions, requireOutbox);
        var nativeRetries = context.Database.CreateExecutionStrategy().RetriesOnFailure;
        var boundary = new EntityFrameworkCoreConsumer<TContext>(consumer, settings.Inbox, settings.Outbox,
            settings.Configuration, instrumentation, isolationLevel,
            batchRejection: RejectBatches<TContext>(settings.Configuration, saga: requireOutbox, nativeRetries));
        return nativeRetries || isolationLevel is not null
            ? new RetryingEntityFrameworkCoreConsumer<TContext>(boundary, consumer, conflictRetries: !nativeRetries)
            : boundary;
    }

    private static string? RejectBatches<TContext>(OutboxConfiguration configuration, bool saga, bool nativeRetries)
    {
        if (saga)
        {
            return "Sagas handle one message at a time. Use IHandler<TMessage> and remove Batch from this consumer.";
        }

        if (!configuration.SupportsBatches)
        {
            return "The EF Core consumer transaction supports batch handlers on PostgreSQL only. Use IHandler<TMessage> and remove Batch from this consumer. The SqlServer(...) and MySql(...) transactions for ADO.NET and Dapper also support batch handlers.";
        }

        if (nativeRetries)
        {
            return $"'{typeof(TContext)}' uses a retrying EF Core execution strategy, which the EF Core consumer transaction does not support for batch handlers. " +
            "Give this consumer a DbContext without EnableRetryOnFailure. The RetryDelays of the consumer's failure policy run a failed batch again in a new scope and transaction.";
        }

        return null;
    }
}
