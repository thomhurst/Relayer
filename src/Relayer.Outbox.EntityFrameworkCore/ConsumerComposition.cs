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
        var boundary = new EntityFrameworkCoreConsumer<TContext>(consumer, settings.Inbox, settings.Outbox,
            settings.Configuration, instrumentation, isolationLevel);
        var nativeRetries = context.Database.CreateExecutionStrategy().RetriesOnFailure;
        return nativeRetries || isolationLevel is not null
            ? new RetryingEntityFrameworkCoreConsumer<TContext>(boundary, consumer, conflictRetries: !nativeRetries)
            : boundary;
    }
}
