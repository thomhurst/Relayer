using System.Diagnostics.CodeAnalysis;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Pipeline;

namespace Relayer.Sagas.EntityFrameworkCore;

/// <summary>Composes explicit process state on the existing EF Core consumer inbox/outbox boundary.</summary>
public static class SagaConsumerExtensions
{
    /// <summary>Validates native state concurrency and configures the existing transactional consumer boundary.</summary>
    /// <remarks>Register first. Use the existing failure pipeline to retry the whole transition in a fresh scope.</remarks>
    public static ConsumePipelineBuilder Saga<TContext, [DynamicallyAccessedMembers(SagaModel.StateMembers)] TState>(this ConsumePipelineBuilder builder, string consumer)
        where TContext : DbContext
        where TState : EntityFrameworkCoreSagaData
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumer);
        return builder.Use(services =>
        {
            var middleware = EntityFrameworkCoreConsumerExtensions.Create<TContext>(services, consumer, requireOutbox: true);
            SagaModel.Validate<TContext, TState>(services, static version => version.ValueGenerated == ValueGenerated.OnAddOrUpdate
                && version.GetColumnName() == "xmin",
                "Configure saga state Version with Property(s => s.Version).IsRowVersion() to use PostgreSQL xmin concurrency.");
            return middleware;
        });
    }

    /// <summary>Attaches the existing saga transaction boundary to a fluent consumer declaration. Register first.</summary>
    public static IConsumerBuilder Saga<TContext, [DynamicallyAccessedMembers(SagaModel.StateMembers)] TState>(this IConsumerBuilder builder, string consumer)
        where TContext : DbContext
        where TState : EntityFrameworkCoreSagaData
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumer);
        return builder.ConfigurePipeline(pipeline => pipeline.Saga<TContext, TState>(consumer));
    }
}
