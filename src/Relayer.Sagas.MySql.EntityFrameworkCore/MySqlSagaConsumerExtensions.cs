using System.Diagnostics.CodeAnalysis;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Pipeline;

namespace Relayer.Sagas.EntityFrameworkCore;

/// <summary>Composes explicit process state on the MySQL EF Core consumer inbox/outbox boundary.</summary>
public static class MySqlSagaConsumerExtensions
{
    /// <summary>Validates state concurrency and configures the MySQL transactional consumer boundary.</summary>
    /// <remarks>
    /// Register first, with AddRelayerMySqlOutbox on the same context. Use the existing failure pipeline to retry the
    /// whole transition in a fresh scope. The EF Core provider must use MySqlConnector. Use a stable consumer identity
    /// across replicas and restarts, at most 768 UTF-8 bytes.
    /// </remarks>
    public static ConsumePipelineBuilder MySqlSaga<TContext, [DynamicallyAccessedMembers(SagaModel.StateMembers)] TState>(this ConsumePipelineBuilder builder, string consumer)
        where TContext : DbContext
        where TState : MySqlSagaData
    {
        ArgumentNullException.ThrowIfNull(builder);
        MySqlEntityFrameworkCoreConsumerExtensions.ValidateConsumer(consumer);
        return builder.Use(services =>
        {
            var middleware = MySqlEntityFrameworkCoreConsumerExtensions.Create<TContext>(services, consumer, requireOutbox: true);
            // EF Core does not write a version that the database generates on update. A column default is harmless.
            SagaModel.Validate<TContext, TState>(services, static version => version.ValueGenerated is ValueGenerated.Never or ValueGenerated.OnAdd,
                "Configure saga state Version with Property(s => s.Version).IsConcurrencyToken(), not IsRowVersion(). Relayer increases it on each save, because MySQL does not generate row versions.");
            return middleware;
        });
    }

    /// <summary>Attaches the MySQL saga transaction boundary to a fluent consumer declaration. Register first.</summary>
    public static IConsumerBuilder MySqlSaga<TContext, [DynamicallyAccessedMembers(SagaModel.StateMembers)] TState>(this IConsumerBuilder builder, string consumer)
        where TContext : DbContext
        where TState : MySqlSagaData
    {
        ArgumentNullException.ThrowIfNull(builder);
        MySqlEntityFrameworkCoreConsumerExtensions.ValidateConsumer(consumer);
        return builder.ConfigurePipeline(pipeline => pipeline.MySqlSaga<TContext, TState>(consumer));
    }
}
