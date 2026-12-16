using System.Diagnostics.CodeAnalysis;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Pipeline;

namespace Relayer.Sagas.EntityFrameworkCore;

/// <summary>Composes explicit process state on the SQL Server EF Core consumer inbox/outbox boundary.</summary>
public static class SqlServerSagaConsumerExtensions
{
    /// <summary>Validates native state concurrency and configures the SQL Server transactional consumer boundary.</summary>
    /// <remarks>
    /// Register first, with AddRelayerSqlServerOutbox on the same context. Use the existing failure pipeline to retry the
    /// whole transition in a fresh scope. Use a stable consumer identity across replicas and restarts, at most 256 UTF-16
    /// code units with no trailing space.
    /// </remarks>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public static ConsumePipelineBuilder SqlServerSaga<TContext, [DynamicallyAccessedMembers(SagaModel.StateMembers)] TState>(this ConsumePipelineBuilder builder, string consumer)
        where TContext : DbContext
        where TState : SqlServerSagaData
    {
        ArgumentNullException.ThrowIfNull(builder);
        SqlServerEntityFrameworkCoreConsumerExtensions.ValidateConsumer(consumer);
        return builder.Use(services =>
        {
            var middleware = SqlServerEntityFrameworkCoreConsumerExtensions.Create<TContext>(services, consumer, requireOutbox: true);
            // SQL Server reports rowversion columns under either name; timestamp is the deprecated synonym.
            SagaModel.Validate<TContext, TState>(services, static version => version.ValueGenerated == ValueGenerated.OnAddOrUpdate
                && version.GetColumnType() is ("rowversion" or "timestamp"),
                "Configure saga state Version with Property(s => s.Version).IsRowVersion() to use SQL Server rowversion concurrency.");
            return middleware;
        });
    }

    /// <summary>Attaches the SQL Server saga transaction boundary to a fluent consumer declaration. Register first.</summary>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public static IConsumerBuilder SqlServerSaga<TContext, [DynamicallyAccessedMembers(SagaModel.StateMembers)] TState>(this IConsumerBuilder builder, string consumer)
        where TContext : DbContext
        where TState : SqlServerSagaData
    {
        ArgumentNullException.ThrowIfNull(builder);
        SqlServerEntityFrameworkCoreConsumerExtensions.ValidateConsumer(consumer);
        return builder.ConfigurePipeline(pipeline => pipeline.SqlServerSaga<TContext, TState>(consumer));
    }
}
