using System.Data.Common;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.SqlServer.Infrastructure.Internal;
using Relayer.Outbox.SqlServer;

namespace Relayer.Outbox.EntityFrameworkCore;

internal sealed class SqlServerOutboxConfiguration : OutboxConfiguration
{
    internal const string ProviderName = "Microsoft.EntityFrameworkCore.SqlServer";

    private readonly SqlServerDirectDispatcher? _dispatcher;
    private readonly SqlServerOutboxBatch.CompletedReads? _reads;
    private readonly string _sequence;

    internal SqlServerOutboxConfiguration(EntityFrameworkCoreOutboxOptions options, SqlServerDirectDispatcher? dispatcher = null,
        SqlServerOutboxBatch.CompletedReads? reads = null)
    {
        ValidateOptions(options);
        dispatcher?.ValidateStore(options.Schema, options.TablePrefix);
        var store = new SqlServerOutboxOptions { Schema = options.Schema, TablePrefix = options.TablePrefix };
        TenantBinding = options.TenantBinding;
        Lanes = options.Lanes;
        Table = SqlServerOutboxSchema.Table(store);
        _sequence = SqlServerOutboxSchema.Sequence(store);
        _dispatcher = dispatcher;
        _reads = reads;
    }

    internal static void ValidateOptions(EntityFrameworkCoreOutboxOptions options)
    {
        OutboxOptionsValidator.ValidateCommon(options);
        SqlServerOutboxSchema.ValidateIdentifiers(options.Schema, options.TablePrefix);
    }

    internal override string SchedulingError => "The SQL Server EF Core outbox does not support scheduled sends. Remove DeliverAt, or use SendWithoutOutboxAsync with a transport that schedules natively.";

    internal override (bool Unordered, bool Ordered) GetScheduling(DbConnection writer)
    {
        return default;
    }

    internal override void ValidateProvider(string? providerName)
    {
        if (providerName != ProviderName)
        {
            throw new InvalidOperationException($"Relayer.Outbox.SqlServer.EntityFrameworkCore requires the {ProviderName} provider; configured provider: '{providerName ?? "none"}'. Configure UseSqlServer on this DbContext. For PostgreSQL, use Relayer.Outbox.PostgreSql.EntityFrameworkCore.");
        }
    }

    internal override void ValidateProvider(IDbContextOptions options)
    {
        // Native options identify the configured provider without reflection or creating a DbContext.
#pragma warning disable EF1001 // EF Core exposes the SQL Server options extension from its Infrastructure.Internal namespace.
        if (options.FindExtension<SqlServerOptionsExtension>() is null)
        {
            ValidateProvider((string?)null);
        }
#pragma warning restore EF1001
    }

    internal override OutboxConfiguration? FindConfiguration(IDbContextOptions options)
    {
        return options.FindExtension<SqlServerOutboxConfiguration>();
    }

    internal override void ValidateTransaction(DbTransaction transaction)
    {
        if (transaction is not SqlTransaction { Connection: { } connection })
        {
            throw new InvalidOperationException("The SQL Server EF Core outbox requires an active SqlTransaction. Configure UseSqlServer with a connection string or SqlConnection, without a wrapping ADO.NET provider.");
        }

        _dispatcher?.ValidateConnection(connection);
    }

    internal override bool HasTransactionEnded(DbTransaction transaction)
    {
        // SqlClient detaches the connection once SQL Server has completed or aborted the transaction.
        return transaction is SqlTransaction { Connection: null };
    }

    internal override IOutboxBatch PrepareBatch(IOutboxBatch? current, DbTransaction transaction)
    {
        var batch = current as SqlServerOutboxBatch ?? new(_reads);
        batch.Prepare((SqlTransaction)transaction, Table, _sequence);
        return batch;
    }

    internal override void Committed(List<BufferedOutboxMessage> rows, int count)
    {
        _dispatcher?.Committed(rows, count);
    }
}
