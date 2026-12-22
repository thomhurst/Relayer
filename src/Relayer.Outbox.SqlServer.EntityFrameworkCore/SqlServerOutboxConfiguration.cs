using System.Data;
using System.Data.Common;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.SqlServer.Infrastructure.Internal;
using Microsoft.EntityFrameworkCore.Storage;
using Relayer.Outbox.SqlServer;
using Relayer.Pipeline;

namespace Relayer.Outbox.EntityFrameworkCore;

internal sealed class SqlServerOutboxConfiguration : OutboxConfiguration
{
    internal const string ProviderName = "Microsoft.EntityFrameworkCore.SqlServer";

    private readonly SqlServerDirectDispatcher? _dispatcher;
    private readonly SqlServerOutboxBatch.CompletedReads? _reads;
    private readonly Sql _sql;
    private readonly OutboxScheduling<SqlConnection>? _scheduling;
    private readonly (bool Unordered, bool Ordered) _registeredScheduling;
    private readonly string _schema;

    internal SqlServerOutboxConfiguration(EntityFrameworkCoreOutboxOptions options, SqlServerDirectDispatcher? dispatcher = null,
        SqlServerOutboxBatch.CompletedReads? reads = null, SqlCache? cache = null, OutboxScheduling<SqlConnection>? scheduling = null)
    {
        ValidateOptions(options);
        dispatcher?.ValidateStore(options.Schema, options.TablePrefix);
        TenantBinding = options.TenantBinding;
        Lanes = options.Lanes;
        _sql = cache?.Get(options) ?? new Sql(options);
        Table = _sql.Table;
        _dispatcher = dispatcher;
        _reads = reads;
        _scheduling = scheduling;
        _schema = options.Schema ?? "dbo";
        _registeredScheduling = GetRegisteredScheduling(scheduling, options);
    }

    // The application selects the database later, so this checks only the registered worker settings.
    internal static (bool Unordered, bool Ordered) GetRegisteredScheduling(OutboxScheduling<SqlConnection>? scheduling,
        EntityFrameworkCoreOutboxOptions options)
    {
        return scheduling?.GetCapabilities(options.Schema ?? "dbo", options.TablePrefix, options.Lanes) ?? default;
    }

    internal static void ValidateOptions(EntityFrameworkCoreOutboxOptions options)
    {
        OutboxOptionsValidator.ValidateCommon(options);
        SqlServerOutboxSchema.ValidateIdentifiers(options.Schema, options.TablePrefix);
    }

    // Bound retention even when applications supply a different schema for every tenant.
    internal sealed class SqlCache
    {
        private Sql? _last;

        internal Sql Get(EntityFrameworkCoreOutboxOptions options)
        {
            var sql = Volatile.Read(ref _last);

            if (sql is null || sql.Schema != options.Schema || sql.Prefix != options.TablePrefix)
            {
                sql = new Sql(options);
                Volatile.Write(ref _last, sql);
            }

            return sql;
        }
    }

    internal sealed class Sql
    {
        internal readonly string? Schema;
        internal readonly string Prefix;
        internal readonly string Table;
        internal readonly string Sequence;
        internal readonly SqlServerInbox Inbox;

        internal Sql(EntityFrameworkCoreOutboxOptions options)
        {
            Schema = options.Schema;
            Prefix = options.TablePrefix;
            var store = new SqlServerOutboxOptions { Schema = Schema, TablePrefix = Prefix };
            Table = SqlServerOutboxSchema.Table(store);
            Sequence = SqlServerOutboxSchema.Sequence(store);
            Inbox = new(store);
        }
    }

    internal override string RegistrationMethod => nameof(SqlServerEntityFrameworkCoreOutboxExtensions.AddRelayerSqlServerOutbox);

    // SqlClient keeps a pooled connection's last isolation level, so an unspecified level could inherit
    // another consumer's Serializable or Snapshot. Read Committed is SQL Server's own default.
    internal override IsolationLevel DefaultIsolationLevel => IsolationLevel.ReadCommitted;

    internal override string GetSchedulingGuidance(bool ordered)
    {
        return SqlServerSchedulingWorker.Guidance(ordered) + " UseSqlServerOutbox registers every worker for its store.";
    }

    internal override (bool Unordered, bool Ordered) GetScheduling(DbConnection writer)
    {
        if (_registeredScheduling == default)
        {
            return default;
        }

        if (writer is not SqlConnection connection)
        {
            throw new InvalidOperationException("Scheduled sends through the SQL Server EF Core outbox require a SqlConnection. Configure UseSqlServer with a connection string or SqlConnection, without a wrapping ADO.NET provider.");
        }

        return _scheduling!.GetCapabilities(_schema, _sql.Prefix, Lanes, connection);
    }

    internal override void ValidateProvider(DbContext context)
    {
        ValidateProvider(context.Database.ProviderName);
    }

    private static void ValidateProvider(string? providerName)
    {
        if (providerName != ProviderName)
        {
            throw new InvalidOperationException($"Relayer.Outbox.SqlServer.EntityFrameworkCore requires the {ProviderName} provider; configured provider: '{providerName ?? "none"}'. Configure UseSqlServer on this DbContext. For PostgreSQL, use Relayer.Outbox.PostgreSql.EntityFrameworkCore. For MySQL, use Relayer.Outbox.MySql.EntityFrameworkCore.");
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
        batch.Prepare((SqlTransaction)transaction, Table, _sql.Sequence);
        return batch;
    }

    internal override void Committed(List<BufferedOutboxMessage> rows, int count)
    {
        _dispatcher?.Committed(rows, count);
    }

    internal override IExecutionStrategy CreateConflictStrategy(DbContext context)
    {
        return new SqlServerConflictExecutionStrategy(context);
    }

    internal override ValueTask<(bool Inserted, ulong Marker)> InsertInboxAsync(SlotPool<DbCommand> commands, DbConnection connection,
        DbTransaction transaction, string consumer, Guid id, bool captureMarker, CancellationToken cancellationToken)
    {
        ValidateTransaction(transaction);
        return _sql.Inbox.TryInsertAsync(commands, (SqlTransaction)transaction, consumer, id, captureMarker, cancellationToken);
    }

    internal override InboxBatch CreateInboxBatch(string consumer)
    {
        return new SqlServerInboxBatch(consumer);
    }

    internal override ValueTask InsertInboxBatchAsync(InboxBatch batch, DbTransaction transaction, CancellationToken cancellationToken)
    {
        ValidateTransaction(transaction);
        return _sql.Inbox.InsertBatchAsync((SqlServerInboxBatch)batch, (SqlTransaction)transaction, cancellationToken);
    }

    internal override async ValueTask<bool> InboxCommitVerifiedAsync(DbConnection connection, string consumer, Guid id,
        ulong marker, CancellationToken cancellationToken)
    {
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        return await _sql.Inbox.IsCommittedAsync((SqlConnection)connection, consumer, id, marker, cancellationToken).ConfigureAwait(false);
    }
}
