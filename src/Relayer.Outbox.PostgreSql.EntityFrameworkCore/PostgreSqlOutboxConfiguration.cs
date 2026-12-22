using System.Data.Common;
using System.Runtime.CompilerServices;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using Npgsql.EntityFrameworkCore.PostgreSQL.Infrastructure.Internal;
using Relayer.Outbox.PostgreSql;
using Relayer.Pipeline;

namespace Relayer.Outbox.EntityFrameworkCore;

internal sealed class PostgreSqlOutboxConfiguration : OutboxConfiguration
{
    private PostgreSqlDirectDispatcher? Dispatcher
    {
        get;
    }

    internal string InsertSql
    {
        get;
    }

    internal string InboxInsertSql => _inbox.InsertSql;

    internal (bool Unordered, bool Ordered) RegisteredScheduling
    {
        get;
    }

    private readonly PostgreSqlInbox _inbox;
    private readonly string? _schema;
    private readonly string _tablePrefix;
    private readonly PostgreSqlLocalStore[] _localStores;
    private readonly IEnumerable<PostgreSqlSchedulingRegistration> _workers;

    internal PostgreSqlOutboxConfiguration(EntityFrameworkCoreOutboxOptions options, PostgreSqlDirectDispatcher? dispatcher = null,
        IEnumerable<PostgreSqlSchedulingRegistration>? workers = null, PostgreSqlLocalStore[]? localStores = null, SqlCache? cache = null)
    {
        ValidateOptions(options);
        TenantBinding = options.TenantBinding;
        var sql = cache?.Get(options) ?? new Sql(options);
        Table = sql.Table;
        InsertSql = sql.Insert;
        _inbox = sql.Inbox;
        Lanes = options.Lanes;
        _schema = options.Schema;
        _tablePrefix = options.TablePrefix;
        _localStores = localStores ?? [];

        dispatcher?.ValidateStore(options.Schema, options.TablePrefix);
        Dispatcher = dispatcher;

        _workers = workers ?? [];
        RegisteredScheduling = PostgreSqlSchedulingRegistration.GetCapabilities(_workers, _schema, _tablePrefix, Lanes);
    }

    internal static void ValidateOptions(EntityFrameworkCoreOutboxOptions options)
    {
        OutboxOptionsValidator.ValidateCommon(options);
        PostgreSqlOutboxSchema.ValidateIdentifiers(options.Schema, options.TablePrefix);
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
        internal readonly string Insert;
        internal readonly PostgreSqlInbox Inbox;

        internal Sql(EntityFrameworkCoreOutboxOptions options)
        {
            Schema = options.Schema;
            Prefix = options.TablePrefix;
            Table = PostgreSqlOutboxSchema.QuoteIdentifier(Schema ?? "public") + "." + PostgreSqlOutboxSchema.QuoteIdentifier(Prefix + "outbox");
            Insert = PostgreSqlOutboxBatch.CreateInsertSql(Table);
            Inbox = new(Schema, Prefix);
        }
    }

    internal override bool HasTransactionEnded(DbTransaction transaction)
    {
        if (transaction is not NpgsqlTransaction nativeTransaction)
        {
            return false;
        }

        // Npgsql checks whether the transaction has completed or been disposed when reading
        // IsolationLevel. Connection can still be non-null after PostgreSQL aborts COMMIT.
        try
        {
            _ = nativeTransaction.IsolationLevel;
            return false;
        }
        catch (InvalidOperationException)
        {
            return true;
        }
    }

    internal override void ValidateProvider(DbContext context)
    {
        ValidateProvider(context.Database.ProviderName);
    }

    private static void ValidateProvider(string? providerName)
    {
        if (providerName != "Npgsql.EntityFrameworkCore.PostgreSQL")
        {
            throw new InvalidOperationException($"Relayer.Outbox.PostgreSql.EntityFrameworkCore requires the Npgsql.EntityFrameworkCore.PostgreSQL provider; configured provider: '{providerName ?? "none"}'. Configure UseNpgsql on this DbContext. For SQL Server, use Relayer.Outbox.SqlServer.EntityFrameworkCore. For MySQL, use Relayer.Outbox.MySql.EntityFrameworkCore.");
        }
    }

    internal override void ValidateWriter(DbContext context)
    {
        base.ValidateWriter(context);

        PostgreSqlLocalStore.ValidateWriterConnection(_localStores, _schema, _tablePrefix, Lanes,
            context, static writer => writer.Database.GetDbConnection().ConnectionString);
    }

    internal override void ValidateProvider(IDbContextOptions options)
    {
        // Native options identify the configured provider without reflection or creating a DbContext.
#pragma warning disable EF1001 // Npgsql exposes its native provider options extension from its Infrastructure.Internal namespace.
        if (options.FindExtension<NpgsqlOptionsExtension>() is null)
        {
            ValidateProvider((string?)null);
        }
#pragma warning restore EF1001
    }

    internal override OutboxConfiguration? FindConfiguration(IDbContextOptions options)
    {
        return options.FindExtension<PostgreSqlOutboxConfiguration>();
    }

    internal override string RegistrationMethod => nameof(EntityFrameworkCoreOutboxExtensions.AddRelayerOutbox);

    internal override string GetSchedulingGuidance(bool ordered)
    {
        return PostgreSqlSchedulingRegistration.Guidance(ordered);
    }

    internal override (bool Unordered, bool Ordered) GetScheduling(DbConnection writer)
    {
        if (RegisteredScheduling == default)
        {
            return default;
        }

        if (writer is not NpgsqlConnection connection)
        {
            throw new InvalidOperationException("Scheduled sends through the PostgreSQL EF Core outbox require an NpgsqlConnection. Configure UseNpgsql with an Npgsql connection string, data source or connection.");
        }

        return PostgreSqlSchedulingRegistration.GetCapabilities(_workers, _schema, _tablePrefix, Lanes, connection);
    }

    internal override void ValidateTransaction(DbTransaction transaction)
    {
        Dispatcher?.ValidateConnection(((NpgsqlTransaction)transaction).Connection!);
    }

    internal override IOutboxBatch PrepareBatch(IOutboxBatch? current, DbTransaction transaction)
    {
        var batch = current as PostgreSqlOutboxBatch ?? new();
        batch.Prepare(transaction, InsertSql);
        return batch;
    }

    internal override IExecutionStrategy CreateConflictStrategy(DbContext context)
    {
        return new PostgreSqlConflictExecutionStrategy(context);
    }

    internal override void Committed(List<BufferedOutboxMessage> rows, int count)
    {
        Dispatcher?.Committed(rows, count);
    }

    internal override ValueTask<(bool Inserted, ulong Marker)> InsertInboxAsync(SlotPool<DbCommand> commands, DbConnection connection,
        DbTransaction transaction, string consumer, Guid id, bool captureMarker, CancellationToken cancellationToken)
    {
        return _inbox.TryInsertAsync(commands, (NpgsqlTransaction)transaction, consumer, id, captureMarker, cancellationToken);
    }

    internal override bool SupportsBatches => true;

    internal override InboxBatch CreateInboxBatch(string consumer)
    {
        return new PostgreSqlInboxBatch(consumer);
    }

    internal override ValueTask InsertInboxBatchAsync(InboxBatch batch, DbTransaction transaction, CancellationToken cancellationToken)
    {
        return _inbox.InsertBatchAsync((PostgreSqlInboxBatch)batch, (NpgsqlTransaction)transaction, cancellationToken);
    }

    internal override Task PrepareConsumerCommitAsync(DbTransaction transaction, CancellationToken cancellationToken)
    {
        return PostgreSqlInbox.RejectAbortedCommitAsync((NpgsqlTransaction)transaction, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal override async ValueTask<bool> InboxCommitVerifiedAsync(DbConnection connection, string consumer, Guid id,
        ulong marker, CancellationToken cancellationToken)
    {
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        return await _inbox.IsCommittedAsync((NpgsqlConnection)connection, consumer, id, marker, cancellationToken).ConfigureAwait(false);
    }
}
