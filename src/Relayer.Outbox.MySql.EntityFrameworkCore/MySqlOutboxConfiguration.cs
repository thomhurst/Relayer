using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using MySqlConnector;
using Relayer.Outbox.MySql;
using Relayer.Pipeline;

namespace Relayer.Outbox.EntityFrameworkCore;

internal sealed class MySqlOutboxConfiguration : OutboxConfiguration
{
    private readonly MySqlDirectDispatcher? _dispatcher;
    private readonly Sql _sql;
    private readonly OutboxScheduling<MySqlConnection>? _scheduling;
    private readonly (bool Unordered, bool Ordered) _registeredScheduling;

    internal MySqlOutboxConfiguration(EntityFrameworkCoreOutboxOptions options, MySqlDirectDispatcher? dispatcher = null,
        SqlCache? cache = null, OutboxScheduling<MySqlConnection>? scheduling = null)
    {
        ValidateOptions(options);

        // Another provider's outbox can set the schema on options that both validate, so only a MySQL context rejects it.
        if (options.Schema is not null)
        {
            throw new ArgumentException($"MySQL has no schema inside a database. Remove Schema '{options.Schema}' from EntityFrameworkCoreOutboxOptions, select the database in the connection string and use TablePrefix to separate stores.", nameof(options));
        }

        dispatcher?.ValidateStore(CreateStoreOptions(options));
        TenantBinding = options.TenantBinding;
        Lanes = options.Lanes;
        _sql = cache?.Get(options.TablePrefix) ?? new Sql(options.TablePrefix);
        Table = _sql.Table;
        _dispatcher = dispatcher;
        _scheduling = scheduling;
        _registeredScheduling = GetRegisteredScheduling(scheduling, options);
    }

    // The application selects the database later, so this checks only the registered worker settings.
    internal static (bool Unordered, bool Ordered) GetRegisteredScheduling(OutboxScheduling<MySqlConnection>? scheduling,
        EntityFrameworkCoreOutboxOptions options)
    {
        return scheduling?.GetCapabilities("", options.TablePrefix, options.Lanes) ?? default;
    }

    internal static void ValidateOptions(EntityFrameworkCoreOutboxOptions options)
    {
        OutboxOptionsValidator.ValidateCommon(options);
        MySqlOutbox.ValidateOptions(CreateStoreOptions(options));
    }

    internal static MySqlOutboxOptions CreateStoreOptions(EntityFrameworkCoreOutboxOptions options)
    {
        return new()
        {
            TablePrefix = options.TablePrefix,
            Lanes = options.Lanes,
            MaxDispatchAttempts = options.MaxDispatchAttempts,
            DispatchStoreName = options.DispatchStoreName
        };
    }

    // Bound retention even when applications supply a different prefix for every tenant.
    internal sealed class SqlCache
    {
        private Sql? _last;

        internal Sql Get(string prefix)
        {
            var sql = Volatile.Read(ref _last);

            if (sql is null || sql.Prefix != prefix)
            {
                sql = new Sql(prefix);
                Volatile.Write(ref _last, sql);
            }

            return sql;
        }
    }

    internal sealed class Sql
    {
        internal readonly string Prefix;
        internal readonly string Table;
        internal readonly string Insert;
        internal readonly MySqlInbox Inbox;
        internal readonly MySqlTransactionCheck TransactionCheck = new();

        internal Sql(string prefix)
        {
            Prefix = prefix;
            var store = new MySqlOutboxOptions { TablePrefix = prefix };
            Table = MySqlOutboxSchema.Table(store);
            Insert = MySqlOutboxBatch.CreateInsertSql(Table);
            Inbox = new(store);
        }
    }

    internal override string RegistrationMethod => nameof(MySqlEntityFrameworkCoreOutboxExtensions.AddRelayerMySqlOutbox);

    internal override string GetSchedulingGuidance(bool ordered)
    {
        return MySqlSchedulingWorker.Guidance(ordered) + " UseMySqlOutbox registers every worker for its store.";
    }

    internal override (bool Unordered, bool Ordered) GetScheduling(DbConnection writer)
    {
        if (_registeredScheduling == default)
        {
            return default;
        }

        return _scheduling!.GetCapabilities("", _sql.Prefix, Lanes, writer as MySqlConnection ?? throw UnsupportedConnection(null, writer));
    }

    internal override void ValidateProvider(DbContext context)
    {
        // Several EF Core providers use MySqlConnector, so check the connection rather than the provider's name.
        var connection = context.Database.IsRelational() ? context.Database.GetDbConnection() : null;

        if (connection is not MySqlConnection)
        {
            throw UnsupportedConnection(context.Database.ProviderName, connection);
        }
    }

    internal override void ValidateProvider(IDbContextOptions options)
    {
        var relational = options.Extensions.OfType<RelationalOptionsExtension>().FirstOrDefault();

        // A connection string does not identify the driver. The DbContext overload checks the connection on first use.
        if (relational is not { Connection: null or MySqlConnection })
        {
            throw UnsupportedConnection(null, relational?.Connection);
        }
    }

    private static InvalidOperationException UnsupportedConnection(string? providerName, DbConnection? connection)
    {
        return new("Relayer.Outbox.MySql.EntityFrameworkCore requires an EF Core provider that uses MySqlConnector, without a wrapping ADO.NET provider. " +
            $"Configured provider: '{providerName ?? "unknown"}'; connection type: '{connection?.GetType().FullName ?? "none"}'. " +
            "Configure UseMySql from Microting.EntityFrameworkCore.MySql on this DbContext. MySql.EntityFrameworkCore uses the MySql.Data driver and is not supported. " +
            "For PostgreSQL, use Relayer.Outbox.PostgreSql.EntityFrameworkCore. For SQL Server, use Relayer.Outbox.SqlServer.EntityFrameworkCore.");
    }

    internal override OutboxConfiguration? FindConfiguration(IDbContextOptions options)
    {
        return options.FindExtension<MySqlOutboxConfiguration>();
    }

    internal override void ValidateTransaction(DbTransaction transaction)
    {
        if (transaction is not MySqlTransaction { Connection: { } connection })
        {
            throw new InvalidOperationException("The MySQL EF Core outbox requires an active MySqlConnector MySqlTransaction. Configure UseMySql from a provider that uses MySqlConnector, without a wrapping ADO.NET provider.");
        }

        _dispatcher?.ValidateConnection(connection);
    }

    internal override bool HasTransactionEnded(DbTransaction transaction)
    {
        // MySqlConnector detaches the connection once the transaction has completed or its connection has closed.
        return transaction is MySqlTransaction { Connection: null };
    }

    internal override IOutboxBatch PrepareBatch(IOutboxBatch? current, DbTransaction transaction)
    {
        var batch = current is MySqlOutboxBatch existing && existing.InsertSql == _sql.Insert ? existing : new(_sql.Insert);
        batch.Prepare((MySqlTransaction)transaction);
        return batch;
    }

    internal override void Committed(List<BufferedOutboxMessage> rows, int count)
    {
        _dispatcher?.Committed(rows, count);
    }

    internal override IExecutionStrategy CreateConflictStrategy(DbContext context)
    {
        return new MySqlConflictExecutionStrategy(context);
    }

    internal override ValueTask<(bool Inserted, ulong Marker)> InsertInboxAsync(SlotPool<DbCommand> commands, DbConnection connection,
        DbTransaction transaction, string consumer, Guid id, bool captureMarker, CancellationToken cancellationToken)
    {
        ValidateTransaction(transaction);
        return _sql.Inbox.TryInsertAsync(commands, (MySqlTransaction)transaction, consumer, id, captureMarker, cancellationToken);
    }

    internal override InboxBatch CreateInboxBatch(string consumer)
    {
        return new MySqlInboxBatch(MySqlInbox.EncodeConsumer(consumer));
    }

    internal override ValueTask InsertInboxBatchAsync(InboxBatch batch, DbTransaction transaction, CancellationToken cancellationToken)
    {
        ValidateTransaction(transaction);
        return _sql.Inbox.InsertBatchAsync((MySqlInboxBatch)batch, (MySqlTransaction)transaction, cancellationToken);
    }

    internal override ValueTask PrepareConsumerCommitAsync(DbTransaction transaction, bool hasMessages, CancellationToken cancellationToken)
    {
        // The insert of the messages carries the same check.
        return hasMessages ? default : _sql.TransactionCheck.ExecuteAsync((MySqlTransaction)transaction, cancellationToken);
    }

    internal override async ValueTask<bool> InboxCommitVerifiedAsync(DbConnection connection, string consumer, Guid id,
        ulong marker, CancellationToken cancellationToken)
    {
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        return await _sql.Inbox.IsCommittedAsync((MySqlConnection)connection, consumer, id, marker, cancellationToken).ConfigureAwait(false);
    }
}
