using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using Npgsql.EntityFrameworkCore.PostgreSQL.Infrastructure.Internal;
using NpgsqlTypes;
using Relayer.Outbox.PostgreSql;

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

    internal string InboxInsertSql
    {
        get;
    }

    internal (bool Unordered, bool Ordered) RegisteredScheduling
    {
        get;
    }

    private readonly string _inboxInsertWithTransactionIdSql;
    private readonly string _verifyInboxCommitSql;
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
        InboxInsertSql = sql.InboxInsert;
        _inboxInsertWithTransactionIdSql = sql.InboxInsertWithTransactionId;
        _verifyInboxCommitSql = sql.VerifyInboxCommit;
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
        internal readonly string InboxInsert;
        internal readonly string InboxInsertWithTransactionId;
        internal readonly string VerifyInboxCommit;

        internal Sql(EntityFrameworkCoreOutboxOptions options)
        {
            Schema = options.Schema;
            Prefix = options.TablePrefix;
            var schema = PostgreSqlOutboxSchema.QuoteIdentifier(Schema ?? "public");
            Table = schema + "." + PostgreSqlOutboxSchema.QuoteIdentifier(Prefix + "outbox");
            Insert = PostgreSqlOutboxBatch.CreateInsertSql(Table);
            var inbox = schema + "." + PostgreSqlOutboxSchema.QuoteIdentifier(Prefix + "inbox");
            InboxInsert = $"INSERT INTO {inbox} (consumer, message_id, processed_at) VALUES (@consumer, @id, clock_timestamp()) ON CONFLICT (consumer, message_id) DO NOTHING";
            InboxInsertWithTransactionId = InboxInsert + " RETURNING pg_catalog.pg_current_xact_id()";
            // Check the full transaction ID so a reused 32-bit xmin cannot verify an old attempt.
            VerifyInboxCommit = $"SELECT EXISTS (SELECT 1 FROM {inbox} WHERE consumer = @consumer AND message_id = @id " +
                "AND xmin = CAST(@transaction_id AS xid) AND pg_catalog.pg_xact_status(@transaction_id) = 'committed')";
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

    internal override void ValidateProvider(string? providerName)
    {
        if (providerName != "Npgsql.EntityFrameworkCore.PostgreSQL")
        {
            throw new InvalidOperationException($"Relayer.Outbox.PostgreSql.EntityFrameworkCore requires the Npgsql.EntityFrameworkCore.PostgreSQL provider; configured provider: '{providerName ?? "none"}'. Configure UseNpgsql on this DbContext. For a SQL Server outbox, use Relayer.Outbox.SqlServer.EntityFrameworkCore. MySQL EF Core integration is planned; use its ADO.NET integration instead.");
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

    internal override string SchedulingError => "Scheduled EF Core outbox sends require a matching due-row dispatch worker for the selected DbContext database, schema, table prefix and ordered lane count. Register matching maintenance or ordered dispatch for that store.";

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

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal override async ValueTask<(bool Inserted, ulong Marker)> InsertInboxAsync(SlotPool<DbCommand> commands, DbConnection connection,
        DbTransaction transaction, string consumer, Guid id, bool captureMarker, CancellationToken cancellationToken)
    {
        var sql = captureMarker ? _inboxInsertWithTransactionIdSql : InboxInsertSql;
        var command = (NpgsqlCommand?)commands.TryRent() ?? CreateInboxCommand(consumer);

        try
        {
            // The current delivery selects both the tenant table and the RETURNING clause.
            command.CommandText = sql;
            command.Connection = (NpgsqlConnection)connection;
            command.Transaction = (NpgsqlTransaction)transaction;
            ((NpgsqlParameter<Guid>)command.Parameters[1]).TypedValue = id;

            if (!captureMarker)
            {
                return (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 0, 0);
            }

            var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow, cancellationToken).ConfigureAwait(false);

            await using (reader.ConfigureAwait(false))
            {
                return await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
                    ? (true, reader.GetFieldValue<ulong>(0))
                    : (false, 0);
            }
        }
        finally
        {
            command.Transaction = null;
            command.Connection = null;
            commands.TryReturn(command);
        }
    }

    private static NpgsqlCommand CreateInboxCommand(string consumer)
    {
        var command = new NpgsqlCommand();
        command.Parameters.Add(new NpgsqlParameter<string>("consumer", consumer));
        command.Parameters.Add(new NpgsqlParameter<Guid>("id", Guid.Empty));
        return command;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal override async ValueTask<bool> InboxCommitVerifiedAsync(DbConnection connection, string consumer, Guid id,
        ulong marker, CancellationToken cancellationToken)
    {
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(_verifyInboxCommitSql, (NpgsqlConnection)connection);
        command.Parameters.Add(new NpgsqlParameter<string>("consumer", consumer));
        command.Parameters.Add(new NpgsqlParameter<Guid>("id", id));
        command.Parameters.Add(new NpgsqlParameter<ulong>("transaction_id", NpgsqlDbType.Xid8) { TypedValue = marker });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }
}
