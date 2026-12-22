using System.Data.Common;
using Npgsql;
using NpgsqlTypes;

namespace Relayer.Outbox.PostgreSql.Tests;

/// <summary>The PostgreSQL part of the shared batch inbox contract. Each consumer boundary adds its registration.</summary>
internal abstract class PostgreSqlBatchInboxFixture(string connectionString, PostgreSqlFixture? server) : BatchInboxContractTests.BatchInboxFixture
{
    private readonly NpgsqlDataSource _source = NpgsqlDataSource.Create(connectionString);

    protected NpgsqlDataSource Source => _source;

    internal static async Task<T> StartAsync<T>(Func<string, PostgreSqlFixture, T> create) where T : PostgreSqlBatchInboxFixture
    {
        var server = new PostgreSqlFixture();

        try
        {
            await server.StartAsync();
            var database = create(server.ConnectionString, server);
            await database.ExecuteAsync(PostgreSqlOutboxSchema.CreateScript(Options) + "CREATE TABLE orders (message_id uuid NOT NULL)");
            return database;
        }
        catch
        {
            await server.DisposeAsync();
            throw;
        }
    }

    protected static readonly PostgreSqlOutboxOptions Options = new() { Schema = "Case\"Batch", TablePrefix = "ado_" };

    // PostgreSQL ends the transaction after any error.
    public override Task EndTransactionAsync(DbTransaction transaction)
    {
        return BatchInboxContractTests.RunFailingAsync(transaction, "SELECT 1 / 0");
    }

    public override string StockTable => "stock";

    private static string Table(string name)
    {
        return $"\"Case\"\"Batch\".\"ado_{name}\"";
    }

    public override async Task SaveOrdersAsync(DbTransaction transaction, Guid[] ids)
    {
        await using var command = transaction.Connection!.CreateCommand();
        command.CommandText = "INSERT INTO orders SELECT unnest(@ids)";
        command.Transaction = transaction;
        command.Parameters.Add(new NpgsqlParameter("ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = ids });
        await command.ExecuteNonQueryAsync();
    }

    public override Task RejectOutboxRowsAsync(bool reject)
    {
        return ExecuteAsync($"ALTER TABLE {Table("outbox")} " +
            (reject ? "ADD CONSTRAINT reject_rows CHECK (attempts < 0) NOT VALID" : "DROP CONSTRAINT reject_rows"));
    }

    public override async Task ExecuteAsync(string sql)
    {
        await using var command = _source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    public override async Task<(long Orders, long Inbox, long Outbox)> ReadStateAsync()
    {
        await using var command = _source.CreateCommand(
            $"SELECT (SELECT count(*) FROM orders), (SELECT count(*) FROM {Table("inbox")}), (SELECT count(*) FROM {Table("outbox")})");
        await using var reader = await command.ExecuteReaderAsync();
        await reader.ReadAsync();
        return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
    }

    public override async Task<IAsyncDisposable> HoldRecordAsync(Guid id)
    {
        // Disposing the connection rolls the transaction back.
        var connection = await _source.OpenConnectionAsync();
        await BatchInboxContractTests.RunAsync(await connection.BeginTransactionAsync(),
            $"INSERT INTO {Table("inbox")} (consumer, message_id, processed_at) VALUES ('orders', '{id}', now())");
        return connection;
    }

    public override async Task WaitForContentionAsync(CancellationToken cancellationToken, int waiters = 1)
    {
        while (true)
        {
            await using var command = _source.CreateCommand("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO %ado_inbox%' AND datname = current_database()");

            if ((long)(await command.ExecuteScalarAsync(cancellationToken))! >= waiters)
            {
                return;
            }

            await Task.Delay(10, cancellationToken);
        }
    }

    public override async ValueTask DisposeAsync()
    {
        await _source.DisposeAsync();

        if (server is not null)
        {
            await server.DisposeAsync();
        }
    }
}
