using System.Data.Common;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NpgsqlTypes;
using Relayer.Pipeline;

namespace Relayer.Outbox.PostgreSql.Tests;

[InheritsTests]
public class AdoNetBatchInboxTests : BatchInboxContractTests
{
    protected override async Task<BatchInboxFixture> CreateFixtureAsync()
    {
        var server = new PostgreSqlFixture();

        try
        {
            await server.StartAsync();
            var database = new Database(server.ConnectionString, server);
            await database.ExecuteAsync(PostgreSqlOutboxSchema.CreateScript(Database.Options) + "CREATE TABLE orders (message_id uuid NOT NULL)");
            return database;
        }
        catch
        {
            await server.DisposeAsync();
            throw;
        }
    }

    protected override BatchInboxFixture CreateUnusedFixture()
    {
        return new Database("Host=unused", server: null);
    }

    private sealed class Database(string connectionString, PostgreSqlFixture? server) : BatchInboxFixture
    {
        private readonly NpgsqlDataSource _source = NpgsqlDataSource.Create(connectionString);

        internal static readonly PostgreSqlOutboxOptions Options = new() { Schema = "Case\"Batch", TablePrefix = "ado_" };

        // PostgreSQL ends the transaction after any error.
        public override Task EndTransactionAsync(DbTransaction transaction)
        {
            return RunFailingAsync(transaction, "SELECT 1 / 0");
        }

        public override string StockTable => "stock";

        private static string Table(string name)
        {
            return $"\"Case\"\"Batch\".\"ado_{name}\"";
        }

        public override void AddOutbox(IServiceCollection services)
        {
            services.AddRelayerPostgreSqlOutbox(Options);
        }

        public override ConsumePipelineBuilder AddBoundary(ConsumePipelineBuilder builder, bool inbox = true)
        {
            return builder.PostgreSql(_source, "orders", inbox);
        }

        public override DbTransaction CurrentTransaction(IServiceProvider services)
        {
            return services.GetRequiredService<PostgreSqlOutbox>().CurrentTransaction!;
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
            await RunAsync(await connection.BeginTransactionAsync(),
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
}
