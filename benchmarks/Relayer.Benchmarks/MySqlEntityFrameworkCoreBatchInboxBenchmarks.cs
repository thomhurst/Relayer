using System.Data.Common;
using System.Text;
using Microsoft.EntityFrameworkCore;
using MySqlConnector;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.MySql;
using Relayer.Pipeline;

namespace Relayer.Benchmarks;

/// <summary>The MySQL EF Core batch inbox. Requires RELAYER_BENCHMARK_MYSQL.</summary>
public class MySqlEntityFrameworkCoreBatchInboxBenchmarks : EntityFrameworkCoreBatchInboxBenchmarksBase
{
    private readonly MySqlOutboxOptions _options = new() { TablePrefix = "ef_" + Guid.NewGuid().ToString("N") + "_" };
    private readonly byte[] _id = new byte[16];
    private string _connection = null!;
    private string _insert = null!;

    protected override void UseProvider(DbContextOptionsBuilder options)
    {
        options.UseMySql(_connection, new MySqlServerVersion(new Version(8, 4, 0)));
    }

    protected override ConsumePipelineBuilder AddConsumer(ConsumePipelineBuilder builder)
    {
        return builder.MySqlEntityFrameworkCore<Context>("benchmark", inbox: true, new EntityFrameworkCoreOutboxOptions { TablePrefix = _options.TablePrefix });
    }

    protected override Task CreateTablesAsync()
    {
        _connection = Setting("RELAYER_BENCHMARK_MYSQL");
        _insert = MySqlInbox.InsertBatchSql(_options);
        return ExecuteAsync(MySqlOutboxSchema.CreateScript(_options));
    }

    protected override DbCommand CreateInsert(Guid[] ids)
    {
        var json = new StringBuilder("[", ids.Length * 35 + 1);

        for (var i = 0; i < ids.Length; i++)
        {
            json.Append(i == 0 ? "\"" : ",\"").Append($"{ids[i]:N}").Append('"');
        }

        json.Append(']');
        var command = new MySqlCommand(_insert);
        command.Parameters.Add(new("consumer", MySqlDbType.VarBinary)
        {
            Value = "benchmark"u8.ToArray()
        });
        command.Parameters.Add(new("ids", MySqlDbType.LongText)
        {
            Value = json
        });
        return command;
    }

    protected override void ReadId(DbDataReader reader)
    {
        reader.GetBytes(0, 0, _id, 0, _id.Length);
    }

    protected override Task DropTablesAsync()
    {
        var prefix = _options.TablePrefix;
        return ExecuteAsync($"DROP TABLE `{prefix}inbox`, `{prefix}outbox`, `{prefix}dead`, `{prefix}leases`, `{prefix}sent`");
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var connection = new MySqlConnection(_connection);
        await connection.OpenAsync();
        await using var command = new MySqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
