using System.Data;
using System.Data.Common;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.SqlServer;
using Relayer.Pipeline;

namespace Relayer.Benchmarks;

/// <summary>The SQL Server EF Core batch inbox. Requires RELAYER_SQLSERVER_BENCHMARK_CONNECTION.</summary>
public class SqlServerEntityFrameworkCoreBatchInboxBenchmarks : EntityFrameworkCoreBatchInboxBenchmarksBase
{
    private readonly SqlServerOutboxOptions _options = new() { TablePrefix = "efbatch_" + Guid.NewGuid().ToString("N") + "_" };
    private string _connection = null!;
    private string _insert = null!;

    protected override void UseProvider(DbContextOptionsBuilder options)
    {
        options.UseSqlServer(_connection);
    }

    protected override ConsumePipelineBuilder AddConsumer(ConsumePipelineBuilder builder)
    {
        return builder.SqlServerEntityFrameworkCore<Context>("benchmark", inbox: true, new EntityFrameworkCoreOutboxOptions { TablePrefix = _options.TablePrefix });
    }

    protected override Task CreateTablesAsync()
    {
        _connection = Setting("RELAYER_SQLSERVER_BENCHMARK_CONNECTION");
        _insert = SqlServerInbox.InsertBatchSql(SqlServerOutboxSchema.InboxTable(_options));
        return ExecuteAsync(SqlServerOutboxSchema.CreateScript(_options));
    }

    protected override DbCommand CreateInsert(Guid[] ids)
    {
        var bytes = new byte[ids.Length * 16];

        for (var i = 0; i < ids.Length; i++)
        {
            ids[i].TryWriteBytes(bytes.AsSpan(i * 16));
        }

        var command = new SqlCommand(_insert);
        command.Parameters.Add("@consumer", SqlDbType.NVarChar, 256).Value = "benchmark";
        command.Parameters.Add("@ids", SqlDbType.VarBinary, -1).Value = bytes;
        return command;
    }

    protected override Task DropTablesAsync()
    {
        var prefix = _options.TablePrefix;
        return ExecuteAsync($"DROP TABLE [dbo].[{prefix}inbox], [dbo].[{prefix}outbox], [dbo].[{prefix}outbox_dead], [dbo].[{prefix}outbox_sent], [dbo].[{prefix}leases]");
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var connection = new SqlConnection(_connection);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
