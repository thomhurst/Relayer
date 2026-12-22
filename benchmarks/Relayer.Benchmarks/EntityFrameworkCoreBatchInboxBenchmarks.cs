using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.PostgreSql;
using Relayer.Pipeline;

namespace Relayer.Benchmarks;

/// <summary>The PostgreSQL EF Core batch inbox. Requires RELAYER_BENCHMARK_POSTGRES.</summary>
public class EntityFrameworkCoreBatchInboxBenchmarks : EntityFrameworkCoreBatchInboxBenchmarksBase
{
    private readonly string _schema = "inbox_bench_" + Guid.NewGuid().ToString("N");
    private NpgsqlDataSource _source = null!;
    private string _insert = null!;

    protected override void UseProvider(DbContextOptionsBuilder options)
    {
        options.UseNpgsql(_source);
    }

    protected override ConsumePipelineBuilder AddConsumer(ConsumePipelineBuilder builder)
    {
        return builder.EntityFrameworkCore<Context>("benchmark", inbox: true, new EntityFrameworkCoreOutboxOptions { Schema = _schema });
    }

    protected override async Task CreateTablesAsync()
    {
        _source = NpgsqlDataSource.Create(Setting("RELAYER_BENCHMARK_POSTGRES"));
        _insert = $"INSERT INTO {_schema}.relayer_inbox (consumer, message_id, processed_at) SELECT @consumer, batch.id, clock_timestamp() " +
        "FROM unnest(@ids) AS batch(id) ORDER BY batch.id ON CONFLICT (consumer, message_id) DO NOTHING RETURNING message_id";
        await using var create = _source.CreateCommand(PostgreSqlOutboxSchema.CreateScript(new PostgreSqlOutboxOptions { Schema = _schema }));
        await create.ExecuteNonQueryAsync();
    }

    protected override DbCommand CreateInsert(Guid[] ids)
    {
        var command = new NpgsqlCommand(_insert);
        command.Parameters.Add(new NpgsqlParameter<string>("consumer", "benchmark"));
        command.Parameters.AddWithValue("ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid, ids);
        return command;
    }

    protected override async Task DropTablesAsync()
    {
        await using (var drop = _source.CreateCommand($"DROP SCHEMA {_schema} CASCADE"))
        {
            await drop.ExecuteNonQueryAsync();
        }

        await _source.DisposeAsync();
    }
}
