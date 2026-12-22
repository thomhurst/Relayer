using System.Buffers;
using System.Runtime.CompilerServices;
using BenchmarkDotNet.Attributes;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NpgsqlTypes;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.PostgreSql;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Compares a batch consumer that records its messages in its EF Core transaction with the same insert and commit on a scoped DbContext. Requires RELAYER_BENCHMARK_POSTGRES.</summary>
/// <remarks>Results are per batch. Both paths format one new message ID for each message.</remarks>
[MemoryDiagnoser]
public class EntityFrameworkCoreBatchInboxBenchmarks
{
    private NpgsqlDataSource _source = null!;
    private ServiceProvider _provider = null!;
    private ConsumePipeline _pipeline = null!;
    private DefaultMessageContext[] _contexts = null!;
    private string _schema = null!;
    private string _insert = null!;
    private string[] _duplicates = null!;

    [Params(1, 100)]
    public int BatchSize
    {
        get; set;
    }

    [Params(false, true)]
    public bool Duplicate
    {
        get; set;
    }

    [GlobalSetup]
    public async Task Setup()
    {
        _source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("RELAYER_BENCHMARK_POSTGRES")
            ?? throw new InvalidOperationException("Set RELAYER_BENCHMARK_POSTGRES to a disposable PostgreSQL benchmark database."));
        _schema = "inbox_bench_" + Guid.NewGuid().ToString("N");
        var options = new PostgreSqlOutboxOptions { Schema = _schema };
        var services = new ServiceCollection();
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddSingleton<Handler>();
        services.AddDbContext<Context>(context => context.UseNpgsql(_source));
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("benchmark.ef-inbox.batch");
            builder.AddTransport<Options, Options>("benchmark", transport =>
                    transport.Consume("source", consumer => consumer.Handler<Handler>().Batch(BatchSize, TimeSpan.Zero)));
        });
        _provider = services.BuildServiceProvider();

        await using (var create = _source.CreateCommand(PostgreSqlOutboxSchema.CreateScript(options)))
        {
            await create.ExecuteNonQueryAsync();
        }

        _insert = $"INSERT INTO {_schema}.relayer_inbox (consumer, message_id, processed_at) SELECT @consumer, batch.id, clock_timestamp() " +
        "FROM unnest(@ids) AS batch(id) ORDER BY batch.id ON CONFLICT (consumer, message_id) DO NOTHING RETURNING message_id";
        var inboxOptions = new EntityFrameworkCoreOutboxOptions { Schema = _schema };
        _pipeline = new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(), _provider.GetRequiredService<MessageTypeRegistry>(),
            new Serializer(), static (_, error, _) => ValueTask.FromException(error))
            .EntityFrameworkCore<Context>("benchmark", inbox: true, inboxOptions)
            .BuildBatch(_provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<Payload, Handler>(),
                _provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0]);
        _contexts = new DefaultMessageContext[BatchSize];
        _duplicates = [.. Enumerable.Range(0, BatchSize).Select(static _ => Guid.CreateVersion7().ToString("D"))];
        var duplicate = Duplicate;
        Duplicate = true;
        await RelayerBatchInbox();
        Duplicate = duplicate;
    }

    [Benchmark(Baseline = true)]
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<int> NativeInsert()
    {
        var ids = new Guid[BatchSize];

        for (var i = 0; i < ids.Length; i++)
        {
            ids[i] = Guid.Parse(NextId(i));
        }

        await using var scope = _provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<Context>();
        await using var transaction = await context.Database.BeginTransactionAsync().ConfigureAwait(false);
        await using var command = new NpgsqlCommand(_insert, (NpgsqlConnection)context.Database.GetDbConnection(), (NpgsqlTransaction)transaction.GetDbTransaction());
        command.Parameters.Add(new NpgsqlParameter<string>("consumer", "benchmark"));
        command.Parameters.AddWithValue("ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid, ids);
        var inserted = 0;

        await using (var reader = await command.ExecuteReaderAsync().ConfigureAwait(false))
        {
            while (await reader.ReadAsync().ConfigureAwait(false))
            {
                _ = reader.GetGuid(0);
                inserted++;
            }
        }

        await transaction.CommitAsync().ConfigureAwait(false);
        return inserted;
    }

    [Benchmark]
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask RelayerBatchInbox()
    {
        for (var i = 0; i < BatchSize; i++)
        {
            _contexts[i] = _pipeline.RentContext(new ConsumeMessage
            {
                MessageId = NextId(i),
                MessageType = new("benchmark.ef-inbox.batch", 1),
                Body = ReadOnlySequence<byte>.Empty
            });
        }

        try
        {
            await _pipeline.ProcessBatchAsync(_contexts).ConfigureAwait(false);
        }
        finally
        {
            foreach (var context in _contexts)
            {
                context.Dispose();
            }
        }
    }

    private string NextId(int index)
    {
        return Duplicate ? _duplicates[index] : Guid.CreateVersion7().ToString("D");
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await using (var drop = _source.CreateCommand($"DROP SCHEMA {_schema} CASCADE"))
        {
            await drop.ExecuteNonQueryAsync();
        }

        await _provider.DisposeAsync();
        await _source.DisposeAsync();
    }

    public sealed class Context(DbContextOptions<Context> options) : DbContext(options);

    public sealed class Options;

    [Message("benchmark.ef-inbox.batch")]
    public sealed class Payload;

    public sealed class Handler : IBatchHandler<Payload>
    {
        public ValueTask<BatchResult> HandleAsync(Batch<Payload> batch, CancellationToken cancellationToken)
        {
            return new(BatchResult.Success);
        }
    }

    private sealed class Serializer : IMessageSerializer
    {
        private readonly Payload _payload = new();

        public string ContentType => "benchmark/cached";

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            return (TMessage)(object)_payload;
        }

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            throw new NotSupportedException();
        }
    }
}
