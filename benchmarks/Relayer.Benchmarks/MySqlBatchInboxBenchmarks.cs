using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using Relayer.Outbox.MySql;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Compares a batch consumer that records its messages with the same native ADO.NET insert and commit. Requires RELAYER_BENCHMARK_MYSQL.</summary>
/// <remarks>Results are per batch. Both paths format one new message ID for each message.</remarks>
[MemoryDiagnoser]
public class MySqlBatchInboxBenchmarks
{
    private MySqlDataSource _source = null!;
    private ServiceProvider _provider = null!;
    private ConsumePipeline _pipeline = null!;
    private DefaultMessageContext[] _contexts = null!;
    private string _prefix = null!;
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
        _source = new(Environment.GetEnvironmentVariable("RELAYER_BENCHMARK_MYSQL")
            ?? throw new InvalidOperationException("Set RELAYER_BENCHMARK_MYSQL to a disposable MySQL 8.4+ database."));
        _prefix = "batch_" + Guid.NewGuid().ToString("N") + "_";
        var options = new MySqlOutboxOptions { TablePrefix = _prefix };
        var services = new ServiceCollection();
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddSingleton<Handler>();
        services.AddRelayerMySqlOutbox(options);
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("benchmark.mysql-inbox.batch");
            builder.AddTransport<Options, Options>("benchmark", transport =>
                    transport.Consume("source", consumer => consumer.Handler<Handler>().Batch(BatchSize, TimeSpan.Zero)));
        });
        _provider = services.BuildServiceProvider();

        await using (var create = _source.CreateCommand(MySqlOutboxSchema.CreateScript(options)))
        {
            await create.ExecuteNonQueryAsync();
        }

        _insert = MySqlInbox.InsertBatchSql(options);
        _pipeline = new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(), _provider.GetRequiredService<MessageTypeRegistry>(),
            new Serializer(), static (_, error, _) => ValueTask.FromException(error))
            .MySql(_source, "benchmark", inbox: true)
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
        var ids = new StringBuilder("[", BatchSize * 35 + 1);

        for (var i = 0; i < BatchSize; i++)
        {
            ids.Append(i == 0 ? "\"" : ",\"").Append($"{Guid.Parse(NextId(i)):N}").Append('"');
        }

        ids.Append(']');

        await using var connection = await _source.OpenConnectionAsync().ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync().ConfigureAwait(false);
        await using var command = new MySqlCommand(_insert, connection, transaction);
        command.Parameters.Add(new("consumer", MySqlDbType.VarBinary)
        {
            Value = "benchmark"u8.ToArray()
        });
        command.Parameters.Add(new("ids", MySqlDbType.LongText)
        {
            Value = ids
        });
        var id = new byte[16];
        var inserted = 0;

        await using (var reader = await command.ExecuteReaderAsync().ConfigureAwait(false))
        {
            while (await reader.ReadAsync().ConfigureAwait(false))
            {
                reader.GetBytes(0, 0, id, 0, id.Length);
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
                MessageType = new("benchmark.mysql-inbox.batch", 1),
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
        await using (var drop = _source.CreateCommand($"DROP TABLE `{_prefix}inbox`, `{_prefix}outbox`, `{_prefix}dead`, `{_prefix}leases`, `{_prefix}sent`"))
        {
            await drop.ExecuteNonQueryAsync();
        }

        await _provider.DisposeAsync();
        await _source.DisposeAsync();
    }

    public sealed class Options;

    [Message("benchmark.mysql-inbox.batch")]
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
