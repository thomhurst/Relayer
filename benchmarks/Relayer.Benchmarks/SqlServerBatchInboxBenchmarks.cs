using System.Buffers;
using System.Data;
using System.Runtime.CompilerServices;
using BenchmarkDotNet.Attributes;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.SqlServer;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Compares a batch consumer that records its messages with the same native ADO.NET insert and commit. Requires RELAYER_SQLSERVER_BENCHMARK_CONNECTION.</summary>
/// <remarks>Results are per batch. Both paths format one new message ID for each message.</remarks>
[MemoryDiagnoser]
public class SqlServerBatchInboxBenchmarks
{
    private readonly SqlServerOutboxOptions _options = new() { TablePrefix = "batch_" + Guid.NewGuid().ToString("N") + "_" };
    private string _connection = null!;
    private ServiceProvider _provider = null!;
    private ConsumePipeline _pipeline = null!;
    private DefaultMessageContext[] _contexts = null!;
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
        _connection = Environment.GetEnvironmentVariable("RELAYER_SQLSERVER_BENCHMARK_CONNECTION")
        ?? throw new InvalidOperationException("Set RELAYER_SQLSERVER_BENCHMARK_CONNECTION to an isolated SQL Server database.");
        var services = new ServiceCollection();
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddSingleton<Handler>();
        services.AddRelayerSqlServerOutbox(_options);
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("benchmark.sql-inbox.batch");
            builder.AddTransport<Options, Options>("benchmark", transport =>
                    transport.Consume("source", consumer => consumer.Handler<Handler>().Batch(BatchSize, TimeSpan.Zero)));
        });
        _provider = services.BuildServiceProvider();

        await Execute(SqlServerOutboxSchema.CreateScript(_options));
        _insert = SqlServerInbox.InsertBatchSql(SqlServerOutboxSchema.InboxTable(_options));
        _pipeline = new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(), _provider.GetRequiredService<MessageTypeRegistry>(),
            new Serializer(), static (_, error, _) => ValueTask.FromException(error))
            .SqlServer("benchmark", _connection, inbox: true)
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
        var ids = new byte[BatchSize * 16];

        for (var i = 0; i < BatchSize; i++)
        {
            Guid.Parse(NextId(i)).TryWriteBytes(ids.AsSpan(i * 16));
        }

        await using var connection = new SqlConnection(_connection);
        await connection.OpenAsync().ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync().ConfigureAwait(false);
        await using var command = new SqlCommand(_insert, connection, transaction);
        command.Parameters.Add("@consumer", SqlDbType.NVarChar, 256).Value = "benchmark";
        command.Parameters.Add("@ids", SqlDbType.VarBinary, -1).Value = ids;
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
                MessageType = new("benchmark.sql-inbox.batch", 1),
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
        await _provider.DisposeAsync();
        await Execute($"DROP TABLE [dbo].[{_options.TablePrefix}inbox], [dbo].[{_options.TablePrefix}outbox], [dbo].[{_options.TablePrefix}outbox_dead], [dbo].[{_options.TablePrefix}outbox_sent], [dbo].[{_options.TablePrefix}leases]");
    }

    private async Task Execute(string sql)
    {
        await using var connection = new SqlConnection(_connection);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    public sealed class Options;

    [Message("benchmark.sql-inbox.batch")]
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
