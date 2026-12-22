using System.Buffers;
using System.Data.Common;
using System.Runtime.CompilerServices;
using BenchmarkDotNet.Attributes;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Compares a batch consumer that records its messages in its EF Core transaction with the same insert and commit on a scoped DbContext.</summary>
/// <remarks>Results are per batch. Both paths format one new message ID for each message. Each database adds its insert and registration.</remarks>
[MemoryDiagnoser]
public abstract class EntityFrameworkCoreBatchInboxBenchmarksBase
{
    private ServiceProvider _provider = null!;
    private ConsumePipeline _pipeline = null!;
    private DefaultMessageContext[] _contexts = null!;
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

    protected static string Setting(string name)
    {
        return Environment.GetEnvironmentVariable(name) ?? throw new InvalidOperationException($"Set {name} to a disposable benchmark database.");
    }

    protected abstract void UseProvider(DbContextOptionsBuilder options);

    protected abstract ConsumePipelineBuilder AddConsumer(ConsumePipelineBuilder builder);

    protected abstract Task CreateTablesAsync();

    protected abstract Task DropTablesAsync();

    /// <summary>The insert that Relayer uses, as an application would write it.</summary>
    protected abstract DbCommand CreateInsert(Guid[] ids);

    protected virtual void ReadId(DbDataReader reader)
    {
        _ = reader.GetGuid(0);
    }

    [GlobalSetup]
    public async Task Setup()
    {
        await CreateTablesAsync();
        var services = new ServiceCollection();
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddSingleton<Handler>();
        services.AddDbContext<Context>(UseProvider);
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("benchmark.ef-inbox.batch");
            builder.AddTransport<Options, Options>("benchmark", transport =>
                    transport.Consume("source", consumer => consumer.Handler<Handler>().Batch(BatchSize, TimeSpan.Zero)));
        });
        _provider = services.BuildServiceProvider();
        _pipeline = AddConsumer(new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(), _provider.GetRequiredService<MessageTypeRegistry>(),
            new Serializer(), static (_, error, _) => ValueTask.FromException(error)))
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
        await using var command = CreateInsert(ids);
        command.Connection = context.Database.GetDbConnection();
        command.Transaction = transaction.GetDbTransaction();
        var inserted = 0;

        await using (var reader = await command.ExecuteReaderAsync().ConfigureAwait(false))
        {
            while (await reader.ReadAsync().ConfigureAwait(false))
            {
                ReadId(reader);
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
        await _provider.DisposeAsync();
        await DropTablesAsync();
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
