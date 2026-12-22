using System.Data;
using System.Runtime.CompilerServices;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Relayer.Outbox.PostgreSql;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Compares the consumer boundary with a native ADO.NET insert and commit. Requires RELAYER_BENCHMARK_POSTGRES.</summary>
[MemoryDiagnoser]
public class PostgreSqlInboxBenchmarks
{
    private NpgsqlDataSource _source = null!;
    private ServiceProvider _provider = null!;
    private PostgreSqlConsumer _consumer = null!;
    private Context _context = null!;
    private string _schema = null!;
    private string _insert = null!;
    private readonly string _duplicate = Guid.CreateVersion7().ToString("D");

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
        services.AddSingleton<RelayerInstrumentation>();
        services.AddRelayerPostgreSqlOutbox(options);
        _provider = services.BuildServiceProvider();

        await using (var create = _source.CreateCommand(PostgreSqlOutboxSchema.CreateScript(options)))
        {
            await create.ExecuteNonQueryAsync();
        }

        _insert = new PostgreSqlInbox(options.Schema, options.TablePrefix).InsertSql;
        _consumer = new(_source, "benchmark", true, IsolationLevel.Unspecified,
            _provider.GetRequiredService<RelayerInstrumentation>());
        _context = new()
        {
            Id = _duplicate
        };
        var duplicate = Duplicate;
        Duplicate = true;
        await RelayerInbox();
        Duplicate = duplicate;
    }

    [Benchmark(Baseline = true)]
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask NativeInsert()
    {
        var id = Guid.Parse(Duplicate ? _duplicate : Guid.CreateVersion7().ToString("D"));
        await using var connection = await _source.OpenConnectionAsync().ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync().ConfigureAwait(false);
        await using var command = new NpgsqlCommand(_insert, connection, transaction);
        command.Parameters.Add(new NpgsqlParameter<string>("consumer", "benchmark"));
        command.Parameters.Add(new NpgsqlParameter<Guid>("id", id));
        await command.ExecuteNonQueryAsync().ConfigureAwait(false);
        await transaction.CommitAsync().ConfigureAwait(false);
    }

    [Benchmark]
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask RelayerInbox()
    {
        await using var scope = _provider.CreateAsyncScope();
        _context.ServiceProvider = scope.ServiceProvider;
        _context.Id = Duplicate ? _duplicate : Guid.CreateVersion7().ToString("D");

        try
        {
            await _consumer.InvokeAsync(_context, static _ => default).ConfigureAwait(false);
        }
        finally
        {
            _context.ServiceProvider = null!;
        }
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

    private sealed class Context : MessageContext
    {
        internal IServiceProvider ServiceProvider
        {
            get; set;
        } = null!;

        internal string Id
        {
            get; set;
        } = "";

        public override string MessageId => Id;

        public override MessageType MessageType => new("benchmark", 1);

        public override MessageHeaders Headers => MessageHeaders.Empty;

        public override int Attempt => 1;

        public override IServiceProvider Services => ServiceProvider;

        public override MessageFeatures Features
        {
            get;
        } = new();

        public override CancellationToken CancellationToken => default;
    }
}
