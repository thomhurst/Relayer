using BenchmarkDotNet.Attributes;
using Npgsql;
using Relayer.Outbox.PostgreSql;
using Relayer.Transports;

namespace Relayer.Benchmarks;

[MemoryDiagnoser]
public class PostgreSqlOutboxClaimBenchmarks
{
    private readonly PostgreSqlOutboxOptions _options = new() { Schema = "claim_" + Guid.NewGuid().ToString("N") };
    private NpgsqlDataSource _source = null!;
    private NpgsqlConnection _connection = null!;
    private PostgreSqlOutboxStore _store = null!;
    private OutboxClaim[] _claims = [];
    private bool[] _claimed = [];

    [Params(1, 100)]
    public int Rows
    {
        get; set;
    }

    [GlobalSetup]
    public async Task Setup()
    {
        _source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("RELAYER_POSTGRES_BENCHMARK_CONNECTION")
            ?? throw new InvalidOperationException("Set RELAYER_POSTGRES_BENCHMARK_CONNECTION to an isolated PostgreSQL database."));
        _connection = await _source.OpenConnectionAsync();
        await using var schema = new NpgsqlCommand(PostgreSqlOutboxSchema.CreateScript(_options), _connection);
        await schema.ExecuteNonQueryAsync();
        _store = new(_source, _options);
        _claims = new OutboxClaim[Rows];
        _claimed = new bool[Rows];
        await using var insert = new NpgsqlCommand($"""
            INSERT INTO {_options.Schema}.{_options.TablePrefix}outbox (id, transport, destination, message_type, body, headers, created_at)
            VALUES (@id, 'events', 'orders', 'probe', '', '', clock_timestamp())
            """, _connection);
        var id = new NpgsqlParameter<Guid>("id", NpgsqlTypes.NpgsqlDbType.Uuid);
        insert.Parameters.Add(id);

        for (var i = 0; i < Rows; i++)
        {
            id.TypedValue = Guid.CreateVersion7();
            _claims[i] = new(id.TypedValue, Guid.NewGuid());
            await insert.ExecuteNonQueryAsync();
        }
    }

    [Benchmark]
    public async ValueTask<long> ClaimAndComplete()
    {
        await using var transaction = await _connection.BeginTransactionAsync();
        _store.UseDispatchTransaction(_connection, transaction);
        var now = DateTimeOffset.UtcNow;
        await _store.ClaimBatchAsync(_claims, _claimed, now, now.AddMinutes(1), default);
        var completed = await _store.CompleteBatchAsync(_claims, now, default);
        await transaction.RollbackAsync();
        _store.UseDispatchTransaction(null, null);

        return completed == Rows ? completed : throw new InvalidOperationException("Incomplete claim benchmark batch.");
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await using var drop = new NpgsqlCommand($"DROP SCHEMA IF EXISTS {_options.Schema} CASCADE", _connection);
        await drop.ExecuteNonQueryAsync();
        await _connection.DisposeAsync();
        await _source.DisposeAsync();
    }
}
