using System.Data;
using BenchmarkDotNet.Attributes;
using MySqlConnector;
using Relayer.Outbox.MySql;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Measures completion of claimed rows with and without sent history. Requires RELAYER_BENCHMARK_MYSQL.</summary>
[MemoryDiagnoser]
public class MySqlOutboxCompletionBenchmarks
{
    private MySqlDataSource _source = null!;
    private MySqlOutboxOptions _options = null!;
    private MySqlOutboxStore _store = null!;
    private MySqlOrderedLane _lane = null!;
    private OutboxClaim[] _claims = [];
    private string _seed = null!;

    [Params(1, 100)]
    public int Rows
    {
        get; set;
    }

    [Params(false, true)]
    public bool RetainSentMessages
    {
        get; set;
    }

    [GlobalSetup]
    public async Task Setup()
    {
        _source = new(Environment.GetEnvironmentVariable("RELAYER_BENCHMARK_MYSQL")
            ?? throw new InvalidOperationException("Set RELAYER_BENCHMARK_MYSQL to a disposable MySQL 8.4+ database."));
        _options = new()
        {
            TablePrefix = "complete_" + Guid.NewGuid().ToString("N") + "_",
            RetainSentMessages = RetainSentMessages
        };
        _store = new(_source, _options);
        _lane = new(_source, _options, TimeSpan.FromMinutes(5), 10);
        _claims = new OutboxClaim[Rows];
        _seed = $"""
            INSERT INTO {MySqlOutboxSchema.Table(_options)} (id, transport, destination, message_type, headers, body, created_at, claim_token, claim_expires_at)
            VALUES (@id, 'events', 'orders', 'order;v=1', X'', X'01', UTC_TIMESTAMP(6), @token, UTC_TIMESTAMP(6) + INTERVAL 1 HOUR)
            """;
        await using var create = _source.CreateCommand(MySqlOutboxSchema.CreateScript(_options));
        await create.ExecuteNonQueryAsync();
    }

    [IterationSetup]
    public void Seed()
    {
        using var connection = _source.OpenConnection();
        using var transaction = connection.BeginTransaction();
        using var insert = new MySqlCommand(_seed, connection, transaction);
        var id = insert.Parameters.Add("id", MySqlDbType.Binary);
        var token = insert.Parameters.Add("token", MySqlDbType.Binary);

        for (var i = 0; i < Rows; i++)
        {
            _claims[i] = new(Guid.CreateVersion7(), Guid.NewGuid());
            id.Value = _claims[i].MessageId.ToByteArray(bigEndian: true);
            token.Value = _claims[i].Token.ToByteArray(bigEndian: true);
            insert.ExecuteNonQuery();
        }

        transaction.Commit();
    }

    // Direct dispatch and recovery complete a batch. History puts the batch in one transaction.
    [Benchmark]
    public async Task<long> Batch()
    {
        var completed = await _store.CompleteBatchAsync(_claims, DateTimeOffset.UtcNow, default);
        return completed == Rows ? completed : throw new InvalidOperationException("Incomplete benchmark batch.");
    }

    // Ordered dispatch completes each row in the transaction that it already has.
    [Benchmark]
    public async Task Ordered()
    {
        await using var connection = await _source.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);

        foreach (var claim in _claims)
        {
            if (!await _lane.CompleteAsync(connection, transaction, claim, default))
            {
                throw new InvalidOperationException("Incomplete ordered benchmark row.");
            }
        }

        await transaction.CommitAsync();
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        _store.Dispose();
        _lane.Dispose();
        await using var drop = _source.CreateCommand($"""
            DROP TABLE IF EXISTS {MySqlOutboxSchema.Table(_options)}, {MySqlOutboxSchema.DeadTable(_options)},
                {MySqlOutboxSchema.LeaseTable(_options)}, {MySqlOutboxSchema.InboxTable(_options)}, {MySqlOutboxSchema.SentTable(_options)}
            """);
        await drop.ExecuteNonQueryAsync();
        await _source.DisposeAsync();
    }
}
