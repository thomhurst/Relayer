using System.Data.Common;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Relayer.TestFixtures;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer.Tests;

[InheritsTests]
[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public sealed class SharedDirectDispatchContractTests(SqlServerFixture database) : OutboxDirectDispatchContractTests
{
    [Test]
    [Arguments("throw")]
    [Arguments("zero")]
    [Arguments("negative")]
    [Arguments("missing")]
    public async Task Invalid_destination_does_not_claim_rows_or_stall_other_groups(string failure)
    {
        var transport = new RecordingTransport { CapabilityFailure = failure };
        await using var fixture = new Fixture(ConnectionString, transport);
        await fixture.Start(2, 10);
        var invalid = failure == "missing" ? "absent" : "events";
        await fixture.CommitAsync(Record(1, "alpha") with
        {
            TransportName = invalid
        },
            Record(2, "alpha") with
            {
                TransportName = invalid
            }, Record(3, "beta"));
        await fixture.StopAsync();
        await Assert.That(transport.Received.Select(message => message.Body[0])).IsEquivalentTo(new byte[] { 3 });
        var rows = await fixture.ReadRowsAsync();
        await Assert.That(rows.Length).IsEqualTo(2);
        await Assert.That(rows.All(row => row.Attempts == 0 && row.Error is null && !row.HasClaim)).IsTrue();
    }

    [Test]
    public async Task Completion_failure_keeps_sent_rows_claimed_without_incrementing_attempts()
    {
        var transport = new RecordingTransport();
        await using var fixture = new Fixture(ConnectionString, transport);
        await fixture.Start(10, 10);
        await fixture.Sql($"CREATE TRIGGER [dbo].[fail_{TestContext.Current!.Isolation.GetIsolatedName("completion")}] ON {fixture.Table} INSTEAD OF DELETE AS THROW 51000, 'completion unavailable', 1;");
        var record = Record(1);
        await fixture.CommitAsync(record);
        await fixture.StopAsync();
        await Assert.That(transport.Received.Count).IsEqualTo(1);
        await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[] { new Row(record.Id, 0, null, true, true) });
    }

    [Test]
    public async Task Expired_completion_preserves_row_and_attempt_count_after_successful_send()
    {
        var transport = new RecordingTransport { Block = true };
        await using var fixture = new Fixture(ConnectionString, transport);
        await fixture.Start(10, 10);
        var record = Record(1);
        await fixture.CommitAsync(record);
        await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await fixture.Sql($"UPDATE {fixture.Table} SET claim_expires_at = DATEADD(second, -1, SYSDATETIMEOFFSET())");
        transport.Release.TrySetResult();
        await fixture.StopAsync();
        await Assert.That(transport.Received.Count).IsEqualTo(1);
        await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[] { new Row(record.Id, 0, null, true, true) });
    }

    [Test]
    public async Task Competing_claim_skips_only_its_row_and_stale_completion_cannot_delete_it()
    {
        var transport = new RecordingTransport();
        await using var fixture = new Fixture(ConnectionString, transport);
        await fixture.Start(10, 10, startWorker: false);
        var claimed = Record(1);
        await fixture.CommitAsync(claimed);
        await fixture.CommitAsync(Record(2));
        var store = new SqlServerOutboxStore(ConnectionString, fixture.Options);
        var now = DateTimeOffset.UtcNow;
        var competitor = new OutboxClaim(claimed.Id, Guid.NewGuid());
        await Assert.That(await store.TryClaimAsync(competitor, now, now.AddMinutes(5), default)).IsTrue();
        await fixture.Worker!.StartAsync(default);
        await fixture.StopAsync();
        await Assert.That(transport.Received.Select(message => message.Body[0])).IsEquivalentTo(new byte[] { 2 });
        await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[] { new Row(claimed.Id, 0, null, true, true) });
        await Assert.That(await store.CompleteAsync(new(claimed.Id, Guid.NewGuid()), now, default)).IsFalse();
        await Assert.That(await store.CompleteAsync(competitor, now, default)).IsTrue();
    }

    [Test]
    public async Task Shutdown_cancels_blocked_send_and_later_commits_stay_durable()
    {
        var transport = new RecordingTransport { Block = true };
        await using var fixture = new Fixture(ConnectionString, transport);
        await fixture.Start(10, 10);
        await fixture.CommitAsync(Record(1));
        await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await fixture.CommitAsync(Record(3));
        await fixture.CommitAsync(Record(4));
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        await Assert.That(async () => await fixture.Worker!.StopAsync(canceled.Token)).Throws<OperationCanceledException>();
        await fixture.Worker!.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(30));
        await fixture.CommitAsync(Record(2));
        await Assert.That(transport.Received.Count).IsEqualTo(0);
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(4);
    }

    [Test]
    public async Task Synchronous_commit_dispatches_and_scope_disposal_never_publishes_uncommitted_work()
    {
        var transport = new RecordingTransport();
        await using var fixture = new Fixture(ConnectionString, transport);
        await fixture.Start(10, 10);

        await using (var scope = fixture.Provider!.CreateAsyncScope())
        {
            var outbox = scope.ServiceProvider.GetRequiredService<SqlServerOutbox>();
            using var transaction = await outbox.BeginTransactionAsync(ConnectionString);
            await outbox.EnlistAsync(Record(1), default);
            transaction.Commit();
            await using var abandoned = await outbox.BeginTransactionAsync(ConnectionString);
            await outbox.EnlistAsync(Record(2), default);
        }

        await fixture.StopAsync();
        await Assert.That(transport.Received.Select(message => message.Body[0])).IsEquivalentTo(new byte[] { 1 });
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
    }

    private static OutboxRecord Record(byte value, string destination = "destination")
    {
        return new(Guid.CreateVersion7(),
            "events", "dispatch.probe;v=1", new OutgoingMessage(destination, new byte[] { value }), DateTimeOffset.UtcNow);
    }

    [Test]
    public async Task Single_connection_pool_can_begin_commit_and_dispatch()
    {
        var connectionString = new SqlConnectionStringBuilder(ConnectionString)
        {
            MaxPoolSize = 1,
            ApplicationName = "dispatch-single-pool-" + Guid.NewGuid().ToString("N")
        }.ConnectionString;
        var transport = new RecordingTransport();
        await using var fixture = new Fixture(connectionString, transport);
        await fixture.Start(10, 10);
        await fixture.CommitAsync(Record(1));
        await fixture.StopAsync();
        await Assert.That(transport.Received.Count).IsEqualTo(1);
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
    }

    [Test]
    public async Task Changed_caller_database_is_rejected_before_beginning_native_transaction()
    {
        var transport = new RecordingTransport();
        await using var fixture = new Fixture(ConnectionString, transport);
        await fixture.Start(10, 10);
        await using var scope = fixture.Provider!.CreateAsyncScope();
        var outbox = scope.ServiceProvider.GetRequiredService<SqlServerOutbox>();
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();
        await connection.ChangeDatabaseAsync("tempdb");
        await Assert.That(async () => await outbox.BeginTransactionAsync(connection)).Throws<InvalidOperationException>();
        await Assert.That(outbox.IsActive).IsFalse();
        await connection.ChangeDatabaseAsync("master");
        await using var transaction = await outbox.BeginTransactionAsync(connection);
        await outbox.EnlistAsync(Record(1), default);
        await transaction.CommitAsync();
        await fixture.StopAsync();
        await Assert.That(transport.Received.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Batch_completion_ignores_trigger_row_counts_and_fences_stale_tokens()
    {
        var transport = new RecordingTransport();
        await using var fixture = new Fixture(ConnectionString, transport);
        await fixture.Start(10, 10, startWorker: false);
        var records = new[] { Record(1), Record(2), Record(3) };
        await fixture.CommitAsync(records);
        // Leave the commit queue stopped: exercise the exact native batch store independently.
        var store = new SqlServerOutboxStore(ConnectionString, fixture.Options);
        var claims = records.Select(row => new OutboxClaim(row.Id, Guid.NewGuid())).ToArray();
        var claimed = new bool[claims.Length];
        await store.ClaimBatchAsync(claims, claimed, store.CreateDispatchClaimSql(TimeSpan.FromMinutes(5)), default);
        await Assert.That(claimed.All(value => value)).IsTrue();
        await fixture.Sql($"CREATE TRIGGER [dbo].[count_{TestContext.Current!.Isolation.GetIsolatedName("delete")}] ON {fixture.Table} AFTER DELETE AS BEGIN DECLARE @counts TABLE (id int); INSERT INTO @counts VALUES (1), (2), (3), (4); END;");
        var stale = claims[1];
        claims[1] = new(stale.MessageId, Guid.NewGuid());
        await Assert.That(await store.CompleteBatchAsync(claims, default)).IsEqualTo(2L);
        await Assert.That(await store.CompleteBatchAsync(new[] { stale }, default)).IsEqualTo(1L);
        await Assert.That(await store.CompleteBatchAsync(claims, default)).IsEqualTo(0L);
    }

    [Test]
    public async Task Native_rpc_batches_handle_more_than_2100_parameters_without_a_shared_command_limit()
    {
        var transport = new RecordingTransport();
        await using var fixture = new Fixture(ConnectionString, transport);
        await fixture.Start(10, 10, startWorker: false);
        var records = Enumerable.Range(0, 1100).Select(_ => Record(1)).ToArray();

        // SQL Server flushes its log for every generated seq value, so one 1,100-row bulk copy can pass SqlClient's
        // 30-second limit on a slow disk. Each smaller commit gets its own limit.
        foreach (var chunk in records.Chunk(100))
        {
            await fixture.CommitAsync(chunk);
        }

        var store = new SqlServerOutboxStore(ConnectionString, fixture.Options);
        var claims = records.Select(row => new OutboxClaim(row.Id, Guid.NewGuid())).ToArray();
        var claimed = new bool[claims.Length];
        await store.ClaimBatchAsync(claims, claimed, store.CreateDispatchClaimSql(TimeSpan.FromMinutes(5)), default);
        await Assert.That(claimed.All(value => value)).IsTrue();
        await Assert.That(await store.CompleteBatchAsync(claims, default)).IsEqualTo(1100L);
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
    }

    private string ConnectionString => new SqlConnectionStringBuilder(database.ConnectionString) { InitialCatalog = "master" }.ConnectionString;

    protected override async Task<DispatchFixture> CreateFixtureAsync(RecordingTransport transport, int batchSize = 100,
        int queueCapacity = 256)
    {
        var fixture = new Fixture(ConnectionString, transport);

        try
        {
            await fixture.Start(batchSize, queueCapacity);
            return fixture;
        }
        catch
        {
            await fixture.DisposeAsync();
            throw;
        }
    }

    private sealed class Fixture(string connectionString, RecordingTransport transport) : DispatchFixture
    {
        private readonly SqlServerOutboxOptions _options = new()
        {
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("dispatch") + "_",
            DispatchStoreName = "store"
        };
        private ServiceProvider? _provider;
        private SqlServerDirectDispatcher? _worker;

        internal string Table => SqlServerOutboxSchema.Table(_options);

        internal SqlServerOutboxOptions Options => _options;

        internal ServiceProvider? Provider => _provider;

        internal SqlServerDirectDispatcher? Worker => _worker;

        internal async Task Start(int batchSize, int queueCapacity, bool startWorker = true)
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await using var create = new SqlCommand(SqlServerOutboxSchema.CreateScript(_options), connection);
            await create.ExecuteNonQueryAsync();
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<ITransport>(transport);
            services.AddSingleton<RelayerInstrumentation>();
            services.AddRelayerSqlServerOutbox(_options);
            services.AddRelayerSqlServerDirectDispatch("store", connectionString, _options,
                new()
                {
                    BatchSize = batchSize,
                    QueueCapacity = queueCapacity
                });
            _provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
            _worker = _provider.GetRequiredKeyedService<SqlServerDirectDispatcher>("store");

            if (startWorker)
            {
                await _worker.StartAsync(default);
            }
        }

        internal async Task Sql(string sql)
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await using var command = new SqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync();
        }

        public override RelayerInstrumentation Instrumentation => _provider!.GetRequiredService<RelayerInstrumentation>();

        public override Task<DispatchSession> OpenSessionAsync()
        {
            return Task.FromResult<DispatchSession>(
                new Session(_provider!.CreateAsyncScope(), connectionString));
        }

        public override async Task<Row[]> ReadRowsAsync()
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await using var command = new SqlCommand(
                $"SELECT id, attempts, last_error, claim_token, claim_expires_at FROM {Table} ORDER BY id", connection);
            await using var reader = await command.ExecuteReaderAsync();
            var rows = new List<Row>();

            while (await reader.ReadAsync())
            {
                rows.Add(new(new Guid((byte[])reader.GetValue(0), bigEndian: true), reader.GetInt32(1),
                        reader.IsDBNull(2) ? null : reader.GetString(2), !reader.IsDBNull(3), !reader.IsDBNull(4)));
            }

            return rows.ToArray();
        }

        public override async ValueTask RecoverAsync(OutboxRecord[] records, CancellationToken cancellationToken = default)
        {
            var rows = new List<BufferedOutboxMessage>();

            foreach (var record in records)
            {
                var row = new BufferedOutboxMessage();
                row.Copy(record, 1, unordered: true);
                rows.Add(row);
            }

            var batch = new OutboxDispatchBatch();
            batch.Take(rows, rows.Count);
            await _worker!.DispatchRecoveredAsync(batch, cancellationToken);
        }

        public override async Task StopAsync()
        {
            if (_worker is null)
            {
                return;
            }

            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await _worker.StopAsync(timeout.Token);
        }

        public override async ValueTask DisposeAsync()
        {
            transport.Release.TrySetResult();

            try
            {
                await StopAsync();
            }
            finally
            {
                try
                {
                    if (_provider is not null)
                    {
                        await _provider.DisposeAsync();
                    }
                }
                finally
                {
                    await using var connection = new SqlConnection(connectionString);
                    await connection.OpenAsync();
                    await using var drop = new SqlCommand($"DROP TABLE IF EXISTS {Table}", connection);
                    await drop.ExecuteNonQueryAsync();
                }
            }
        }
    }

    private sealed class Session(AsyncServiceScope scope, string connectionString) : DispatchSession
    {
        private readonly SqlServerOutbox _outbox = scope.ServiceProvider.GetRequiredService<SqlServerOutbox>();
        private DbTransaction? _transaction;

        public override async Task BeginTransactionAsync()
        {
            _transaction = await _outbox.BeginTransactionAsync(connectionString);
        }

        public override ValueTask EnlistAsync(OutboxRecord record)
        {
            return _outbox.EnlistAsync(record, default);
        }

        public override Task SaveAsync()
        {
            return Task.CompletedTask;
        }

        public override async Task CommitAsync()
        {
            await _transaction!.CommitAsync();
            await _transaction.DisposeAsync();
            _transaction = null;
        }

        public override async Task RollbackAsync()
        {
            await _transaction!.RollbackAsync();
            await _transaction.DisposeAsync();
            _transaction = null;
        }

        public override async ValueTask DisposeAsync()
        {
            try
            {
                if (_transaction is not null)
                {
                    await _transaction.DisposeAsync();
                }
            }
            finally
            {
                await scope.DisposeAsync();
            }
        }
    }
}
