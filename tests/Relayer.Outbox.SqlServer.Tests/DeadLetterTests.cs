using System.Data;
using System.Diagnostics.Metrics;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Relayer.Testing;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Outbox.SqlServer.Tests;

[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public sealed class DeadLetterTests(SqlServerFixture database)
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Peek_exposes_the_original_row_and_concurrent_redrive_restores_it_once(bool ordered)
    {
        var data = await Create();
        var created = DateTimeOffset.UtcNow;
        var failing = DateTimeOffset.UtcNow.AddMinutes(-5);
        await MakeDead(data, Id(1), ordered, created);
        var sequence = ordered ? await Scalar($"SELECT seq FROM {data.Table}") : 0;
        await using var provider = new ServiceCollection()
            .AddRelayerSqlServerDeadLetters("store", database.ConnectionString, data.Options)
            .BuildServiceProvider();
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("store");
        await Assert.That(manager.List().Single()).IsEqualTo(new DeadLetterSource("store", "store"));

        var message = (await manager.PeekAsync("store")).Messages.Single();
        var details = message.Features.GetRequired<SqlServerDeadLetterDetails>();
        await Assert.That(message.MessageId).IsEqualTo(Id(1).ToString("D"));
        await Assert.That(message.Body.ToArray()).IsEquivalentTo(new byte[] { 0, 255, 1 }, CollectionOrdering.Matching);
        await Assert.That(details.FailedAt).IsGreaterThan(failing);
        await Assert.That(details.Record.Id).IsEqualTo(Id(1));
        await Assert.That(details.Record.TransportName).IsEqualTo("events");
        await Assert.That(details.Record.MessageType).IsEqualTo("order.placed.v1");
        await Assert.That(details.Record.CreatedAt).IsEqualTo(created);
        await Assert.That(details.Record.Lane).IsEqualTo(ordered ? 0 : null);
        await Assert.That(details.Record.Attempts).IsEqualTo(1);
        await Assert.That(details.Record.LastError).IsEqualTo("broker failed");
        await Assert.That(details.Record.TenantId).IsEqualTo("tenant-é");
        await Assert.That(details.Record.Message.Destination).IsEqualTo("orders");
        await Assert.That(details.Record.Message.OrderingKey.ToString()).IsEqualTo("customer-é");
        await Assert.That(details.Record.Message.Headers.Length).IsEqualTo(3);

        await Assert.That(await manager.RedriveAsync("store", _ => false)).IsEqualTo(0);
        await Assert.That(async () => await manager.RedriveAsync("store", _ => throw new InvalidOperationException("filter"))).Throws<InvalidOperationException>();
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(1);

        var redrives = await Task.WhenAll(manager.RedriveAsync("store").AsTask(), Manager(data).RedriveAsync("store").AsTask());
        await Assert.That(redrives.Sum()).IsEqualTo(1);
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(0);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table} WHERE status = 'pending' AND attempts = 0 AND last_error IS NULL AND claim_token IS NULL")).IsEqualTo(1L);

        if (ordered)
        {
            await Assert.That(await Scalar($"SELECT seq FROM {data.Table}")).IsEqualTo(sequence);
        }

        var rows = new OutboxRecord[1];
        await Assert.That(await data.Store().ReadPendingAsync(new(ordered ? 0 : null, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(1);
        await Assert.That(rows[0].Id).IsEqualTo(Id(1));
        await Assert.That(rows[0].TenantId).IsEqualTo("tenant-é");
        await Assert.That(rows[0].Message.Headers.Length).IsEqualTo(3);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Row_parked_by_the_ordered_worker_is_redriven_before_or_purged_to_release_later_rows(bool purge)
    {
        var data = await Create();

        for (var i = 1; i <= 2; i++)
        {
            await data.Insert(Id(i), DateTimeOffset.UtcNow, 0, orderedHeaders: true);
        }

        var transport = new RecordingTransport { Failure = new InvalidOperationException("rejected") };
        using var worker = new SqlServerOrderedDispatcher(database.ConnectionString, new()
        {
            TablePrefix = data.Options.TablePrefix,
            Lanes = 1,
            MaxDispatchAttempts = 2,
            RetrySendFailure = static _ => false
        }, [transport], NullLogger<SqlServerOrderedDispatcher>.Instance);
        var manager = Manager(data);

        await worker.DispatchLaneAsync(0, default);
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(0);
        await worker.DispatchLaneAsync(0, default);
        var details = (await manager.PeekAsync("store")).Messages.Single().Features.GetRequired<SqlServerDeadLetterDetails>();
        await Assert.That(details.Record.Id).IsEqualTo(Id(1));
        await Assert.That(details.Record.Attempts).IsEqualTo(2);
        await Assert.That(details.Record.LastError).Contains("rejected");

        transport.Failure = null;
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(0);
        await Assert.That(purge ? await manager.PurgeAsync("store") : await manager.RedriveAsync("store")).IsEqualTo(1);
        await Assert.That(transport.Sent).IsEmpty();

        while (await worker.DispatchLaneAsync(0, default) != 0)
        {
        }

        await Assert.That(transport.Sent).IsEquivalentTo(purge ? [Id(2)] : new[] { Id(1), Id(2) }, CollectionOrdering.Matching);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(0L);
    }

    [Test]
    public async Task Calls_are_bounded_and_filtered_redrive_needs_a_bound_that_reaches_the_match()
    {
        var data = await Create();

        for (var i = 1; i <= 3; i++)
        {
            await MakeDead(data, Id(i), ordered: false);
        }

        var manager = Manager(data);
        var ids = new List<string?>();
        string? cursor = null;

        do
        {
            var page = await manager.PeekAsync("store", 1, cursor);
            await Assert.That(page.Messages.Count).IsLessThanOrEqualTo(1);
            ids.AddRange(page.Messages.Select(static message => message.MessageId));
            cursor = page.NextCursor;
        }
        while (cursor is not null);

        await Assert.That(ids).IsEquivalentTo(new string?[] { Id(1).ToString("D"), Id(2).ToString("D"), Id(3).ToString("D") }, CollectionOrdering.Matching);
        var scanned = 0;

        bool Match(DeadLetterMessage message)
        {
            scanned++;
            return message.MessageId == Id(2).ToString("D");
        }

        await Assert.That(await manager.RedriveAsync("store", Match, 1)).IsEqualTo(0);
        await Assert.That(scanned).IsEqualTo(1);
        await Assert.That(await manager.RedriveAsync("store", Match, 2)).IsEqualTo(1);
        await Assert.That(await manager.PurgeAsync("store", 1)).IsEqualTo(1);
        await Assert.That((await manager.PeekAsync("store")).Messages.Single().MessageId).IsEqualTo(Id(3).ToString("D"));
    }

    [Test]
    public async Task Redrive_from_a_cursor_reaches_one_message_beyond_the_row_limit_and_leaves_the_others()
    {
        var data = await Create();
        await MakeDead(data, Id(1), ordered: false);
        var manager = Manager(data);
        var dead = SqlServerOutboxSchema.DeadTable(data.Options);

        // Row 1001 is the first one that a redrive without a cursor cannot read.
        await data.Execute($"""
            INSERT INTO {dead} (id, lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
            SELECT 0x01900000000070008000 + CAST(number AS binary(6)), lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, attempts, last_error, tenant_id, failed_at
            FROM {dead} CROSS JOIN (SELECT TOP (1002) CAST(ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) + 1 AS int) AS number
                FROM sys.all_columns) AS copies
            """);
        var selected = Id(1002).ToString("D");
        var scanned = new List<string?>();

        bool Match(DeadLetterMessage message)
        {
            scanned.Add(message.MessageId);
            return message.MessageId == selected;
        }

        await Assert.That(await manager.RedriveAsync("store", Match, 1000)).IsEqualTo(0);
        await Assert.That(scanned.Count).IsEqualTo(1000);
        scanned.Clear();

        var before = await manager.PeekAsync("store", 1000);
        await Assert.That(before.NextCursor).IsEqualTo(Id(1000).ToString("D"));
        await Assert.That(await manager.RedriveFromAsync("store", before.NextCursor!, Match, 1000)).IsEqualTo(1);
        await Assert.That(scanned).IsEquivalentTo(new string?[] { Id(1001).ToString("D"), selected, Id(1003).ToString("D") }, CollectionOrdering.Matching);

        var after = await manager.PeekAsync("store", 1000);
        await Assert.That(after.Messages.Select(Describe)).IsEquivalentTo(before.Messages.Select(Describe), CollectionOrdering.Matching);
        var rest = await manager.PeekAsync("store", 1000, after.NextCursor);
        await Assert.That(rest.Messages.Select(static message => message.MessageId)).IsEquivalentTo(new string?[] { Id(1001).ToString("D"), Id(1003).ToString("D") }, CollectionOrdering.Matching);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table} WHERE id = 0x{Id(1002):N} AND status = 'pending' AND attempts = 0")).IsEqualTo(1L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(1L);

        // Without a filter, the bound counts from the cursor.
        await Assert.That(await manager.RedriveFromAsync("store", before.NextCursor!, maxMessages: 1)).IsEqualTo(1);
        await Assert.That((await manager.PeekAsync("store", 1000, before.NextCursor)).Messages.Single().MessageId).IsEqualTo(Id(1003).ToString("D"));

        static (string?, int, string?, DateTimeOffset) Describe(DeadLetterMessage message)
        {
            var details = message.Features.GetRequired<SqlServerDeadLetterDetails>();
            return (message.MessageId, details.Record.Attempts, details.Record.LastError, details.FailedAt);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Calls_skip_rows_that_another_transaction_has_locked(bool rowVersioning)
    {
        var connectionString = database.ConnectionString;

        if (rowVersioning)
        {
            var name = TestContext.Current!.Isolation.GetIsolatedName("versioned");
            await Execute(connectionString, $"CREATE DATABASE [{name}]");
            await Execute(connectionString, $"ALTER DATABASE [{name}] SET READ_COMMITTED_SNAPSHOT ON");
            connectionString = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = name }.ConnectionString;
        }

        var options = Options();
        await Execute(connectionString, SqlServerOutboxSchema.CreateScript(options));
        var dead = SqlServerOutboxSchema.DeadTable(options);

        for (var i = 1; i <= 2; i++)
        {
            await Execute(connectionString, $"""
                INSERT INTO {dead} (id, transport, destination, message_type, headers, body, created_at, attempts, failed_at)
                VALUES (0x{StoredId(Id(i))}, 'events', 'orders', 'order.placed.v1', 0x0100000000000000, 0x00, SYSUTCDATETIME(), 1, SYSUTCDATETIME())
                """);
        }

        var manager = new SqlServerDeadLetterManager("store", connectionString, options);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(timeout.Token);
        await using var owner = (SqlTransaction)await connection.BeginTransactionAsync(timeout.Token);

        await using (var update = new SqlCommand($"UPDATE {dead} SET attempts = 2 WHERE id = 0x{StoredId(Id(1))}", connection, owner))
        {
            await update.ExecuteNonQueryAsync(timeout.Token);
        }

        await Assert.That((await manager.PeekAsync("store", cancellationToken: timeout.Token)).Messages.Single().MessageId).IsEqualTo(Id(2).ToString("D"));
        await Assert.That(await manager.RedriveAsync("store", cancellationToken: timeout.Token)).IsEqualTo(1);
        await Assert.That(await manager.PurgeAsync("store", cancellationToken: timeout.Token)).IsEqualTo(0);
        await owner.RollbackAsync(timeout.Token);
        await Assert.That((await manager.PeekAsync("store", cancellationToken: timeout.Token)).Messages.Single().MessageId).IsEqualTo(Id(1).ToString("D"));
    }

    [Test]
    public async Task Missing_parked_row_fails_redrive_with_its_id_and_rolls_back_the_batch()
    {
        var data = await Create();
        await MakeDead(data, Id(1), ordered: false);
        await MakeDead(data, Id(2), ordered: true);
        await data.Execute($"DELETE FROM {data.Table}");
        var manager = Manager(data);

        var error = await Assert.That(async () => await manager.RedriveAsync("store")).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains(Id(2).ToString("D"));
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(2);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(0L);
        await Assert.That(await manager.PurgeAsync("store")).IsEqualTo(2);
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments("headers = 0x00")]
    [Arguments("destination = N' '")]
    public async Task Malformed_row_does_not_block_inspection_or_removal(string corruption)
    {
        var data = await Create();
        await MakeDead(data, Id(1), ordered: false);
        await MakeDead(data, Id(2), ordered: false);
        await data.Execute($"UPDATE {SqlServerOutboxSchema.DeadTable(data.Options)} SET {corruption} WHERE id = 0x{StoredId(Id(1))}");
        var manager = Manager(data);

        var messages = (await manager.PeekAsync("store")).Messages;
        await Assert.That(messages.Count).IsEqualTo(2);
        await Assert.That(messages[0].Body.Length).IsEqualTo(3);
        var record = messages[0].Features.GetRequired<SqlServerDeadLetterDetails>().Record;
        await Assert.That(record.Message.Destination).IsNull();
        await Assert.That(record.LastError).IsEqualTo("broker failed");
        await Assert.That(messages[1].Features.GetRequired<SqlServerDeadLetterDetails>().Record.Message.Destination).IsEqualTo("orders");
        await Assert.That(await manager.RedriveAsync("store", message => message.MessageId == Id(2).ToString("D"))).IsEqualTo(1);
        await Assert.That(await manager.PurgeAsync("store")).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Committed_changes_update_pending_and_outstanding_work(bool ordered)
    {
        var data = await Create();
        await MakeDead(data, Id(1), ordered);
        using var instrumentation = new RelayerInstrumentation();
        long pending = 0;
        using var listener = new MeterListener();
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref pending, value));
        listener.EnableMeasurementEvents(instrumentation.OutboxPending);
        var harness = new RelayerHarness();
        instrumentation.Observer = harness;
        var manager = new SqlServerDeadLetterManager("store", database.ConnectionString, data.Options, instrumentation);

        await Assert.That(await manager.RedriveAsync("store")).IsEqualTo(1);
        // An unordered row re-enters the table; a parked row never left it.
        await Assert.That(Interlocked.Read(ref pending)).IsEqualTo(ordered ? 0L : 1L);
        var idle = harness.WaitForIdleAsync();
        await Assert.That(idle.IsCompleted).IsFalse();
        // Stands for the dispatcher settling the redriven row.
        instrumentation.Observer.OutboxSettled(Id(1));
        await idle.WaitAsync(TimeSpan.FromSeconds(30));

        await data.Execute($"DELETE FROM {data.Table}");
        Interlocked.Exchange(ref pending, 0);
        await MakeDead(data, Id(2), ordered);
        await Assert.That(await manager.PurgeAsync("store")).IsEqualTo(1);
        await Assert.That(Interlocked.Read(ref pending)).IsEqualTo(ordered ? -1L : 0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(0L);
        await Assert.That(harness.WaitForIdleAsync().IsCompleted).IsTrue();
    }

    [Test]
    public async Task Documented_script_lists_rows_parked_before_the_worker_wrote_dead_copies()
    {
        var data = await Create();
        await MakeDead(data, Id(1), ordered: true);
        var dead = SqlServerOutboxSchema.DeadTable(data.Options);
        await data.Execute($"DELETE FROM {dead}");
        // Keep in step with "Rows parked by earlier versions" in website/docs/reference/sqlserver-store.md.
        await data.Execute($"""
            INSERT INTO {dead} (id, lane, ordering_key, transport, destination, message_type, headers, body,
                created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
            SELECT id, lane, ordering_key, transport, destination, message_type, headers, body,
                created_at, deliver_at, attempts, last_error, tenant_id, SYSUTCDATETIME()
            FROM {data.Table} AS parked
            WHERE status = 'parked' AND NOT EXISTS (SELECT 1 FROM {dead} AS dead WHERE dead.id = parked.id);
            """);
        var manager = Manager(data);
        await Assert.That((await manager.PeekAsync("store")).Messages.Single().MessageId).IsEqualTo(Id(1).ToString("D"));
        await Assert.That(await manager.RedriveAsync("store")).IsEqualTo(1);
    }

    [Test]
    public async Task Invalid_arguments_fail_before_connecting()
    {
        var manager = new SqlServerDeadLetterManager("store", "Server=unreachable.invalid", new());
        await Assert.That(async () => await manager.PeekAsync("other")).Throws<ArgumentException>();
        await Assert.That(async () => await manager.PeekAsync("store", cursor: "bad")).Throws<ArgumentException>();
        await Assert.That(async () => await manager.RedriveFromAsync("store", "bad")).Throws<ArgumentException>();
        await Assert.That(async () => await manager.RedriveFromAsync("store", null!)).Throws<ArgumentNullException>();
        await Assert.That(async () => await manager.RedriveAsync("store", maxMessages: 0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.PurgeAsync("store", 1001)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new ServiceCollection().AddRelayerSqlServerDeadLetters("store", "Server=x", new() { TablePrefix = new('p', 128) })).Throws<ArgumentException>();
    }

    private static SqlServerOutboxOptions Options()
    {
        return new()
        {
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("dead") + "_",
            MaxDispatchAttempts = 1
        };
    }

    private async Task<StoreData> Create()
    {
        var data = new StoreData(database, Options());
        await data.Create();
        return data;
    }

    private SqlServerDeadLetterManager Manager(StoreData data)
    {
        return new("store", database.ConnectionString, data.Options);
    }

    private static async Task MakeDead(StoreData data, Guid id, bool ordered, DateTimeOffset? created = null)
    {
        var now = DateTimeOffset.UtcNow;
        await data.Insert(id, created ?? now, ordered ? 0 : null);
        var store = data.Store();
        var claim = new OutboxClaim(id, Guid.NewGuid());
        await Assert.That(await store.TryClaimAsync(claim, now, now.AddMinutes(1), default)).IsTrue();
        await Assert.That(await store.RecordFailureAsync(claim, "broker failed", now, default)).IsTrue();
    }

    private async Task<long> Scalar(string sql)
    {
        await using var connection = new SqlConnection(database.ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static async Task Execute(string connectionString, string sql)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static string StoredId(Guid id)
    {
        return Convert.ToHexString(id.ToByteArray(bigEndian: true));
    }

    private static Guid Id(int number)
    {
        return Guid.Parse($"01900000-0000-7000-8000-{number:x12}");
    }

    private sealed class RecordingTransport : ITransport
    {
        internal Exception? Failure
        {
            get; set;
        }

        internal List<Guid> Sent
        {
            get;
        } = [];

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            if (Failure is not null)
            {
                return ValueTask.FromException(Failure);
            }

            Sent.Add(Guid.Parse(message.Headers.ToArray().Single(static header => header.Key == "ce_id").Value.ToString()));
            return ValueTask.CompletedTask;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return new(new TopologyReport([]));
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }
    }
}
