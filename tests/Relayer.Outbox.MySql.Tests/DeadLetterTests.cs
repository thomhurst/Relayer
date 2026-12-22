using System.Diagnostics.Metrics;
using System.Transactions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using Relayer.Testing;
using Relayer.Transports;
using TUnit.Assertions.Enums;
using static Relayer.Outbox.MySql.Tests.OrderedDispatchTests;

namespace Relayer.Outbox.MySql.Tests;

public sealed class DeadLetterTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Peek_exposes_the_original_row_and_concurrent_redrive_restores_it_once(bool ordered)
    {
        await using var data = await Create();
        var created = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero).AddMicroseconds(678901);
        var failing = DateTimeOffset.UtcNow.AddMinutes(-5);
        await MakeDead(data, Id(1), ordered, created);
        var sequence = ordered ? await Scalar(data, "SELECT seq FROM relayer_outbox") : 0;
        await using var provider = new ServiceCollection()
            .AddRelayerMySqlDeadLetters("store", data.Source, data.Options)
            .BuildServiceProvider();
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("store");
        await Assert.That(manager.List().Single()).IsEqualTo(new DeadLetterSource("store", "store"));

        var message = (await manager.PeekAsync("store")).Messages.Single();
        var details = message.Features.GetRequired<MySqlDeadLetterDetails>();
        await Assert.That(message.MessageId).IsEqualTo(Id(1).ToString("D"));
        await Assert.That(message.Body.ToArray()).IsEquivalentTo(new byte[] { 0, 1, 255 }, CollectionOrdering.Matching);
        await Assert.That(details.FailedAt).IsGreaterThan(failing);
        await Assert.That(details.FailedAt).IsLessThan(DateTimeOffset.UtcNow.AddMinutes(5));
        await Assert.That(details.Record.Id).IsEqualTo(Id(1));
        await Assert.That(details.Record.TransportName).IsEqualTo("events");
        await Assert.That(details.Record.MessageType).IsEqualTo("order;v=1");
        await Assert.That(details.Record.CreatedAt).IsEqualTo(created);
        await Assert.That(details.Record.Lane).IsEqualTo(ordered ? 0 : null);
        await Assert.That(details.Record.Attempts).IsEqualTo(1);
        await Assert.That(details.Record.LastError).IsEqualTo("broker failed");
        await Assert.That(details.Record.TenantId).IsEqualTo("tenant-é");
        await Assert.That(details.Record.Message.Destination).IsEqualTo("orders");
        await Assert.That(details.Record.Message.DeliverAt).IsEqualTo(created);
        await Assert.That(details.Record.Message.OrderingKey.ToString()).IsEqualTo("customer-é");
        await Assert.That(details.Record.Message.Headers.Length).IsEqualTo(3);

        await Assert.That(await manager.RedriveAsync("store", _ => false)).IsEqualTo(0);
        await Assert.That(async () => await manager.RedriveAsync("store", _ => throw new InvalidOperationException("filter"))).Throws<InvalidOperationException>();
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(1);

        var redrives = await Task.WhenAll(manager.RedriveAsync("store").AsTask(), Manager(data).RedriveAsync("store").AsTask());
        await Assert.That(redrives.Sum()).IsEqualTo(1);
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(0);
        await Assert.That(await Scalar(data, "SELECT COUNT(*) FROM relayer_outbox WHERE status = 'pending' AND attempts = 0 AND last_error IS NULL AND claim_token IS NULL")).IsEqualTo(1L);

        if (ordered)
        {
            await Assert.That(await Scalar(data, "SELECT seq FROM relayer_outbox")).IsEqualTo(sequence);
        }

        var rows = new OutboxRecord[1];
        using var store = new MySqlOutboxStore(data.Source);
        await Assert.That(await store.ReadPendingAsync(new(ordered ? 0 : null, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(1);
        await Assert.That(rows[0].Id).IsEqualTo(Id(1));
        await Assert.That(rows[0].CreatedAt).IsEqualTo(created);
        await Assert.That(rows[0].TenantId).IsEqualTo("tenant-é");
        await Assert.That(rows[0].Message.Headers.Length).IsEqualTo(3);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Row_parked_by_the_ordered_worker_is_redriven_before_or_purged_to_release_later_rows(bool purge)
    {
        await using var data = await Create();
        // The failed row has the higher ID, so only its sequence can put it first.
        await Insert(data, Id(2));
        await Insert(data, Id(1));
        await data.Execute($"UPDATE relayer_outbox SET transport = 'missing' WHERE id = {Stored(Id(2))}");
        var transport = new RecordingTransport();
        using var worker = Worker(data.Source, transport, maxAttempts: 2);
        var manager = Manager(data);

        await worker.DispatchLaneAsync(0, default);
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(0);
        await worker.DispatchLaneAsync(0, default);
        var details = (await manager.PeekAsync("store")).Messages.Single().Features.GetRequired<MySqlDeadLetterDetails>();
        await Assert.That(details.Record.Id).IsEqualTo(Id(2));
        await Assert.That(details.Record.Attempts).IsEqualTo(2);
        await Assert.That(details.Record.LastError).Contains("missing");

        await data.Execute("UPDATE relayer_outbox SET transport = 'events'");
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(0);
        await Assert.That(purge ? await manager.PurgeAsync("store") : await manager.RedriveAsync("store")).IsEqualTo(1);
        await Assert.That(transport.Ids).IsEmpty();

        while (await worker.DispatchLaneAsync(0, default) != 0)
        {
        }

        await Assert.That(transport.Ids).IsEquivalentTo(purge ? [Id(1)] : new[] { Id(2), Id(1) }, CollectionOrdering.Matching);
        await Assert.That(await Scalar(data, "SELECT COUNT(*) FROM relayer_outbox")).IsEqualTo(0L);
    }

    [Test]
    public async Task Row_parked_again_after_a_manual_repair_shows_its_latest_failure()
    {
        await using var data = await Create();
        await Insert(data, Id(1));
        using var worker = Worker(data.Source, new RecordingTransport(), maxAttempts: 1);
        var manager = Manager(data);

        foreach (var transport in new[] { "first", "second" })
        {
            await data.Execute($"UPDATE relayer_outbox SET status = 'pending', attempts = 0, transport = '{transport}'");
            await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);
            var record = (await manager.PeekAsync("store")).Messages.Single().Features.GetRequired<MySqlDeadLetterDetails>().Record;
            await Assert.That(record.TransportName).IsEqualTo(transport);
            await Assert.That(record.LastError).Contains(transport);
            await Assert.That(record.Attempts).IsEqualTo(1);
        }
    }

    [Test]
    public async Task Ordered_worker_does_not_park_a_row_that_it_cannot_copy()
    {
        await using var data = await Create();
        await Insert(data, Id(1));
        await data.Execute("UPDATE relayer_outbox SET transport = 'missing'; DROP TABLE relayer_dead");
        using var worker = Worker(data.Source, new RecordingTransport(), maxAttempts: 1);

        await Assert.That(async () => await worker.DispatchLaneAsync(0, default)).Throws<MySqlException>();
        await Assert.That(await Scalar(data, "SELECT COUNT(*) FROM relayer_outbox WHERE status = 'pending' AND attempts = 0 AND last_error IS NULL")).IsEqualTo(1L);
    }

    [Test]
    public async Task Calls_are_bounded_and_filtered_redrive_needs_a_bound_that_reaches_the_match()
    {
        await using var data = await Create();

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
        await using var data = await Create();
        await MakeDead(data, Id(1), ordered: false);
        var manager = Manager(data);

        // Row 1001 is the first one that a redrive without a cursor cannot read.
        await data.Execute($"""
            INSERT INTO relayer_dead (id, lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
            WITH RECURSIVE digits (digit) AS (SELECT 0 UNION ALL SELECT digit + 1 FROM digits WHERE digit < 31),
                copies (number) AS (SELECT high.digit * 32 + low.digit FROM digits AS high CROSS JOIN digits AS low)
            SELECT UNHEX(CONCAT('01900000000070008000', LPAD(HEX(number), 12, '0'))), lane, ordering_key, transport, destination, message_type, headers, body, created_at, deliver_at, attempts, last_error, tenant_id, failed_at
            FROM relayer_dead CROSS JOIN copies WHERE id = {Stored(Id(1))} AND number BETWEEN 2 AND 1003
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
        await Assert.That(await Scalar(data, $"SELECT COUNT(*) FROM relayer_outbox WHERE id = {Stored(Id(1002))} AND status = 'pending' AND attempts = 0")).IsEqualTo(1L);
        await Assert.That(await Scalar(data, "SELECT COUNT(*) FROM relayer_outbox")).IsEqualTo(1L);

        // Without a filter, the bound counts from the cursor.
        await Assert.That(await manager.RedriveFromAsync("store", before.NextCursor!, maxMessages: 1)).IsEqualTo(1);
        await Assert.That((await manager.PeekAsync("store", 1000, before.NextCursor)).Messages.Single().MessageId).IsEqualTo(Id(1003).ToString("D"));

        static (string?, int, string?, DateTimeOffset) Describe(DeadLetterMessage message)
        {
            var details = message.Features.GetRequired<MySqlDeadLetterDetails>();
            return (message.MessageId, details.Record.Attempts, details.Record.LastError, details.FailedAt);
        }
    }

    [Test]
    public async Task Changes_skip_rows_that_another_transaction_has_locked_and_peek_does_not_wait()
    {
        await using var data = await Create();
        await MakeDead(data, Id(1), ordered: false);
        await MakeDead(data, Id(2), ordered: false);
        var manager = Manager(data);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var connection = await data.Source.OpenConnectionAsync(timeout.Token);
        await using var owner = await connection.BeginTransactionAsync(timeout.Token);

        await using (var update = new MySqlCommand($"UPDATE relayer_dead SET attempts = 9 WHERE id = {Stored(Id(1))}", connection, owner))
        {
            await update.ExecuteNonQueryAsync(timeout.Token);
        }

        var peeked = (await manager.PeekAsync("store", cancellationToken: timeout.Token)).Messages;
        await Assert.That(peeked.Count).IsEqualTo(2);
        await Assert.That(peeked[0].Features.GetRequired<MySqlDeadLetterDetails>().Record.Attempts).IsEqualTo(1);
        await Assert.That(await manager.RedriveAsync("store", cancellationToken: timeout.Token)).IsEqualTo(1);
        await Assert.That(await manager.PurgeAsync("store", cancellationToken: timeout.Token)).IsEqualTo(0);
        await owner.RollbackAsync(timeout.Token);
        await Assert.That((await manager.PeekAsync("store", cancellationToken: timeout.Token)).Messages.Single().MessageId).IsEqualTo(Id(1).ToString("D"));
    }

    [Test]
    public async Task Missing_parked_row_fails_redrive_with_its_id_and_rolls_back_the_batch()
    {
        await using var data = await Create();
        await MakeDead(data, Id(1), ordered: false);
        await MakeDead(data, Id(2), ordered: true);
        await data.Execute("DELETE FROM relayer_outbox");
        var manager = Manager(data);

        var error = await Assert.That(async () => await manager.RedriveAsync("store")).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains(Id(2).ToString("D"));
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(2);
        await Assert.That(await Scalar(data, "SELECT COUNT(*) FROM relayer_outbox")).IsEqualTo(0L);
        await Assert.That(await manager.PurgeAsync("store")).IsEqualTo(2);
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments("headers = X'00'")]
    [Arguments("destination = ' '")]
    public async Task Malformed_row_does_not_block_inspection_or_removal(string corruption)
    {
        await using var data = await Create();
        await MakeDead(data, Id(1), ordered: false);
        await MakeDead(data, Id(2), ordered: false);
        await data.Execute($"UPDATE relayer_dead SET {corruption} WHERE id = {Stored(Id(1))}");
        var manager = Manager(data);

        var messages = (await manager.PeekAsync("store")).Messages;
        await Assert.That(messages.Count).IsEqualTo(2);
        await Assert.That(messages[0].Body.Length).IsEqualTo(3);
        var record = messages[0].Features.GetRequired<MySqlDeadLetterDetails>().Record;
        await Assert.That(record.Message.Destination).IsNull();
        await Assert.That(record.LastError).IsEqualTo("broker failed");
        await Assert.That(messages[1].Features.GetRequired<MySqlDeadLetterDetails>().Record.Message.Destination).IsEqualTo("orders");
        await Assert.That(await manager.RedriveAsync("store", message => message.MessageId == Id(2).ToString("D"))).IsEqualTo(1);
        await Assert.That(await manager.PurgeAsync("store")).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Committed_changes_update_pending_and_outstanding_work(bool ordered)
    {
        await using var data = await Create();
        await MakeDead(data, Id(1), ordered);
        using var instrumentation = new RelayerInstrumentation();
        long pending = 0;
        using var listener = new MeterListener();
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref pending, value));
        listener.EnableMeasurementEvents(instrumentation.OutboxPending);
        var harness = new RelayerHarness();
        instrumentation.Observer = harness;
        var manager = new MySqlDeadLetterManager("store", data.Source, data.Options, instrumentation);

        await Assert.That(await manager.RedriveAsync("store")).IsEqualTo(1);
        // An unordered row re-enters the table; a parked row never left it.
        await Assert.That(Interlocked.Read(ref pending)).IsEqualTo(ordered ? 0L : 1L);
        var idle = harness.WaitForIdleAsync();
        await Assert.That(idle.IsCompleted).IsFalse();
        // Stands for the dispatcher settling the redriven row.
        instrumentation.Observer.OutboxSettled(Id(1));
        await idle.WaitAsync(TimeSpan.FromSeconds(30));

        await data.Execute("DELETE FROM relayer_outbox");
        Interlocked.Exchange(ref pending, 0);
        await MakeDead(data, Id(2), ordered);
        await Assert.That(await manager.PurgeAsync("store")).IsEqualTo(1);
        await Assert.That(Interlocked.Read(ref pending)).IsEqualTo(ordered ? -1L : 0L);
        await Assert.That(await Scalar(data, "SELECT COUNT(*) FROM relayer_outbox")).IsEqualTo(0L);
        await Assert.That(harness.WaitForIdleAsync().IsCompleted).IsTrue();
    }

    [Test]
    public async Task Documented_script_lists_rows_parked_before_the_worker_wrote_dead_copies()
    {
        await using var data = await Create();
        await MakeDead(data, Id(1), ordered: true);
        await data.Execute("DELETE FROM relayer_dead");
        // Keep in step with "Rows parked by earlier versions" in website/docs/reference/mysql-store.md.
        await data.Execute("""
            INSERT INTO relayer_dead (id, lane, ordering_key, transport, destination, message_type, headers, body,
                created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
            SELECT id, lane, ordering_key, transport, destination, message_type, headers, body,
                created_at, deliver_at, attempts, last_error, tenant_id, UTC_TIMESTAMP(6)
            FROM relayer_outbox AS parked
            WHERE status = 'parked' AND NOT EXISTS (SELECT 1 FROM relayer_dead AS dead WHERE dead.id = parked.id);
            """);
        var manager = Manager(data);
        await Assert.That((await manager.PeekAsync("store")).Messages.Single().MessageId).IsEqualTo(Id(1).ToString("D"));
        await Assert.That(await manager.RedriveAsync("store")).IsEqualTo(1);
    }

    [Test]
    public async Task Documented_permissions_let_the_worker_park_and_the_manager_redrive_and_purge()
    {
        await using var data = await Create();
        await Insert(data, Id(1));
        await data.Execute("UPDATE relayer_outbox SET transport = 'missing'");
        await MakeDead(data, Id(2), ordered: false);
        // Keep in step with the permissions in website/docs/reference/mysql-store.md.
        await using var workerSource = await Restricted(data, "SELECT, INSERT, DELETE", "SELECT, UPDATE, DELETE");
        await data.Execute($"GRANT SELECT, INSERT, UPDATE, DELETE ON relayer_leases TO '{User(workerSource)}'");
        await using var managerSource = await Restricted(data, "SELECT, DELETE", "SELECT, INSERT, UPDATE, DELETE");

        using var worker = Worker(workerSource, new RecordingTransport(), maxAttempts: 1);
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);

        var manager = new MySqlDeadLetterManager("store", managerSource, data.Options);
        await Assert.That((await manager.PeekAsync("store")).Messages.Count).IsEqualTo(2);
        await Assert.That(await manager.RedriveAsync("store")).IsEqualTo(2);
        await Assert.That(await worker.DispatchLaneAsync(0, default)).IsEqualTo(1);
        await Assert.That(await manager.PurgeAsync("store")).IsEqualTo(1);
    }

    [Test]
    public async Task Invalid_arguments_and_ambient_transactions_fail_before_connecting()
    {
        await using var source = new MySqlDataSource("Server=unreachable.invalid");
        var manager = new MySqlDeadLetterManager("store", source, new());
        await Assert.That(async () => await manager.PeekAsync("other")).Throws<ArgumentException>();
        await Assert.That(async () => await manager.PeekAsync("store", cursor: "bad")).Throws<ArgumentException>();
        await Assert.That(async () => await manager.RedriveFromAsync("store", "bad")).Throws<ArgumentException>();
        await Assert.That(async () => await manager.RedriveFromAsync("store", null!)).Throws<ArgumentNullException>();
        await Assert.That(async () => await manager.RedriveAsync("store", maxMessages: 0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.PurgeAsync("store", 1001)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new ServiceCollection().AddRelayerMySqlDeadLetters("store", source, new() { TablePrefix = new('p', 53) })).Throws<ArgumentException>();

        using var ambient = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
        await Assert.That(async () => await manager.PeekAsync("store")).Throws<InvalidOperationException>();
        await Assert.That(async () => await manager.PurgeAsync("store")).Throws<InvalidOperationException>();
    }

    private static async Task<MySqlFixture> Create()
    {
        var data = new MySqlFixture();
        await data.StartAsync();
        return data;
    }

    private static MySqlDeadLetterManager Manager(MySqlFixture data)
    {
        return new("store", data.Source, data.Options);
    }

    private static MySqlOrderedDispatcher Worker(MySqlDataSource source, RecordingTransport transport, int maxAttempts)
    {
        return new(source, new()
        {
            Lanes = 1,
            MaxDispatchAttempts = maxAttempts
        }, [transport], NullLogger<MySqlOrderedDispatcher>.Instance);
    }

    private static async Task MakeDead(MySqlFixture data, Guid id, bool ordered, DateTimeOffset? created = null)
    {
        var now = DateTimeOffset.UtcNow;
        await data.Insert(id, created ?? now, ordered ? 0 : null, deliverAt: created);
        using var store = new MySqlOutboxStore(data.Source, new()
        {
            MaxDispatchAttempts = 1
        });
        var claim = new OutboxClaim(id, Guid.NewGuid());
        await Assert.That(await store.TryClaimAsync(claim, now, now.AddMinutes(1), default)).IsTrue();
        await Assert.That(await store.RecordFailureAsync(claim, "broker failed", now, default)).IsTrue();
    }

    private static async Task<MySqlDataSource> Restricted(MySqlFixture data, string dead, string outbox)
    {
        var user = "relayer_" + Guid.NewGuid().ToString("N")[..16];
        await data.Execute($"""
            CREATE USER '{user}' IDENTIFIED BY 'relayer-test';
            GRANT {dead} ON relayer_dead TO '{user}';
            GRANT {outbox} ON relayer_outbox TO '{user}';
            """);
        return new(new MySqlConnectionStringBuilder(data.Source.ConnectionString)
        {
            UserID = user,
            Password = "relayer-test",
            AllowPublicKeyRetrieval = true
        }.ConnectionString);
    }

    private static string User(MySqlDataSource source)
    {
        return new MySqlConnectionStringBuilder(source.ConnectionString).UserID;
    }

    private static string Stored(Guid id)
    {
        return $"X'{id:N}'";
    }
}
