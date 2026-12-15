using System.Transactions;
using MySqlConnector;
using Relayer.Tool;
using Relayer.Transports;

namespace Relayer.Outbox.MySql.Tests;

public sealed class MessageLookupTests
{
    [Test]
    public async Task Reports_all_durable_states_and_receipts_without_mutating_rows()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        // DATETIME(6) stores microseconds.
        var now = new DateTimeOffset(DateTimeOffset.UtcNow.Ticks / 10 * 10, TimeSpan.Zero);
        Guid pending = Guid.NewGuid(), scheduled = Guid.NewGuid(), claimed = Guid.NewGuid(), parked = Guid.NewGuid(),
            follower = Guid.NewGuid(), otherKey = Guid.NewGuid(), dead = Guid.NewGuid(), deadOrdered = Guid.NewGuid(), handled = Guid.NewGuid();
        await data.Insert(pending, now, lane: 2);
        await data.Insert(scheduled, now, lane: 2, deliverAt: now.AddHours(1));
        await data.Insert(claimed, now, expires: now.AddHours(1));
        await data.Insert(parked, now, lane: 2, status: "parked");
        await data.Insert(follower, now, lane: 2);
        await data.Insert(otherKey, now, lane: 2);
        await data.Insert(dead, now);
        await data.Insert(deadOrdered, now, lane: 2);
        await data.Execute($"""
            INSERT INTO relayer_dead (id, lane, transport, destination, message_type, headers, body, created_at, attempts, last_error, failed_at)
            SELECT id, lane, transport, destination, message_type, headers, body, created_at, 10, 'poison', UTC_TIMESTAMP(6)
            FROM relayer_outbox WHERE id IN ({Stored(dead)}, {Stored(deadOrdered)}, {Stored(parked)});
            DELETE FROM relayer_outbox WHERE id IN ({Stored(dead)}, {Stored(deadOrdered)});
            UPDATE relayer_outbox SET attempts = 3, last_error = 'retry' WHERE id = {Stored(claimed)};
            UPDATE relayer_outbox SET ordering_key = 'customer-é ' WHERE id = {Stored(otherKey)};
            INSERT INTO relayer_leases VALUES ('lane:2', 'worker', TIMESTAMPADD(HOUR, 1, UTC_TIMESTAMP(6)));
            INSERT INTO relayer_inbox (consumer, message_id) VALUES ('consumer-é', {Stored(handled)}), ('consumer-a', {Stored(handled)}), ('consumer-a', {Stored(pending)});
            """);
        var before = await Contents(data);
        var lookup = new MySqlMessageLookup(data.Source, data.Options);

        var ready = await lookup.FindAsync(pending);
        await Assert.That(ready.State).IsEqualTo("pending");
        await Assert.That(ready.Destination).IsEqualTo("orders");
        await Assert.That(ready.EarlierRows).IsEqualTo(0L);
        await Assert.That(ready.InboxReceipts.Single().Consumer).IsEqualTo("consumer-a");
        var future = await lookup.FindAsync(scheduled);
        await Assert.That(future.State).IsEqualTo("scheduled");
        await Assert.That(future.DeliverAt).IsEqualTo(now.AddHours(1));
        await Assert.That(future.Lane).IsEqualTo(2);
        await Assert.That(future.LaneOwner).IsEqualTo("worker");
        await Assert.That(future.LaneExpiresAt!.Value).IsGreaterThan(now);
        await Assert.That(future.EarlierRows).IsEqualTo(1L);
        var active = await lookup.FindAsync(claimed);
        await Assert.That(active.State).IsEqualTo("claimed");
        await Assert.That(Convert.ToHexString(active.ClaimToken!.Value.ToByteArray(bigEndian: true)))
            .IsEqualTo(await Text(data, $"SELECT HEX(claim_token) FROM relayer_outbox WHERE id = {Stored(claimed)}"));
        await Assert.That(active.ClaimExpiresAt).IsEqualTo(now.AddHours(1));
        await Assert.That(active.Attempts).IsEqualTo(3);
        await Assert.That(active.LastError).IsEqualTo("retry");
        await Assert.That(active.Lane).IsNull();
        await Assert.That((await lookup.FindAsync(parked)).State).IsEqualTo("parked");
        await Assert.That((await lookup.FindAsync(follower)).State).IsEqualTo("parked");
        // The table's collation ignores trailing spaces, but the ordered worker treats these keys as different.
        await Assert.That((await lookup.FindAsync(otherKey)).State).IsEqualTo("pending");
        var failed = await lookup.FindAsync(dead);
        await Assert.That(failed.State).IsEqualTo("dead");
        await Assert.That(failed.Attempts).IsEqualTo(10);
        await Assert.That(failed.LastError).IsEqualTo("poison");
        await Assert.That(failed.FailedAt!.Value).IsGreaterThan(now.AddMinutes(-5));
        var failedOrdered = await lookup.FindAsync(deadOrdered);
        await Assert.That(failedOrdered.LaneOwner).IsEqualTo("worker");
        await Assert.That(failedOrdered.EarlierRows).IsNull();
        var missing = await lookup.FindAsync(handled);
        await Assert.That(missing.State).IsEqualTo("not present");
        await Assert.That(string.Join(",", missing.InboxReceipts.Select(receipt => receipt.Consumer))).IsEqualTo("consumer-a,consumer-é");
        await Assert.That(missing.InboxReceipts[0].ProcessedAt).IsGreaterThan(now.AddMinutes(-5));

        await Assert.That(await Contents(data)).IsEqualTo(before);
        await data.Execute($"UPDATE relayer_outbox SET claim_expires_at = TIMESTAMPADD(HOUR, -1, UTC_TIMESTAMP(6)) WHERE id = {Stored(claimed)}");
        await Assert.That((await lookup.FindAsync(claimed)).State).IsEqualTo("pending");
    }

    [Test]
    public async Task Moves_between_the_outbox_and_dead_tables_never_hide_the_message()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var id = Guid.NewGuid();
        await data.Insert(id, DateTimeOffset.UtcNow);
        var manager = new MySqlDeadLetterManager("store", data.Source, data.Options);
        var lookup = new MySqlMessageLookup(data.Source, data.Options);
        using var stop = new CancellationTokenSource();

        var moves = Task.Run(async () =>
        {
            using var store = new MySqlOutboxStore(data.Source, new()
            {
                MaxDispatchAttempts = 1
            });

            while (!stop.IsCancellationRequested)
            {
                var now = DateTimeOffset.UtcNow;
                var claim = new OutboxClaim(id, Guid.NewGuid());
                await Assert.That(await store.TryClaimAsync(claim, now, now.AddMinutes(1), default)).IsTrue();
                await Assert.That(await store.RecordFailureAsync(claim, "broker failed", now, default)).IsTrue();
                await Assert.That(await manager.RedriveAsync("store")).IsEqualTo(1);
            }
        });
        var states = new HashSet<string>();

        try
        {
            for (var i = 0; i < 500 || (states.Count < 2 && i < 5000); i++)
            {
                states.Add((await lookup.FindAsync(id)).State);
            }
        }
        finally
        {
            await stop.CancelAsync();
            await moves;
        }

        await Assert.That(states).DoesNotContain("not present");
        await Assert.That(states).Contains("dead");
    }

    [Test]
    public async Task Send_or_handler_in_progress_does_not_delay_a_lookup()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var sending = Guid.NewGuid();
        await data.Insert(sending, DateTimeOffset.UtcNow, lane: 0);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        // The locks that an ordered worker and a consumer hold while they send and handle.
        await using var connection = await data.Source.OpenConnectionAsync(timeout.Token);
        await using var worker = await connection.BeginTransactionAsync(timeout.Token);

        await using (var command = new MySqlCommand($"""
            INSERT INTO relayer_leases VALUES ('lane:0', 'worker', TIMESTAMPADD(MINUTE, 1, UTC_TIMESTAMP(6)));
            INSERT INTO relayer_inbox (consumer, message_id) VALUES ('consumer', {Stored(sending)});
            DELETE FROM relayer_outbox WHERE id = {Stored(sending)};
            """, connection, worker))
        {
            await command.ExecuteNonQueryAsync(timeout.Token);
        }

        var found = await new MySqlMessageLookup(data.Source, data.Options).FindAsync(sending, timeout.Token);
        await Assert.That(found.State).IsEqualTo("pending");
        await Assert.That(found.InboxReceipts).IsEmpty();
    }

    [Test]
    public async Task Command_locates_a_message_and_reports_a_missing_schema()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var id = Guid.NewGuid();
        await data.Insert(id, DateTimeOffset.UtcNow, lane: 3, deliverAt: DateTimeOffset.UtcNow.AddHours(1));

        var found = await Run(data.Source.ConnectionString, "--id", id.ToString());
        await Assert.That(found.Error).IsEmpty();
        await Assert.That(found.Exit).IsEqualTo(0);
        await Assert.That(found.Output).Contains("State: scheduled");
        await Assert.That(found.Output).Contains("Destination: orders");
        await Assert.That(found.Output).Contains("Lane: 3;");

        var missing = await Run(data.Source.ConnectionString, "--id", id.ToString(), "--prefix", "absent_");
        await Assert.That(missing.Exit).IsEqualTo(1);
        await Assert.That(missing.Error).Contains("MySQL lookup failed.");
    }

    [Test]
    public async Task Invalid_calls_fail_before_connecting()
    {
        await using var source = new MySqlDataSource("Server=unreachable.invalid");
        var lookup = new MySqlMessageLookup(source);
        await Assert.That(async () => await lookup.FindAsync(Guid.Empty)).Throws<ArgumentException>();
        using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
        await Assert.That(async () => await lookup.FindAsync(Guid.NewGuid())).Throws<InvalidOperationException>();
    }

    private static async Task<(int Exit, string Output, string Error)> Run(string connectionString, params string[] options)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var exit = await RelayerCommand.RunAsync(["message", "locate", "--provider", "mysql", .. options], output, error,
            name => name == "RELAYER_MYSQL_CONNECTION_STRING" ? connectionString : null);
        return (exit, output.ToString(), error.ToString());
    }

    // Aggregate order is unspecified, so combine the row hashes with XOR.
    private static async Task<string> Contents(MySqlFixture data)
    {
        return await Text(data, """
            SELECT CAST(CONCAT_WS('/',
                (SELECT CONCAT(COUNT(*), ':', BIT_XOR(CRC32(CONCAT_WS('|', HEX(id), seq, status, attempts, last_error, HEX(claim_token), claim_expires_at, deliver_at)))) FROM relayer_outbox),
                (SELECT CONCAT(COUNT(*), ':', BIT_XOR(CRC32(CONCAT_WS('|', HEX(id), attempts, last_error, failed_at)))) FROM relayer_dead),
                (SELECT CONCAT(COUNT(*), ':', BIT_XOR(CRC32(CONCAT_WS('|', name, owner, expires_at)))) FROM relayer_leases),
                (SELECT CONCAT(COUNT(*), ':', BIT_XOR(CRC32(CONCAT_WS('|', HEX(consumer), HEX(message_id), processed_at)))) FROM relayer_inbox)) AS CHAR)
            """);
    }

    private static async Task<string> Text(MySqlFixture data, string sql)
    {
        await using var command = data.Source.CreateCommand(sql);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    private static string Stored(Guid id)
    {
        return $"X'{id:N}'";
    }
}
