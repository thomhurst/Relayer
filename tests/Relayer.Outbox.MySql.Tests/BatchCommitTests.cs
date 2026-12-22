using MySqlConnector;
using Relayer.Transports;

namespace Relayer.Outbox.MySql.Tests;

public sealed class BatchCommitTests
{
    [Test]
    [Arguments(1, 0)]
    [Arguments(3, 1)]
    public async Task Claim_and_completion_commit_once_per_batch(int rows, int commits)
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var (claims, now) = await Insert(data, rows);
        // The store uses this session, so its counters show each explicit commit.
        await using var connection = await data.Source.OpenConnectionAsync();
        using var store = new MySqlOutboxStore(data.Source) { RecoveryConnection = connection };
        var claimed = new bool[rows];

        // A single row autocommits: an explicit transaction would add two round trips.
        var before = await ExplicitCommits(connection);
        await store.ClaimBatchAsync(claims, claimed, now, now.AddMinutes(5), default);
        await Assert.That(claimed).DoesNotContain(false);
        await Assert.That(await ExplicitCommits(connection) - before).IsEqualTo(commits);

        before = await ExplicitCommits(connection);
        await Assert.That(await store.CompleteBatchAsync(claims, now, default)).IsEqualTo((long)rows);
        await Assert.That(await ExplicitCommits(connection) - before).IsEqualTo(commits);
        await Assert.That(await Count(data, "TRUE")).IsEqualTo(0L);
    }

    [Test]
    public async Task Failed_completion_keeps_every_row_of_the_batch()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var (claims, now) = await Insert(data, 3);
        using var store = new MySqlOutboxStore(data.Source);
        await store.ClaimBatchAsync(claims, new bool[3], now, now.AddMinutes(5), default);
        await Fail(data, "DELETE", claims[2].MessageId);

        await Assert.That(async () => await store.CompleteBatchAsync(claims, now, default)).Throws<MySqlException>();
        await Assert.That(await Count(data, "claim_token IS NOT NULL")).IsEqualTo(3L);

        // The same claims complete once the database recovers.
        await data.Execute("DROP TRIGGER fail_mutation");
        await Assert.That(await store.CompleteBatchAsync(claims, now, default)).IsEqualTo(3L);
    }

    [Test]
    public async Task Failed_claim_leaves_every_row_of_the_batch_available()
    {
        await using var data = new MySqlFixture();
        await data.StartAsync();
        var (claims, now) = await Insert(data, 3);
        using var store = new MySqlOutboxStore(data.Source);
        var claimed = new bool[3];
        await Fail(data, "UPDATE", claims[2].MessageId);

        await Assert.That(async () => await store.ClaimBatchAsync(claims, claimed, now, now.AddMinutes(5), default)).Throws<MySqlException>();
        await Assert.That(claimed).DoesNotContain(true);
        await Assert.That(await Count(data, "claim_token IS NULL")).IsEqualTo(3L);
    }

    private static async Task<(OutboxClaim[] Claims, DateTimeOffset Now)> Insert(MySqlFixture data, int count)
    {
        var now = DateTimeOffset.UtcNow;
        var claims = new OutboxClaim[count];

        for (var i = 0; i < count; i++)
        {
            claims[i] = new(Guid.CreateVersion7(), Guid.NewGuid());
            await data.Insert(claims[i].MessageId, now);
        }

        return (claims, now);
    }

    private static Task Fail(MySqlFixture data, string operation, Guid id)
    {
        return data.Execute($"""
            CREATE TRIGGER fail_mutation BEFORE {operation} ON relayer_outbox FOR EACH ROW
            IF OLD.id = X'{Convert.ToHexString(id.ToByteArray(bigEndian: true))}' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'mutation failed'; END IF
            """);
    }

    private static async Task<long> Count(MySqlFixture data, string predicate)
    {
        await using var command = data.Source.CreateCommand($"SELECT COUNT(*) FROM relayer_outbox WHERE {predicate}");
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static async Task<int> ExplicitCommits(MySqlConnection connection)
    {
        await using var command = new MySqlCommand("SHOW SESSION STATUS LIKE 'Com_commit'", connection);
        await using var reader = await command.ExecuteReaderAsync();
        await reader.ReadAsync();
        return int.Parse(reader.GetString(1), System.Globalization.CultureInfo.InvariantCulture);
    }
}
