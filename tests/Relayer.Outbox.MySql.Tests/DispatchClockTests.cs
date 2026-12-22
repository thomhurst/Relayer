using Microsoft.Extensions.Logging;
using Relayer.Tests;
using Relayer.Transports;
using Transport = Relayer.TestFixtures.OutboxDirectDispatchContractTests.RecordingTransport;

namespace Relayer.Outbox.MySql.Tests;

public sealed class DispatchClockTests
{
    [Test]
    public async Task Claims_that_expire_before_the_send_are_logged_and_stay_pending()
    {
        await using var database = new MySqlFixture();
        await database.StartAsync();
        var buffered = new List<BufferedOutboxMessage>();

        for (var i = 0; i < 2; i++)
        {
            var created = DateTimeOffset.UtcNow;
            var record = new OutboxRecord(Guid.CreateVersion7(), "events", "order;v=1", new("orders", new byte[] { 1 }), created);
            await database.Insert(record.Id, created);
            var row = new BufferedOutboxMessage();
            row.Copy(record, 1, unordered: true);
            buffered.Add(row);
        }

        var transport = new Transport();
        using var logs = new LogCapture();
        using var loggers = LoggerFactory.Create(logging => logging.AddProvider(logs));
        // The shortest valid claim always expires during the database round trip that acquires it.
        using var worker = new MySqlDirectDispatcher(database.Source, database.Options,
            new()
            {
                ClaimDuration = TimeSpan.FromMicroseconds(1)
            },
            [transport], loggers.CreateLogger<MySqlDirectDispatcher>());

        worker.Committed(buffered, buffered.Count);
        await worker.DispatchQueuedAsync(default);

        await Assert.That(transport.Calls.Count).IsEqualTo(0);
        await using var count = database.Source.CreateCommand(
            "SELECT COUNT(*) FROM relayer_outbox WHERE status = 'pending' AND attempts = 0 AND last_error IS NULL AND claim_token IS NOT NULL");
        await Assert.That((long)(await count.ExecuteScalarAsync())!).IsEqualTo(2L);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var entry = await logs.NextAsync("ClaimExpired", timeout.Token);
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Warning);
        await Assert.That(entry.Message).StartsWith("Direct outbox claims expired before sending 2 rows.");
    }
}
