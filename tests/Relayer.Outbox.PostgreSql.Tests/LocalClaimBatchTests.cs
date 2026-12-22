using System.Collections.Concurrent;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Relayer.Transports;
using static Relayer.Outbox.PostgreSql.Tests.LocalTransportTests;

namespace Relayer.Outbox.PostgreSql.Tests;

[ClassDataSource<PostgreSqlLocalSessionFixture>(Shared = SharedType.PerTestSession)]
public class LocalClaimBatchTests(PostgreSqlLocalSessionFixture server)
{
    [Test]
    public async Task Backlog_fills_every_slot_with_one_claim_statement()
    {
        const int Concurrency = 8;
        await using var database = server.CreateDatabase();
        await using var harness = await Harness.StartAsync(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var full = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var otherSettled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var active = 0;
        var peak = 0;
        harness.Register(Concurrency, async (_, token) =>
        {
            var running = Interlocked.Increment(ref active);
            InterlockedMax(ref peak, running);

            if (running == Concurrency)
            {
                full.TrySetResult();
            }

            await release.Task.WaitAsync(token);
            Interlocked.Decrement(ref active);
        });
        harness.RegisterOther(otherSettled);
        await harness.Worker.StartAsync(deadline.Token);

        try
        {
            for (byte value = 0; value < Concurrency + 3; value++)
            {
                await harness.InsertAsync("work", value);
            }

            await harness.InsertAsync("work-other", 100);
            await harness.CommitPendingAsync();

            await full.Task.WaitAsync(deadline.Token);
            // The full queue does not hold up the other destination in the same commit.
            await otherSettled.Task.WaitAsync(deadline.Token);

            await Assert.That(await harness.ClaimStatementsAsync()).IsEquivalentTo([8L, 1L], TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(await Count(harness.Source, "relayer_outbox WHERE claim_token IS NULL")).IsEqualTo(3L);

            release.SetResult();
            await harness.WaitForRowsAsync(0, deadline.Token);
            await Assert.That(peak).IsEqualTo(Concurrency);
        }
        finally
        {
            release.TrySetResult();
            await harness.Worker.StopAsync(default);
        }
    }

    [Test]
    public async Task Row_claimed_elsewhere_releases_its_reserved_slot()
    {
        await using var database = server.CreateDatabase();
        await using var harness = await Harness.StartAsync(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new ConcurrentDictionary<byte, TaskCompletionSource>();
        harness.Register(3, async (delivery, token) =>
        {
            Entered(delivery.Message.Body.Span[0]).TrySetResult();
            await release.Task.WaitAsync(token);
        });
        await harness.Worker.StartAsync(deadline.Token);

        try
        {
            for (byte value = 1; value <= 3; value++)
            {
                await harness.InsertAsync("work", value);
            }

            var rows = await harness.ReadPendingAsync();

            await using (var claim = harness.Source.CreateCommand(
                "UPDATE relayer_outbox SET claim_token = gen_random_uuid(), claim_expires_at = 'infinity' WHERE body = '\\x02'::bytea"))
            {
                await Assert.That(await claim.ExecuteNonQueryAsync(deadline.Token)).IsEqualTo(1);
            }

            harness.Worker.Committed(rows, rows.Count);
            await Entered(1).Task.WaitAsync(deadline.Token);
            await Entered(3).Task.WaitAsync(deadline.Token);

            // Two handlers are still blocked, so this row can only use the slot reserved for the lost row.
            await harness.InsertAsync("work", 4);
            await harness.CommitPendingAsync();
            await Entered(4).Task.WaitAsync(deadline.Token);

            await Assert.That(entered.ContainsKey(2)).IsFalse();
        }
        finally
        {
            release.TrySetResult();
            await harness.Worker.StopAsync(default);
        }

        await Assert.That(await Count(harness.Source, "relayer_outbox")).IsEqualTo(1L);
        await Assert.That(harness.Transport.GetReceiver("work")!.AvailableSlots).IsEqualTo(3);

        TaskCompletionSource Entered(byte value)
        {
            return entered.GetOrAdd(value, static _ => new(TaskCreationOptions.RunContinuationsAsynchronously));
        }
    }

    [Test]
    public async Task Failed_row_records_its_attempt_without_affecting_rows_from_the_same_claim()
    {
        await using var database = server.CreateDatabase();
        await using var harness = await Harness.StartAsync(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        harness.Register(3, static (delivery, _) => delivery.Message.Body.Span[0] == 2
            ? throw new InvalidOperationException("retry")
            : default);
        await harness.Worker.StartAsync(deadline.Token);

        try
        {
            for (byte value = 1; value <= 3; value++)
            {
                await harness.InsertAsync("work", value);
            }

            await harness.CommitPendingAsync();
            await harness.WaitForRowsAsync(1, deadline.Token);
        }
        finally
        {
            await harness.Worker.StopAsync(default);
        }

        await Assert.That(await Count(harness.Source, "relayer_outbox WHERE body = '\\x02'::bytea AND attempts = 1 AND claim_token IS NULL")).IsEqualTo(1L);
        await Assert.That(harness.Transport.GetReceiver("work")!.AvailableSlots).IsEqualTo(3);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Expired_claim_or_cancelled_shutdown_stops_the_remaining_starts(bool shutdown)
    {
        await using var database = server.CreateDatabase();
        var clock = new ManualClock();
        await using var harness = await Harness.StartAsync(database, clock);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var started = 0;
        var otherSettled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Register(3, (_, _) =>
        {
            // This runs on the queue reader before it starts the next claimed row.
            Interlocked.Increment(ref started);

            if (shutdown)
            {
                _ = harness.Worker.StopAsync(new CancellationToken(canceled: true));
            }
            else
            {
                clock.Advance(TimeSpan.FromHours(1));
            }

            return default;
        });
        harness.RegisterOther(otherSettled);
        await harness.Worker.StartAsync(deadline.Token);

        try
        {
            for (byte value = 1; value <= 3; value++)
            {
                await harness.InsertAsync("work", value);
            }

            await harness.InsertAsync("work-other", 100);
            await harness.CommitPendingAsync();

            if (shutdown)
            {
                await harness.Worker.ExecuteTask!.WaitAsync(deadline.Token);
            }
            else
            {
                // The reader visits this destination after "work".
                await otherSettled.Task.WaitAsync(deadline.Token);
            }
        }
        finally
        {
            await harness.Worker.StopAsync(default);
        }

        await Assert.That(started).IsEqualTo(1);
        await Assert.That(await Count(harness.Source, "relayer_outbox WHERE destination = 'work' AND attempts = 0")).IsGreaterThanOrEqualTo(2L);
        await Assert.That(harness.Transport.GetReceiver("work")!.AvailableSlots).IsEqualTo(3);
    }

    private static void InterlockedMax(ref int target, int value)
    {
        var current = Volatile.Read(ref target);

        while (value > current)
        {
            var observed = Interlocked.CompareExchange(ref target, value, current);

            if (observed == current)
            {
                return;
            }

            current = observed;
        }
    }

    private sealed class Harness : IAsyncDisposable
    {
        private readonly PostgreSqlOutboxStore _store;

        private Harness(NpgsqlDataSource source, TimeProvider? clock)
        {
            var options = new PostgreSqlOutboxOptions();
            Source = source;
            Transport = new("local", source, options, ["work", "work-other"]);
            Worker = new(source, options, new(), [Transport], NullLogger<PostgreSqlDirectDispatcher>.Instance, timeProvider: clock);
            _store = new(source, options);
        }

        internal NpgsqlDataSource Source
        {
            get;
        }

        internal PostgreSqlLocalTransport Transport
        {
            get;
        }

        internal PostgreSqlDirectDispatcher Worker
        {
            get;
        }

        internal static async Task<Harness> StartAsync(PostgreSqlLocalSessionFixture.Database database, TimeProvider? clock = null)
        {
            await database.StartAsync();
            var source = NpgsqlDataSource.Create(database.ConnectionString);
            await PostgreSqlOutboxStoreTests.CreateSchema(source);

            // A statement-level trigger records how many rows each claim statement took.
            await using (var command = source.CreateCommand("""
                CREATE TABLE claim_statements (id bigserial PRIMARY KEY, claimed bigint NOT NULL);
                CREATE FUNCTION record_claims() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    INSERT INTO claim_statements (claimed) SELECT count(*) FROM updated WHERE claim_token IS NOT NULL;
                    RETURN NULL;
                END $$;
                CREATE TRIGGER record_claims AFTER UPDATE ON relayer_outbox
                    REFERENCING NEW TABLE AS updated FOR EACH STATEMENT EXECUTE FUNCTION record_claims();
                """))
            {
                await command.ExecuteNonQueryAsync();
            }

            return new(source, clock);
        }

        internal void Register(int concurrency, Func<PostgreSqlLocalDelivery, CancellationToken, ValueTask> handle)
        {
            Transport.Register("work", async (delivery, token) =>
            {
                await handle(delivery, token);
                await Transport.SettleAsync(delivery, Disposition.Complete, token);
                return Disposition.SettledByHandler;
            }, concurrency, maxAttempts: 3, redeliveryDelays: [TimeSpan.FromHours(1)], atLeastOnce: true);
        }

        internal void RegisterOther(TaskCompletionSource settled)
        {
            Transport.Register("work-other", async (delivery, token) =>
            {
                await Transport.SettleAsync(delivery, Disposition.Complete, token);
                settled.TrySetResult();
                return Disposition.SettledByHandler;
            }, atLeastOnce: true);
        }

        // The transport has no dispatcher, so rows stay pending until the test hands them over as one commit.
        internal ValueTask InsertAsync(string destination, byte value)
        {
            KeyValuePair<string, WireString>[] headers =
                [new("ce_id", new(Guid.CreateVersion7().ToString())), new("ce_type", new("local.work;v=1"))];
            return Transport.SendAsync(new(destination, new byte[] { value }, headers), default);
        }

        internal async Task<List<BufferedOutboxMessage>> ReadPendingAsync()
        {
            var records = new OutboxRecord[32];
            var count = await _store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow.AddMinutes(1)), records, default);
            var rows = new List<BufferedOutboxMessage>(count);

            for (var i = 0; i < count; i++)
            {
                var row = new BufferedOutboxMessage();
                row.Copy(records[i], 1);
                rows.Add(row);
            }

            return rows;
        }

        internal async Task CommitPendingAsync()
        {
            var rows = await ReadPendingAsync();
            Worker.Committed(rows, rows.Count);
        }

        internal async Task<long[]> ClaimStatementsAsync()
        {
            await using var command = Source.CreateCommand("SELECT array_agg(claimed ORDER BY id) FROM claim_statements WHERE claimed <> 0");
            return (long[])(await command.ExecuteScalarAsync())!;
        }

        // Deleted rows and recorded failures are observable independently of handler return.
        internal async Task WaitForRowsAsync(long expected, CancellationToken cancellationToken)
        {
            while (await Count(Source, "relayer_outbox", cancellationToken) != expected)
            {
                await Task.Delay(10, cancellationToken);
            }
        }

        public async ValueTask DisposeAsync()
        {
            Worker.Dispose();
            await Transport.DisposeAsync();
            await Source.DisposeAsync();
        }
    }

    private sealed class ManualClock : TimeProvider
    {
        private long _elapsed;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp()
        {
            return Volatile.Read(ref _elapsed);
        }

        internal void Advance(TimeSpan duration)
        {
            Interlocked.Add(ref _elapsed, duration.Ticks);
        }
    }
}
