using System.Collections.Concurrent;
using TUnit.Assertions.Enums;

namespace Relayer.GooglePubSub.Tests;

public sealed class GooglePubSubBatchCircuitTests
{
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Open_circuit_returns_every_message_and_one_message_tests_recovery(bool untilFull)
    {
        const int Count = 4;
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 2, batchSize: 3,
            batchWait: untilFull ? PubSubCircuitClock.UntilFull : TimeSpan.Zero);
        var available = false;
        var succeeded = new ConcurrentDictionary<int, bool>();
        app.Batches.Handle = (batch, _) =>
        {
            if (!Volatile.Read(ref available))
            {
                throw Unavailable();
            }

            return Succeed(batch, succeeded);
        };
        await app.PublishAsync(token, [.. Enumerable.Range(1, Count).Select(static value => (value, ""))]);
        await app.Host.StartAsync(token);

        // The failure that opens the circuit, then two failed probes.
        for (var pause = 1; pause <= 3; pause++)
        {
            await app.WaitForPauseAsync(pause, token);

            if (pause == 3)
            {
                Volatile.Write(ref available, true);
            }

            app.Clock.EndBreak();
        }

        await PubSubCircuitApp.WaitAsync(() => app.Calls.Limits.Count == 5, token);
        var sizes = new List<int>();
        await PublishUntilAsync(app, () =>
        {
            while (app.Batches.Batches.Reader.TryRead(out var batch))
            {
                sizes.Add(batch.Length);
            }

            // Full batches form again after recovery. With a wait of zero, their size depends on what is ready.
            return (!untilFull || sizes.LastOrDefault() == 3) && Enumerable.Range(1, Count).All(succeeded.ContainsKey);
        }, token);
        await app.Host.StopAsync(token);
        await Assert.That(app.Calls.Limits.ToArray()).IsEquivalentTo(new long[] { 6, 1, 1, 1, 6 }, CollectionOrdering.Matching);
        await Assert.That(app.Calls.ReturnedWhilePulling).IsEqualTo(0);
        await Assert.That(app.States.ToArray()).IsEquivalentTo(new[] { 0, 1, 2, 1, 2, 1, 2, 0 }, CollectionOrdering.Matching);
        await Assert.That(await app.CountDeadLettersAsync(token)).IsEqualTo(0);

        if (untilFull)
        {
            // Each probe is a batch of one, although the wait for a full batch never ends here.
            await Assert.That(sizes.Take(4)).IsEquivalentTo(new[] { 3, 1, 1, 1 }, CollectionOrdering.Matching);
        }
    }

    [Test]
    public async Task Partial_failure_acknowledges_the_successes_and_counts_each_message_once()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        // The first batch of three stays below the minimum. The second reaches it only if every message counts.
        await using var app = await PubSubCircuitApp.CreateAsync(token, batchSize: 3, batchWait: PubSubCircuitClock.UntilFull, minimumThroughput: 6);
        app.Batches.Handle = static (batch, _) =>
        {
            foreach (var item in batch)
            {
                if (item.Message.Value % 3 != 0)
                {
                    item.Fail(Unavailable());
                }
            }

            return default;
        };
        await app.Host.StartAsync(token);
        await app.PublishAsync(token, (1, ""), (2, ""), (3, ""));
        await app.WaitForAcknowledgementsAsync(3, token);
        await Assert.That(app.States.ToArray()).IsEquivalentTo(new[] { 0 });
        await app.PublishAsync(token, (4, ""), (5, ""), (6, ""));
        await PubSubCircuitApp.WaitAsync(() => app.Calls.Returned == 2 && app.Clock.IsBreakPending, token);
        await app.WaitForAcknowledgementsAsync(4, token);

        await app.Host.StopAsync(token);
        // Only the failures of the first batch, which did not open the circuit, were copied.
        await Assert.That(await app.CountDeadLettersAsync(token)).IsEqualTo(2);
        await Assert.That(app.Calls.ReturnedWhilePulling).IsEqualTo(0);
    }

    [Test]
    public async Task Waiting_messages_return_while_a_batch_still_runs()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 3, batchSize: 2, batchWait: PubSubCircuitClock.UntilFull);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var fail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failed = false;
        var succeeded = new ConcurrentDictionary<int, bool>();
        app.Batches.Handle = async (batch, cancellation) =>
        {
            if (batch.Items.Any(static item => item.Message.Value == 1))
            {
                await finish.Task.WaitAsync(cancellation);
            }
            else if (!Volatile.Read(ref failed))
            {
                await fail.Task.WaitAsync(cancellation);
                Volatile.Write(ref failed, true);
                throw Unavailable();
            }

            await Succeed(batch, succeeded);
        };
        await app.Host.StartAsync(token);
        await app.PublishAsync(token, (1, ""), (2, ""));
        await app.Batches.Batches.Reader.ReadAsync(token);
        await app.PublishAsync(token, (3, ""), (4, ""));
        await app.Batches.Batches.Reader.ReadAsync(token);
        var waits = app.Clock.BatchWaits;
        await app.PublishAsync(token, (5, ""));
        await PubSubCircuitApp.WaitAsync(() => app.Clock.BatchWaits > waits, token);

        fail.SetResult();
        await PubSubCircuitApp.WaitAsync(() => app.Calls.Returned == 3, token);
        await Assert.That(app.Calls.Acknowledged).IsEqualTo(0);
        app.Clock.EndBreak();
        // Recovery waits for the running batch, so that no more than the configured number of batches runs.
        await Assert.That(app.Calls.Limits.Count).IsEqualTo(1);
        finish.SetResult();

        // The recovery test runs one message, although the wait for a full batch never ends here.
        await Assert.That((await app.Batches.Batches.Reader.ReadAsync(token)).Length).IsEqualTo(1);
        await PublishUntilAsync(app, () => Enumerable.Range(1, 5).All(succeeded.ContainsKey), token);
        await Assert.That(app.Calls.Returned).IsEqualTo(3);
        await app.Host.StopAsync(token);
        await Assert.That(app.Calls.AcknowledgedAtPull.Take(2)).IsEquivalentTo(new[] { 0, 2 }, CollectionOrdering.Matching);
        await Assert.That(await app.CountDeadLettersAsync(token)).IsEqualTo(0);
    }

    [Test]
    public async Task Stop_during_the_pause_finishes_the_running_batch_and_a_restart_handles_the_rest()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 2, batchSize: 2, batchWait: PubSubCircuitClock.UntilFull);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var succeeded = new ConcurrentDictionary<int, bool>();
        app.Batches.Handle = (batch, cancellation) =>
            Interlocked.Increment(ref calls) switch
            {
                1 => new(finish.Task.WaitAsync(cancellation)),
                2 => throw Unavailable(),
                _ => Succeed(batch, succeeded)
            };
        await app.Host.StartAsync(token);
        await app.PublishAsync(token, (1, ""), (2, ""));
        await app.Batches.Batches.Reader.ReadAsync(token);
        await app.PublishAsync(token, (3, ""), (4, ""));
        await app.Batches.Batches.Reader.ReadAsync(token);
        await PubSubCircuitApp.WaitAsync(() => app.Calls.Returned == 2 && app.Clock.IsBreakPending, token);

        var stop = app.Transport.StopAsync(token);
        await Assert.That(stop.IsCompleted).IsFalse();
        finish.SetResult();
        await stop;
        await Assert.That(app.Calls.Acknowledged).IsEqualTo(2);
        await Assert.That(app.Consumer.Completion.IsCompletedSuccessfully).IsTrue();

        await app.Transport.StartAsync(token);
        // The restarted consumer waits for the break.
        await Assert.That(app.Calls.Limits.Count).IsEqualTo(1);
        app.Clock.EndBreak();
        await Assert.That((await app.Batches.Batches.Reader.ReadAsync(token)).Length).IsEqualTo(1);
        await PublishUntilAsync(app, () => succeeded.ContainsKey(3) && succeeded.ContainsKey(4), token);
        await Assert.That(app.Calls.Returned).IsEqualTo(2);
        await app.Transport.StopAsync(token);
    }

    [Test]
    public async Task Ordering_keys_keep_their_order_when_the_circuit_opens_and_closes()
    {
        const int PerKey = 4;
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 2, ordered: true, batchSize: 3);
        var available = false;
        var succeeded = new ConcurrentQueue<int>();
        app.Batches.Handle = (batch, _) =>
        {
            if (!Volatile.Read(ref available))
            {
                throw Unavailable();
            }

            foreach (var item in batch)
            {
                succeeded.Enqueue(item.Message.Value);
            }

            return default;
        };
        // Values 10..13 have key "1" and values 20..23 have key "2".
        await app.PublishAsync(token, [.. Enumerable.Range(0, PerKey).SelectMany(static index => new[] { (10 + index, "1"), (20 + index, "2") })]);
        await app.Host.StartAsync(token);

        for (var pause = 1; pause <= 3; pause++)
        {
            await app.WaitForPauseAsync(pause, token);

            if (pause == 3)
            {
                Volatile.Write(ref available, true);
            }

            app.Clock.EndBreak();
        }

        // At-least-once delivery can repeat a message, so compare the first success of each.
        await PubSubCircuitApp.WaitAsync(() => succeeded.Distinct().Count() == PerKey * 2, token);
        await app.Host.StopAsync(token);
        await Assert.That(succeeded.Distinct().Where(static value => value < 20)).IsEquivalentTo(new[] { 10, 11, 12, 13 }, CollectionOrdering.Matching);
        await Assert.That(succeeded.Distinct().Where(static value => value >= 20)).IsEquivalentTo(new[] { 20, 21, 22, 23 }, CollectionOrdering.Matching);
    }

    [Test]
    public async Task Messages_held_by_a_stopping_subscriber_never_test_recovery()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 3, ordered: true, batchSize: 2);
        var recovered = false;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var succeeded = new ConcurrentQueue<int>();
        app.Batches.Handle = async (batch, cancellation) =>
        {
            if (!Volatile.Read(ref recovered))
            {
                if (batch.Items[0].Message.Value == 10)
                {
                    await release.Task.WaitAsync(cancellation);
                }

                throw Unavailable();
            }

            foreach (var item in batch)
            {
                succeeded.Enqueue(item.Message.Value);
            }
        };
        // The client holds 11 behind 10 because both have key "1".
        await app.PublishAsync(token, (10, "1"), (11, "1"));
        await app.Host.StartAsync(token);
        await Assert.That(await app.Batches.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 10 });
        await app.PublishAsync(token, (20, "2"));
        await app.WaitForPauseAsync(1, token);

        // The break ends while 10 still runs. Its failure must return 11 too, not let 11 test recovery ahead of it.
        app.Clock.EndBreak();
        await Assert.That(app.Calls.Limits.Count).IsEqualTo(1);
        // The handler of 10 has already read this flag, so it still fails.
        Volatile.Write(ref recovered, true);
        release.SetResult();

        await PubSubCircuitApp.WaitAsync(() => succeeded.Distinct().Count() == 3, token);
        await app.Host.StopAsync(token);
        await Assert.That(succeeded.Distinct().Where(static value => value < 20)).IsEquivalentTo(new[] { 10, 11 }, CollectionOrdering.Matching);
    }

    // Fills the batches until the condition holds. The emulator can send the probe's subscriber more than its limit of one
    // message, so the number of messages left for the resumed subscriber varies.
    private static async Task PublishUntilAsync(PubSubCircuitApp app, Func<bool> condition, CancellationToken token)
    {
        for (var value = 100; !condition(); value++)
        {
            await app.PublishAsync(token, (value, ""));
            await Task.Delay(50, token);
        }
    }

    private static ValueTask Succeed(Batch<PubSubOrder> batch, ConcurrentDictionary<int, bool> succeeded)
    {
        foreach (var item in batch)
        {
            succeeded.TryAdd(item.Message.Value, true);
        }

        return default;
    }

    private static TimeoutException Unavailable()
    {
        return new("dependency unavailable");
    }
}
