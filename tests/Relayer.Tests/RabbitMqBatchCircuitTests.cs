using Microsoft.Extensions.DependencyInjection;
using Relayer.RabbitMQ;
using Relayer.Transports;
using TUnit.Assertions.Enums;
using Fixture = Relayer.Tests.RabbitMqBatchHandlerTests.Fixture;

namespace Relayer.Tests;

public class RabbitMqBatchCircuitTests
{
    // Longer than any test, so a batch that waits for this never reaches the handler.
    private static readonly TimeSpan s_untilFull = TimeSpan.FromHours(1);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Open_circuit_returns_every_message_and_one_message_tests_recovery(bool quorum)
    {
        const int Count = 7;
        await using var fixture = await Fixture.CreateAsync(quorum);
        var clock = new ConsumerCircuitTests.Clock();
        var available = false;
        fixture.Handle = (_, _) => Volatile.Read(ref available) ? default : throw new TimeoutException("dependency unavailable");
        await fixture.PublishAsync([.. Enumerable.Range(1, Count)]);
        using var host = await fixture.StartAsync(consumer => Configure(consumer, minimumThroughput: 3).Batch(3, s_untilFull), prefetch: Count, clock: clock);

        // Only the first batch fills. The other messages wait in the client when the circuit opens.
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2, 3 }, CollectionOrdering.Matching);
        await fixture.WaitForSourceAsync(ready: Count, consumers: 0);

        for (var probe = 0; probe < 2; probe++)
        {
            clock.Recovery.Fire();
            await Assert.That((await fixture.NextAsync()).Length).IsEqualTo(1);
            await fixture.WaitForSourceAsync(ready: Count, consumers: 0);
        }

        await Assert.That(fixture.Batches.TryRead(out _)).IsFalse();
        Volatile.Write(ref available, true);
        clock.Recovery.Fire();
        var handled = new List<int>(await fixture.NextAsync());
        await Assert.That(handled.Count).IsEqualTo(1);

        // The broker can send single messages to the probe subscription until it is replaced. Three more messages always
        // complete a full batch.
        await fixture.WaitForSourceAsync(ready: 0, consumers: 1);
        await fixture.PublishAsync(8, 9, 10);
        int[] batch;

        do
        {
            batch = await fixture.NextAsync();
            handled.AddRange(batch);
        }
        while (batch.Length != 3);

        await host.StopAsync(fixture.Token);

        while (fixture.Batches.TryRead(out var last))
        {
            handled.AddRange(last);
        }

        await Assert.That(handled).IsEquivalentTo(handled.Distinct());
        await Assert.That(fixture.Consumer(host).Completion.IsFaulted).IsFalse();
        await fixture.AssertQueuesAsync(source: (uint)(Count + 3 - handled.Count), deadLetters: 0);
    }

    [Test]
    [Arguments(2, false)]
    [Arguments(3, false)]
    [Arguments(2, true)]
    [Arguments(3, true)]
    public async Task Running_batch_settles_during_the_pause_or_after_the_consumer_resumes(int concurrency, bool resumeFirst)
    {
        await using var fixture = await Fixture.CreateAsync();
        var clock = new ConsumerCircuitTests.Clock();
        var available = false;
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Handle = (batch, _) =>
        {
            if (batch.Items[0].Message.Value == 1)
            {
                return new(finish.Task);
            }

            return Volatile.Read(ref available) ? default : throw new TimeoutException("dependency unavailable");
        };
        await fixture.PublishAsync(1, 2, 3, 4, 5);
        // The third worker holds message 5 and waits for another. With two workers, message 5 waits for a worker.
        using var host = await fixture.StartAsync(consumer => Configure(consumer, minimumThroughput: 2).Concurrency(concurrency).Batch(2, s_untilFull),
            prefetch: 8, clock: clock);
        int[] started = [.. await fixture.NextAsync(), .. await fixture.NextAsync()];
        await Assert.That(started).IsEquivalentTo(new[] { 1, 2, 3, 4 });
        await fixture.WaitForSourceAsync(ready: 3, consumers: 0);

        if (!resumeFirst)
        {
            finish.SetResult();
        }

        Volatile.Write(ref available, true);
        clock.Recovery.Fire();
        var handled = new List<int>(await fixture.NextAsync());
        await Assert.That(handled).IsEquivalentTo(new[] { 3 });
        // The configured prefetch takes the messages that a prefetch of one leaves in the queue.
        await fixture.WaitForSourceAsync(ready: 0, consumers: 1);
        finish.TrySetResult();
        await fixture.PublishAsync(6, 7);

        while (handled.Count < 4)
        {
            handled.AddRange(await fixture.NextAsync());
        }

        await host.StopAsync(fixture.Token);

        while (fixture.Batches.TryRead(out var last))
        {
            handled.AddRange(last);
        }

        await Assert.That(handled).IsEquivalentTo(handled.Distinct());
        await Assert.That(handled).DoesNotContain(1);
        await Assert.That(fixture.Consumer(host).Completion.IsFaulted).IsFalse();
        await fixture.AssertQueuesAsync(source: (uint)(5 - handled.Count), deadLetters: 0);
    }

    [Test]
    public async Task Partial_failure_acknowledges_the_successes_and_counts_each_message_once()
    {
        await using var fixture = await Fixture.CreateAsync();
        var clock = new ConsumerCircuitTests.Clock();
        fixture.Handle = static (batch, _) =>
        {
            foreach (var item in batch.Items)
            {
                if (item.Message.Value % 3 != 1)
                {
                    item.Fail(new TimeoutException("dependency unavailable"));
                }
            }

            return default;
        };
        // Six messages in two batches reach the minimum. Counting batches, or a message twice, opens it at another point.
        using var host = await fixture.StartAsync(consumer => Configure(consumer, minimumThroughput: 6).Batch(3, s_untilFull), prefetch: 3, clock: clock);
        await fixture.PublishAsync(1, 2, 3);
        await fixture.NextAsync();

        // The circuit is still closed, so the failure policy applies.
        while ((await fixture.Channel.QueueDeclarePassiveAsync("orders.dead-letter", fixture.Token)).MessageCount != 2)
        {
            await Task.Delay(10, fixture.Token);
        }

        await fixture.PublishAsync(4, 5, 6);
        await fixture.NextAsync();
        await fixture.WaitForSourceAsync(ready: 2, consumers: 0);

        await host.StopAsync(fixture.Token);
        await fixture.AssertQueuesAsync(source: 2, deadLetters: 2);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Connection_loss_during_the_pause_loses_and_repeats_no_message(bool breakEndsDuringOutage)
    {
        await using var fixture = await Fixture.CreateAsync();
        var clock = new ConsumerCircuitTests.Clock();
        var available = false;
        fixture.Handle = (_, _) => Volatile.Read(ref available) ? default : throw new TimeoutException("dependency unavailable");
        await fixture.PublishAsync(1, 2, 3);
        using var host = await fixture.StartAsync(consumer => Configure(consumer, minimumThroughput: 1).Batch(2, TimeSpan.Zero), prefetch: 3,
            recoveryInterval: TimeSpan.FromMilliseconds(100), clock: clock);
        await fixture.NextAsync();
        await fixture.WaitForSourceAsync(ready: 3, consumers: 0);

        var recovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ((RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>()).Connection.RecoverySucceededAsync += (_, _) =>
        {
            recovered.TrySetResult();
            return Task.CompletedTask;
        };
        await fixture.CloseHostConnectionAsync(host);
        Volatile.Write(ref available, true);

        if (!breakEndsDuringOutage)
        {
            // Recovery must not restore the cancelled subscription.
            await recovered.Task.WaitAsync(fixture.Token);
            await fixture.WaitForSourceAsync(ready: 3, consumers: 0);
        }

        clock.Recovery.Fire();
        var handled = new List<int>();

        while (handled.Count < 3)
        {
            handled.AddRange(await fixture.NextAsync());
        }

        await fixture.WaitForSourceAsync(ready: 0, consumers: 1);
        await host.StopAsync(fixture.Token);
        await Assert.That(handled).IsEquivalentTo(new[] { 1, 2, 3 });
        await Assert.That(fixture.Batches.TryRead(out _)).IsFalse();
        await Assert.That(fixture.Consumer(host).Completion.IsFaulted).IsFalse();
        await fixture.AssertQueuesAsync(source: 0, deadLetters: 0);
    }

    [Test]
    public async Task Stop_during_the_pause_finishes_the_running_batch_and_keeps_the_returned_messages()
    {
        await using var fixture = await Fixture.CreateAsync();
        var clock = new ConsumerCircuitTests.Clock();
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Handle = (batch, _) => batch.Items[0].Message.Value == 1 ? new(finish.Task) : throw new TimeoutException("dependency unavailable");
        await fixture.PublishAsync(1, 2, 3, 4, 5);
        using var host = await fixture.StartAsync(consumer => Configure(consumer, minimumThroughput: 2).Concurrency(2).Batch(2, s_untilFull),
            prefetch: 8, clock: clock);
        await fixture.NextAsync();
        await fixture.NextAsync();
        await fixture.WaitForSourceAsync(ready: 3, consumers: 0);

        var stop = host.StopAsync(fixture.Token);
        // A probe offered during shutdown must not subscribe again.
        clock.Recovery.Fire();
        await Assert.That(stop.IsCompleted).IsFalse();
        finish.SetResult();
        await stop;

        await Assert.That(fixture.Batches.TryRead(out _)).IsFalse();
        await Assert.That(fixture.Consumer(host).Completion.IsFaulted).IsFalse();
        await fixture.AssertQueuesAsync(source: 3, deadLetters: 0);
    }

    [Test]
    public async Task Stop_during_an_outage_finishes_a_batch_that_opens_the_circuit()
    {
        await using var fixture = await Fixture.CreateAsync();
        var clock = new ConsumerCircuitTests.Clock();
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Handle = (_, _) => new(finish.Task);
        await fixture.PublishAsync(1, 2);
        // The interval keeps the connection down for the whole test.
        using var host = await fixture.StartAsync(consumer => Configure(consumer, minimumThroughput: 2).Batch(2, s_untilFull), prefetch: 2,
            recoveryInterval: s_untilFull, clock: clock);
        await fixture.NextAsync();
        var consumer = fixture.Consumer(host);
        await fixture.CloseHostConnectionAsync(host);
        await WaitForUsableChannelAsync(false);

        var stop = host.StopAsync(fixture.Token);
        // A stopping consumer reports a usable channel. From here on, the circuit control cancels nothing, so only the stop
        // can end the batch's wait for a cancel.
        await WaitForUsableChannelAsync(true);
        await Assert.That(stop.IsCompleted).IsFalse();
        finish.SetException(new TimeoutException("dependency unavailable"));
        // Throws if the stop uses up the host's shutdown timeout.
        await stop;

        // The break timer runs only after the circuit has opened.
        await Assert.That(clock.Recovery.Due).IsNotEqualTo(Timeout.InfiniteTimeSpan);
        await Assert.That(fixture.Batches.TryRead(out _)).IsFalse();
        await Assert.That(consumer.Completion.IsFaulted).IsFalse();
        await fixture.AssertQueuesAsync(source: 2, deadLetters: 0);

        async Task WaitForUsableChannelAsync(bool usable)
        {
            while (consumer.HasUsableChannel != usable)
            {
                await Task.Delay(10, fixture.Token);
            }
        }
    }

    private static ConsumerBuilder<RabbitMqConsumerOptions> Configure(ConsumerBuilder<RabbitMqConsumerOptions> consumer, int minimumThroughput)
    {
        consumer.Options.CircuitBreaker = new()
        {
            MinimumThroughput = minimumThroughput
        };
        return consumer.Failures(FailureOptions.None);
    }
}
