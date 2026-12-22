using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Nats.Tests;

public sealed class NatsCircuitTests
{
    private static readonly TimeSpan s_longAckWait = TimeSpan.FromMinutes(5);

    [Test]
    public async Task Circuit_breaker_is_off_by_default_and_rejects_invalid_settings()
    {
        await Assert.That(new NatsConsumerOptions().CircuitBreaker).IsNull();
        using var fixture = new Fixture(new()
        {
            Url = "nats://does-not-exist.invalid:4222"
        });
        using var host = fixture.Host(circuit: new()
        {
            FailureRatio = 2
        });
        await Assert.That(() => host.StartAsync()).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    [Arguments(1, 1)]
    [Arguments(1, 10)]
    [Arguments(3, 1)]
    [Arguments(3, 10)]
    public async Task Open_circuit_keeps_messages_in_the_stream_until_a_probe_succeeds(int concurrency, int maxMsgs)
    {
        const int Count = 5;
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(concurrency, maxMsgs);
        fixture.Control.Failing = true;

        // One worker can have every message in its buffer when the first one fails. Several workers are idle instead.
        var first = concurrency == 1 ? Count : 1;
        await fixture.PublishAsync(1, first, token);
        await host.StartAsync(token);

        // The failure that opens the circuit.
        await Assert.That(await fixture.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await fixture.WaitForPauseAsync(2, token);
        await fixture.PublishAsync(first + 1, Count - first, token);

        for (var probe = 1; probe <= 2; probe++)
        {
            fixture.Clock.Recovery.Fire();
            await fixture.Control.Values.Reader.ReadAsync(token);
            await fixture.WaitForPauseAsync(2 + probe * 2, token);
            await Assert.That(fixture.Control.Values.Reader.TryRead(out _)).IsFalse();
        }

        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        var handled = new List<int>();

        while (handled.Count < Count)
        {
            handled.Add(await fixture.Control.Values.Reader.ReadAsync(token));
        }

        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        await Assert.That(handled).IsEquivalentTo(Enumerable.Range(1, Count));
        await Assert.That(fixture.Control.Values.Reader.TryRead(out _)).IsFalse();
        await Assert.That(fixture.States.Values.ToArray()).IsEquivalentTo(new[] { 0, 1, 2, 1, 2, 1, 2, 0 }, CollectionOrdering.Matching);
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    [Arguments(1, 0)]
    [Arguments(1, 2)]
    [Arguments(3, 0)]
    [Arguments(3, 2)]
    public async Task Open_circuit_pauses_a_batch_consumer_until_a_probe_of_one_message_succeeds(int concurrency, int waitSeconds)
    {
        const int Size = 4;
        const int Count = 9;
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        // A message that waits for AckWait would outlast the test.
        await using var native = await fixture.ProvisionAsync(token, s_longAckWait);
        await using var returned = await fixture.SubscribeReturnedAsync(native, token);
        using var host = fixture.Host(concurrency, batchSize: Size, batchWaitSeconds: waitSeconds);
        fixture.Control.Failing = true;
        await fixture.PublishAsync(1, Size, token);
        await host.StartAsync(token);
        await fixture.WaitForPauseAsync(2, token);
        await WaitForReturnedAsync(returned, Size, token);
        await fixture.PublishAsync(Size + 1, Count - Size, token);
        fixture.Control.Clear();

        for (var probe = 1; probe <= 2; probe++)
        {
            fixture.Clock.Recovery.Fire();
            await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).Count().IsEqualTo(1);
            await fixture.WaitForPauseAsync(2 + probe * 2, token);
            await WaitForReturnedAsync(returned, 1, token);
            await Assert.That(fixture.Control.Batches.Reader.TryRead(out _)).IsFalse();
        }

        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);

        var batches = fixture.Control.DrainBatches();
        await Assert.That(batches[0]).Count().IsEqualTo(1);
        // The workers use the configured size again.
        await Assert.That(batches.Max(batch => batch.Length)).IsGreaterThan(1);
        await Assert.That(batches.SelectMany(batch => batch)).IsEquivalentTo(Enumerable.Range(1, Count));
        await Assert.That(fixture.States.Values.ToArray()).IsEquivalentTo(new[] { 0, 1, 2, 1, 2, 1, 2, 0 }, CollectionOrdering.Matching);
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    public async Task Batch_that_opens_the_circuit_acknowledges_its_successes_and_counts_each_message()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, s_longAckWait);
        // One batch reaches this throughput only when each of its messages counts.
        using var host = fixture.Host(circuit: new()
        {
            MinimumThroughput = 4
        }, batchSize: 4, batchWaitSeconds: 20);
        fixture.Control.FailingValues = [2, 4];
        await fixture.PublishAsync(1, 4, token);
        await host.StartAsync(token);
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 1, 2, 3, 4 });
        await fixture.WaitForPauseAsync(2, token);

        fixture.Control.FailingValues = [];
        fixture.Clock.Recovery.Fire();
        // Fill the batch that follows the probe, so that it does not wait for its limit.
        await fixture.PublishAsync(5, 3, token);
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);

        await Assert.That(fixture.Control.DrainBatches().SelectMany(batch => batch)).IsEquivalentTo(new[] { 2, 4, 5, 6, 7 });
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    public async Task Pause_returns_a_partial_batch_without_running_its_handler()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, s_longAckWait);
        await using var returned = await fixture.SubscribeReturnedAsync(native, token);
        using var host = fixture.Host(concurrency: 2, batchSize: 2, batchWaitSeconds: 10);
        fixture.Control.Failing = true;
        await host.StartAsync(token);

        while ((await fixture.ConsumerAsync(token)).NumWaiting != 2)
        {
            await Task.Delay(10, token);
        }

        // Three messages for two batches of two: one batch is full and the other one still waits.
        await fixture.PublishAsync(1, 3, token);
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).Count().IsEqualTo(2);
        await WaitForReturnedAsync(returned, 3, token);
        await Assert.That(fixture.Control.Batches.Reader.TryRead(out _)).IsFalse();
        // The full batch waited for the other fetch to end. That fetch would otherwise have received its messages again.
        await Assert.That((await fixture.ConsumerAsync(token)).Delivered.ConsumerSeq).IsEqualTo(3UL);

        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        await Assert.That(fixture.Control.DrainBatches().SelectMany(batch => batch)).IsEquivalentTo(new[] { 1, 2, 3 });
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    [Arguments(1)]
    [Arguments(10)]
    public async Task Workers_that_fail_together_return_their_messages_after_every_pull_has_ended(int maxMsgs)
    {
        const int Workers = 3;
        const int Count = Workers * 2;
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        // A message that waits for AckWait would outlast the test.
        await using var native = await fixture.ProvisionAsync(token, s_longAckWait);
        await using var returned = await fixture.SubscribeReturnedAsync(native, token);
        using var host = fixture.Host(Workers, maxMsgs);
        var barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Control.Barrier = barrier.Task.WaitAsync(token);
        fixture.Control.Failing = true;
        await host.StartAsync(token);
        await fixture.WaitForPullsAsync(Workers, token);
        await fixture.PublishAsync(1, Count, token);

        for (var worker = 0; worker < Workers; worker++)
        {
            await fixture.Control.Values.Reader.ReadAsync(token);
        }

        var delivered = (await fixture.ConsumerAsync(token)).Delivered.ConsumerSeq;
        barrier.SetResult();
        await WaitForReturnedAsync(returned, (int)delivered, token);
        await fixture.WaitForPauseAsync(2, token);
        // A returned message that reached a pull of this consumer would have been delivered and returned again.
        await Assert.That((await fixture.ConsumerAsync(token)).Delivered.ConsumerSeq).IsEqualTo(delivered);

        fixture.Control.Clear();
        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        var handled = new List<int>();

        while (fixture.Control.Values.Reader.TryRead(out var value))
        {
            handled.Add(value);
        }

        await Assert.That(handled).IsEquivalentTo(Enumerable.Range(1, Count));
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Running_handler_does_not_hold_a_returned_message_or_a_stop(bool stopWhileWaiting)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, s_longAckWait);
        await using var returned = await fixture.SubscribeReturnedAsync(native, token);
        using var host = fixture.Host(concurrency: 2);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Control.Gate = release.Task.WaitAsync(token);
        // Set before the first message, whose handler can still be deciding whether to fail after it reports its value.
        fixture.Control.FailingValues = [2];
        await host.StartAsync(token);
        await fixture.WaitForPullsAsync(2, token);
        await fixture.PublishAsync(1, 1, token);
        await Assert.That(await fixture.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await fixture.PublishAsync(2, 1, token);
        await Assert.That(await fixture.Control.Values.Reader.ReadAsync(token)).IsEqualTo(2);

        if (stopWhileWaiting)
        {
            // The other handler still runs, so an unlimited wait for its pull would outlast this deadline.
            var stopping = transport.StopAsync(token);
            await WaitForReturnedAsync(returned, 1, token);
            await Assert.That(stopping.IsCompleted).IsFalse();
            release.SetResult();
            await stopping;
            await Assert.That(transport.Consumers.Single().Completion.IsCompletedSuccessfully).IsTrue();
            return;
        }

        await WaitForReturnedAsync(returned, 1, token);
        fixture.Control.FailingValues = [];
        release.SetResult();
        fixture.Clock.Recovery.Fire();
        await Assert.That(await fixture.Control.Values.Reader.ReadAsync(token)).IsEqualTo(2);
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    public async Task Break_that_ends_during_a_drain_returns_the_whole_pull_before_another_handler_runs()
    {
        const int Count = 3;
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, s_longAckWait);
        await using var returned = await fixture.SubscribeReturnedAsync(native, token);
        await fixture.PublishAsync(1, Count, token);
        using var host = fixture.Host(maxMsgs: 10);
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Control.Barrier = first.Task.WaitAsync(token);
        fixture.Control.Failing = true;
        await host.StartAsync(token);
        await Assert.That(await fixture.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);

        while ((await fixture.ConsumerAsync(token)).Delivered.ConsumerSeq < Count)
        {
            await Task.Delay(10, token);
        }

        // The break ends as soon as the circuit opens, so the worker drains the other messages when a probe is available.
        fixture.Clock.Recovery.FiresWhenScheduled = true;
        fixture.Control.Barrier = second.Task.WaitAsync(token);
        first.SetResult();
        // The next handler waits. One that ran from the drain would hold back the messages behind it.
        await WaitForReturnedAsync(returned, Count, token);

        fixture.Control.Failing = false;
        second.SetResult();
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        // The failed message and the drained ones were each delivered once more, by pulls that started after the return.
        await Assert.That((await fixture.ConsumerAsync(token)).Delivered.ConsumerSeq).IsEqualTo((ulong)(Count * 2));
        await Assert.That(fixture.Control.Values.Reader.Count).IsEqualTo(Count);
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    public async Task Returned_message_keeps_its_process_span_as_the_parent_of_its_settlement()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, s_longAckWait);
        using var host = fixture.Host();
        var source = host.Services.GetRequiredService<MessageTracing>().Source;
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = candidate => ReferenceEquals(candidate, source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        fixture.Control.Failing = true;
        await fixture.PublishAsync(1, 1, token);
        await host.StartAsync(token);
        await fixture.WaitForPauseAsync(2, token);
        // The stop waits for the pull loop, which returns the message first.
        await host.StopAsync(token);

        var process = spans.Single(span => span.OperationName.StartsWith("process ", StringComparison.Ordinal));
        var settle = spans.Single(span => span.OperationName.StartsWith("nak ", StringComparison.Ordinal));
        await Assert.That(settle.ParentSpanId).IsEqualTo(process.SpanId);
        await Assert.That(settle.TraceId).IsEqualTo(process.TraceId);
        await Assert.That(settle.Kind).IsEqualTo(ActivityKind.Client);
        await Assert.That(settle.Status).IsEqualTo(ActivityStatusCode.Unset);
    }

    [Test]
    [Arguments(null)]
    [Arguments(0)]
    [Arguments(1)]
    public async Task Pause_under_load_leaves_no_message_to_the_acknowledgement_wait(int? waitSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, s_longAckWait);
        // The first failed message opens the circuit, however many messages succeeded before it.
        using var host = fixture.Host(concurrency: 4, circuit: new()
        {
            MinimumThroughput = 1,
            FailureRatio = 0.000001
        }, maxMsgs: 20, batchSize: 20, batchWaitSeconds: waitSeconds);
        await host.StartAsync(token);
        using var published = new CancellationTokenSource();
        var publishing = PublishUntilAsync(fixture, published.Token, token);

        // Each pause meets the fetches of the other workers in a different state.
        for (var pause = 0; pause < 10; pause++)
        {
            while (!fixture.Control.Values.Reader.TryRead(out _))
            {
                // A batch that failed during the previous pause can open the circuit again after it closed.
                // This does nothing while the circuit is closed.
                fixture.Clock.Recovery.Fire();
                await Task.Delay(1, token);
            }

            fixture.Control.Failing = true;

            while (fixture.States.Values.Last() != 1)
            {
                await Task.Delay(1, token);
            }

            fixture.Control.Failing = false;

            while (fixture.States.Values.Last() != 0)
            {
                fixture.Clock.Recovery.Fire();
                await Task.Delay(1, token);
            }

            fixture.Control.Clear();
        }

        await published.CancelAsync();
        await publishing;

        while (await fixture.ConsumerAsync(token) is { NumPending: not 0 } or { NumAckPending: not 0 })
        {
            fixture.Clock.Recovery.Fire();
            await Task.Delay(10, token);
        }

        // This test ends each break after about a millisecond, so a failure can be recorded just as the circuit closes. Its
        // dead-letter copy is then correct. The other tests check that a paused consumer makes none.
        await host.StopAsync(token);
    }

    private static async Task PublishUntilAsync(Fixture fixture, CancellationToken end, CancellationToken token)
    {
        for (var value = 1; !end.IsCancellationRequested; value++)
        {
            await fixture.PublishAsync(value, 1, token);
        }
    }

    [Test]
    public async Task Pause_ends_only_after_its_last_fetch()
    {
        var window = new NatsPullWindow();
        await Assert.That(window.TryEnter()).IsTrue();
        await Assert.That(window.TryEnter()).IsTrue();
        window.Leave();
        window.Cancel();
        await Assert.That(window.TryEnter()).IsFalse();
        await Assert.That(window.Ended.IsCompleted).IsFalse();
        window.Leave();
        await Assert.That(window.Ended.IsCompleted).IsTrue();

        var idle = new NatsPullWindow();
        idle.Cancel();
        await Assert.That(idle.Ended.IsCompleted).IsTrue();
    }

    [Test]
    [Arguments(null)]
    [Arguments(0)]
    [Arguments(2)]
    public async Task Only_one_worker_tests_recovery(int? batchWaitSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        await using var returned = await fixture.SubscribeReturnedAsync(native, token);
        using var host = fixture.Host(concurrency: 3, maxMsgs: batchWaitSeconds is null ? 10 : 1, batchWaitSeconds: batchWaitSeconds);
        fixture.Control.Failing = true;
        await host.StartAsync(token);
        await fixture.PublishAsync(1, 1, token);
        await fixture.Control.Values.Reader.ReadAsync(token);
        await fixture.WaitForPauseAsync(2, token);
        await WaitForReturnedAsync(returned, 1, token);
        // The message returned after every pull had ended, so no worker received it again.
        var delivered = (await fixture.ConsumerAsync(token)).Delivered.ConsumerSeq;
        await Assert.That(delivered).IsEqualTo(1UL);
        await fixture.PublishAsync(2, 4, token);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // After a failed assertion, disposing the host would otherwise wait for the handler forever.
        fixture.Control.Gate = release.Task.WaitAsync(token);
        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        await fixture.Control.Values.Reader.ReadAsync(token);

        // The probe pulled one message and is still running, so no worker has asked the server for another.
        await fixture.WaitForNoPullsAsync(token);
        var info = await fixture.ConsumerAsync(token);
        await Assert.That(info.Delivered.ConsumerSeq).IsEqualTo(delivered + 1);
        await Assert.That(fixture.Control.Values.Reader.TryRead(out _)).IsFalse();

        release.SetResult();
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        await Assert.That(fixture.Control.Values.Reader.Count).IsEqualTo(4);
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    [Arguments(null)]
    [Arguments(0)]
    [Arguments(2)]
    public async Task Consumer_stops_while_open_and_stays_paused_after_a_restart(int? batchWaitSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(concurrency: 2, batchWaitSeconds: batchWaitSeconds);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        fixture.Control.Failing = true;
        await fixture.PublishAsync(1, 1, token);
        await host.StartAsync(token);
        await fixture.Control.Values.Reader.ReadAsync(token);
        await fixture.WaitForPauseAsync(2, token);

        await transport.StopAsync(token);
        await Assert.That(transport.Consumers.Single().Completion.IsCompletedSuccessfully).IsTrue();
        await transport.StartAsync(token);
        await Assert.That((await fixture.ConsumerAsync(token)).NumWaiting).IsEqualTo(0);

        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        await Assert.That(await fixture.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
    }

    [Test]
    [Arguments(null)]
    [Arguments(0)]
    [Arguments(20)]
    public async Task Consumer_stops_while_a_probe_waits_for_a_message(int? batchWaitSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(concurrency: 3, batchWaitSeconds: batchWaitSeconds);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        fixture.Control.Failing = true;
        await fixture.PublishAsync(1, 1, token);
        await host.StartAsync(token);
        await fixture.Control.Values.Reader.ReadAsync(token);
        await fixture.WaitForPauseAsync(2, token);
        await fixture.PurgeAsync(token);

        fixture.Clock.Recovery.Fire();

        while ((await fixture.ConsumerAsync(token)).NumWaiting != 1)
        {
            await Task.Delay(10, token);
        }

        await host.StopAsync(token);
        await Assert.That(transport.Consumers.Single().Completion.IsCompletedSuccessfully).IsTrue();
        await fixture.WaitForNoPullsAsync(token);
    }

    [Test]
    [Arguments(null)]
    [Arguments(0)]
    [Arguments(1)]
    public async Task Open_circuit_survives_a_lost_connection_and_recovers_after_the_native_reconnect(int? batchWaitSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        // This test takes the server offline.
        await using var broker = await NatsTopologyTests.Broker.StartAsync(token);
        using var fixture = new Fixture(broker.Options());
        // The server forgets a returned message when it restarts, so AckWait then controls its redelivery.
        await using var native = await fixture.ProvisionAsync(token, TimeSpan.FromSeconds(2));
        using var host = fixture.Host(concurrency: 2, batchWaitSeconds: batchWaitSeconds);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        fixture.Control.Failing = true;
        await fixture.PublishAsync(1, 1, token);
        await host.StartAsync(token);
        await fixture.Control.Values.Reader.ReadAsync(token);
        await fixture.WaitForPauseAsync(2, token);

        await fixture.PublishAsync(2, 1, token);

        var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.Connection!.ConnectionDisconnected += (_, _) =>
        {
            disconnected.TrySetResult();
            return default;
        };
        await broker.SetConnectedAsync(false, token);
        await disconnected.Task.WaitAsync(token);

        // The break ends during the outage, so the probe's native call has to wait for the reconnect.
        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        await broker.SetConnectedAsync(true, token);

        var handled = new HashSet<int>();

        while (handled.Count < 2)
        {
            handled.Add(await fixture.Control.Values.Reader.ReadAsync(token));
        }

        await fixture.WaitForAcknowledgedAsync(token);
        await Assert.That(transport.Consumers.Single().Completion.IsCompleted).IsFalse();
        await host.StopAsync(token);
    }

    [Test]
    public async Task Permanent_failures_dead_letter_without_opening_the_circuit()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host();
        await fixture.PublishAsync("bad-json", token);
        await host.StartAsync(token);
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);

        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(1L);
        await Assert.That(fixture.States.Values.ToArray()).IsEquivalentTo(new[] { 0 });
    }

    [Test]
    public async Task Failed_return_of_a_message_is_logged()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, s_longAckWait);
        using var logs = new LogCapture();
        using var host = fixture.Host(logs: logs);
        var source = host.Services.GetRequiredService<MessageTracing>().Source;
        using var listener = new ActivityListener
        {
            ShouldListenTo = candidate => ReferenceEquals(candidate, source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStarted = activity =>
            {
                // The span starts just before the consumer sends the NAK. Without the durable consumer, nothing on the server answers it.
                if (activity.OperationName.StartsWith("nak ", StringComparison.Ordinal))
                {
                    fixture.DeleteConsumerAsync(token).GetAwaiter().GetResult();
                }
            }
        };
        ActivitySource.AddActivityListener(listener);
        fixture.Control.Failing = true;
        await fixture.PublishAsync(1, 1, token);
        await host.StartAsync(token);

        var entry = await logs.NextAsync("NakFailed", token);
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Exception).IsTypeOf<NatsNoRespondersException>();
        await Assert.That(entry.Message).StartsWith($"NATS confirmed NAK failed for {fixture.Stream}/worker;");
        await host.StopAsync(token);
    }

    // A batch consumer returns messages only after its fetches have ended. Zero waiting pulls do not prove that, because
    // a worker's next request can still be on its way to the server.
    private static async Task WaitForReturnedAsync(INatsSub<string> returned, int count, CancellationToken token)
    {
        while (count > 0)
        {
            if ((await returned.Msgs.ReadAsync(token)).Data?.StartsWith("-NAK", StringComparison.Ordinal) == true)
            {
                count--;
            }
        }
    }

    [Message("nats.circuit.work")]
    public sealed record Work(int Value);

    public sealed class Handler(Control control) : IHandler<Work>
    {
        public async ValueTask HandleAsync(Work message, MessageContext context, CancellationToken cancellationToken)
        {
            var gate = control.Gate;
            var barrier = control.Barrier;
            control.Values.Writer.TryWrite(message.Value);
            await barrier.WaitAsync(cancellationToken);

            if (control.Failing || control.FailingValues.Contains(message.Value))
            {
                throw new TimeoutException("dependency unavailable");
            }

            await gate.WaitAsync(cancellationToken);
        }
    }

    public sealed class BatchHandler(Control control) : IBatchHandler<Work>
    {
        public async ValueTask<BatchResult> HandleAsync(Batch<Work> batch, CancellationToken cancellationToken)
        {
            var gate = control.Gate;
            var failing = control.Failing;
            var failingValues = control.FailingValues;
            var values = batch.Items.Select(item => item.Message.Value).ToArray();
            control.Batches.Writer.TryWrite(values);

            foreach (var item in batch)
            {
                control.Values.Writer.TryWrite(item.Message.Value);

                if (failing || failingValues.Contains(item.Message.Value))
                {
                    item.Fail(new TimeoutException("dependency unavailable"));
                }
            }

            await gate.WaitAsync(cancellationToken);
            return BatchResult.Success;
        }
    }

    public sealed class Control
    {
        private volatile int[] _failingValues = [];
        private volatile bool _failing;
        private volatile Task _gate = Task.CompletedTask;
        private volatile Task _barrier = Task.CompletedTask;

        internal bool Failing
        {
            get
            {
                return _failing;
            }
            set
            {
                _failing = value;
            }
        }

        internal Task Gate
        {
            get
            {
                return _gate;
            }
            set
            {
                _gate = value;
            }
        }

        // Holds a handler before it fails or reaches the gate. Only single-message handlers use it.
        internal Task Barrier
        {
            get
            {
                return _barrier;
            }
            set
            {
                _barrier = value;
            }
        }

        internal int[] FailingValues
        {
            get
            {
                return _failingValues;
            }
            set
            {
                _failingValues = value;
            }
        }

        internal Channel<int> Values
        {
            get;
        } = Channel.CreateUnbounded<int>();

        internal Channel<int[]> Batches
        {
            get;
        } = Channel.CreateUnbounded<int[]>();

        internal List<int[]> DrainBatches()
        {
            var batches = new List<int[]>();

            while (Batches.Reader.TryRead(out var batch))
            {
                batches.Add(batch);
            }

            return batches;
        }

        internal void Clear()
        {
            DrainBatches();

            while (Values.Reader.TryRead(out _))
            {
            }
        }
    }

    private sealed class Fixture : IDisposable
    {
        private readonly NatsOpts _options;
        private readonly string _subject = TestContext.Current!.Isolation.GetIsolatedName("circuit_orders");
        private readonly string _dead = TestContext.Current!.Isolation.GetIsolatedName("circuit_dead");
        private NatsJSContext? _jetStream;

        internal Fixture(NatsOpts options)
        {
            _options = options;
            States = new(Stream);
        }

        internal string Stream
        {
            get;
        } = TestContext.Current!.Isolation.GetIsolatedName("circuit");

        internal CircuitStates States
        {
            get;
        }

        internal Control Control
        {
            get;
        } = new();

        internal Clock Clock
        {
            get;
        } = new();

        // The returned connection stays usable for the whole test. It is separate from the consumer's connection.
        internal async Task<NatsConnection> ProvisionAsync(CancellationToken token, TimeSpan? ackWait = null)
        {
            var native = new NatsConnection(_options);
            _jetStream = new(native);
            await _jetStream.CreateStreamAsync(new(Stream, [_subject]), token);
            await _jetStream.CreateStreamAsync(new(_dead, [_dead]), token);
            await _jetStream.CreateConsumerAsync(Stream, new("worker")
            {
                AckWait = ackWait ?? TimeSpan.FromSeconds(30)
            }, token);
            return native;
        }

        internal IHost Host(int concurrency = 1, int maxMsgs = 1, ConsumerCircuitOptions? circuit = null,
            int batchSize = 4, int? batchWaitSeconds = null, ILoggerProvider? logs = null)
        {
            var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();

            if (logs is not null)
            {
                builder.Logging.AddProvider(logs);
            }

            builder.Services.AddSingleton(Control);
            builder.Services.AddSingleton<TimeProvider>(Clock);
            builder.Services.AddRelayer(relayer =>
            {
                relayer.AddMessageTypesFromThisAssembly();
                relayer.UseJsonSerializer(NatsCircuitJson.Default);
                relayer.Nats("nats", nats =>
                {
                    nats.TopologyMode = TopologyMode.None;
                    nats.Options.Configure(transport =>
                    {
                        transport.ConnectionOptions = _options;
                        transport.Streams.Add(new(Stream));
                        transport.Consumers.Add(new(Stream, "worker"));
                    });
                    nats.Consume("worker", consumer =>
                    {
                        if (batchWaitSeconds is { } wait)
                        {
                            consumer.Batch(batchSize, TimeSpan.FromSeconds(wait));
                            consumer.Handler<BatchHandler>();
                        }
                        else
                        {
                            consumer.Handler<Handler>();
                        }

                        consumer.Concurrency(concurrency);
                        consumer.Options.Stream = Stream;
                        consumer.Options.Settings = new()
                        {
                            MaxMsgs = maxMsgs,
                            DrainOnCancel = true
                        };
                        consumer.Options.CircuitBreaker = circuit ?? new()
                        {
                            MinimumThroughput = 1
                        };
                        consumer.Failures(new()
                        {
                            RetryDelays = [],
                            RedeliveryDelays = [],
                            DeadLetterEndpoint = _dead
                        });
                    });
                });
            });
            return builder.Build();
        }

        internal async Task PublishAsync(int start, int count, CancellationToken token)
        {
            for (var value = start; value < start + count; value++)
            {
                await PublishAsync($$"""{"Value":{{value}}}""", token);
            }
        }

        internal async Task PublishAsync(string body, CancellationToken token)
        {
            var headers = new NatsHeaders
            {
                ["ce-specversion"] = "1.0",
                ["ce-id"] = Guid.NewGuid().ToString("N"),
                ["ce-source"] = "tests",
                ["ce-type"] = "nats.circuit.work;v=1",
                ["content-type"] = "application/json"
            };
            (await _jetStream!.PublishAsync(_subject, body, NatsUtf8PrimitivesSerializer<string>.Default, headers: headers, cancellationToken: token))
                .EnsureSuccess();
        }

        // Receives a copy of every acknowledgement that the consumer sends.
        internal async Task<INatsSub<string>> SubscribeReturnedAsync(NatsConnection native, CancellationToken token)
        {
            var returned = await native.SubscribeCoreAsync<string>($"$JS.ACK.{Stream}.worker.>", cancellationToken: token);
            await native.PingAsync(token);
            return returned;
        }

        internal async Task DeleteConsumerAsync(CancellationToken token)
        {
            await _jetStream!.DeleteConsumerAsync(Stream, "worker", token);
        }

        internal async Task PurgeAsync(CancellationToken token)
        {
            await _jetStream!.PurgeStreamAsync(Stream, new(), token);
        }

        internal async Task<NATS.Client.JetStream.Models.ConsumerInfo> ConsumerAsync(CancellationToken token)
        {
            return (await _jetStream!.GetConsumerAsync(Stream, "worker", token)).Info;
        }

        // The circuit records its state before the workers drain. Every probe adds two states.
        internal async Task WaitForPauseAsync(int states, CancellationToken token)
        {
            while (States.Values.Count < states)
            {
                await Task.Delay(10, token);
            }

            await WaitForNoPullsAsync(token);
        }

        internal Task WaitForNoPullsAsync(CancellationToken token)
        {
            return WaitForPullsAsync(0, token);
        }

        internal async Task WaitForPullsAsync(int count, CancellationToken token)
        {
            while ((await ConsumerAsync(token)).NumWaiting != count)
            {
                await Task.Delay(10, token);
            }
        }

        internal async Task WaitForAcknowledgedAsync(CancellationToken token)
        {
            while (await ConsumerAsync(token) is { NumPending: not 0 } or { NumAckPending: not 0 })
            {
                await Task.Delay(10, token);
            }
        }

        internal async Task<long> DeadLettersAsync(CancellationToken token)
        {
            return (await _jetStream!.GetStreamAsync(_dead, cancellationToken: token)).Info.State.Messages;
        }

        public void Dispose()
        {
            States.Dispose();
        }
    }

    // The circuit creates its sampling timer first and its recovery timer second. Nothing else uses this clock's timers.
    private sealed class Clock : TimeProvider
    {
        private readonly List<ManualTimer> _timers = [];

        internal ManualTimer Recovery => _timers[1];

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(() => callback(state));
            _timers.Add(timer);
            return timer;
        }
    }

    private sealed class ManualTimer(Action callback) : ITimer
    {
        internal bool FiresWhenScheduled
        {
            get; set;
        }

        internal void Fire()
        {
            callback();
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            if (FiresWhenScheduled)
            {
                callback();
            }

            return true;
        }

        public void Dispose()
        {
        }

        public ValueTask DisposeAsync()
        {
            return default;
        }
    }

    private sealed class CircuitStates : IDisposable
    {
        private readonly MeterListener _listener;

        internal ConcurrentQueue<int> Values
        {
            get;
        } = new();

        internal CircuitStates(string stream)
        {
            _listener = new()
            {
                InstrumentPublished = static (instrument, listener) =>
                {
                    if (instrument.Name == "relayer.circuit.state")
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                }
            };
            _listener.SetMeasurementEventCallback<int>((_, state, tags, _) =>
            {
                foreach (var tag in tags)
                {
                    // Other tests in this process use other streams.
                    if (tag.Key == "messaging.destination.name" && Equals(tag.Value, stream))
                    {
                        Values.Enqueue(state);
                    }
                }
            });
            _listener.Start();
        }

        public void Dispose()
        {
            _listener.Dispose();
        }
    }
}

[JsonSerializable(typeof(NatsCircuitTests.Work))]
internal partial class NatsCircuitJson : JsonSerializerContext;
