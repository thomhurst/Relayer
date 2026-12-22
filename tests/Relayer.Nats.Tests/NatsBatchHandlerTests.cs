using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Relayer.Pipeline;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Nats.Tests;

public sealed class NatsBatchHandlerTests
{
    private static readonly TimeSpan s_second = TimeSpan.FromSeconds(1);

    [Test]
    public async Task Full_batch_runs_at_once_and_a_partial_batch_runs_when_the_wait_ends()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(3, s_second * 3);
        await fixture.PublishAsync(1, 5, token);

        var started = Stopwatch.GetTimestamp();
        await host.StartAsync(token);
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 1, 2, 3 }, CollectionOrdering.Matching);
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 4, 5 }, CollectionOrdering.Matching);
        await Assert.That(Stopwatch.GetElapsedTime(started)).IsGreaterThan(s_second * 2);

        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
    }

    [Test]
    public async Task Zero_wait_takes_what_is_ready_and_waits_for_the_next_message_without_polling()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        // Receives a copy of every pull request for this consumer.
        await using var requests = await native.SubscribeCoreAsync<byte[]>($"$JS.API.CONSUMER.MSG.NEXT.{fixture.Stream}.worker", cancellationToken: token);
        await native.PingAsync(token);
        using var host = fixture.Host(10, TimeSpan.Zero);
        await fixture.PublishAsync(1, 4, token);
        await host.StartAsync(token);
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 1, 2, 3, 4 }, CollectionOrdering.Matching);

        // One request took the batch. An empty one that the server answers at once and one that it holds follow.
        for (var i = 0; i < 3; i++)
        {
            await requests.Msgs.ReadAsync(token);
        }

        await Task.Delay(s_second, token);
        await Assert.That((await fixture.ConsumerAsync(token)).NumWaiting).IsEqualTo(1);
        await Assert.That(requests.Msgs.TryRead(out _)).IsFalse();

        await fixture.PublishAsync(5, 1, token);
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 5 });
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        await fixture.WaitForNoPullsAsync(token);
    }

    [Test]
    public async Task Failed_items_retry_or_dead_letter_without_failing_the_rest_of_the_batch()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(5, s_second * 5);
        var totals = new ConcurrentDictionary<string, long>();
        var instrumentation = host.Services.GetRequiredService<RelayerInstrumentation>();
        using var metrics = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                // Parallel tests use the same instrument names in their own scope.
                if (instrument.Name is "relayer.dead_lettered" or "relayer.retries" or "messaging.client.consumed.messages" or "messaging.process.duration"
                    && ReferenceEquals(instrument.Meter.Scope, instrumentation))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        metrics.SetMeasurementEventCallback<long>((instrument, count, _, _) => totals.AddOrUpdate(instrument.Name, count, (_, total) => total + count));
        metrics.SetMeasurementEventCallback<double>((instrument, _, _, _) => totals.AddOrUpdate(instrument.Name, 1, static (_, total) => total + 1));
        metrics.Start();
        fixture.Control.Failures[2] = 1; // Succeeds on the retry.
        fixture.Control.Failures[4] = int.MaxValue;
        await fixture.PublishAsync(1, 2, token);
        await fixture.PublishAsync("bad-json", token);
        await fixture.PublishAsync(4, 2, token);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Control.Gate = release.Task;

        await host.StartAsync(token);
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 1, 2, 4, 5 }, CollectionOrdering.Matching);
        // Nothing is acknowledged while the handler runs.
        await Assert.That((await fixture.ConsumerAsync(token)).NumAckPending).IsEqualTo(5);
        release.SetResult();

        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 2, 4 }, CollectionOrdering.Matching);
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);

        await Assert.That(fixture.Control.Batches.Reader.TryRead(out _)).IsFalse();
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEquivalentTo(new[] { "bad-json", """{"Value":4}""" });
        await Assert.That(totals["relayer.dead_lettered"]).IsEqualTo(2);
        await Assert.That(totals["messaging.client.consumed.messages"]).IsEqualTo(5);
        await Assert.That(totals["relayer.retries"]).IsEqualTo(2);
        await Assert.That(totals["messaging.process.duration"]).IsEqualTo(1);
    }

    [Test]
    public async Task Batch_without_a_durable_dead_letter_copy_stays_in_the_stream()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, ackWait: s_second * 2, deadLetters: false);
        using var logs = new LogCapture();
        using var host = fixture.Host(2, s_second, logs: logs);
        fixture.Control.Failures[2] = int.MaxValue;
        await fixture.PublishAsync(1, 2, token);
        await host.StartAsync(token);

        // The first attempt and its retry. The dead-letter stream does not exist, so AckWait returns both messages.
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 1, 2 });
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 2 });
        var entry = await logs.NextAsync("BatchProcessingFailed", token);
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Exception).IsTypeOf<NatsJSPublishNoResponseException>();
        await Assert.That(entry.Message).StartsWith($"NATS batch processing or settlement failed for {fixture.Stream}/worker;");
        var again = new HashSet<int>();

        while (!again.IsSupersetOf([1, 2]))
        {
            again.UnionWith(await fixture.Control.Batches.Reader.ReadAsync(token));
        }

        await fixture.CreateDeadLettersAsync(token);
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        await Assert.That((await fixture.DeadLettersAsync(token)).Distinct()).IsEquivalentTo(new[] { """{"Value":2}""" });
    }

    [Test]
    public async Task Acknowledgements_of_a_batch_overlap()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(3, TimeSpan.Zero);
        await host.StartAsync(token);
        var replies = "held." + fixture.Stream;
        await using var requests = await native.SubscribeCoreAsync<byte[]>(replies, cancellationToken: token);
        await native.PingAsync(token);
        var context = new NatsJSContext(native);
        var deliveries = new NatsDelivery[3];

        for (var i = 0; i < deliveries.Length; i++)
        {
            var body = Encoding.UTF8.GetBytes($$"""{"Value":{{i}}}""");
            var message = new NatsMsg<ReadOnlyMemory<byte>>(fixture.Stream, replies, body.Length, Fixture.Headers(), body, native);
            deliveries[i] = new(new NatsJSMsg<ReadOnlyMemory<byte>>(message, context), null!);
        }

        // The running host composed this pipeline, so the test covers the registration as well.
        var worker = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats").Consumers.Single();
        var processing = worker.ReceiveBatch!(deliveries, new Disposition[3], token).AsTask();
        var held = new List<NatsMsg<byte[]>>();

        // Confirms nothing until every acknowledgement has arrived. If they waited for each other, the first would time out.
        while (held.Count < deliveries.Length)
        {
            var next = requests.Msgs.ReadAsync(token).AsTask();
            await Assert.That(await Task.WhenAny(next, processing)).IsSameReferenceAs(next);
            held.Add(await next);
        }

        await Assert.That(processing.IsCompleted).IsFalse();

        foreach (var request in held)
        {
            await request.ReplyAsync(cancellationToken: token);
        }

        await processing;
        await host.StopAsync(token);
    }

    [Test]
    public async Task Failed_acknowledgements_leave_only_their_own_messages()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(4, s_second);
        var spans = new ConcurrentQueue<Activity>();
        var tracing = host.Services.GetRequiredService<MessageTracing>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue
        };
        ActivitySource.AddActivityListener(listener);
        await fixture.PublishAsync(1, 4, token);
        var context = new NatsJSContext(native);
        var consumer = await context.GetConsumerAsync(fixture.Stream, "worker", token);
        var deliveries = new List<NatsDelivery>();

        await foreach (var message in consumer.FetchAsync(new()
        {
            MaxMsgs = 4
        }, NatsRawSerializer<ReadOnlyMemory<byte>>.Default, token))
        {
            deliveries.Add(new(message, consumer));
        }

        // Nobody subscribes to this reply subject, so the server cannot confirm the first and third acknowledgements.
        foreach (var index in new[] { 0, 2 })
        {
            var lost = deliveries[index].Message;
            var unconfirmed = new NatsMsg<ReadOnlyMemory<byte>>(lost.Subject, "nobody." + fixture.Stream, lost.Size, lost.Headers, lost.Data, native);
            deliveries[index] = new(new NatsJSMsg<ReadOnlyMemory<byte>>(unconfirmed, context), consumer);
        }

        // The host starts after the fetch, so its own loop receives nothing while the messages wait for AckWait.
        await host.StartAsync(token);
        var worker = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats").Consumers.Single();
        await Assert.That(async () => await worker.ReceiveBatch!(deliveries.ToArray(), new Disposition[4], token))
            .Throws<NatsNoRespondersException>();

        await Assert.That((await fixture.ConsumerAsync(token)).NumAckPending).IsEqualTo(2);
        var process = spans.Single(span => Equals(span.GetTagItem("messaging.operation.name"), "process"));
        await Assert.That(process.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(process.GetTagItem("error.type")).IsEqualTo("_OTHER");
        var acknowledgements = spans.Where(span => Equals(span.GetTagItem("messaging.operation.name"), "ack")).ToArray();
        await Assert.That(acknowledgements.Count(span => span.Status == ActivityStatusCode.Error)).IsEqualTo(2);
        await Assert.That(acknowledgements.Count(span => span.Status == ActivityStatusCode.Unset)).IsEqualTo(2);
        await Assert.That(acknowledgements.All(span => span.ParentSpanId == process.SpanId)).IsTrue();
        await host.StopAsync(token);
    }

    [Test]
    [Arguments(0)]
    [Arguments(20)]
    public async Task Stop_finishes_the_received_batch(int waitSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(2, TimeSpan.FromSeconds(waitSeconds));
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Control.Gate = release.Task;
        await fixture.PublishAsync(1, 4, token);
        await host.StartAsync(token);
        await fixture.Control.Batches.Reader.ReadAsync(token);

        // Nothing holds the lifecycle gate, so this cancels the pull before it returns.
        var stopping = transport.StopAsync(token, closeConnection: false);
        await Assert.That(stopping.IsCompleted).IsFalse();
        release.SetResult();
        await stopping;

        var info = await fixture.ConsumerAsync(token);
        await Assert.That(info.NumAckPending).IsEqualTo(0);
        await Assert.That(info.NumPending).IsEqualTo(2UL);
        await Assert.That(fixture.Control.Batches.Reader.TryRead(out _)).IsFalse();
        await host.StopAsync(token);
    }

    [Test]
    public async Task Expired_stop_deadline_cancels_the_batch_and_acknowledges_nothing()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(2, TimeSpan.Zero);
        fixture.Control.Gate = new TaskCompletionSource().Task;
        await fixture.PublishAsync(1, 2, token);
        await host.StartAsync(token);
        await fixture.Control.Batches.Reader.ReadAsync(token);

        await Assert.That(async () => await host.StopAsync(new CancellationToken(true))).Throws<OperationCanceledException>();
        await Assert.That((await fixture.ConsumerAsync(token)).NumAckPending).IsEqualTo(2);
    }

    [Test]
    public async Task Stop_handles_a_partial_batch_that_still_waits_for_more_messages()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        var consumer = await new NatsJSContext(native).GetConsumerAsync(fixture.Stream, "worker", token);
        using var pull = new CancellationTokenSource();
        using var receiver = new NatsBatchReceiver(consumer, fixture.Requests(5, TimeSpan.FromSeconds(25)), pull.Token, pull.Token);
        var receiving = receiver.ReceiveAsync().AsTask();
        await fixture.PublishAsync(1, 2, token);

        while (receiver.Deliveries.Length != 2)
        {
            await Task.Delay(10, token);
        }

        await pull.CancelAsync();
        await Assert.That(await receiving.WaitAsync(s_second * 15, token)).IsEqualTo(2);
    }

    [Test]
    [Arguments(0)]
    [Arguments(25)]
    public async Task Stop_ends_an_idle_wait_at_once(int waitSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(5, TimeSpan.FromSeconds(waitSeconds), concurrency: 2);
        await host.StartAsync(token);

        while ((await fixture.ConsumerAsync(token)).NumWaiting != 2)
        {
            await Task.Delay(10, token);
        }

        await host.StopAsync(token).WaitAsync(s_second * 15, token);
        await fixture.WaitForNoPullsAsync(token);
    }

    [Test]
    public async Task Stop_under_load_leaves_no_message_unacknowledged()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(100, TimeSpan.Zero, concurrency: 3);
        await fixture.PublishAsync(1, 2000, token);
        await host.StartAsync(token);
        await fixture.Control.Batches.Reader.ReadAsync(token);
        await host.StopAsync(token);

        // A fetch that the stop interrupted would leave its messages to AckWait.
        await Assert.That((await fixture.ConsumerAsync(token)).NumAckPending).IsEqualTo(0);
        await fixture.WaitForNoPullsAsync(token);
    }

    [Test]
    [Arguments(0)]
    [Arguments(2)]
    public async Task Consumer_survives_a_server_restart(int waitSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        // This test takes the server offline.
        await using var broker = await NatsTopologyTests.Broker.StartAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, ackWait: s_second * 5);
        using var host = fixture.Host(3, TimeSpan.FromSeconds(waitSeconds), concurrency: 2);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        await fixture.PublishAsync(1, 1, token);
        await host.StartAsync(token);
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 1 });

        var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.Connection!.ConnectionDisconnected += (_, _) =>
        {
            disconnected.TrySetResult();
            return default;
        };
        await broker.SetConnectedAsync(false, token);
        await disconnected.Task.WaitAsync(token);
        await broker.SetConnectedAsync(true, token);
        await fixture.PublishAsync(2, 4, token);
        var handled = new HashSet<int>();

        while (!handled.IsSupersetOf([2, 3, 4, 5]))
        {
            handled.UnionWith(await fixture.Control.Batches.Reader.ReadAsync(token));
        }

        await fixture.WaitForAcknowledgedAsync(token);
        await Assert.That(transport.Consumers.Single().Completion.IsCompleted).IsFalse();
        await host.StopAsync(token);
    }

    [Test]
    [Arguments(0)]
    [Arguments(1)]
    public async Task Consumer_fails_after_the_native_limit_when_no_server_answers_for_it(int waitSeconds)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(2, TimeSpan.FromSeconds(waitSeconds), configure: consumer => consumer.Options.Settings = new()
        {
            DrainOnCancel = true,
            MaxConsecutive503Errors = 2
        });
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Control.Gate = release.Task;
        await fixture.PublishAsync(1, 2, token);
        await host.StartAsync(token);
        await fixture.Control.Batches.Reader.ReadAsync(token);
        var worker = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats").Consumers.Single();

        // Without a pending request, the server cannot report the deletion to the client.
        await new NatsJSContext(native).DeleteConsumerAsync(fixture.Stream, "worker", token);
        release.SetResult();
        await Assert.That(async () => await worker.Completion.WaitAsync(token)).Throws<NatsJSException>()
            .WithMessageContaining("did not answer 2 consecutive fetches");
        // The stop reports the failure once, so disposal does not repeat it.
        await Assert.That(async () => await host.StopAsync(token)).Throws<Exception>().WithMessageContaining("did not answer 2 consecutive fetches");
    }

    [Test]
    [Arguments("wait", "at least 1 second, or TimeSpan.Zero")]
    [Arguments("max-messages", "remove MaxMsgs")]
    [Arguments("max-bytes", "MaxBytes")]
    [Arguments("threshold", "ThresholdMsgs")]
    [Arguments("expires", "Expires")]
    [Arguments("heartbeat", "IdleHeartbeat to at most half")]
    [Arguments("idle-expires", "Expires to at least 1 second")]
    [Arguments("idle-heartbeat", "IdleHeartbeat to at most half")]
    [Arguments("single-handler", "Batch requires exactly one IBatchHandler<TMessage>")]
    [Arguments("no-batch", "Add Batch(maxSize, maxWait)")]
    public async Task Unsupported_declarations_fail_at_startup_and_name_the_fix(string scenario, string fix)
    {
        var fixture = new Fixture(new()
        {
            Url = "nats://does-not-exist.invalid:4222"
        });
        var wait = scenario switch
        {
            "wait" => TimeSpan.FromMilliseconds(999),
            "idle-expires" or "idle-heartbeat" => TimeSpan.Zero,
            _ => s_second * 4
        };
        using var host = fixture.Host(scenario == "no-batch" ? 1 : 10, wait, batchHandler: scenario != "single-handler", configure: consumer =>
            {
                var settings = consumer.Options.Settings;
                consumer.Options.Settings = scenario switch
                {
                    "max-messages" => settings with { MaxMsgs = 5 },
                    "max-bytes" => settings with { MaxBytes = 1024 },
                    "threshold" => settings with { ThresholdMsgs = 1 },
                    "expires" => settings with { Expires = s_second },
                    "heartbeat" => settings with { IdleHeartbeat = s_second * 3 },
                    "idle-expires" => settings with { Expires = TimeSpan.FromMilliseconds(999) },
                    "idle-heartbeat" => settings with { Expires = s_second * 4, IdleHeartbeat = s_second * 3 },
                    _ => settings
                };
            });

        await Assert.That(async () => await host.StartAsync()).Throws<Exception>().WithMessageContaining(fix);
    }

    [Test]
    [Arguments("pinned", "PriorityPolicy")]
    [Arguments("max-batch", "MaxBatch=9")]
    [Arguments("ack-pending", "MaxAckPending=9")]
    [Arguments("max-expires", "Raise MaxExpires")]
    [Arguments("ack-wait", "must be shorter than the JetStream consumer's AckWait")]
    public async Task Limits_of_the_durable_consumer_are_checked_at_startup(string scenario, string fix)
    {
        var config = new ConsumerConfig("worker")
        {
            AckWait = scenario == "ack-wait" ? s_second * 4 : s_second * 5,
            MaxAckPending = scenario == "ack-pending" ? 9 : 10,
            MaxBatch = scenario == "max-batch" ? 9 : 10,
            MaxExpires = scenario == "max-expires" ? s_second * 3 : s_second * 4,
            PriorityPolicy = scenario == "pinned" ? ConsumerConfigPriorityPolicy.PinnedClient : null
        };
        var requests = new Fixture(new()).Requests(10, s_second * 4);
        await Assert.That(() => NatsConsumerWorker.ValidateBatch(config, requests, "events", "worker")).Throws<Exception>().WithMessageContaining(fix);
    }

    [Test]
    public async Task Limits_that_fit_the_batch_exactly_are_accepted()
    {
        var config = new ConsumerConfig("worker")
        {
            AckWait = s_second * 5,
            MaxAckPending = 10,
            MaxBatch = 10,
            MaxExpires = s_second * 4
        };
        var requests = new Fixture(new()).Requests(10, s_second * 4);
        await Assert.That(() => NatsConsumerWorker.ValidateBatch(config, requests, "events", "worker")).ThrowsNothing();
    }

    [Test]
    public async Task Startup_rejects_a_batch_wait_that_the_live_consumer_cannot_support()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, ackWait: s_second * 2);
        using var host = fixture.Host(10, s_second * 2);
        await Assert.That(async () => await host.StartAsync(token)).Throws<InvalidOperationException>().WithMessageContaining("AckWait (00:00:02)");
    }

    [Test]
    public async Task Idle_request_of_a_zero_wait_must_fit_the_live_consumer()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token, maxExpires: s_second * 2);

        using (var rejected = fixture.Host(10, TimeSpan.Zero))
        {
            // Without Settings.Expires, an idle request asks the server to wait for 30 seconds.
            await Assert.That(async () => await rejected.StartAsync(token)).Throws<InvalidOperationException>()
                .WithMessageContaining("Settings.Expires to at most 00:00:02");
        }

        // Receives a copy of every pull request for this consumer.
        await using var requests = await native.SubscribeCoreAsync<byte[]>($"$JS.API.CONSUMER.MSG.NEXT.{fixture.Stream}.worker", cancellationToken: token);
        await native.PingAsync(token);
        using var host = fixture.Host(10, TimeSpan.Zero, configure: consumer => consumer.Options.Settings = consumer.Options.Settings with
        {
            Expires = s_second * 2
        });
        await host.StartAsync(token);

        // The third request follows the first idle one, so the server accepted that one and let it expire.
        for (var i = 0; i < 3; i++)
        {
            await requests.Msgs.ReadAsync(token);
        }

        await fixture.PublishAsync(1, 1, token);
        await Assert.That(await fixture.Control.Batches.Reader.ReadAsync(token)).IsEquivalentTo(new[] { 1 });
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
    }

    [Test]
    public async Task Long_idle_request_uses_a_heartbeat_that_the_native_client_accepts()
    {
        using var host = new Fixture(new()).Host(10, TimeSpan.Zero, configure: consumer => consumer.Options.Settings = consumer.Options.Settings with
        {
            Expires = TimeSpan.FromMinutes(5)
        });
        var requests = NatsBatchRequests.Create(Definition(host))!;
        await Assert.That(requests.First.Expires).IsEqualTo(TimeSpan.FromMinutes(5));
        await Assert.That(requests.First.IdleHeartbeat).IsEqualTo(TimeSpan.FromSeconds(30));
    }

    [Test]
    public async Task Long_wait_uses_a_heartbeat_that_the_native_client_accepts()
    {
        var requests = new Fixture(new()).Requests(10, TimeSpan.FromMinutes(5));
        await Assert.That(requests.Batch.Expires).IsEqualTo(TimeSpan.FromMinutes(5));
        await Assert.That(requests.Batch.IdleHeartbeat).IsEqualTo(TimeSpan.FromSeconds(30));
    }

    private static ConsumerDefinition<NatsConsumerOptions> Definition(IHost host)
    {
        return (ConsumerDefinition<NatsConsumerOptions>)host.Services.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers.Single();
    }

    [Message("nats.batch.work")]
    public sealed record Work(int Value);

    public sealed class Handler(Control control) : IBatchHandler<Work>
    {
        public async ValueTask<BatchResult> HandleAsync(Batch<Work> batch, CancellationToken cancellationToken)
        {
            var gate = control.Gate;
            control.Batches.Writer.TryWrite([.. batch.Items.Select(item => item.Message.Value)]);

            foreach (var item in batch)
            {
                if (control.Failures.TryGetValue(item.Message.Value, out var failures) && failures > 0)
                {
                    control.Failures[item.Message.Value] = failures - 1;
                    item.Fail(new TimeoutException("dependency unavailable"));
                }
            }

            await gate.WaitAsync(cancellationToken);
            return BatchResult.Success;
        }
    }

    public sealed class SingleHandler : IHandler<Work>
    {
        public ValueTask HandleAsync(Work message, MessageContext context, CancellationToken cancellationToken)
        {
            return default;
        }
    }

    public sealed class Control
    {
        private volatile Task _gate = Task.CompletedTask;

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

        // The number of attempts that still fail for each value.
        internal ConcurrentDictionary<int, int> Failures
        {
            get;
        } = new();

        internal Channel<int[]> Batches
        {
            get;
        } = Channel.CreateUnbounded<int[]>();
    }

    private sealed class Fixture(NatsOpts options)
    {
        private readonly string _subject = TestContext.Current!.Isolation.GetIsolatedName("batch_orders");
        private readonly string _dead = TestContext.Current!.Isolation.GetIsolatedName("batch_dead");
        private NatsJSContext? _jetStream;

        internal string Stream
        {
            get;
        } = TestContext.Current!.Isolation.GetIsolatedName("batch");

        internal Control Control
        {
            get;
        } = new();

        // The returned connection stays usable for the whole test. It is separate from the consumer's connection.
        internal async Task<NatsConnection> ProvisionAsync(CancellationToken token, TimeSpan? ackWait = null, bool deadLetters = true,
            TimeSpan maxExpires = default)
        {
            var native = new NatsConnection(options);
            _jetStream = new(native);
            await _jetStream.CreateStreamAsync(new(Stream, [_subject]), token);

            if (deadLetters)
            {
                await CreateDeadLettersAsync(token);
            }

            await _jetStream.CreateConsumerAsync(Stream, new("worker")
            {
                AckWait = ackWait ?? TimeSpan.FromSeconds(30),
                MaxExpires = maxExpires
            }, token);
            return native;
        }

        internal async Task CreateDeadLettersAsync(CancellationToken token)
        {
            await _jetStream!.CreateStreamAsync(new(_dead, [_dead]), token);
        }

        internal NatsBatchRequests Requests(int size, TimeSpan wait)
        {
            using var host = Host(size, wait);
            return NatsBatchRequests.Create(Definition(host))!;
        }

        internal IHost Host(int size, TimeSpan wait, int concurrency = 1, bool batchHandler = true,
            Action<ConsumerBuilder<NatsConsumerOptions>>? configure = null, ILoggerProvider? logs = null)
        {
            var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();

            if (logs is not null)
            {
                builder.Logging.AddProvider(logs);
            }

            builder.Services.AddSingleton(Control);
            builder.Services.AddRelayer(relayer =>
            {
                relayer.AddMessageTypesFromThisAssembly();
                relayer.UseJsonSerializer(NatsBatchJson.Default);
                relayer.Nats("nats", nats =>
                {
                    nats.TopologyMode = TopologyMode.None;
                    nats.Options.Configure(transport =>
                    {
                        transport.ConnectionOptions = options;
                        transport.Streams.Add(new(Stream));
                        transport.Consumers.Add(new(Stream, "worker"));
                    });
                    nats.Consume("worker", consumer =>
                    {
                        if (batchHandler)
                        {
                            consumer.Handler<Handler>();
                        }
                        else
                        {
                            consumer.Handler<SingleHandler>();
                        }

                        consumer.Batch(size, wait);
                        consumer.Concurrency(concurrency);
                        consumer.Options.Stream = Stream;
                        consumer.Failures(new()
                        {
                            RetryDelays = [TimeSpan.FromMilliseconds(1)],
                            RedeliveryDelays = [],
                            DeadLetterEndpoint = _dead
                        });
                        configure?.Invoke(consumer);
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
            (await _jetStream!.PublishAsync(_subject, body, NatsUtf8PrimitivesSerializer<string>.Default, headers: Headers(), cancellationToken: token))
                .EnsureSuccess();
        }

        internal static NatsHeaders Headers()
        {
            return new()
            {
                ["ce-specversion"] = "1.0",
                ["ce-id"] = Guid.NewGuid().ToString("N"),
                ["ce-source"] = "tests",
                ["ce-type"] = "nats.batch.work;v=1",
                ["content-type"] = "application/json"
            };
        }

        internal async Task<ConsumerInfo> ConsumerAsync(CancellationToken token)
        {
            return (await _jetStream!.GetConsumerAsync(Stream, "worker", token)).Info;
        }

        // The server handles a closed connection after the client has stopped, so it can still count that client's pull for a moment.
        // The limit is shorter than an idle pull's own expiry, so a pull that nothing cancelled fails the test.
        internal async Task WaitForNoPullsAsync(CancellationToken token)
        {
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
            limit.CancelAfter(s_second * 10);

            while ((await ConsumerAsync(limit.Token)).NumWaiting != 0)
            {
                await Task.Delay(10, limit.Token);
            }
        }

        internal async Task WaitForAcknowledgedAsync(CancellationToken token)
        {
            while (await ConsumerAsync(token) is { NumPending: not 0 } or { NumAckPending: not 0 })
            {
                await Task.Delay(10, token);
            }
        }

        internal async Task<List<string>> DeadLettersAsync(CancellationToken token)
        {
            var reader = await _jetStream!.CreateConsumerAsync(_dead, new("reader"), token);
            var bodies = new List<string>();

            await foreach (var message in reader.FetchNoWaitAsync(new()
            {
                MaxMsgs = 100
            }, NatsRawSerializer<byte[]>.Default, token))
            {
                bodies.Add(Encoding.UTF8.GetString(message.Data!));
            }

            return bodies;
        }
    }
}

[JsonSerializable(typeof(NatsBatchHandlerTests.Work))]
internal partial class NatsBatchJson : JsonSerializerContext;
