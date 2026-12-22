using System.Collections.Concurrent;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.GooglePubSub.Tests;

public sealed class GooglePubSubCircuitTests
{
    [Test]
    [Arguments(1, false)]
    [Arguments(5, false)]
    [Arguments(5, true)]
    public async Task Open_circuit_keeps_messages_in_the_subscription_until_a_probe_succeeds(int concurrency, bool legacyFlowControl)
    {
        const int Count = 5;
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency, legacyFlowControl: legacyFlowControl);
        var available = false;
        var failures = 0;
        var succeeded = new ConcurrentDictionary<int, bool>();
        app.Control.Handle = (value, _) =>
        {
            if (!Volatile.Read(ref available))
            {
                Interlocked.Increment(ref failures);
                return Unavailable();
            }

            succeeded.TryAdd(value, true);
            return default;
        };
        await app.PublishAsync(token, [.. Enumerable.Range(1, Count).Select(static value => (value, ""))]);
        await app.Host.StartAsync(token);

        // The failure that opens the circuit, then two failed probes.
        for (var pause = 1; pause <= 3; pause++)
        {
            await app.WaitForPauseAsync(pause, token);

            if (pause == 3)
            {
                // Handlers that already ran when the circuit opened can fail too. After that, only the two probes ran.
                await Assert.That(Volatile.Read(ref failures)).IsBetween(3, concurrency + 2);
                Volatile.Write(ref available, true);
            }

            app.Clock.EndBreak();
        }

        // Concurrency above one replaces the probe's subscriber to restore the configured limit.
        var configured = legacyFlowControl ? 0 : concurrency;
        var limits = concurrency == 1 ? new long[] { 1, 1, 1, 1 } : [configured, 1, 1, 1, configured];
        await PubSubCircuitApp.WaitAsync(() => succeeded.Count == Count && app.Calls.Limits.Count == limits.Length, token);
        await app.Host.StopAsync(token);
        await Assert.That(app.Calls.Limits.ToArray()).IsEquivalentTo(limits, CollectionOrdering.Matching);
        await Assert.That(app.Calls.ReturnedWhilePulling).IsEqualTo(0);
        await Assert.That(app.States.ToArray()).IsEquivalentTo(new[] { 0, 1, 2, 1, 2, 1, 2, 0 }, CollectionOrdering.Matching);
        await Assert.That(await app.CountDeadLettersAsync(token)).IsEqualTo(0);
    }

    [Test]
    public async Task Ordering_keys_keep_their_order_when_the_circuit_opens_and_closes()
    {
        const int PerKey = 4;
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 6, ordered: true);
        var available = false;
        var succeeded = new ConcurrentQueue<int>();
        app.Control.Handle = (value, _) =>
        {
            if (!Volatile.Read(ref available))
            {
                return Unavailable();
            }

            succeeded.Enqueue(value);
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
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 3, ordered: true);
        var recovered = false;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var succeeded = new ConcurrentQueue<int>();
        app.Control.Handle = async (value, cancellation) =>
        {
            if (value == 10 && !release.Task.IsCompleted)
            {
                await release.Task.WaitAsync(cancellation);
                await Unavailable();
            }

            if (value == 20 && !Volatile.Read(ref recovered))
            {
                await Unavailable();
            }

            succeeded.Enqueue(value);
        };
        // The client holds 11 behind 10 because both have key "1".
        await app.PublishAsync(token, (10, "1"), (11, "1"));
        await app.Host.StartAsync(token);
        await Assert.That(await app.Control.Values.Reader.ReadAsync(token)).IsEqualTo(10);
        await app.PublishAsync(token, (20, "2"));
        await app.WaitForPauseAsync(1, token);

        // The break ends while 10 still runs. Its failure must return 11 too, not let 11 test recovery ahead of it.
        app.Clock.EndBreak();
        await Assert.That(app.Calls.Limits.Count).IsEqualTo(1);
        Volatile.Write(ref recovered, true);
        release.SetResult();

        await PubSubCircuitApp.WaitAsync(() => succeeded.Distinct().Count() == 3, token);
        await app.Host.StopAsync(token);
        await Assert.That(succeeded.Distinct().Where(static value => value < 20)).IsEquivalentTo(new[] { 10, 11 }, CollectionOrdering.Matching);
    }

    [Test]
    public async Task Running_handler_finishes_during_the_pause_before_recovery_starts()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        // With this extension limit, the client's default stop timeout would cancel running handlers at once.
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 2, settings: static settings => settings.MaxTotalAckExtension = TimeSpan.FromSeconds(25));
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failures = 0;
        app.Control.Handle = (value, cancellation) => value == 1
            ? new(release.Task.WaitAsync(cancellation))
            : Interlocked.Increment(ref failures) == 1 ? Unavailable() : default;
        await app.Host.StartAsync(token);
        await app.PublishAsync(token, (1, ""));
        await Assert.That(await app.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await app.PublishAsync(token, (2, ""));
        await Assert.That(await app.Control.Values.Reader.ReadAsync(token)).IsEqualTo(2);
        await app.WaitForPauseAsync(1, token);
        app.Clock.EndBreak();
        await Assert.That(app.Consumer.Completion.IsCompleted).IsFalse();
        await Assert.That(app.Calls.Limits.Count).IsEqualTo(1);

        release.SetResult();
        await Assert.That(await app.Control.Values.Reader.ReadAsync(token)).IsEqualTo(2);
        await app.WaitForAcknowledgementsAsync(2, token);
        await app.Host.StopAsync(token);
        await Assert.That(app.Calls.Acknowledged).IsEqualTo(2);
        // The recovery subscriber opened its stream only after message 1 was acknowledged.
        await Assert.That(app.Calls.AcknowledgedAtPull.Take(2)).IsEquivalentTo(new[] { 0, 1 }, CollectionOrdering.Matching);
        await Assert.That(app.Calls.Returned).IsEqualTo(1);
        // A lost acknowledgement would deliver its message again.
        await Assert.That(app.Control.Values.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Stop_ends_a_pause_and_a_restarted_consumer_waits_for_the_break()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token);
        var calls = 0;
        app.Control.Handle = (_, _) => Interlocked.Increment(ref calls) == 1 ? Unavailable() : default;
        await app.PublishAsync(token, (1, ""));
        await app.Host.StartAsync(token);
        await app.Control.Values.Reader.ReadAsync(token);
        await app.WaitForPauseAsync(1, token);
        await app.Transport.StopAsync(token);
        await Assert.That(app.Consumer.Completion.IsCompletedSuccessfully).IsTrue();

        // The first restart stops again before it has a subscriber. The second waits for the break.
        await app.Transport.StartAsync(token);
        await Assert.That(app.Consumer.Completion.IsCompleted).IsFalse();
        await app.Transport.StopAsync(token);
        await Assert.That(app.Consumer.Completion.IsCompletedSuccessfully).IsTrue();
        await app.Transport.StartAsync(token);
        await Assert.That(app.Calls.Limits.Count).IsEqualTo(1);
        app.Clock.EndBreak();
        await Assert.That(await app.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await app.Transport.StopAsync(token);
        await Assert.That(app.Calls.Limits.Count).IsEqualTo(2);
    }

    [Test]
    public async Task Stop_drains_the_probe_without_starting_another_subscriber()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 2);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        app.Control.Handle = (_, cancellation) => Interlocked.Increment(ref calls) == 1 ? Unavailable() : new(release.Task.WaitAsync(cancellation));
        await app.PublishAsync(token, (1, ""));
        await app.Host.StartAsync(token);
        await app.Control.Values.Reader.ReadAsync(token);
        await app.WaitForPauseAsync(1, token);
        app.Clock.EndBreak();
        await app.Control.Values.Reader.ReadAsync(token);

        var stop = app.Host.StopAsync(token);
        await Assert.That(stop.IsCompleted).IsFalse();
        release.SetResult();
        await stop;
        await Assert.That(app.Calls.Acknowledged).IsEqualTo(1);
        await Assert.That(app.Calls.Limits.ToArray()).IsEquivalentTo(new long[] { 2, 1 }, CollectionOrdering.Matching);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Shutdown_deadline_cancels_a_handler_that_still_runs_during_the_pause(bool disposeOnly)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token, concurrency: 2, settings: static settings => settings.DisposeTimeout = TimeSpan.FromMilliseconds(100));
        app.Control.Handle = static (value, cancellation) => value == 1 ? new(Task.Delay(Timeout.Infinite, cancellation)) : Unavailable();
        await app.Host.StartAsync(token);
        await app.PublishAsync(token, (1, ""));
        await Assert.That(await app.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await app.PublishAsync(token, (2, ""));
        await app.WaitForPauseAsync(1, token);

        // The client observes only its first stop, which was the pause. It reports a hard stop as a cancelled subscriber.
        if (disposeOnly)
        {
            await Assert.That(async () => await app.Consumer.DisposeAsync().AsTask().WaitAsync(token)).Throws<OperationCanceledException>();
        }
        else
        {
            using var stopDeadline = new CancellationTokenSource();
            var stop = app.Transport.StopAsync(stopDeadline.Token);
            await stopDeadline.CancelAsync();
            await Assert.That(async () => await stop.WaitAsync(token)).Throws<AggregateException>();
        }

        await Assert.That(async () => await app.Consumer.Completion.WaitAsync(token)).Throws<OperationCanceledException>();
        await Assert.That(token.IsCancellationRequested).IsFalse();
    }

    [Test]
    public async Task Subscription_deleted_during_the_break_stops_the_host_with_the_native_cause()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token);
        app.Control.Handle = static (_, _) => Unavailable();
        await app.PublishAsync(token, (1, ""));
        await app.Host.StartAsync(token);
        await app.WaitForPauseAsync(1, token);
        await app.Broker.Subscriber.DeleteSubscriptionAsync(app.Subscription, token);
        app.Clock.EndBreak();

        var failure = await Assert.That(async () => await app.Consumer.Completion.WaitAsync(token)).Throws<RpcException>();
        await Assert.That(failure!.StatusCode).IsEqualTo(StatusCode.NotFound);
        var stopping = app.Host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
        await PubSubCircuitApp.WaitAsync(() => stopping.IsCancellationRequested, token);
    }

    [Test]
    public async Task Permanent_failures_dead_letter_without_opening_the_circuit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await PubSubCircuitApp.CreateAsync(token);
        await app.Broker.Publisher.PublishAsync(app.Topic, [PubSubCircuitApp.Message("bad-json", "")], token);
        await app.PublishAsync(token, (2, ""));
        await app.Host.StartAsync(token);
        await Assert.That(await app.Control.Values.Reader.ReadAsync(token)).IsEqualTo(2);
        await app.WaitForAcknowledgementsAsync(2, token);
        await app.Host.StopAsync(token);
        await Assert.That(await app.CountDeadLettersAsync(token)).IsEqualTo(1);
        await Assert.That(app.States.ToArray()).IsEquivalentTo(new[] { 0 });
        await Assert.That(app.Calls.Limits.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Invalid_settings_fail_before_connecting()
    {
        var services = new ServiceCollection();
        services.AddRelayer(relayer => relayer.GooglePubSub("events", transport =>
        {
            transport.Options.Configure(options =>
            {
                options.Publisher = new OfflinePublisher();
                options.Subscriber = new OfflineSubscriber();
                options.PublisherSettings.EnableMessageOrdering = true;
                options.Topics.Add(new("test", "orders"));
                options.Topics.Add(new("test", "dead"));
                options.Subscriptions.Add(new()
                {
                    Name = "projects/test/subscriptions/orders",
                    Topic = "projects/test/topics/orders"
                });
            });
            transport.Consume("projects/test/subscriptions/orders", consumer =>
            {
                consumer.Failures(new()
                {
                    DeadLetterEndpoint = "projects/test/topics/dead"
                });
                consumer.Options.CircuitBreaker = new()
                {
                    FailureRatio = 0
                };
                consumer.Handler<PubSubCircuitHandler>();
            });
        }));
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetRequiredService<ITransport>()).Throws<ArgumentOutOfRangeException>().WithMessageContaining("failureRatio");
    }

    private static ValueTask Unavailable()
    {
        return ValueTask.FromException(new TimeoutException("dependency unavailable"));
    }

    private sealed class OfflinePublisher : PublisherServiceApiClient;

    private sealed class OfflineSubscriber : SubscriberServiceApiClient;
}
