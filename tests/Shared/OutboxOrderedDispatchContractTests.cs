using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Relayer.Pipeline;
using Relayer.Tests;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.TestFixtures;

public abstract class OutboxOrderedDispatchContractTests
{
    protected static DateTimeOffset EnqueuedAt => new(2025, 1, 1, 0, 0, 0, TimeSpan.Zero);

    protected abstract Task<OrderedFixture> CreateFixtureAsync();

    public enum HeadState
    {
        Future,
        Claimed,
        Parked
    }

    protected sealed record Row(Guid Id, int Attempts, string? Error, bool HasClaimToken, bool HasClaimExpiry);

    protected abstract class OrderedFixture : IAsyncDisposable
    {
        public abstract OrderedWorker Worker(RecordingTransport transport, TimeProvider? clock = null,
            RelayerInstrumentation? instrumentation = null, IServiceScopeFactory? scopes = null, ILoggerFactory? loggers = null, TimeSpan? lease = null);

        public abstract Task Insert(Guid id, int? lane, string orderingKey = "customer-Ã©");

        public abstract Task SetRouting(Guid id, string transport = "events", string? orderingKey = "customer-Ã©", string destination = "orders");

        public abstract Task SetHeadState(Guid id, HeadState state);

        public abstract Task MakeReady(Guid id);

        public abstract Task<Row[]> ReadRows();

        public abstract Task<long> CountLeases();

        public abstract Task DropLeases();

        // The database's clock decides when a claim expires.
        public abstract Task<DateTime> ReadClock();

        public abstract ValueTask DisposeAsync();
    }

    protected abstract class OrderedWorker : IDisposable
    {
        // A stop cancels the send but lets the worker finish the batch.
        public abstract ValueTask<int> DispatchLaneAsync(int lane, CancellationToken stoppingToken = default);

        public abstract Task StartAsync(CancellationToken cancellationToken);

        public abstract Task StopAsync(CancellationToken cancellationToken);

        public abstract void Dispose();
    }

    [Test]
    public async Task Dispatch_lag_measures_each_send_from_enqueue_and_excludes_preparation_failures()
    {
        await using var fixture = await CreateFixtureAsync();
        await fixture.Insert(Id(1), 0);
        using var instrumentation = new RelayerInstrumentation();
        using var listener = new MeterListener();
        var seconds = new List<double>();
        listener.EnableMeasurementEvents(instrumentation.DispatchLag);
        listener.SetMeasurementEventCallback<double>((_, value, _, _) => seconds.Add(value));
        listener.Start();

        var clock = new DispatchClock(EnqueuedAt.AddSeconds(2.5));
        var attempts = 0;
        var transport = new RecordingTransport((_, _) =>
        {
            // Time spent sending must not contribute to lag.
            clock.Now = clock.Now.AddSeconds(1);
            return ++attempts == 1 ? ValueTask.FromException(new IOException("broker offline")) : ValueTask.CompletedTask;
        });
        using var worker = fixture.Worker(transport, clock, instrumentation);
        await Assert.That(instrumentation.DispatchLag.Name).IsEqualTo("relayer.outbox.dispatch_lag");
        await Assert.That(instrumentation.DispatchLag.Unit).IsEqualTo("s");
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(0);
        await Assert.That(attempts).IsEqualTo(1);
        await Assert.That(seconds).IsEquivalentTo(new[] { 2.5 }, CollectionOrdering.Matching);

        await fixture.MakeReady(Id(1));
        clock.Now = EnqueuedAt.AddSeconds(9.25);
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(1);
        await Assert.That(transport.Ids.Single()).IsEqualTo(Id(1));
        await Assert.That(seconds).IsEquivalentTo(new[] { 2.5, 9.25 }, CollectionOrdering.Matching);

        await fixture.Insert(Id(2), 0);
        await fixture.SetRouting(Id(2), transport: "missing");
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(0);
        await Assert.That((await fixture.ReadRows()).Single().Attempts).IsEqualTo(1);
        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(seconds.Count).IsEqualTo(2);
    }

    private sealed class DispatchClock(DateTimeOffset now) : TimeProvider
    {
        public DateTimeOffset Now
        {
            get; set;
        } = now;

        public override DateTimeOffset GetUtcNow()
        {
            return Now;
        }
    }

    [Test]
    public async Task Failed_head_blocks_later_rows_and_retries_preserve_native_payload()
    {
        await using var fixture = await CreateFixtureAsync();
        // Each insert commits before the next: database insertion order wins over host UUID order.
        await fixture.Insert(Id(2), 0);
        await fixture.Insert(Id(1), 0);
        await fixture.Insert(Id(3), null);
        var fail = true;
        var transport = new RecordingTransport((_, _) => fail ? ValueTask.FromException(new InvalidOperationException("broker offline")) : ValueTask.CompletedTask);
        using var worker = fixture.Worker(transport);
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(0);
        await Assert.That(transport.Ids.Count).IsEqualTo(0);
        var rows = await fixture.ReadRows();
        await Assert.That(rows.Length).IsEqualTo(3);
        await Assert.That(rows[0]).IsEqualTo(new Row(Id(1), 0, null, false, false));
        await Assert.That(rows[1]).IsEqualTo(new Row(Id(2), 1, "System.InvalidOperationException: broker offline", false, false));
        fail = false;
        await fixture.MakeReady(Id(2)); // Retry eligibility may include a durable backoff.
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(2);
        await Assert.That(transport.Ids.SequenceEqual([Id(2), Id(1)])).IsTrue();
        await Assert.That(transport.LastBody).IsEquivalentTo(new byte[] { 7, 8, 9 }, CollectionOrdering.Matching);
        await Assert.That(transport.LastKey).IsEqualTo("customer-Ã©");
        await Assert.That(transport.LastDeliverAt).IsNull();
        await Assert.That(await fixture.ReadRows()).IsEquivalentTo(new[] { new Row(Id(3), 0, null, false, false) });
    }

    [Test]
    [Arguments("unknown_transport")]
    [Arguments("missing_key")]
    [Arguments("unsupported_endpoint")]
    public async Task Preparation_failure_commits_successful_prefix_and_stops_before_later_rows(string kind)
    {
        await using var fixture = await CreateFixtureAsync();

        for (var index = 1; index <= 3; index++)
        {
            await fixture.Insert(Id(index), 0);
        }

        switch (kind)
        {
            case "unknown_transport":
                await fixture.SetRouting(Id(2), transport: "missing");
                break;
            case "missing_key":
                await fixture.SetRouting(Id(2), orderingKey: null);
                break;
            case "unsupported_endpoint":
                await fixture.SetRouting(Id(2), destination: "unsupported");
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(kind));
        }

        var transport = new RecordingTransport();
        using var worker = fixture.Worker(transport);
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(1);
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(0);
        await Assert.That(transport.Ids.SequenceEqual([Id(1)])).IsTrue();
        var rows = await fixture.ReadRows();
        await Assert.That(rows.Length).IsEqualTo(2);
        await Assert.That(rows[0].Id).IsEqualTo(Id(2));
        await Assert.That(rows[0].Attempts).IsEqualTo(2);
        await Assert.That(string.IsNullOrEmpty(rows[0].Error)).IsFalse();
        await Assert.That(rows[0].HasClaimToken || rows[0].HasClaimExpiry).IsFalse();
        await Assert.That(rows[1]).IsEqualTo(new Row(Id(3), 0, null, false, false));
        await fixture.SetRouting(Id(2));
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(2);
        await Assert.That(transport.Ids.SequenceEqual([Id(1), Id(2), Id(3)])).IsTrue();
        await Assert.That((await fixture.ReadRows()).Length).IsEqualTo(0);
    }

    [Test]
    [Arguments(HeadState.Future)]
    [Arguments(HeadState.Claimed)]
    [Arguments(HeadState.Parked)]
    public async Task Ineligible_head_is_never_skipped(HeadState state)
    {
        await using var fixture = await CreateFixtureAsync();
        await fixture.Insert(Id(1), 0);
        await fixture.Insert(Id(2), 0);
        await fixture.SetHeadState(Id(1), state);
        var transport = new RecordingTransport();
        using var worker = fixture.Worker(transport);
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(0);
        await Assert.That(transport.Ids.Count).IsEqualTo(0);
        var rows = await fixture.ReadRows();
        await Assert.That(rows.Length).IsEqualTo(2);
        await Assert.That(rows[1]).IsEqualTo(new Row(Id(2), 0, null, false, false));
        await fixture.MakeReady(Id(1));
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(2);
        await Assert.That(transport.Ids.SequenceEqual([Id(1), Id(2)])).IsTrue();
        await Assert.That((await fixture.ReadRows()).Length).IsEqualTo(0);
    }

    [Test]
    public async Task Parked_keys_do_not_block_other_keys_in_the_same_lane()
    {
        await using var fixture = await CreateFixtureAsync();
        await fixture.Insert(Id(1), 0);
        await fixture.Insert(Id(2), 0);
        await fixture.Insert(Id(3), 0, "other-key");
        await fixture.SetHeadState(Id(1), HeadState.Parked);
        var transport = new RecordingTransport();
        using var worker = fixture.Worker(transport);
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(1);
        await Assert.That(transport.Ids.SequenceEqual([Id(3)])).IsTrue();
        await Assert.That((await fixture.ReadRows()).Select(row => row.Id)).IsEquivalentTo(new[] { Id(1), Id(2) });
        await fixture.MakeReady(Id(1));
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(2);
        await Assert.That(transport.Ids.SequenceEqual([Id(3), Id(1), Id(2)])).IsTrue();
        await Assert.That((await fixture.ReadRows()).Length).IsEqualTo(0);
    }

    [Test]
    public async Task Unsupported_native_ordering_keeps_rows_durable_without_sending()
    {
        await using var fixture = await CreateFixtureAsync();
        await fixture.Insert(Id(1), 0);
        await fixture.Insert(Id(2), 0);
        var transport = new RecordingTransport { Ordered = false };
        using var worker = fixture.Worker(transport);
        await Assert.That(await worker.DispatchLaneAsync(0)).IsEqualTo(0);
        await Assert.That(transport.Ids.Count).IsEqualTo(0);
        var rows = await fixture.ReadRows();
        await Assert.That(rows.Length).IsEqualTo(2);
        await Assert.That(rows[0].Id).IsEqualTo(Id(1));
        await Assert.That(rows[0].Attempts).IsEqualTo(1);
        await Assert.That(string.IsNullOrEmpty(rows[0].Error)).IsFalse();
        await Assert.That(rows[0].HasClaimToken || rows[0].HasClaimExpiry).IsFalse();
        await Assert.That(rows[1]).IsEqualTo(new Row(Id(2), 0, null, false, false));
    }

    [Test]
    public async Task Failed_send_is_logged_once_with_its_original_exception()
    {
        await using var fixture = await CreateFixtureAsync();
        await fixture.Insert(Id(1), 0);
        var failure = new IOException("broker offline");
        var transport = new RecordingTransport((_, _) => ValueTask.FromException(failure));
        using var logs = new LogCapture();
        using var loggers = LoggerFactory.Create(logging => logging.AddProvider(logs));
        using var worker = fixture.Worker(transport, loggers: loggers);

        await worker.DispatchLaneAsync(0);

        var entry = await Assert.That(logs.Take("DispatchFailed")).HasSingleItem();
        await Assert.That(entry!.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Exception).IsSameReferenceAs(failure);
    }

    [Test]
    public async Task Failed_lease_release_is_logged_once_as_a_warning_when_the_worker_stops()
    {
        await using var fixture = await CreateFixtureAsync();
        await fixture.DropLeases();
        using var logs = new LogCapture();
        using var loggers = LoggerFactory.Create(logging => logging.AddProvider(logs));
        using var worker = fixture.Worker(new RecordingTransport(), loggers: loggers);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));

        await worker.StartAsync(timeout.Token);
        // Joining the worker group uses the same table, so this error shows that the worker is running.
        var joining = await logs.NextAsync("DispatchFailed", timeout.Token);
        await worker.StopAsync(timeout.Token);

        await Assert.That(joining.Level).IsEqualTo(LogLevel.Error);
        var entry = await Assert.That(logs.Take("ReleaseFailed")).HasSingleItem();
        await Assert.That(entry!.Level).IsEqualTo(LogLevel.Warning);
        await Assert.That(entry.Message).StartsWith("Could not release ordered outbox leases");
        await Assert.That(entry.Exception).IsAssignableTo<DbException>();
        await Assert.That(entry.Exception!.Message).Contains("leases");
    }

    public enum StoppedSend
    {
        Cancelled,
        Accepted,
        Classifying
    }

    [Test]
    [Arguments(StoppedSend.Cancelled)]
    [Arguments(StoppedSend.Accepted)]
    [Arguments(StoppedSend.Classifying)]
    public async Task Stop_during_a_batch_records_the_accepted_messages_and_a_restart_sends_only_the_rest(StoppedSend second)
    {
        await using var fixture = await CreateFixtureAsync();

        for (var index = 1; index <= 3; index++)
        {
            await fixture.Insert(Id(index), 0);
        }

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var services = new ServiceCollection()
            .AddSingleton<IFailureClassifier>(new StoppingClassifier(() =>
            {
                entered.TrySetResult();
                stopping.Task.WaitAsync(timeout.Token).GetAwaiter().GetResult();
            })).BuildServiceProvider();
        var sends = 0;
        var transport = new RecordingTransport(async (_, token) =>
        {
            if (++sends != 2)
            {
                return;
            }

            token.Register(() => stopping.TrySetResult());

            if (second == StoppedSend.Classifying)
            {
                throw new IOException("broker offline");
            }

            entered.TrySetResult();
            await stopping.Task;
            // The native operation is still unwinding; stop must join it.
            await release.Task;

            if (second == StoppedSend.Cancelled)
            {
                throw new OperationCanceledException(token);
            }
        });

        using (var worker = fixture.Worker(transport, scopes: second == StoppedSend.Classifying ? services.GetRequiredService<IServiceScopeFactory>() : null))
        {
            await worker.StartAsync(timeout.Token);
            await entered.Task.WaitAsync(timeout.Token);
            var stop = worker.StopAsync(timeout.Token);

            if (second != StoppedSend.Classifying)
            {
                await stopping.Task.WaitAsync(timeout.Token);
                await Assert.That(stop.IsCompleted).IsFalse();
            }

            release.SetResult();
            await stop.WaitAsync(timeout.Token);
        }

        var accepted = second == StoppedSend.Accepted ? 2 : 1;
        await Assert.That(sends).IsEqualTo(2);
        await Assert.That(transport.Ids).IsEquivalentTo(Enumerable.Range(1, accepted).Select(Id), CollectionOrdering.Matching);
        await Assert.That(await fixture.ReadRows()).IsEquivalentTo(
            Enumerable.Range(accepted + 1, 3 - accepted).Select(static index => new Row(Id(index), 0, null, false, false)), CollectionOrdering.Matching);
        await Assert.That(await fixture.CountLeases()).IsEqualTo(0L);

        var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var remaining = 3 - accepted;
        var next = new RecordingTransport((_, _) =>
        {
            if (--remaining == 0)
            {
                drained.TrySetResult();
            }

            return ValueTask.CompletedTask;
        });
        using var restarted = fixture.Worker(next);
        await restarted.StartAsync(timeout.Token);
        await drained.Task.WaitAsync(timeout.Token);
        await restarted.StopAsync(timeout.Token);
        await Assert.That(next.Ids).IsEquivalentTo(Enumerable.Range(accepted + 1, 3 - accepted).Select(Id), CollectionOrdering.Matching);
        await Assert.That(await fixture.ReadRows()).IsEmpty();
    }

    public enum ExpiredSend
    {
        Accepted,
        Retried,
        DeadLettered,
        Discarded,
        Stopped
    }

    [Test]
    [Arguments(ExpiredSend.Accepted, "after native send")]
    [Arguments(ExpiredSend.Retried, "while recording a dispatch failure")]
    [Arguments(ExpiredSend.DeadLettered, "while recording a dispatch failure")]
    [Arguments(ExpiredSend.Discarded, "while discarding a failed send")]
    [Arguments(ExpiredSend.Stopped, "while stopping")]
    public async Task Claim_that_expires_during_a_send_stops_the_batch_and_keeps_every_message(ExpiredSend outcome, string reason)
    {
        await using var fixture = await CreateFixtureAsync();
        await fixture.Insert(Id(1), 0);
        await fixture.Insert(Id(2), 0);
        // The shortest lease the workers accept.
        var lease = TimeSpan.FromSeconds(1);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        using var stop = new CancellationTokenSource();
        var action = outcome switch
        {
            ExpiredSend.DeadLettered => FailureAction.DeadLetter,
            ExpiredSend.Discarded => FailureAction.Discard,
            _ => FailureAction.Retry
        };
        await using var services = new ServiceCollection()
            .AddSingleton<IFailureClassifier>(new FailureClassifierBuilder().On<IOException>(action).Build())
            .BuildServiceProvider();
        var sends = 0;
        var transport = new RecordingTransport(async (_, token) =>
        {
            sends++;
            // The worker's open transaction hides the claim. It was taken before this send, so it expires before a lease that starts now.
            var expired = await fixture.ReadClock() + lease;

            while (await fixture.ReadClock() <= expired)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(50), timeout.Token);
            }

            if (outcome == ExpiredSend.Stopped)
            {
                await stop.CancelAsync();
                token.ThrowIfCancellationRequested();
            }

            if (outcome != ExpiredSend.Accepted)
            {
                throw new IOException("broker offline");
            }
        });

        using (var worker = fixture.Worker(transport, new StoppedClock(), scopes: services.GetRequiredService<IServiceScopeFactory>(), lease: lease))
        {
            await Assert.That(async () => await worker.DispatchLaneAsync(0, stop.Token))
                .Throws<InvalidOperationException>()
                .WithMessageContaining("claim expired " + reason);
        }

        await Assert.That(sends).IsEqualTo(1);
        await Assert.That(await fixture.ReadRows()).IsEquivalentTo(
            new[] { new Row(Id(1), 0, null, false, false), new Row(Id(2), 0, null, false, false) }, CollectionOrdering.Matching);

        // Another worker can send both messages at once, in order.
        var next = new RecordingTransport();
        using var recovery = fixture.Worker(next);
        await Assert.That(await recovery.DispatchLaneAsync(0)).IsEqualTo(2);
        await Assert.That(next.Ids).IsEquivalentTo(new[] { Id(1), Id(2) }, CollectionOrdering.Matching);
        await Assert.That(await fixture.ReadRows()).IsEmpty();
    }

    // The worker starts sends only in the first quarter of its lease. A stopped clock keeps a slow server from using that up.
    private sealed class StoppedClock : TimeProvider
    {
        public override long GetTimestamp()
        {
            return 0;
        }
    }

    // Holds the decision until the stop arrives, then observes the cancellation.
    private sealed class StoppingClassifier(Action waitForStop) : IFailureClassifier
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            waitForStop();
            context.CancellationToken.ThrowIfCancellationRequested();
            return FailureAction.Retry;
        }
    }

    private static Guid Id(int number)
    {
        return Guid.Parse($"01900000-0000-7000-8000-{number:x12}");
    }

    protected sealed class RecordingTransport(Func<OutgoingMessage, CancellationToken, ValueTask>? send = null) : ITransport
    {
        public string Name => "events";

        public ConcurrentQueue<Guid> Ids
        {
            get;
        } = new();

        public byte[]? LastBody
        {
            get; private set;
        }

        public string? LastKey
        {
            get; private set;
        }

        public DateTimeOffset? LastDeliverAt
        {
            get; private set;
        }

        public bool Ordered
        {
            get; init;
        } = true;

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = Ordered && endpoint != "unsupported"
            };
        }

        public async ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            if (send is not null)
            {
                await send(message, cancellationToken);
            }

            Ids.Enqueue(Guid.Parse(message.Headers.Span[0].Value.ToString()));
            LastBody = message.Body.ToArray();
            LastKey = message.OrderingKey?.ToString();
            LastDeliverAt = message.DeliverAt;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return new(new TopologyReport([]));
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }
    }
}
