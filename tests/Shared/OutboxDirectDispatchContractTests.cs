using System.Collections.Concurrent;
using Relayer.Testing;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.TestFixtures;

public abstract class OutboxDirectDispatchContractTests
{

    protected abstract Task<DispatchFixture> CreateFixtureAsync(RecordingTransport transport, int batchSize = 100,
        int queueCapacity = 256);

    protected abstract class DispatchFixture : IAsyncDisposable
    {
        public abstract Task<DispatchSession> OpenSessionAsync();

        public abstract Task<Row[]> ReadRowsAsync();

        // Drain committed work before returning. Tests release blocked native sends first.
        public abstract Task StopAsync();

        public abstract ValueTask RecoverAsync(OutboxRecord[] records, CancellationToken cancellationToken = default);

        // The instrumentation the store's outbox and dispatcher report committed and settled rows through.
        public abstract RelayerInstrumentation Instrumentation
        {
            get;
        }

        public abstract ValueTask DisposeAsync();

        public async Task CommitAsync(params OutboxRecord[] records)
        {
            await using var session = await OpenSessionAsync();
            await session.BeginTransactionAsync();

            foreach (var record in records)
            {
                await session.EnlistAsync(record);
            }

            await session.SaveAsync();
            await session.CommitAsync();
        }
    }

    // One application scope can reuse its buffers across multiple native transactions.
    protected abstract class DispatchSession : IAsyncDisposable
    {
        public abstract Task BeginTransactionAsync();

        public abstract ValueTask EnlistAsync(OutboxRecord record);

        public abstract Task SaveAsync();

        public abstract Task CommitAsync();

        public abstract Task RollbackAsync();

        public abstract ValueTask DisposeAsync();
    }

    protected readonly record struct Row(Guid Id, int Attempts, string? Error, bool HasClaim, bool HasClaimExpiry);

    [Test]
    public async Task Explicit_transactions_dispatch_only_after_commit_and_rollback_never_sends()
    {
        var transport = new RecordingTransport { Block = true };
        await using var fixture = await CreateFixtureAsync(transport);
        var committed = Record(2);

        await using (var session = await fixture.OpenSessionAsync())
        {
            await session.BeginTransactionAsync();
            await session.EnlistAsync(Record(1));
            await session.SaveAsync();
            await session.RollbackAsync();
            await session.BeginTransactionAsync();
            await session.EnlistAsync(committed);
            await session.SaveAsync();
            await Assert.That(transport.Entered.Task.IsCompleted).IsFalse();
            await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
            await session.CommitAsync();
            await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[] { new Row(committed.Id, 0, null, true, true) });
        }
        // The native send outlives the application scope and its transaction.
        transport.Release.TrySetResult();
        await fixture.StopAsync();
        await Assert.That(transport.Received.Select(sent => sent.Body[0])).IsEquivalentTo(new byte[] { 2 });
        await Assert.That(Identity(transport.Received.Single())).IsEqualTo(committed.Id);
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
    }

    [Test]
    public async Task Pending_native_batch_keeps_original_bytes_while_later_transactions_reuse_scoped_buffers()
    {
        var transport = new RecordingTransport { Block = true };
        await using var fixture = await CreateFixtureAsync(transport);
        var body = new byte[] { 1, 255, 0 };
        var header = new byte[] { 0xff, 0, 0xfe };
        var first = Record(1, headers: [new("same", new(header)), new("same", new("second"))], body: body);

        await using (var session = await fixture.OpenSessionAsync())
        {
            await session.BeginTransactionAsync();
            await session.EnlistAsync(first);
            await session.EnlistAsync(Record(2));
            Array.Fill(body, (byte)42);
            Array.Fill(header, (byte)42);
            await session.SaveAsync();
            await session.CommitAsync();
            await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await session.BeginTransactionAsync();
            await session.EnlistAsync(Record(3));
            await session.EnlistAsync(Record(4));
            await session.SaveAsync();
            await session.CommitAsync();
        }

        transport.Release.TrySetResult();
        await fixture.StopAsync();
        var sent = transport.Received.Single(message => Identity(message) == first.Id);
        await Assert.That(sent.Body).IsEquivalentTo(new byte[] { 1, 255, 0 }, CollectionOrdering.Matching);
        await Assert.That(sent.Headers.Select(value => value.Key)).IsEquivalentTo(new[] { "ce_id", "same", "same" }, CollectionOrdering.Matching);
        await Assert.That(sent.Headers[1].Value).IsEquivalentTo(new byte[] { 0xff, 0, 0xfe }, CollectionOrdering.Matching);
        await Assert.That(sent.Headers[2].Value).IsEquivalentTo("second"u8.ToArray(), CollectionOrdering.Matching);
        await Assert.That(transport.Received.Select(message => message.Body[0])).IsEquivalentTo(new byte[] { 1, 2, 3, 4 });
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
    }

    [Test]
    public async Task Native_batch_limits_and_destinations_bound_sends()
    {
        var transport = new RecordingTransport();
        await using var fixture = await CreateFixtureAsync(transport, batchSize: 3);
        await fixture.CommitAsync(Record(1, "alpha"), Record(2, "beta"), Record(3, "alpha"), Record(4, "single"),
            Record(5, "alpha"), Record(6, "beta"), Record(7, "single"));
        await fixture.StopAsync();
        await Assert.That(transport.Calls.Select(call => $"{call.Destination}:{call.Count}")).IsEquivalentTo(new[]
        { "alpha:2", "alpha:1", "beta:2", "single:1", "single:1" });
        await transport.AssertDeliveriesAsync(("alpha", 1), ("beta", 2), ("alpha", 3), ("single", 4),
            ("alpha", 5), ("beta", 6), ("single", 7));
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
    }

    [Test]
    public async Task Queued_commits_share_native_batches_without_waiting_or_crossing_destinations()
    {
        var transport = new RecordingTransport { Block = true };
        await using var fixture = await CreateFixtureAsync(transport, batchSize: 4);
        // Hold the first send so all following commits are immediately available to the reader.
        await fixture.CommitAsync(Record(0));
        await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));

        await using (var session = await fixture.OpenSessionAsync())
        {
            foreach (var record in new[] { Record(1, "alpha"), Record(2, "beta"), Record(3, "alpha"), Record(4, "beta"), Record(5, "alpha") })
            {
                await session.BeginTransactionAsync();
                await session.EnlistAsync(record);
                await session.SaveAsync();
                await session.CommitAsync();
            }
        }

        transport.Release.TrySetResult();
        await fixture.StopAsync();
        await Assert.That(transport.Calls.Select(call => $"{call.Destination}:{call.Count}")).IsEquivalentTo(new[]
        { "destination:1", "alpha:2", "beta:2", "alpha:1" });
        await transport.AssertDeliveriesAsync(("destination", 0), ("alpha", 1), ("beta", 2), ("alpha", 3),
            ("beta", 4), ("alpha", 5));
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
    }

    [Test]
    public async Task Ordered_and_future_rows_remain_durable_while_due_unordered_rows_dispatch()
    {
        var transport = new RecordingTransport();
        await using var fixture = await CreateFixtureAsync(transport);
        var ordered = Record(1, orderingKey: new WireString(""));
        var future = Record(2, deliverAt: DateTimeOffset.UtcNow.AddDays(1));
        var due = Record(3, deliverAt: DateTimeOffset.UtcNow.AddDays(-1));
        await fixture.CommitAsync(ordered, future, due);
        await fixture.StopAsync();
        await Assert.That(transport.Received.Select(sent => sent.Body[0])).IsEquivalentTo(new byte[] { 3 });
        await Assert.That(Identity(transport.Received.Single())).IsEqualTo(due.Id);
        await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[]
        { new Row(ordered.Id, 0, null, false, false), new Row(future.Id, 0, null, false, false) });
    }

    [Test]
    public async Task Native_failure_is_recorded_once_and_does_not_prevent_next_commit_dispatch()
    {
        var transport = new RecordingTransport { FailFirst = 1 };
        await using var fixture = await CreateFixtureAsync(transport);
        var failed = Record(1);
        await fixture.CommitAsync(failed);
        await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await fixture.CommitAsync(Record(2));
        await fixture.StopAsync();
        await Assert.That(transport.Calls.Count).IsEqualTo(2);
        await Assert.That(transport.Received.Select(sent => sent.Body[0])).IsEquivalentTo(new byte[] { 2 });
        await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[]
        { new Row(failed.Id, 1, "System.InvalidOperationException: native send failed", false, false) });
    }

    [Test]
    public async Task Partial_native_batch_failure_preserves_or_completes_every_row_for_at_least_once_delivery()
    {
        var transport = new RecordingTransport { PartialFirst = 1 };
        await using var fixture = await CreateFixtureAsync(transport);
        var first = Record(1);
        var second = Record(2);
        await fixture.CommitAsync(first, second);
        await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await fixture.CommitAsync(Record(3));
        await fixture.StopAsync();
        // Unknown acceptance is retried individually; duplicate delivery is allowed.
        await Assert.That(transport.Calls.Select(call => call.Count)).IsEquivalentTo(new[] { 2, 1, 1, 1 });
        await Assert.That(transport.Received.Select(sent => sent.Body[0])).IsEquivalentTo(new byte[] { 1, 1, 2, 3 });
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
    }

    [Test]
    [Arguments(false, false, false)]
    [Arguments(false, true, false)]
    [Arguments(true, false, false)]
    [Arguments(true, true, false)]
    [Arguments(false, false, true)]
    [Arguments(true, false, true)]
    [Arguments(false, true, true)]
    [Arguments(true, true, true)]
    public async Task Rejected_row_does_not_charge_healthy_neighbours(bool recovery, bool confirmed, bool rejectedFirst)
    {
        byte rejectedValue = rejectedFirst ? (byte)1 : (byte)2;
        var transport = new RecordingTransport
        {
            RejectValue = rejectedValue,
            ConfirmedIndex = confirmed ? (rejectedFirst ? 1 : 0) : null
        };
        await using var fixture = await CreateFixtureAsync(transport);
        // Recovery exercises the same store dispatcher after losing the commit notification.
        if (recovery)
        {
            await fixture.StopAsync();
        }

        var first = Record(1);
        var second = Record(2);
        var rejected = rejectedFirst ? first : second;
        await fixture.CommitAsync(first, second);

        if (recovery)
        {
            await fixture.RecoverAsync([first, second]);
        }
        else
        {
            await fixture.StopAsync();
        }

        await Assert.That(transport.Received.Select(sent => sent.Body[0])).IsEquivalentTo(new byte[] { rejectedFirst ? (byte)2 : (byte)1 });
        await Assert.That(transport.SingleAttempts).IsEquivalentTo(confirmed ? new[] { rejectedValue } : new byte[] { 1, 2 });
        await Assert.That(transport.Calls.Select(call => call.Count)).IsEquivalentTo(confirmed ? new[] { 2, 1 } : new[] { 2, 1, 1 });
        await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[]
        { new Row(rejected.Id, 1, "System.InvalidOperationException: native send rejected", false, false) });
    }

    [Test]
    public async Task Cancellation_during_single_send_stops_isolation_without_charging_other_rows()
    {
        using var cancellation = new CancellationTokenSource();
        var transport = new RecordingTransport { PartialFirst = 1, CancelAfterSingle = cancellation };
        await using var fixture = await CreateFixtureAsync(transport);
        await fixture.StopAsync();
        var first = Record(1);
        var second = Record(2);
        await fixture.CommitAsync(first, second);
        await Assert.That(async () => await fixture.RecoverAsync([first, second], cancellation.Token))
            .Throws<OperationCanceledException>();
        await Assert.That(transport.Calls.Select(call => call.Count)).IsEquivalentTo(new[] { 2, 1 });
        await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[]
        {
            new Row(first.Id, 0, null, true, true),
            new Row(second.Id, 0, null, true, true)
        });
    }

    [Test]
    public async Task Full_queue_keeps_commit_successful_and_leaves_overflow_durable()
    {
        var transport = new RecordingTransport { Block = true };
        await using var fixture = await CreateFixtureAsync(transport, queueCapacity: 1);
        var overflow = Record(3);
        await fixture.CommitAsync(Record(1));
        await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await fixture.CommitAsync(Record(2));
        await fixture.CommitAsync(overflow);
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(3);
        transport.Release.TrySetResult();
        await fixture.StopAsync();
        await Assert.That(transport.Received.Select(sent => sent.Body[0])).IsEquivalentTo(new byte[] { 1, 2 });
        await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[] { new Row(overflow.Id, 0, null, false, false) });
    }

    [Test]
    public async Task Harness_idle_waits_for_committed_rows_until_they_are_sent()
    {
        var transport = new RecordingTransport { Block = true };
        await using var fixture = await CreateFixtureAsync(transport);
        var harness = new RelayerHarness();
        fixture.Instrumentation.Observer = harness;
        await fixture.CommitAsync(Record(1), Record(2));
        await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        var idle = harness.WaitForIdleAsync();
        await Assert.That(idle.IsCompleted).IsFalse();
        transport.Release.TrySetResult();
        await idle.WaitAsync(TimeSpan.FromSeconds(30));
        await Assert.That(transport.Received.Count).IsEqualTo(2);
        await Assert.That((await fixture.ReadRowsAsync()).Length).IsEqualTo(0);
    }

    [Test]
    public async Task Harness_idle_keeps_a_retried_row_outstanding()
    {
        var transport = new RecordingTransport { FailFirst = 1 };
        await using var fixture = await CreateFixtureAsync(transport);
        var harness = new RelayerHarness();
        fixture.Instrumentation.Observer = harness;
        var failed = Record(1);
        await fixture.CommitAsync(failed);
        await fixture.StopAsync();
        await Assert.That(await fixture.ReadRowsAsync()).IsEquivalentTo(new[]
        { new Row(failed.Id, 1, "System.InvalidOperationException: native send failed", false, false) });
        await Assert.That(harness.WaitForIdleAsync().IsCompleted).IsFalse();
    }

    private static OutboxRecord Record(byte value, string destination = "destination", WireString? orderingKey = null,
        DateTimeOffset? deliverAt = null, KeyValuePair<string, WireString>[]? headers = null, byte[]? body = null)
    {
        var id = Guid.CreateVersion7();
        KeyValuePair<string, WireString>[] wireHeaders = [new("ce_id", new(id.ToString())), .. headers ?? []];
        return new(id, "events", "dispatch.probe;v=1",
            new(destination, body ?? [value], wireHeaders, orderingKey, deliverAt),
            DateTimeOffset.UtcNow);
    }

    private static Guid Identity(Sent message)
    {
        return Guid.Parse(System.Text.Encoding.UTF8.GetString(
                message.Headers.Single(header => header.Key == "ce_id").Value));
    }

    public sealed record Sent(string BatchDestination, string Destination, byte[] Body, KeyValuePair<string, byte[]>[] Headers);

    public sealed record NativeCall(string Destination, int Count);

    public sealed class RecordingTransport : ITransport
    {
        public bool Block
        {
            get; init;
        }

        public CancellationTokenSource? CancelAfterSingle
        {
            get; init;
        }

        public string? CapabilityFailure
        {
            get; init;
        }

        public byte? RejectValue
        {
            get; init;
        }

        public int? ConfirmedIndex
        {
            get; init;
        }

        public ConcurrentQueue<byte> SingleAttempts
        {
            get;
        } = new();

        public int FailFirst;
        public int PartialFirst;

        public TaskCompletionSource Entered
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ConcurrentQueue<Sent> Received
        {
            get;
        } = new();

        public ConcurrentQueue<NativeCall> Calls
        {
            get;
        } = new();

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            if (endpoint == "alpha")
            {
                if (CapabilityFailure == "throw")
                {
                    throw new InvalidOperationException("invalid destination");
                }

                if (CapabilityFailure is "zero" or "negative")
                {
                    return new()
                    {
                        MaxBatchSize = CapabilityFailure == "zero" ? 0 : -1
                    };
                }
            }

            return new()
            {
                OrderedByKey = true,
                MaxBatchSize = endpoint == "single" ? 1 : 2
            };
        }

        public async ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Calls.Enqueue(new(message.Destination, 1));
            Entered.TrySetResult();

            if (Block)
            {
                await Release.Task.WaitAsync(cancellationToken);
            }

            if (Interlocked.Exchange(ref FailFirst, 0) != 0)
            {
                throw new InvalidOperationException("native send failed");
            }

            if (RejectValue is byte rejected)
            {
                var value = message.Body.Span[0];
                SingleAttempts.Enqueue(value);

                if (value == rejected)
                {
                    throw new InvalidOperationException("native send rejected");
                }
            }

            Record(message, message.Destination);
            CancelAfterSingle?.Cancel();
        }

        public async ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            var batchDestination = messages.Span[0].Destination;
            Calls.Enqueue(new(batchDestination, messages.Length));
            Entered.TrySetResult();

            if (Block)
            {
                await Release.Task.WaitAsync(cancellationToken);
            }

            if (RejectValue.HasValue)
            {
                if (ConfirmedIndex is int index)
                {
                    Record(messages.Span[index], batchDestination);
                    throw new PartialFailure(index);
                }

                throw new InvalidOperationException("native batch rejected");
            }

            if (Interlocked.Exchange(ref PartialFirst, 0) != 0)
            {
                Record(messages.Span[0], batchDestination);
                throw new InvalidOperationException("native send failed");
            }

            if (Interlocked.Exchange(ref FailFirst, 0) != 0)
            {
                throw new InvalidOperationException("native send failed");
            }

            for (var i = 0; i < messages.Length; i++)
            {
                Record(messages.Span[i], batchDestination);
            }
        }

        private sealed class PartialFailure(int confirmedIndex) : Exception, IBatchSendFailure
        {
            public bool IsConfirmed(int messageIndex)
            {
                return messageIndex == confirmedIndex;
            }
        }

        public async Task AssertDeliveriesAsync(params (string Destination, byte Payload)[] expected)
        {
            foreach (var sent in Received)
            {
                await Assert.That(sent.Destination).IsEqualTo(sent.BatchDestination);
            }

            await Assert.That(Received.Select(sent => (sent.Destination, sent.Body.Single()))).IsEquivalentTo(expected);
        }

        private void Record(OutgoingMessage message, string batchDestination)
        {
            // Due scheduling is handled by the outbox, not this native endpoint.
            if (message.DeliverAt is not null)
            {
                throw new NotSupportedException("Native scheduling is unavailable.");
            }

            var headers = new KeyValuePair<string, byte[]>[message.Headers.Length];

            for (var i = 0; i < headers.Length; i++)
            {
                var header = message.Headers.Span[i];
                headers[i] = new(header.Key, header.Value.Text is { } text
                    ? System.Text.Encoding.UTF8.GetBytes(text) : header.Value.Utf8.ToArray());
            }

            Received.Enqueue(new(batchDestination, message.Destination, message.Body.ToArray(), headers));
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
            return default;
        }
    }
}
