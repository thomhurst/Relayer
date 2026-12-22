using Microsoft.Extensions.Logging;
using Relayer.Outbox;
using Relayer.Transports;

namespace Relayer.Tests;

/// <summary>Completion of messages that a failed batch leaves to be settled one at a time.</summary>
public sealed class OutboxDirectDispatchCompletionTests
{
    [Test]
    [MatrixDataSource]
    public async Task Expired_claim_after_a_failed_batch_warns_about_duplicate_delivery(
        [Matrix(false, true)] bool confirmed, [Matrix(false, true)] bool propagate)
    {
        var logs = new LogCapture();
        using var worker = new Worker(logs, confirmed) { Complete = static index => index == 0 ? 0 : 1 };

        await worker.RunAsync(propagate);

        var entry = logs.Take("Incomplete", "CompletionFailed").Single();
        await Assert.That(entry.Event).IsEqualTo("Incomplete");
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Warning);
        await Assert.That(entry.Message).Contains("deleted 0 of 1 sent rows");
        await Assert.That(worker.Completions).IsEquivalentTo(new[] { (0, 0L), (1, 1L) });
        await AssertSends(worker, confirmed);
        // Only the batch error, never the completion.
        await Assert.That(worker.Failures.Single()).IsAssignableTo<BatchFailure>();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failed_removal_after_a_failed_batch_is_logged_as_a_completion_failure(bool confirmed)
    {
        var removal = new InvalidOperationException("removal failed");
        var logs = new LogCapture();
        using var worker = new Worker(logs, confirmed) { Complete = index => index == 0 ? throw removal : 1 };

        await worker.RunAsync(propagateDatabaseFailures: false);

        var entry = logs.Take("Incomplete", "CompletionFailed").Single();
        await Assert.That(entry.Event).IsEqualTo("CompletionFailed");
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Exception).IsSameReferenceAs(removal);
        // The second message is still settled.
        await Assert.That(worker.Completions).IsEquivalentTo(new[] { (1, 1L) });
        await AssertSends(worker, confirmed);
        await Assert.That(worker.Failures.Single()).IsAssignableTo<BatchFailure>();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failed_removal_after_a_failed_batch_reaches_a_caller_that_asks_for_database_failures(bool confirmed)
    {
        var removal = new InvalidOperationException("removal failed");
        var logs = new LogCapture();
        using var worker = new Worker(logs, confirmed) { Complete = _ => throw removal };

        var thrown = await Assert.That(async () => await worker.RunAsync(propagateDatabaseFailures: true)).Throws<InvalidOperationException>();

        await Assert.That(thrown).IsSameReferenceAs(removal);
        await Assert.That(logs.Take("Incomplete", "CompletionFailed")).IsEmpty();
        await Assert.That(worker.Completions).IsEmpty();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Removed_messages_after_a_failed_batch_log_no_duplicate_risk(bool confirmed)
    {
        var logs = new LogCapture();
        using var worker = new Worker(logs, confirmed) { Complete = static _ => 1 };

        await worker.RunAsync(propagateDatabaseFailures: false);

        await Assert.That(logs.Take("Incomplete", "CompletionFailed")).IsEmpty();
        await Assert.That(worker.Completions).IsEquivalentTo(new[] { (0, 1L), (1, 1L) });
        await AssertSends(worker, confirmed);
    }

    private static async Task AssertSends(Worker worker, bool confirmed)
    {
        await Assert.That(worker.Transport.Batches).IsEqualTo(1);
        // A message that the broker confirmed within the failed batch is not sent again.
        await Assert.That(worker.Transport.Singles).IsEqualTo(confirmed ? 0 : 2);
        await Assert.That(worker.SendFailures).IsEqualTo(0);
    }

    private sealed class BatchFailure(bool confirmed) : Exception("batch failed"), IBatchSendFailure
    {
        public bool IsConfirmed(int messageIndex)
        {
            return confirmed;
        }
    }

    // The production loop with an in-memory claim and a scripted removal.
    private sealed class Worker(LogCapture logs, bool confirmed) : OutboxDirectDispatchWorker<List<OutboxRecord>>(
        1, 2, TimeSpan.FromMinutes(5), [new FailingBatchTransport(confirmed)], logs, null)
    {
        private int _completing;

        internal required Func<int, long> Complete
        {
            get; init;
        }

        internal List<(int Index, long Count)> Completions
        {
            get;
        } = [];

        internal List<Exception> Failures
        {
            get;
        } = [];

        internal int SendFailures
        {
            get; private set;
        }

        internal FailingBatchTransport Transport => (FailingBatchTransport)_transports["events"];

        internal async Task RunAsync(bool propagateDatabaseFailures)
        {
            List<OutboxRecord> batch =
            [
                new(Guid.CreateVersion7(), "events", "probe;v=1", new("orders", new byte[] { 0 }), DateTimeOffset.UtcNow),
                new(Guid.CreateVersion7(), "events", "probe;v=1", new("orders", new byte[] { 1 }), DateTimeOffset.UtcNow)
            ];
            await DispatchAsync(batch, default, propagateDatabaseFailures: propagateDatabaseFailures);
        }

        protected override ValueTask ClaimAsync(int count, DateTimeOffset now, DateTimeOffset expires, bool deferred,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        protected override async ValueTask<long> CompleteAsync(int offset, int count, CancellationToken cancellationToken)
        {
            await Assert.That(count).IsEqualTo(1);
            _completing = offset;
            return Complete(offset);
        }

        protected override void Completed(long count, bool recovery, bool single = false)
        {
            Completions.Add((_completing, count));
            base.Completed(count, recovery, single);
        }

        protected override ValueTask<bool> RecordSendFailureAsync(List<OutboxRecord> batch, int index, Exception error,
            CancellationToken cancellationToken, bool propagateDatabaseFailures, bool retryable = true)
        {
            SendFailures++;
            return new(false);
        }

        protected override void LogFailure(Exception error)
        {
            Failures.Add(error);
        }

        protected override List<OutboxRecord> CreateBatch()
        {
            return [];
        }

        protected override int Count(List<OutboxRecord> batch)
        {
            return batch.Count;
        }

        protected override void Append(List<OutboxRecord> batch, List<OutboxRecord> source)
        {
            batch.AddRange(source);
        }

        protected override void Sort(List<OutboxRecord> batch)
        {
            // Both rows share one endpoint.
        }

        protected override void Clear(List<OutboxRecord> batch)
        {
            batch.Clear();
        }

        protected override (string Transport, string Destination) Endpoint(List<OutboxRecord> batch, int offset)
        {
            return (batch[offset].TransportName, batch[offset].Message.Destination);
        }

        protected override void PrepareGroup(List<OutboxRecord> batch, ref int offset, int limit, ref int count)
        {
            while (offset < batch.Count && count < limit)
            {
                var row = batch[offset++];
                _claimed[count] = true;
                _claims[count] = new(row.Id, Guid.NewGuid());
                _created[count] = row.CreatedAt;
                _messages[count++] = row.Message;
            }
        }

        protected override ValueTask<int> SkipInvalidGroupAsync(List<OutboxRecord> batch, int offset,
            Exception error, bool recovery, CancellationToken cancellationToken)
        {
            throw error;
        }
    }

    private sealed class FailingBatchTransport(bool confirmed) : ITransport
    {
        public string Name => "events";

        internal int Batches
        {
            get; private set;
        }

        internal int Singles
        {
            get; private set;
        }

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                MaxBatchSize = 2
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Singles++;
            return default;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            Batches++;
            throw new BatchFailure(confirmed);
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
