using System.Diagnostics;
using System.Runtime.CompilerServices;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.AmazonSqs;

// The SDK owns request retries; workers issue new long polls after exhausted transient failures.
// FIFO polls stay single-message so SQS itself serializes groups across processes.
internal sealed partial class SqsConsumer : IAsyncDisposable
{
    private readonly IAmazonSQS _client;
    private readonly string _url;
    private readonly Func<SqsDelivery, CancellationToken, ValueTask> _receive;
    private readonly ILogger? _logger;
    private readonly TimeProvider _time;
    private readonly long[] _active;
    private readonly object _lifecycle = new();
    private WorkerRun? _run;
    private bool _disposed;

    internal ConsumerDefinition<AmazonSqsConsumerOptions> Declaration
    {
        get;
    }

    internal EndpointTelemetry? BatchDeleteMetrics
    {
        get; init;
    }

    // Set for a batch handler, which then receives each native response as one batch.
    internal SqsBatchReceiveDelegate? ReceiveBatch
    {
        get; init;
    }

    internal IAmazonSQS Client => _client;

    internal string QueueUrl => _url;

    internal bool TrackHealth
    {
        get; set;
    }

    internal SqsConsumer(ConsumerDefinition<AmazonSqsConsumerOptions> declaration, IAmazonSQS client, string url,
        Func<SqsDelivery, CancellationToken, ValueTask> receive, TimeProvider? time = null, ILogger? logger = null)
    {
        Declaration = declaration;
        _client = client;
        _url = url;
        _receive = receive;
        _time = time ?? TimeProvider.System;
        _logger = logger;
        _active = new long[declaration.Concurrency];
    }

    internal static void ValidateDeclaration(string name, AmazonSqsTransportOptions transport, ConsumerDefinition<AmazonSqsConsumerOptions> consumer,
        HandlerRegistry handlers)
    {
        ArgumentNullException.ThrowIfNull(consumer.Failure);
        ArgumentNullException.ThrowIfNull(consumer.Options.HeaderNames);
        consumer.Options.CircuitBreaker?.Validate();

        if (!transport.Queues.Any(queue => queue.QueueName == consumer.Source))
        {
            throw new InvalidOperationException($"SQS consumer '{consumer.Source}' on '{name}' needs a native CreateQueueRequest declaration.");
        }

        ValidateBatch(consumer, handlers);

        if (string.IsNullOrWhiteSpace(consumer.Failure.DeadLetterEndpoint))
        {
            throw new InvalidOperationException($"SQS consumer '{consumer.Source}': configure Failure.DeadLetterEndpoint; SQS redrive cannot attach processing failure metadata.");
        }

        if (consumer.Failure.DeadLetterEndpoint == consumer.Source)
        {
            throw new InvalidOperationException("SQS dead-letter destination must differ from its source.");
        }

        if (!transport.Queues.Any(queue => queue.QueueName == consumer.Failure.DeadLetterEndpoint))
        {
            throw new InvalidOperationException("Declare the SQS dead-letter queue in transport Options.Queues.");
        }

        if (consumer.Source.EndsWith(".fifo", StringComparison.Ordinal) != consumer.Failure.DeadLetterEndpoint.EndsWith(".fifo", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("SQS source and dead-letter queue must both be standard or both FIFO.");
        }
    }

    private static void ValidateBatch(ConsumerDefinition<AmazonSqsConsumerOptions> consumer, HandlerRegistry handlers)
    {
        if (consumer.SelectBatchHandler(handlers, "SQS", "Batch(maxSize, TimeSpan.Zero)", "a separate queue") is null)
        {
            return;
        }

        if (consumer.Source.EndsWith(".fifo", StringComparison.Ordinal))
        {
            throw new NotSupportedException($"SQS consumer '{consumer.Source}': remove Batch and use IHandler<TMessage>, or use a standard queue. FIFO queues receive one message at a time so that SQS keeps the order of each message group.");
        }

        if (consumer.BatchSize > SqsDeleteResults.MaxEntries)
        {
            throw new NotSupportedException($"SQS consumer '{consumer.Source}': use a batch size from 2 to {SqsDeleteResults.MaxEntries}. SQS returns at most {SqsDeleteResults.MaxEntries} messages in one receive.");
        }

        if (consumer.BatchWait != TimeSpan.Zero)
        {
            throw new NotSupportedException($"SQS consumer '{consumer.Source}': use Batch({consumer.BatchSize}, TimeSpan.Zero). SQS returns the messages that are ready and cannot wait for a fuller batch; WaitTimeSeconds only waits for the first message.");
        }

        if (consumer.Options.CircuitBreaker is not null)
        {
            throw new NotSupportedException($"SQS consumer '{consumer.Source}': remove CircuitBreaker or use IHandler<TMessage> without Batch. The circuit breaker measures and holds single messages.");
        }
    }

    internal Task StartAsync(CancellationToken token)
    {
        WorkerRun run;

        lock (_lifecycle)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            token.ThrowIfCancellationRequested();

            if (_run is { } previous)
            {
                if (previous.Abort.IsCancellationRequested || !previous.Started.Task.IsCompleted || !previous.Drain.IsCompletedSuccessfully)
                {
                    throw new InvalidOperationException("Recreate the host after an aborted SQS drain or stopped worker.");
                }

                if (!Volatile.Read(ref previous.Stopped))
                {
                    throw new InvalidOperationException("SQS consumer is already running.");
                }

                previous.Release();
            }

            run = new(_circuit is not null);
            Volatile.Write(ref _run, run);
        }

        Task[] workers = [];
        var launched = 0;

        try
        {
            var poll = run.Poll.Token;
            var abort = run.Abort.Token;
            var requests = new ReceiveMessageRequest[Declaration.Concurrency];

            for (var i = 0; i < requests.Length; i++)
            {
                token.ThrowIfCancellationRequested();
                poll.ThrowIfCancellationRequested();
                requests[i] = CreateRequest();
            }

            workers = new Task[requests.Length];

            for (; launched < workers.Length; launched++)
            {
                token.ThrowIfCancellationRequested();
                poll.ThrowIfCancellationRequested();
                workers[launched] = RunAsync(run, launched, requests[launched], poll, abort);
            }

            token.ThrowIfCancellationRequested();
            poll.ThrowIfCancellationRequested();
            Volatile.Write(ref run.Workers, workers);
        }
        finally
        {
            run.Drain = Task.WhenAll(workers.AsSpan(0, launched));

            if (launched == 0)
            {
                Volatile.Write(ref run.Stopped, true);
            }

            run.Started.SetResult();
        }

        return Task.CompletedTask;
    }

    private ReceiveMessageRequest CreateRequest()
    {
        var request = new ReceiveMessageRequest
        {
            QueueUrl = _url,
            MaxNumberOfMessages = Declaration.BatchSize,
            WaitTimeSeconds = 20,
            MessageAttributeNames = ["All"],
            MessageSystemAttributeNames = ["All"],
        };
        Declaration.Options.ConfigureReceive?.Invoke(request);

        if (request.QueueUrl != _url || request.MaxNumberOfMessages is not (>= 1 and <= 10) ||
            (Declaration.Source.EndsWith(".fifo", StringComparison.Ordinal) && request.MaxNumberOfMessages != 1) || request.WaitTimeSeconds is not (>= 1 and <= 20) ||
            request.VisibilityTimeout is < 0 or > 43_200 || request.ReceiveRequestAttemptId is not null ||
            request.MessageAttributeNames?.Contains("All") != true || request.MessageSystemAttributeNames?.Contains("All") != true)
        {
            throw new InvalidOperationException("SQS receive request requires the declared QueueUrl, MaxNumberOfMessages=1–10 (FIFO: 1), WaitTimeSeconds=1–20, all message/system attributes and no fixed ReceiveRequestAttemptId. Native visibility is 0–43200 seconds.");
        }

        if (Declaration.BatchSize > 1 && request.MaxNumberOfMessages != Declaration.BatchSize)
        {
            throw new InvalidOperationException($"SQS consumer '{Declaration.Source}': remove MaxNumberOfMessages ({request.MaxNumberOfMessages}) from ConfigureReceive or set it to the Batch size ({Declaration.BatchSize}). Batch(maxSize, TimeSpan.Zero) sets the native limit.");
        }

        return request;
    }

    internal SqsDelivery CreateDelivery(SqsHandlerBatch batch)
    {
        return new(_client, _url, _time)
        {
            HandlerBatch = batch
        };
    }

    private ISqsReceiveBatch? CreateBatch(int size)
    {
        if (ReceiveBatch is { } receive)
        {
            return new SqsHandlerBatch(this, receive, size);
        }

        return size > 1 ? new SqsReceiveBatch(this, size) : null;
    }

    private async Task RunAsync(WorkerRun run, int slot, ReceiveMessageRequest request, CancellationToken poll, CancellationToken abort)
    {
        // The activity that started the worker is unrelated to the messages it will receive.
        Activity.Current = null;
        using var delivery = new SqsDelivery(_client, _url, _time);
        var size = request.MaxNumberOfMessages!.Value;
        using var batch = CreateBatch(size);
        var retrySeconds = 1;

        while (!poll.IsCancellationRequested)
        {
            ReceiveMessageResponse? response = null;
            var receive = poll;
            var probe = false;

            if (_circuit is not null)
            {
                try
                {
                    (receive, probe) = await WaitForCircuitAsync(run, poll).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (poll.IsCancellationRequested)
                {
                    break;
                }

                // A probe takes one message, so a failed probe returns only that message.
                request.MaxNumberOfMessages = probe ? 1 : size;
            }

            var receivedAt = _time.GetTimestamp();

            try
            {
                response = await _client.ReceiveMessageAsync(request, receive).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (poll.IsCancellationRequested)
            {
                break;
            }
            catch (OperationCanceledException) when (receive.IsCancellationRequested)
            {
                // The circuit opened.
                continue;
            }
            catch (Exception error)
            {
                if (_logger is { } logger)
                {
                    PollFailed(logger, error, Declaration.Source);
                }

                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(retrySeconds), _time, poll).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (poll.IsCancellationRequested)
                {
                    break;
                }

                retrySeconds = Math.Min(retrySeconds * 2, 30);
                continue;
            }
            finally
            {
                // Keep the reservation until a received message reaches the circuit. Otherwise another worker could poll
                // for a second message, which the circuit rejects after it has used one of its receives.
                if (probe && response?.Messages is not { Count: > 0 })
                {
                    Volatile.Write(ref _probePolling, 0);
                }
            }

            retrySeconds = 1;

            if (response.Messages is not { Count: > 0 })
            {
                continue;
            }
            // A poll that won the stop race still drains every returned message before clients close.
            if (batch is not null && !probe)
            {
                if (TrackHealth)
                {
                    Volatile.Write(ref _active[slot], _time.GetUtcNow().UtcTicks);
                }

                try
                {
                    await batch.ProcessAsync(response, receivedAt, abort).ConfigureAwait(false);
                }
                finally
                {
                    if (TrackHealth)
                    {
                        Volatile.Write(ref _active[slot], 0);
                    }
                }

                continue;
            }

            try
            {
                delivery.Prepare(response.Messages[0], receivedAt, response.ResponseMetadata?.RequestId);

                if (TrackHealth)
                {
                    Volatile.Write(ref _active[slot], _time.GetUtcNow().UtcTicks);
                }

                await _receive(delivery, abort).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (abort.IsCancellationRequested)
            {
                break;
            }
            catch (Exception error)
            {
                // No delete on a pipeline/copy/settlement failure. Native visibility makes it available again.
                if (_logger is { } logger)
                {
                    ProcessingFailed(logger, error, Declaration.Source);
                }
            }
            finally
            {
                if (TrackHealth)
                {
                    Volatile.Write(ref _active[slot], 0);
                }

                delivery.Clear();

                if (probe)
                {
                    Volatile.Write(ref _probePolling, 0);
                }
            }
        }
    }

    // Serial handlers can retain their contexts at the settlement boundary. The native batch
    // response then releases each pipeline separately, including its tracing/error observers.
    internal sealed class SqsReceiveBatch : ISqsReceiveBatch
    {
        private readonly SqsConsumer _owner;
        private readonly SqsBatchSlot[] _slots;
        private readonly DeleteMessageBatchRequest _delete;

        internal SqsReceiveBatch(SqsConsumer owner, int size)
        {
            _owner = owner;
            _slots = new SqsBatchSlot[size];

            for (var i = 0; i < size; i++)
            {
                _slots[i] = new(owner._client, owner._url, owner._time, i);
            }

            _delete = new()
            {
                QueueUrl = owner._url,
                Entries = new(size)
            };
        }

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
        public async ValueTask ProcessAsync(ReceiveMessageResponse response, long receivedAt, CancellationToken abort)
        {
            var started = 0;
            _delete.Entries.Clear();

            for (var i = 0; i < response.Messages.Count && !abort.IsCancellationRequested; i++)
            {
                var slot = _slots[i];
                slot.Reset();
                slot.Delivery.Prepare(response.Messages[i], receivedAt, response.ResponseMetadata?.RequestId);
                slot.Process(_owner, abort);
                started++;
                await slot.Ready.ConfigureAwait(false);

                if (slot.PendingDelete)
                {
                    _delete.Entries.Add(slot.Entry);
                }
            }

            DeleteMessageBatchResponse? deleted = null;
            Exception? failure = null;
            TimeSpan? duration = null;

            if (_delete.Entries.Count > 0)
            {
                var requestStart = _owner.BatchDeleteMetrics is { DurationEnabled: true } ? Stopwatch.GetTimestamp() : 0;

                try
                {
                    deleted = await _owner._client.DeleteMessageBatchAsync(_delete, abort).ConfigureAwait(false);
                }
                catch (Exception error)
                {
                    failure = error;
                }

                if (requestStart != 0)
                {
                    duration = Stopwatch.GetElapsedTime(requestStart);
                }
            }

            var batchFailed = CompleteDeletes(started, deleted, failure);

            if (duration is { } elapsed)
            {
                _owner.BatchDeleteMetrics!.RecordDuration(elapsed, batchFailed);
            }

            for (var i = 0; i < started; i++)
            {
                await _slots[i].Processing.ConfigureAwait(false);
                _slots[i].Entry.ReceiptHandle = null;
            }

            _delete.Entries.Clear();
        }

        private bool CompleteDeletes(int started, DeleteMessageBatchResponse? deleted, Exception? failure)
        {
            Span<int> results = stackalloc int[SqsDeleteResults.MaxEntries];
            SqsDeleteResults.Read(deleted, results);
            var batchFailed = false;
            var requestId = deleted?.ResponseMetadata?.RequestId;

            for (var i = 0; i < started; i++)
            {
                var slot = _slots[i];

                if (!slot.PendingDelete)
                {
                    continue;
                }

                var error = SqsDeleteResults.GetError(deleted, results[i], failure);
                batchFailed |= error is not null;
                slot.DeleteRequestId = requestId;
                slot.CompleteDelete(error);
            }

            return batchFailed;
        }

        public void Dispose()
        {
            foreach (var slot in _slots)
            {
                slot.Dispose();
            }
        }
    }

    internal ValueTask Receive(SqsDelivery delivery, CancellationToken abort)
    {
        return _receive(delivery, abort);
    }

    internal void ReportProcessingFailure(Exception error)
    {
        if (_logger is { } logger)
        {
            ProcessingFailed(logger, error, Declaration.Source);
        }
    }

    internal async Task StopAsync(CancellationToken token)
    {
        WorkerRun? run;

        lock (_lifecycle)
        {
            run = _run;
            run?.Retain();
        }

        if (run is null)
        {
            return;
        }

        try
        {
            await StopAsync(run, token).ConfigureAwait(false);
        }
        finally
        {
            run.Release();
        }
    }

    private static async Task StopAsync(WorkerRun run, CancellationToken token)
    {
        try
        {
            if (!run.Poll.IsCancellationRequested)
            {
                run.Poll.Cancel();
            }

            // A host deadline can bypass the control gate while a worker is still starting.
            await run.Started.Task.WaitAsync(token).ConfigureAwait(false);
            await run.Drain.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            if (!run.Abort.IsCancellationRequested)
            {
                run.Abort.Cancel();
            }

            throw;
        }
        finally
        {
            Volatile.Write(ref run.Stopped, true);
        }
    }

    internal (bool IsIdle, DateTimeOffset LastProgressAt)? GetHealthState()
    {
        if (!TrackHealth || Volatile.Read(ref _run) is not { } run || Volatile.Read(ref run.Stopped) ||
            Volatile.Read(ref run.Workers) is not { Length: > 0 } workers)
        {
            return null;
        }

        foreach (var worker in workers)
        {
            if (worker.IsFaulted)
            {
                throw new InvalidOperationException("SQS receive worker stopped. Recreate the host after correcting the native client failure.", worker.Exception);
            }
        }

        var oldest = long.MaxValue;

        for (var i = 0; i < _active.Length; i++)
        {
            var timestamp = Volatile.Read(ref _active[i]);

            if (timestamp != 0 && timestamp < oldest)
            {
                oldest = timestamp;
            }
        }

        return oldest == long.MaxValue ? (true, _time.GetUtcNow()) : (false, new(oldest, TimeSpan.Zero));
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "SQS long poll failed for {Source}; the next native poll will retry connectivity.")]
    private static partial void PollFailed(ILogger logger, Exception exception, string source);

    [LoggerMessage(Level = LogLevel.Error, Message = "SQS handling failed for {Source}; the message remains available for native redelivery.")]
    private static partial void ProcessingFailed(ILogger logger, Exception exception, string source);

    public async ValueTask DisposeAsync()
    {
        WorkerRun? run;

        lock (_lifecycle)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            run = _run;
            Volatile.Write(ref _run, null);
        }

        if (run is null)
        {
            _circuit?.Dispose();
            return;
        }

        run.Abort.Cancel();

        try
        {
            await StopAsync(run, CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            _circuit?.Dispose();
            run.Release();
        }
    }

    private sealed class WorkerRun
    {
        // The consumer owns one reference. Each stop keeps the sources alive through cancellation and drain.
        private int _references = 1;

        internal readonly CancellationTokenSource Poll = new();
        internal readonly CancellationTokenSource Abort = new();
        internal readonly TaskCompletionSource Started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Task Drain = Task.CompletedTask;
        internal Task[]? Workers;
        internal bool Stopped;
        // Only with a circuit breaker.
        private CircuitPolls? _circuitPolls;

        internal WorkerRun(bool circuit)
        {
            _circuitPolls = circuit ? new(Poll.Token) : null;
        }

        internal CancellationToken CircuitToken => Volatile.Read(ref _circuitPolls)!.Token;

        internal void CancelCircuitPolls()
        {
            Interlocked.Exchange(ref _circuitPolls, new(Poll.Token))!.Cancel();
        }

        internal void Retain()
        {
            Interlocked.Increment(ref _references);
        }

        internal void Release()
        {
            if (Interlocked.Decrement(ref _references) == 0)
            {
                _circuitPolls?.Cancel();
                Poll.Dispose();
                Abort.Dispose();
            }
        }
    }

    // Every poll that starts while the circuit stays closed shares one source, so a poll allocates nothing.
    private sealed class CircuitPolls
    {
        private readonly CancellationTokenSource _source;

        internal CircuitPolls(CancellationToken poll)
        {
            _source = CancellationTokenSource.CreateLinkedTokenSource(poll);
            // Read once: a worker can use this token after the source is disposed.
            Token = _source.Token;
        }

        internal CancellationToken Token
        {
            get;
        }

        internal void Cancel()
        {
            _source.Cancel();
            _source.Dispose();
        }
    }
}

// Processes every message of one native receive, including settlement. A worker owns one and reuses it.
internal interface ISqsReceiveBatch : IDisposable
{
    ValueTask ProcessAsync(ReceiveMessageResponse response, long receivedAt, CancellationToken abort);
}
