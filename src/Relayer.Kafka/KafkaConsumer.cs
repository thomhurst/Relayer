using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using Dekaf;
using Dekaf.Consumer;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Kafka;

// Wraps Dekaf's partitioned runtime (D22): native key-ordered lanes, contiguous completion tracking,
// runtime-managed commits, rebalance drain, backpressure, seek control and outstanding-record monitoring.
internal sealed class KafkaConsumer : IAsyncDisposable
{
    private static readonly Func<int, string> s_partitionText = static partition => partition.ToString(CultureInfo.InvariantCulture);
    private static readonly string[] s_commonPartitions = CreatePartitionNames();
    private readonly Func<IKafkaConsumer<byte[], byte[]>> _create;
    private IKafkaConsumer<byte[], byte[]> _native;
    private bool _ran;
    private readonly PartitionRecordProcessor<byte[], byte[]> _process;
    private readonly PartitionBatchProcessor<byte[], byte[]> _processBatch;
    private readonly PartitionedProcessingOptions _options;
    private readonly PartitionedProcessingControl _control = new();
    private readonly PartitionedProcessingMonitor? _monitor;
    private readonly ConcurrentDictionary<int, string> _partitions = new();
    private CancellationTokenSource _stop = new();
    private readonly int _concurrency;
    private PartitionedProcessingOptions _runOptions;
    private Func<KafkaProducerTransport>? _createTransactional;
    private KafkaTransactionalSends? _transactionalSends;
    private ConsumerCircuit? _circuit;
    private EndpointTelemetry? _circuitTelemetry;
    // Only for a batch handler with a circuit breaker.
    private SlotPool<KafkaUnfinishedRecords>? _unfinished;
    // Completed and replaced on every circuit transition. A held record or batch captures it before each attempt.
    private TaskCompletionSource _circuitChanged = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Benchmarks run the composed native processor directly.
    internal PartitionedProcessingOptions Options => _options;

    internal PartitionRecordProcessor<byte[], byte[]> Processor => _process;

    internal PartitionBatchProcessor<byte[], byte[]> BatchProcessor => _processBatch;

    // Set before the first start. The pipeline behind it is composed from Endpoint.
    internal Func<KafkaDelivery, CancellationToken, ValueTask<Disposition>> Receive
    {
        get; set;
    } = null!;

    // Set instead of Receive for a batch handler. Each native batch becomes one call.
    internal Func<KafkaBatch, CancellationToken, ValueTask>? ReceiveBatch
    {
        get; set;
    }

    internal MessagingEndpoint Endpoint
    {
        get;
    }

    internal string Topic => Endpoint.Destination;

    internal string? Group => Endpoint.ConsumerGroup;

    internal KafkaWorkerHealth? WorkerHealth
    {
        get;
    }

    internal Task Completion
    {
        get; private set;
    } = Task.CompletedTask;

    // Each start runs a new native consumer: a stopped run discards records it fetched but did not process, so
    // only a fresh member resumes at the committed offset without skipping them.
    internal KafkaConsumer(Func<IKafkaConsumer<byte[], byte[]>> create,
        MessageTracing tracing, string topic, string? group, PartitionedProcessingOptions options, int concurrency, KafkaWorkerHealth? health = null,
        int batchSize = 1)
    {
        _create = create;
        _native = create();
        // Dekaf exposes the client ID only on the built consumer. Every run builds from the same settings.
        Endpoint = new()
        {
            System = "kafka",
            Destination = topic,
            ConsumerGroup = group,
            ClientId = (_native as IConsumerConfigurationInfo)?.ClientId,
        };
        WorkerHealth = health;
        _process = ProcessAsync;
        _processBatch = ProcessBatchAsync;

        _monitor = health is null ? null : new PartitionedProcessingMonitor();
        _concurrency = concurrency;
        _options = _runOptions = KafkaProcessing.Compose(options, concurrency, _control, _monitor,
            new KafkaCommitObserver(new(tracing, Endpoint, MessagingOperation.Settle, "commit")), batchSize);
    }

    // Exactly-once: each run gets its own transactional producer, which Dekaf's runtime uses to commit the consumed
    // offsets together with the records the run's handlers send through it.
    internal void ConfigureTransactions(Func<KafkaProducerTransport> create, KafkaTransactionalSends sends)
    {
        _createTransactional = create;
        _transactionalSends = sends;
    }

    // Uses the concurrent core policy: rejected and circuit-opening deliveries return Redeliver and stay
    // unmarked, so native completion cannot pass them. Native backpressure pauses their partitions.
    internal void ConfigureCircuit(ConsumerCircuitOptions options, ConsumePipeline pipeline, EndpointTelemetry telemetry, TimeProvider time)
    {
        _circuitTelemetry = telemetry;
        _circuit = new(options.FailureRatio, options.MinimumThroughput, options.SamplingDuration,
            options.BreakDuration, time, CircuitChanged);
        pipeline.Circuit = _circuit;
        pipeline.CircuitChanged = _ => CircuitChanged();
        // Kafka has no native delivery limit, so permanent failures dead-letter and count as successful outcomes.
        pipeline.CircuitCountsRetryFailuresOnly = true;

        if (ReceiveBatch is not null)
        {
            _unfinished = new(_concurrency, _concurrency);
        }

        telemetry.RecordCircuitState(0);
    }

    private void CircuitChanged()
    {
        _circuitTelemetry?.RecordCircuitState(_circuit!.State);
        Interlocked.Exchange(ref _circuitChanged, new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
    }

    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        if (!Completion.IsCompleted)
        {
            throw new InvalidOperationException(_stop.IsCancellationRequested
                ? "The Kafka consumer is still draining after a stop. Wait for the stop to finish before starting it again."
                : "The Kafka consumer is already running.");
        }

        if (Completion.IsFaulted || Completion.IsCanceled)
        {
            throw new InvalidOperationException("Recreate the application host after a failed Kafka receive. A new native consumer resumes at the broker's committed offset.");
        }

        if (_stop.IsCancellationRequested)
        {
            _stop.Dispose();
            _stop = new();
        }

        if (_ran)
        {
            _native = _create();
        }

        _ran = true;
        KafkaProducerTransport? transactional = null;

        try
        {
            await _native.InitializeAsync(cancellationToken).ConfigureAwait(false);

            if (_createTransactional is not null)
            {
                transactional = _createTransactional();
                await transactional.Producer.InitializeAsync(cancellationToken).ConfigureAwait(false);
                await transactional.Producer.InitTransactionsAsync(cancellationToken).ConfigureAwait(false);
                _runOptions = KafkaProcessing.Compose(_options, _concurrency, _control, _monitor, _options.CommitObserver!, _options.MaxHandlerBatchSize,
                    PartitionedTransactionalProducer.Create(transactional.Producer), _transactionalSends!.OnTransactionCompleted);
                _transactionalSends.Run = transactional;
            }
        }
        catch
        {
            try
            {
                await _native.DisposeAsync().ConfigureAwait(false);
            }
            finally
            {
                if (transactional is not null)
                {
                    await transactional.DisposeAsync().ConfigureAwait(false);
                }
            }

            throw;
        }

        if (WorkerHealth is not null)
        {
            var monitor = _monitor!;
            WorkerHealth.Start(() => monitor.OldestOutstandingRecordAt);
        }
        // Polling and processing never inherit the application's startup Activity.
        if (ExecutionContext.IsFlowSuppressed())
        {
            Completion = Task.Run(RunAsync);
        }
        else
        {
            using (ExecutionContext.SuppressFlow())
            {
                Completion = Task.Run(RunAsync);
            }
        }
    }

    private async Task RunAsync()
    {
        var native = _native;
        var transactional = _transactionalSends?.Run;

        try
        {
            await (ReceiveBatch is null
                ? native.RunPartitionedAsync(_process, _runOptions, _stop.Token)
                : native.RunPartitionedBatchesAsync(_processBatch, _runOptions, _stop.Token)).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
        }
        finally
        {
            WorkerHealth?.Unavailable();
            // Leave the group once the drain has committed, so the stopped member's partitions move to the others.
            try
            {
                await native.DisposeAsync().ConfigureAwait(false);
            }
            finally
            {
                // The run has committed or aborted its last transaction.
                if (transactional is not null)
                {
                    _transactionalSends!.Run = null;
                    await transactional.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }

    private static string[] CreatePartitionNames()
    {
        var names = new string[256];

        for (int i = 0; i < names.Length; i++)
        {
            names[i] = s_partitionText(i);
        }

        return names;
    }

    // Dekaf marks progress when this returns successfully, only after durable handling.
    internal ValueTask ProcessAsync(PartitionRecordProcessorContext<byte[], byte[]> context,
        ConsumeResult<byte[], byte[]> record, CancellationToken cancellationToken)
    {
        var delivery = new KafkaDelivery(record, GetPartitionId(record.Partition));

        if (_circuit is not null)
        {
            return ProcessWithCircuitAsync(context, delivery, cancellationToken);
        }

        var pending = Receive(delivery, cancellationToken);

        if (!pending.IsCompletedSuccessfully)
        {
            return AwaitReceiveAsync(pending);
        }

        EnsureComplete(pending.GetAwaiter().GetResult());
        return default;
    }

    private string GetPartitionId(int partition)
    {
        return (uint)partition < (uint)s_commonPartitions.Length
            ? s_commonPartitions[partition]
            : _partitions.GetOrAdd(partition, s_partitionText);
    }

    // Dekaf marks every record in the batch processed when this returns, so each one needs a durable outcome first.
    internal ValueTask ProcessBatchAsync(PartitionBatchProcessorContext<byte[], byte[]> context,
        IReadOnlyList<ConsumeResult<byte[], byte[]>> records, CancellationToken cancellationToken)
    {
        // A native batch never spans partitions.
        var partitionId = GetPartitionId(records[0].Partition);
        return _unfinished is null
            ? ReceiveBatch!(new(records, partitionId), cancellationToken)
            : ProcessBatchWithCircuitAsync(records, partitionId, context.StopRequestedToken, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask ProcessBatchWithCircuitAsync(IReadOnlyList<ConsumeResult<byte[], byte[]>> records, string partitionId,
        CancellationToken stopRequested, CancellationToken cancellationToken)
    {
        var unfinished = _unfinished!.TryRent() ?? new(_options.MaxHandlerBatchSize);
        unfinished.Reset(records.Count);

        try
        {
            while (true)
            {
                var changed = Volatile.Read(ref _circuitChanged);
                await ReceiveBatch!(new(records, partitionId, unfinished), cancellationToken).ConfigureAwait(false);

                if (!unfinished.EndAttempt())
                {
                    return;
                }

                // Hold the batch as ProcessWithCircuitAsync holds a record. The next attempt gets only its unfinished records.
                await changed.Task.WaitAsync(stopRequested).ConfigureAwait(false);
            }
        }
        finally
        {
            _unfinished.TryReturn(unfinished);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask AwaitReceiveAsync(ValueTask<Disposition> pending)
    {
        EnsureComplete(await pending.ConfigureAwait(false));
    }

    internal static void EnsureComplete(in Disposition disposition)
    {
        if (disposition.Kind is not (DispositionKind.Complete or DispositionKind.SettledByHandler))
        {
            throw new InvalidOperationException("Kafka receive must complete durable failure handling before returning Complete. Kafka has no native redelivery or dead-letter settlement.");
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ProcessWithCircuitAsync(PartitionRecordProcessorContext<byte[], byte[]> context,
        KafkaDelivery delivery, CancellationToken cancellationToken)
    {
        while (true)
        {
            var changed = Volatile.Read(ref _circuitChanged);
            var disposition = await Receive(delivery, cancellationToken).ConfigureAwait(false);

            if (disposition.Kind != DispositionKind.Redeliver)
            {
                EnsureComplete(disposition);
                return;
            }

            // Hold this record in its key lane until the circuit admits another attempt. When the lane starts stopping
            // (revoke, seek or shutdown), the native stop-requested token leaves it unprocessed for replay.
            await changed.Task.WaitAsync(context.StopRequestedToken).ConfigureAwait(false);
        }
    }

    internal async ValueTask SeekAsync(TopicPartitionOffset offset, TopicPartitionTimestamp? timestamp, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset.Partition);

        if (timestamp is null)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(offset.Offset);
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (_stop.IsCancellationRequested || Completion.IsCompleted)
        {
            throw new InvalidOperationException("Kafka consumer is not running. Seek only after startup and before shutdown.");
        }

        if (timestamp is { } search)
        {
            // Dekaf's timestamp seek moves to the partition end when nothing matches. Replay must not
            // silently skip records, so resolve with the same native lookup and fail instead.
            var partition = search.TopicPartition;
            var offsets = await _native.GetOffsetsForTimesAsync([search], cancellationToken).ConfigureAwait(false);

            if (!offsets.TryGetValue(partition, out var found) || found < 0)
            {
                throw new InvalidOperationException($"Kafka has no matching timestamp offset for '{partition}'. No seek was applied.");
            }

            offset = new(partition.Topic, partition.Partition, found);
        }

        await _control.SeekAsync(offset, cancellationToken).ConfigureAwait(false);
    }

    // Graceful stop lets the native runtime drain lanes within StopTimeout and commit completed offsets.
    // Caller cancellation only stops waiting; the drain continues and a later stop can await it.
    internal Task StopAsync(CancellationToken cancellationToken)
    {
        _stop.Cancel();
        return Completion.WaitAsync(cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        _stop.Cancel();

        try
        {
            await Completion.ConfigureAwait(false);
        }
        catch (Exception) when (Completion.IsFaulted || Completion.IsCanceled)
        { /* Hosted service reports failures. */
        }

        _circuit?.Dispose();
        await _native.DisposeAsync().ConfigureAwait(false);
        _stop.Dispose();
    }
}

// Borrows Dekaf's batch, so no record is copied before the pipeline binds it.
// With a circuit breaker, it exposes only the records without a durable outcome.
internal readonly struct KafkaBatch(IReadOnlyList<ConsumeResult<byte[], byte[]>> records, string partitionId,
    KafkaUnfinishedRecords? unfinished = null) : IIncomingBatch<KafkaDelivery>
{
    public int Count => unfinished?.Count ?? records.Count;

    public KafkaDelivery Get(int index)
    {
        return new(records[unfinished?.GetPosition(index) ?? index], partitionId);
    }

    public void Settle(int index, in Disposition disposition)
    {
        if (unfinished is null)
        {
            KafkaConsumer.EnsureComplete(in disposition);
        }
        else
        {
            unfinished.Settle(index, in disposition);
        }
    }
}

// Reports each runtime-managed commit as one amortized CLIENT settle span (design §8.2).
internal sealed class KafkaCommitObserver(MessageOperationTracing commit) : IOffsetCommitObserver
{
    public object? OnCommitStarting(OffsetCommitObservation observation)
    {
        var count = observation.CompletedRecordCount;
        // Commits are ambient work on the runtime loop; never leave the span current for lanes it starts.
        var previous = Activity.Current;
        var activity = commit.Start(new()
        {
            BatchCount = count > 0 ? (int)Math.Min(count, int.MaxValue) : null
        });
        Activity.Current = previous;
        return activity;
    }

    public void OnCommitCompleted(OffsetCommitObservation observation, object? state, Exception? exception)
    {
        if (state is not Activity activity)
        {
            return;
        }

        if (exception is not null)
        {
            activity.SetStatus(ActivityStatusCode.Error);
            activity.SetTag("error.type", "_OTHER");
        }

        var current = Activity.Current;
        activity.Dispose();
        Activity.Current = current;
    }
}

internal static class KafkaProcessing
{
    private static readonly int s_defaultBuffer = new PartitionedProcessingOptions().MaxBufferedRecordsPerPartition;

    internal static bool IsExactlyOnce(KafkaConsumerOptions options)
    {
        return options.Processing?.CommitPolicy == PartitionCommitPolicy.CommitCompletedInTransaction;
    }

    // Relayer's defaults when the declaration supplies no native options.
    internal static PartitionedProcessingOptions Defaults(int concurrency, int batchSize = 1)
    {
        return new()
        {
            Ordering = PartitionedProcessingOrder.Key,
            MaxConcurrentHandlersPerPartition = concurrency,
            // Dekaf divides this buffer between the partition's handlers, which also caps each batch.
            MaxBufferedRecordsPerPartition = batchSize == 1
                ? s_defaultBuffer
                : (int)Math.Clamp((long)batchSize * concurrency, s_defaultBuffer, int.MaxValue),
            CommitPolicy = PartitionCommitPolicy.CommitCompletedPeriodically,
        };
    }

    internal static void Validate(string source, PartitionedProcessingOptions options, int concurrency, int batchSize)
    {
        if (options.MaxConcurrentHandlers is { } handlers && handlers != concurrency)
        {
            throw Invalid($"Processing.MaxConcurrentHandlers ({handlers}) must be unset or equal Concurrency({concurrency}); Concurrency sets the native consumer-wide limit.");
        }

        if (options.CommitPolicy == PartitionCommitPolicy.UserManaged)
        {
            throw Invalid("Processing.CommitPolicy must be runtime-managed. Relayer commits only offsets the native runtime has seen complete.");
        }

        if (options.ErrorPolicy != PartitionWorkerErrorPolicy.StopConsumer)
        {
            throw Invalid("Processing.ErrorPolicy must be StopConsumer. Other policies skip or stall records after failure handling itself fails.");
        }

        if (options.Monitor is not null || options.Control is not null || options.CommitObserver is not null || options.TransactionalProducer is not null)
        {
            throw Invalid("leave Processing.Monitor, Control, CommitObserver and TransactionalProducer unset. Relayer supplies them for health, replay, commit telemetry and exactly-once sends.");
        }

        if (options.MaxHandlerBatchSize != 1 && options.MaxHandlerBatchSize != batchSize)
        {
            throw Invalid($"Processing.MaxHandlerBatchSize ({options.MaxHandlerBatchSize}) must be unset or equal the Batch size ({batchSize}); Batch(maxSize, TimeSpan.Zero) sets the native limit.");
        }

        if (batchSize > 1)
        {
            // Dekaf would otherwise lower the batch size without an error.
            var handlersPerPartition = options.Ordering == PartitionedProcessingOrder.Key ? options.MaxConcurrentHandlersPerPartition : 1;
            var required = (long)batchSize * handlersPerPartition;

            if (options.MaxBufferedRecordsPerPartition < required)
            {
                throw Invalid($"Processing.MaxBufferedRecordsPerPartition ({options.MaxBufferedRecordsPerPartition}) is too small for batches of {batchSize}. Set it to at least {required}, the batch size multiplied by the handlers per partition ({handlersPerPartition}).");
            }

            if (options.MaxBufferedRecords < batchSize)
            {
                throw Invalid($"Processing.MaxBufferedRecords ({options.MaxBufferedRecords}) must be unset or at least the batch size ({batchSize}).");
            }
        }

        InvalidOperationException Invalid(string reason)
        {
            return new($"Kafka consumer '{source}': {reason}");
        }
    }

    // PartitionedProcessingOptions is init-only, so pass every native setting through on a new instance.
    internal static PartitionedProcessingOptions Compose(PartitionedProcessingOptions options, int concurrency,
        PartitionedProcessingControl control, PartitionedProcessingMonitor? monitor, IOffsetCommitObserver observer, int batchSize = 1,
        PartitionedTransactionalProducer? transactionalProducer = null, Action<PartitionedTransactionOutcome>? onTransactionCompleted = null)
    {
        return new()
        {
            MaxBufferedRecordsPerPartition = options.MaxBufferedRecordsPerPartition,
            Ordering = options.Ordering,
            MaxConcurrentHandlersPerPartition = options.MaxConcurrentHandlersPerPartition,
            MaxConcurrentHandlers = concurrency,
            MaxBufferedRecords = options.MaxBufferedRecords,
            MaxHandlerBatchSize = batchSize,
            BackpressureMode = options.BackpressureMode,
            StopPolicy = options.StopPolicy,
            StopTimeout = options.StopTimeout,
            ErrorPolicy = options.ErrorPolicy,
            IgnoreRestartBackoff = options.IgnoreRestartBackoff,
            IgnoreRestartBackoffMax = options.IgnoreRestartBackoffMax,
            CommitPolicy = options.CommitPolicy,
            CommitInterval = options.CommitInterval,
            Monitor = monitor,
            Control = control,
            CommitObserver = observer,
            TransactionalProducer = transactionalProducer,
            OnTransactionCompleted = onTransactionCompleted + options.OnTransactionCompleted,
        };
    }
}
