using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using Relayer.Transports;
using NativeContext = RabbitMQ.Stream.Client.MessageContext;

namespace Relayer.RabbitMQ.Streams;

// The reliable native consumer owns delivery, flow control, partition fan-out and reconnection. It advances past
// failed callbacks and its close does not wait for running ones, so each run tracks its position and callbacks (D98).
internal sealed class RabbitMqStreamConsumer(ConsumerDefinition<RabbitMqStreamsConsumerOptions> declaration,
    Func<RabbitMqStreamDelivery, CancellationToken, ValueTask<Disposition>> receive, MessageTracing tracing,
    MessagingEndpoint endpoint, TimeProvider? clock = null, ILoggerFactory? logging = null)
{
    private readonly MessageOperationTracing _store = new(tracing, endpoint, MessagingOperation.Settle, "store_offset");
    private RabbitMqStreamConsumerRun? _run;
    // Completes when the previous run's work ends. A handler can ignore cancellation and outlast its stop deadline.
    private Task _drained = Task.CompletedTask;

    internal string Source => declaration.Source;

    internal string Reference => declaration.Options.Reference!;

    internal string DeadLetterStream => GetDeadLetterStream(declaration);

    internal bool IsRunning => _run is not null;

    /// <summary>The latest native close. It can outlast a stop deadline while the client reconnects.</summary>
    internal Task NativeClose
    {
        get; private set;
    } = Task.CompletedTask;

    /// <summary>The latest run's completion. It faults when the consumer stops at unsettled work.</summary>
    internal Task Completion => _run?.Completion ?? Task.CompletedTask;

    internal static void Validate(ConsumerDefinition<RabbitMqStreamsConsumerOptions> consumer)
    {
        if (string.IsNullOrWhiteSpace(consumer.Options.Reference))
        {
            throw new InvalidOperationException($"RabbitMQ Streams consumer '{consumer.Source}': set Options.Reference to a stable consumer name. The broker stores the consumer's offsets under it.");
        }

        if (consumer.Options.CheckpointInterval <= TimeSpan.Zero || consumer.Options.CheckpointInterval.TotalMilliseconds > uint.MaxValue - 1)
        {
            throw new InvalidOperationException($"RabbitMQ Streams consumer '{consumer.Source}': CheckpointInterval must be positive and fit a timer.");
        }

        if (consumer.BatchSize != 1)
        {
            throw new NotSupportedException($"RabbitMQ Streams consumer '{consumer.Source}': native callbacks support single-message handlers only.");
        }

        if (consumer.Failure.RedeliveryDelays.Length != 0)
        {
            throw new NotSupportedException($"RabbitMQ Streams consumer '{consumer.Source}': a stream cannot redeliver one message. Use RetryDelays for in-process retries and dead-letter copies.");
        }

        if (string.Equals(GetDeadLetterStream(consumer), consumer.Source, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"RabbitMQ Streams consumer '{consumer.Source}': DeadLetterEndpoint must differ from the source stream. Choose another stream or leave it unset to use '{consumer.Source}.dead-letter'.");
        }
    }

    internal static string GetDeadLetterStream(IConsumerDefinition consumer)
    {
        return consumer.Failure.DeadLetterEndpoint ?? consumer.Source + ".dead-letter";
    }

    internal async Task StartAsync(StreamSystem system, RabbitMqStreamEndpoint source, string[] deadLetterPartitions, CancellationToken token)
    {
        if (!source.IsSuperStream && declaration.Concurrency != 1)
        {
            throw new InvalidOperationException($"RabbitMQ Streams consumer '{Source}': the native client delivers a stream one message at a time. Remove Concurrency({declaration.Concurrency}), or partition the data with a super stream.");
        }

        if (declaration.Concurrency < source.Partitions.Length)
        {
            throw new InvalidOperationException($"RabbitMQ Streams consumer '{Source}': the native client runs one callback per partition and cannot limit them. Set Concurrency({source.Partitions.Length}) or higher for the {source.Partitions.Length} partitions.");
        }

        // The names can differ while a super stream contains the other stream. The consumer would receive its own copies.
        if (source.Partitions.Intersect(deadLetterPartitions, StringComparer.Ordinal).FirstOrDefault() is { } shared)
        {
            throw new InvalidOperationException($"RabbitMQ Streams consumer '{Source}': DeadLetterEndpoint '{DeadLetterStream}' shares partition '{shared}' with the source, so the consumer would receive its own dead-letter copies. Choose a stream outside the source.");
        }

        // A new run has its own gates, so starting it earlier would overlap that work and break the partition order.
        await _drained.WaitAsync(token).ConfigureAwait(false);
        var run = new RabbitMqStreamConsumerRun(declaration, receive, _store, system, clock ?? TimeProvider.System, logging);

        try
        {
            await run.StartAsync(source, token).ConfigureAwait(false);
        }
        catch
        {
            run.Abandon();
            _drained = run.DrainAsync();
            throw;
        }

        _run = run;
    }

    internal async Task StopAsync(CancellationToken token)
    {
        if (_run is not { } run)
        {
            return;
        }

        try
        {
            await run.StopAsync(token).ConfigureAwait(false);
        }
        finally
        {
            NativeClose = run.CloseNative();
            _drained = run.DrainAsync();
            _run = null;
        }
    }
}

internal sealed partial class RabbitMqStreamConsumerRun(ConsumerDefinition<RabbitMqStreamsConsumerOptions> declaration,
    Func<RabbitMqStreamDelivery, CancellationToken, ValueTask<Disposition>> receive, MessageOperationTracing store,
    StreamSystem system, TimeProvider clock, ILoggerFactory? logging)
{
    private const int StoreConfirmationAttempts = 20;
    private static readonly TimeSpan s_storeConfirmationDelay = TimeSpan.FromMilliseconds(50);
    private readonly string _reference = declaration.Options.Reference!;
    private readonly ILogger? _logger = logging?.CreateLogger<RabbitMqStreamConsumer>();
    private readonly CancellationTokenSource _abort = new();
    private readonly CancellationTokenSource _stopCheckpoints = new();
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private FrozenDictionary<string, Partition> _partitions = FrozenDictionary<string, Partition>.Empty;
    // A plain stream has one partition; skip the lookup for it.
    private Partition? _single;
    private DateTimeOffset _startedAt;
    private readonly Lock _closeLock = new();
    private Consumer? _native;
    private Task? _nativeClose;
    private Task _checkpoints = Task.CompletedTask;
    private volatile bool _refusing;

    internal Task Completion => _completion.Task;

    // The client creates these codecs by reflection to read compressed batches, so trimming would remove their constructors.
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor, typeof(GzipCompressionCodec))]
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor, typeof(NoneCompressionCodec))]
    internal async Task StartAsync(RabbitMqStreamEndpoint source, CancellationToken token)
    {
        var partitions = new Dictionary<string, Partition>(StringComparer.Ordinal);

        // Look up every position before subscribing: the client starts at its default offset if the listener throws.
        foreach (var name in source.Partitions)
        {
            token.ThrowIfCancellationRequested();
            var stored = await system.TryQueryOffset(_reference, name).ConfigureAwait(false);
            partitions.Add(name, new(name, source.IsSuperStream, stored));
        }

        _partitions = partitions.ToFrozenDictionary(StringComparer.Ordinal);
        _single = source.IsSuperStream ? null : _partitions[declaration.Source];
        var config = CreateConfiguration(source);
        token.ThrowIfCancellationRequested();
        _startedAt = clock.GetUtcNow();
        // Creation takes no token and can deliver messages before it returns. Refuse them once the start is cancelled.
        using var refusal = token.UnsafeRegister(static run => ((RabbitMqStreamConsumerRun)run!)._refusing = true, this);
        var native = await RabbitMqStreamEndpoint.CreateDetachedAsync(() => Consumer.Create(config, logging?.CreateLogger<Consumer>())).ConfigureAwait(false);

        lock (_closeLock)
        {
            _native = native;
        }

        // A callback can fail, or the start can be cancelled, before Create returns the consumer to close.
        if (_refusing)
        {
            _ = CloseNative();
        }

        _checkpoints = StoreOffsetsPeriodicallyAsync();
    }

    private ConsumerConfig CreateConfiguration(RabbitMqStreamEndpoint source)
    {
        var config = new ConsumerConfig(system, declaration.Source)
        {
            OffsetSpec = new OffsetTypeFirst(),
        };

        if (declaration.Options.ConfigureConsumer is { } configure)
        {
            config = configure(config) ?? throw Invalid("must return a configuration");

            if (!ReferenceEquals(config.StreamSystem, system) || config.Stream != declaration.Source)
            {
                throw Invalid("must keep the supplied stream; use 'config with { ... }'");
            }

            if (config.MessageHandler is not null || config.SubscriptionListener is not null || config.ConsumerUpdateListener is not null)
            {
                throw Invalid("must leave MessageHandler, SubscriptionListener and ConsumerUpdateListener unset; Relayer receives messages and selects the start offset");
            }

            if (config.IsSingleActiveConsumer)
            {
                throw Invalid("cannot enable IsSingleActiveConsumer yet (https://github.com/thomhurst/Relayer/issues/2187); run one application instance per Reference");
            }

            if (config.FlowControl?.Strategy == ConsumerFlowStrategy.ConsumerCredits)
            {
                throw Invalid("cannot use ConsumerFlowStrategy.ConsumerCredits; Relayer does not request credits manually");
            }

            // The broker does not report which chunk 'last' selected, so a reconnection before the first message could skip it.
            if (config.OffsetSpec is OffsetTypeLast)
            {
                throw Invalid("cannot use OffsetTypeLast, because a reconnection before the first message could skip messages; use OffsetTypeNext, OffsetTypeTimestamp, OffsetTypeOffset or OffsetTypeFirst");
            }
        }

        config.Reference = _reference;
        config.IsSuperStream = source.IsSuperStream;
        config.MessageHandler = ReceiveAsync;
        config.SubscriptionListener = SelectOffset;
        config.StatusChanged += StatusChanged;

        // The client logs and skips a chunk that fails its checksum. Stop before later messages advance the offset.
        if (config.Crc32 is StreamCrc32 { FailAction: null })
        {
            config.Crc32 = new StreamCrc32
            {
                FailAction = _ =>
                {
                    Fail(new InvalidDataException($"RabbitMQ Streams consumer '{declaration.Source}' received a chunk with an invalid checksum."));
                    return ChunkAction.Skip;
                },
            };
        }

        return config;

        InvalidOperationException Invalid(string reason)
        {
            return new($"RabbitMQ Streams consumer '{declaration.Source}': ConfigureConsumer {reason}.");
        }
    }

    // Runs before the first subscription and every recovery, for each partition. It must not throw or do I/O.
    private Task SelectOffset(SubscriptionContext context)
    {
        var partition = _partitions[context.Stream];
        var next = Volatile.Read(ref partition.Next);

        if (next >= 0)
        {
            context.OffsetSpec = new OffsetTypeOffset((ulong)next);
        }
        else if (partition.Subscribed && context.OffsetSpec is OffsetTypeNext)
        {
            // Nothing arrived before the connection dropped. Resolving the tail again would skip messages published since.
            context.OffsetSpec = new OffsetTypeTimestamp(_startedAt);
        }

        partition.Subscribed = true;
        return Task.CompletedTask;
    }

    private void StatusChanged(StatusInfo status)
    {
        if (status.To == ReliableEntityStatus.Closed && !_refusing)
        {
            Fail(new InvalidOperationException($"RabbitMQ Streams consumer '{declaration.Source}' closed ({status.Reason}). Check that the stream exists, then restart the consumer."));
        }
    }

    private Task ReceiveAsync(string stream, RawConsumer consumer, NativeContext context, Message message)
    {
        return ProcessAsync(_single ?? _partitions[stream], new(stream, consumer, context, message)).AsTask();
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ProcessAsync(Partition partition, RabbitMqStreamDelivery delivery)
    {
        // Uncontended except while a callback from a dropped connection overlaps the recovered one.
        await partition.Gate.WaitAsync().ConfigureAwait(false);

        try
        {
            var offset = (long)delivery.Context.Offset;

            if (_refusing || offset < partition.Next)
            {
                return;
            }

            // Recovery must return here if this message does not complete.
            Volatile.Write(ref partition.Next, offset);
            var disposition = await receive(delivery with
            {
                PartitionId = partition.Id
            }, _abort.Token).ConfigureAwait(false);

            if (disposition.Kind is not (DispositionKind.Complete or DispositionKind.SettledByHandler))
            {
                throw new InvalidOperationException("RabbitMQ Streams receive must finish failure handling before it completes. A stream has no native redelivery or dead-letter settlement.");
            }

            Volatile.Write(ref partition.Completed, offset);
            Volatile.Write(ref partition.Next, offset + 1);
        }
        catch (Exception error)
        {
            // The client would deliver the next message. Refuse it so no later offset is stored past unsettled work.
            if (!_abort.IsCancellationRequested)
            {
                Fail(error);
            }
        }
        finally
        {
            partition.Gate.Release();
        }
    }

    private void Fail(Exception error)
    {
        _refusing = true;

        if (_completion.TrySetException(error))
        {
            // The host observes the failure; a direct ITransport caller might not.
            _ = _completion.Task.Exception;

            if (_logger is not null)
            {
                ProcessingFailed(_logger, error, declaration.Source, _reference);
            }

            // Stop the broker from sending messages that would only be refused.
            _ = CloseNative();
        }
    }

    internal Task CloseNative()
    {
        lock (_closeLock)
        {
            return _nativeClose ?? (_native is { } native ? _nativeClose = CloseNativeAsync(native) : Task.CompletedTask);
        }
    }

    // Never faults: a connection that fails to close must not stop the drain or the final offset.
    private async Task CloseNativeAsync(Consumer native)
    {
        try
        {
            // A super-stream close blocks on each partition, and either close waits for a reconnection in progress.
            await Task.Run(native.Close, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            if (_logger is not null)
            {
                CloseFailed(_logger, error, declaration.Source, _reference);
            }
        }
    }

    private async Task StoreOffsetsPeriodicallyAsync()
    {
        using var timer = new PeriodicTimer(declaration.Options.CheckpointInterval, clock);

        try
        {
            while (await timer.WaitForNextTickAsync(_stopCheckpoints.Token).ConfigureAwait(false))
            {
                foreach (var partition in _partitions.Values)
                {
                    try
                    {
                        await StoreOffsetAsync(partition).ConfigureAwait(false);
                    }
                    catch (Exception error)
                    {
                        // The next interval retries. Until then a crash only replays completed messages.
                        LogStoreFailure(error, partition);
                    }
                }
            }
        }
        catch (OperationCanceledException) when (_stopCheckpoints.IsCancellationRequested)
        {
        }
    }

    private async Task StoreOffsetAsync(Partition partition)
    {
        var completed = Volatile.Read(ref partition.Completed);

        if (completed <= partition.Stored)
        {
            return;
        }

        using var activity = store.Start();

        try
        {
            await system.StoreOffset(_reference, partition.Name, (ulong)completed).ConfigureAwait(false);
            partition.Stored = completed;
        }
        catch
        {
            MessageOperationTracing.Fail(activity, "_OTHER");
            throw;
        }
    }

    internal async Task StopAsync(CancellationToken token)
    {
        _refusing = true;
        _stopCheckpoints.Cancel();

        try
        {
            await CloseNative().WaitAsync(token).ConfigureAwait(false);
            await DrainAsync().WaitAsync(token).ConfigureAwait(false);

            foreach (var partition in _partitions.Values)
            {
                await StoreFinalOffsetAsync(partition, token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Not a registration on the token: a cancelled wait above can end this method and dispose it before it runs.
            // CancelAsync keeps handler code off this thread, so it cannot hold the stop past its deadline.
            _ = _abort.CancelAsync();
            throw;
        }
        finally
        {
            _completion.TrySetResult();
        }
    }

    // Call after refusing new messages. The native close does not wait for running callbacks, and each one holds its
    // partition's gate. A checkpoint in progress could store its offset over a later run's.
    internal async Task DrainAsync()
    {
        foreach (var partition in _partitions.Values)
        {
            await partition.Gate.WaitAsync().ConfigureAwait(false);
            partition.Gate.Release();
        }

        await _checkpoints.ConfigureAwait(false);
    }

    // The stream protocol does not acknowledge a stored offset, so read it back.
    private async Task StoreFinalOffsetAsync(Partition partition, CancellationToken token)
    {
        if (partition.Completed < 0)
        {
            return;
        }

        try
        {
            for (var attempt = 0; attempt < StoreConfirmationAttempts; attempt++)
            {
                await StoreOffsetAsync(partition).WaitAsync(token).ConfigureAwait(false);

                if (await system.TryQueryOffset(_reference, partition.Name).WaitAsync(token).ConfigureAwait(false) is { } stored &&
                    (long)stored >= partition.Completed)
                {
                    return;
                }

                await Task.Delay(s_storeConfirmationDelay, clock, token).ConfigureAwait(false);
            }

            throw new TimeoutException("The broker did not report the stored offset.");
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            LogStoreFailure(error, partition);
        }
    }

    private void LogStoreFailure(Exception error, Partition partition)
    {
        if (_logger is not null)
        {
            StoreFailed(_logger, error, partition.Name, _reference);
        }
    }

    internal void Abandon()
    {
        _refusing = true;
        _stopCheckpoints.Cancel();
        _completion.TrySetResult();
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "RabbitMQ Streams consumer for {Source} stopped at unsettled work. Reference {Reference} resumes there after a restart.")]
    private static partial void ProcessingFailed(ILogger logger, Exception exception, string source, string reference);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not store the offset of {Stream} for reference {Reference}. Completed messages can be delivered again.")]
    private static partial void StoreFailed(ILogger logger, Exception exception, string stream, string reference);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The RabbitMQ Streams consumer for {Source} with reference {Reference} did not close its connection cleanly.")]
    private static partial void CloseFailed(ILogger logger, Exception exception, string source, string reference);

    private sealed class Partition(string name, bool isSuperStream, ulong? stored)
    {
        internal readonly string Name = name;
        internal readonly string? Id = isSuperStream ? name : null;
        internal readonly SemaphoreSlim Gate = new(1, 1);
        // The offset to process next, or -1 until a stored offset or a delivery supplies one.
        internal long Next = stored is { } offset ? (long)offset + 1 : -1;
        internal long Completed = -1;
        internal long Stored = -1;
        internal bool Subscribed;
    }
}
