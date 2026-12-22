using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

// RabbitMQ.Client owns dispatch concurrency, recovery, body lifetime and cancellation notifications.
internal sealed partial class RabbitMqConsumer
{
    private readonly Func<RabbitMqDelivery, CancellationToken, ValueTask<Disposition>> _receive;
    private readonly RabbitMqConsumerOptions _options;
    private readonly RabbitMqReceiveEndpoint _endpoint;
    private readonly TimeProvider _clock;
    private readonly bool _automaticRecovery;
    private readonly bool _topologyRecovery;
    private readonly long[] _active;
    private CancellationTokenSource _abort = new();
    private IChannel? _channel;
    private IConnection? _connection;
    private ShutdownEventArgs? _connectionShutdown;
    private NativeConsumer? _native;
    private bool _subscribed;
    private int _running;
    private int _stopping;
    private Exception? _failure;
    private Exception? _processingFailure;
    private int _recovering;
    // The native client is restoring the connection, and retries when the broker closes a channel meanwhile.
    private volatile bool _connectionRecovering;
    private static readonly TimeSpan s_failureBackoff = TimeSpan.FromSeconds(1);
    private readonly ILogger? _logger;
    private int _callbacks;
    private int _draining;
    private TaskCompletionSource _drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal Task Completion => _completion.Task;

    internal int ActiveCallbackCount => Volatile.Read(ref _callbacks);

    internal IConsumerDefinition Declaration
    {
        get;
    }

    internal bool TrackHealth
    {
        get; set;
    }

    internal RabbitMqConsumer(IConsumerDefinition declaration, RabbitMqConsumerOptions options,
        Func<RabbitMqDelivery, CancellationToken, ValueTask<Disposition>> receive, MessageTracing tracing, TimeProvider? clock = null, ConnectionFactory? factory = null, ILogger? logger = null)
    {
        Declaration = declaration;
        _logger = logger;
        _options = options;
        _receive = receive;
        _endpoint = new(tracing, declaration.Source, factory);
        _clock = clock ?? TimeProvider.System;
        _automaticRecovery = factory?.AutomaticRecoveryEnabled ?? true;
        _topologyRecovery = factory?.TopologyRecoveryEnabled ?? true;
        _active = new long[declaration.Concurrency];
    }

    internal static string DefaultDeadLetterEndpoint(string source)
    {
        return ":" + source + ".dead-letter";
    }

    internal static void Validate(ConsumerDefinition<RabbitMqConsumerOptions> consumer, HandlerRegistry handlers, IEnumerable<RabbitMqQueue>? queues = null)
    {
        ArgumentNullException.ThrowIfNull(consumer.Options.ChannelOptions);
        ArgumentNullException.ThrowIfNull(consumer.Failure);

        consumer.Options.CircuitBreaker?.Validate();

        if (consumer.Options.CircuitBreaker is not null &&
            queues?.Any(queue => queue.AutoDelete == true && string.Equals(queue.Name, consumer.Source, StringComparison.Ordinal)) == true)
        {
            throw new InvalidOperationException($"RabbitMQ consumer '{consumer.Source}': remove CircuitBreaker or declare the queue with AutoDelete = false. The circuit breaker pauses by cancelling the consumer, and the broker deletes an auto-delete queue and its messages when its last consumer is cancelled.");
        }

        if (consumer.SelectBatchHandler(handlers, "RabbitMQ", "Batch(maxSize, maxWait)", "a separate queue") is not null)
        {
            ValidateBatch(consumer);
        }
        else if (consumer.Options.ChannelOptions.ConsumerDispatchConcurrency != consumer.Concurrency)
        {
            throw new InvalidOperationException($"RabbitMQ consumer '{consumer.Source}': ChannelOptions.ConsumerDispatchConcurrency must equal Concurrency({consumer.Concurrency}).");
        }

        if (consumer.Failure.RedeliveryDelays.Length != 0)
        {
            throw new NotSupportedException($"RabbitMQ consumer '{consumer.Source}': nack cannot persist retry metadata. Use RetryDelays for in-process retries and confirmed dead-letter copies.");
        }

        if (consumer.Failure.DeadLetterEndpoint is not { } destination)
        {
            return;
        }

        var (exchange, routingKey) = RabbitMqSendEndpoint.ParseDestination(destination);

        if (exchange.Length == 0 && string.Equals(routingKey, consumer.Source, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"RabbitMQ consumer '{consumer.Source}': DeadLetterEndpoint '{destination}' routes to the source queue. Choose a separate destination or leave DeadLetterEndpoint unset.");
        }
    }

    private static void ValidateBatch(ConsumerDefinition<RabbitMqConsumerOptions> consumer)
    {
        if (consumer.Options.ChannelOptions.ConsumerDispatchConcurrency != 1)
        {
            throw new InvalidOperationException($"RabbitMQ consumer '{consumer.Source}': set ChannelOptions.ConsumerDispatchConcurrency to 1, its default. Native callbacks only collect the messages of a batch, in queue order. Concurrency({consumer.Concurrency}) sets how many batches run at once.");
        }

        var required = (long)consumer.BatchSize * consumer.Concurrency;
        var prefetch = consumer.Options.PrefetchCount;

        if (prefetch != 0 && prefetch < required)
        {
            var fix = required <= ushort.MaxValue ? $"Set PrefetchCount to at least {required}" : $"Lower the batch size or Concurrency until their product is at most {ushort.MaxValue}, and set PrefetchCount to at least that product";
            throw new InvalidOperationException($"RabbitMQ consumer '{consumer.Source}': PrefetchCount {prefetch} is too small for Batch({consumer.BatchSize}) with Concurrency({consumer.Concurrency}). The broker sends no more unacknowledged messages than that, so the batches could never fill. {fix}.");
        }
    }

    internal async Task StartAsync(IConnection connection, CancellationToken token)
    {
        if (_channel is not null)
        {
            return;
        }

        if (_abort.IsCancellationRequested)
        {
            _abort.Dispose();
            _abort = new();
        }

        _failure = null;
        _processingFailure = null;
        Volatile.Write(ref _stopping, 0);
        Volatile.Write(ref _draining, 0);
        _drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
        _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var channel = await connection.CreateChannelAsync(_options.ChannelOptions, token).ConfigureAwait(false);
        _connection = connection;
        _connectionShutdown = null;
        _connectionRecovering = false;
        connection.ConnectionShutdownAsync += ConnectionShutdownAsync;
        connection.RecoverySucceededAsync += RecoveredAsync;

        try
        {
            channel.CallbackExceptionAsync += CallbackFailedAsync;
            _channel = channel;

            if (_receiveBatch is not null)
            {
                _batches = new(this, channel);
            }

            if (_circuit is null)
            {
                await SubscribeAsync(channel, token).ConfigureAwait(false);
            }
            else
            {
                await StartCircuitAsync(connection, channel, token).ConfigureAwait(false);
            }

            // Native recovery keeps this handler, and the event calls it at once if the channel has already closed.
            channel.ChannelShutdownAsync += (_, reason) => ChannelShutdownAsync(channel, reason);
            Volatile.Write(ref _running, 1);
        }
        catch
        {
            _batches?.Stop();
            _batches = null;
            connection.ConnectionShutdownAsync -= ConnectionShutdownAsync;
            connection.RecoverySucceededAsync -= RecoveredAsync;
            _connection = null;
            _channel = null;
            _native = null;
            _subscribed = false;
            await channel.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private async Task SubscribeAsync(IChannel channel, CancellationToken token)
    {
        // A probe needs one message. A larger prefetch would return the rest to the queue after each failed probe.
        var probing = _circuit is { State: not 0 };
        await channel.BasicQosAsync(0, probing ? (ushort)1 : _options.PrefetchCount, false, token).ConfigureAwait(false);
        NativeConsumer native;

        if (_batches is { } batches)
        {
            // A prefetch of one can never fill a batch, so a probe must not wait for more messages.
            batches.SetProbing(probing);
            native = new BatchConsumer(this, channel, batches);
            native.ReceivedAsync += batches.ReceivedAsync;
        }
        else
        {
            native = new NativeConsumer(this, channel);
            native.ReceivedAsync += ProcessAsync;
        }

        native.UnregisteredAsync += CancelledAsync;
        _probing = probing;
        _native = native;

        try
        {
            await channel.BasicConsumeAsync(Declaration.Source, false, native.Tag, false, _options.Exclusive,
                _options.Arguments, native, token).ConfigureAwait(false);
            _subscribed = true;
        }
        catch
        {
            native.Abandon();
            throw;
        }
    }

    // Never waits for handlers: the broker confirms the cancel on the connection's receive loop.
    private async Task CancelAsync(IChannel channel, NativeConsumer native, CancellationToken token)
    {
        _subscribed = false;
        native.Cancelling = true;

        try
        {
            await channel.BasicCancelAsync(native.Tag, false, token).ConfigureAwait(false);
            native.Cancelled.TrySetResult();
        }
        catch
        {
            native.Abandon();
            throw;
        }
    }

    private Task ConnectionShutdownAsync(object sender, ShutdownEventArgs reason)
    {
        Volatile.Write(ref _connectionShutdown, reason);
        // Without native subscription recovery there may never be another callback to report this failure.
        // StopAsync marks intentional shutdown before closing any native resources.
        if ((!_automaticRecovery || !_topologyRecovery) && Volatile.Read(ref _stopping) == 0)
        {
            var closed = new AlreadyClosedException(reason);
            Exception failure = _automaticRecovery ? CreateTopologyRecoveryDisabledException(closed) : closed;
            Volatile.Write(ref _failure, failure);
            _completion.TrySetException(failure);
        }

        return Task.CompletedTask;
    }

    // Runs on the connection's receive loop, so a running handler cannot delay it. A connection loss closes the
    // channel before native recovery starts.
    private Task ChannelShutdownAsync(IChannel channel, ShutdownEventArgs reason)
    {
        // A notification from a channel that StopAsync has released must not fail a restarted consumer.
        if (Volatile.Read(ref _stopping) != 0 || !ReferenceEquals(channel, _channel))
        {
            return Task.CompletedTask;
        }

        if (ReferenceEquals(reason, _connection?.CloseReason))
        {
            // ConnectionShutdownAsync fails the consumer when the native client does not restore it.
            _connectionRecovering = true;
            return Task.CompletedTask;
        }

        if (!_connectionRecovering)
        {
            var failure = new InvalidOperationException(
                $"The channel of RabbitMQ consumer '{Declaration.Source}' closed while its connection stayed open, and the native client does not reopen it. Recreate the host after correcting the cause.",
                new AlreadyClosedException(reason));
            Volatile.Write(ref _failure, failure);
            _completion.TrySetException(failure);
        }

        return Task.CompletedTask;
    }

    private Task RecoveredAsync(object sender, AsyncEventArgs args)
    {
        _connectionRecovering = false;

        // Recovery can succeed although the broker closed the restored channel in the meantime.
        if (_channel is { IsOpen: false, CloseReason: { } reason } channel)
        {
            _ = ChannelShutdownAsync(channel, reason);
        }

        Volatile.Read(ref _control)?.Writer.TryWrite(true);
        return Task.CompletedTask;
    }

    private Task CallbackFailedAsync(object sender, CallbackExceptionEventArgs args)
    {
        ReportFailure(args.Exception, sender as IChannel);
        return Task.CompletedTask;
    }

    // Returns whether the failure is terminal for this consumer.
    private bool ReportFailure(Exception failure, IChannel? channel)
    {
        // Forced shutdown disposes the native channel while callbacks may still be settling.
        // RabbitMQ requeues their unacknowledged deliveries when the channel closes.
        // The native event sender still identifies that channel after StopAsync clears _channel.
        if (Volatile.Read(ref _stopping) != 0 && _abort.IsCancellationRequested &&
            (failure is OperationCanceledException cancelled && cancelled.CancellationToken == _abort.Token ||
             failure is AlreadyClosedException closed &&
             closed.ShutdownReason is { Initiator: ShutdownInitiator.Application, ReplyCode: 200 } closeReason &&
             ReferenceEquals(closeReason, channel?.CloseReason)))
        {
            return false;
        }
        // The native client restores subscriptions and redelivers after an outage only with both recovery
        // settings enabled. Keep its shutdown reason even after recovery so a delayed callback cannot fault the host.
        // Errors that escape processing recovery (including a closed consumer channel) remain terminal.
        if (_automaticRecovery && failure is AlreadyClosedException error &&
            error.ShutdownReason is { Initiator: not ShutdownInitiator.Application, ReplyCode: not 403 } reason &&
            (ReferenceEquals(reason, _connection?.CloseReason) || ReferenceEquals(reason, Volatile.Read(ref _connectionShutdown))))
        {
            if (_topologyRecovery)
            {
                return false;
            }

            failure = CreateTopologyRecoveryDisabledException(error);
        }

        Volatile.Write(ref _failure, failure);
        _completion.TrySetException(failure);
        return true;
    }

    private InvalidOperationException CreateTopologyRecoveryDisabledException(AlreadyClosedException error)
    {
        return new InvalidOperationException(
            $"RabbitMQ consumer '{Declaration.Source}' lost its connection. Set ConnectionFactory.TopologyRecoveryEnabled to true to restore the subscription after an outage.",
            error);
    }

    private Task CancelledAsync(object sender, ConsumerEventArgs args)
    {
        var native = (NativeConsumer)sender;

        if (native.Cancelling)
        {
            native.Unregistered.TrySetResult();
        }

        return Task.CompletedTask;
    }

    // UnregisteredAsync also runs on native channel shutdown during recovery. Only an actual
    // broker basic.cancel is terminal; a delayed shutdown notification must not fault a recovered consumer.
    private class NativeConsumer(RabbitMqConsumer owner, IChannel channel) : AsyncEventingBasicConsumer(channel)
    {
        private volatile bool _cancelling;

        // Unique per subscription, and kept by native recovery.
        internal string Tag
        {
            get;
        } = "relayer-" + Guid.NewGuid().ToString("N");

        internal bool Cancelling
        {
            get
            {
                return _cancelling;
            }
            set
            {
                _cancelling = value;
            }
        }

        // The broker sends nothing more to this subscription, so returned messages cannot come straight back to it.
        internal TaskCompletionSource Cancelled
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // The native dispatcher has handed over every delivery that arrived before the cancel.
        internal TaskCompletionSource Unregistered
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // The native channel or connection ended the subscription without confirming a cancel.
        internal void Abandon()
        {
            Cancelling = true;
            Cancelled.TrySetResult();
            Unregistered.TrySetResult();
        }

        public override Task HandleBasicCancelAsync(string consumerTag, CancellationToken cancellationToken = default)
        {
            var error = new InvalidOperationException($"RabbitMQ broker cancelled consumer '{owner.Declaration.Source}'. Recreate the host after restoring its queue.");
            Volatile.Write(ref owner._failure, error);
            owner._completion.TrySetException(error);
            return base.HandleBasicCancelAsync(consumerTag, cancellationToken);
        }
    }

    private Task ProcessAsync(object sender, BasicDeliverEventArgs message)
    {
        Interlocked.Increment(ref _callbacks);
        return ProcessCoreAsync(message).AsTask();
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ProcessCoreAsync(BasicDeliverEventArgs message)
    {
        var slot = TrackHealth ? ReceiveHealth.Activate(_active, _clock) : -1;

        try
        {
            var delivery = new RabbitMqDelivery(_channel!, message)
            {
                Endpoint = _endpoint
            };
            var previousFailure = Volatile.Read(ref _processingFailure);
            Disposition disposition;

            try
            {
                disposition = await _receive(delivery, _abort.Token).ConfigureAwait(false);
            }
            catch (Exception error) when (_channel!.IsOpen && !_abort.IsCancellationRequested)
            {
                var alreadySettled = error is SettledReceiveException;

                if (error is SettledReceiveException settled)
                {
                    error = settled.InnerException!;
                }

                if (!alreadySettled)
                {
                    Interlocked.Increment(ref _recovering);
                }

                try
                {
                    Volatile.Write(ref _processingFailure, error);

                    if (_logger is { } logger)
                    {
                        ProcessingFailed(logger, error, Declaration.Source);
                    }
                    // A successful native settlement is final even if later scope/telemetry work throws.
                    if (alreadySettled)
                    {
                        return;
                    }
                    // basic.nack requeues immediately; keep the native delivery unacknowledged during
                    // backoff so an unavailable failure destination cannot create a hot requeue loop.
                    await Task.Delay(s_failureBackoff, _clock, _abort.Token).ConfigureAwait(false);
                    await delivery.Endpoint.Settlement.SettleAsync(delivery, Disposition.Redeliver(TimeSpan.Zero), _abort.Token).ConfigureAwait(false);
                }
                finally
                {
                    if (!alreadySettled)
                    {
                        Interlocked.Decrement(ref _recovering);
                    }
                }

                return;
            }
            // A circuit pipeline returns a decision only for a delivery that it did not admit.
            if (_circuit is not null && disposition.Kind == DispositionKind.Redeliver)
            {
                await WaitForCancelAsync(delivery).WaitAsync(_abort.Token).ConfigureAwait(false);
                await delivery.Endpoint.Settlement.SettleAsync(delivery, disposition, _abort.Token).ConfigureAwait(false);
                return;
            }
            // The normal pipeline settles while its process activity is still alive. Fixture/custom
            // callbacks may instead return a disposition; honor it once, after durable completion.
            if (disposition.Kind != DispositionKind.SettledByHandler)
            {
                await delivery.Endpoint.Settlement.SettleAsync(delivery, disposition, _abort.Token).ConfigureAwait(false);
            }
            // Recovery callbacks can still be finishing their nack when a redelivery succeeds.
            // _recovering independently keeps health unhealthy until every backoff ends.
            if (previousFailure is not null)
            {
                Interlocked.CompareExchange(ref _processingFailure, null, previousFailure);
            }
        }
        finally
        {
            if (slot >= 0)
            {
                Volatile.Write(ref _active[slot], 0);
            }

            if (Interlocked.Decrement(ref _callbacks) == 0 && Volatile.Read(ref _draining) != 0)
            {
                _drained.TrySetResult();
            }
        }
    }

    // False while native recovery restores the channel, and for good after the broker closes only the channel.
    internal bool HasUsableChannel => Volatile.Read(ref _running) == 0 || Volatile.Read(ref _stopping) != 0 || _channel?.IsOpen != false;

    internal (bool IsIdle, DateTimeOffset LastProgressAt)? GetHealthState()
    {
        if (!TrackHealth || Volatile.Read(ref _running) == 0)
        {
            return null;
        }

        if (Volatile.Read(ref _failure) is { } failure)
        {
            throw new InvalidOperationException("RabbitMQ consumer failed.", failure);
        }

        // A circuit stops the native consumer on purpose. Report the paused consumer as idle.
        if (_channel?.IsOpen != true || _circuit is null && _native?.IsRunning != true)
        {
            return null;
        }

        if (Volatile.Read(ref _recovering) != 0 || Volatile.Read(ref _processingFailure) is not null)
        {
            var processingFailure = Volatile.Read(ref _processingFailure);
            throw new InvalidOperationException("RabbitMQ processing failed; unsettled deliveries are requeued after backoff.", processingFailure);
        }

        var oldest = long.MaxValue;

        foreach (ref var slot in _active.AsSpan())
        {
            var active = Volatile.Read(ref slot);

            if (active != 0)
            {
                oldest = Math.Min(oldest, active);
            }
        }

        return oldest == long.MaxValue ? (true, _clock.GetUtcNow()) : (false, new DateTimeOffset(oldest, TimeSpan.Zero));
    }

    internal async Task StopAsync(CancellationToken token)
    {
        var channel = _channel;

        if (channel is null)
        {
            return;
        }

        Interlocked.Exchange(ref _stopping, 1);
        using var registration = token.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), _abort);
        _batches?.Stop();

        try
        {
            await StopCircuitAsync(token).ConfigureAwait(false);

            if (channel.IsOpen && _native is { } native)
            {
                if (_subscribed && native.IsRunning)
                {
                    await CancelAsync(channel, native, token).ConfigureAwait(false);
                }

                // Also drains a subscription that an open circuit already cancelled.
                if (native.Cancelling)
                {
                    // Cancel-ok is dispatched after queued deliveries. With parallel dispatch, also
                    // wait for our still-active callbacks before closing their settlement channel.
                    await native.Unregistered.Task.WaitAsync(token).ConfigureAwait(false);
                    Interlocked.Exchange(ref _draining, 1);

                    if (Volatile.Read(ref _callbacks) == 0)
                    {
                        _drained.TrySetResult();
                    }

                    await _drained.Task.WaitAsync(token).ConfigureAwait(false);
                }
            }

            // Nothing arrives after this point. Without a confirmed cancel, for example during an outage, a batch could
            // still wait to return its messages.
            _native?.Cancelled.TrySetResult();

            if (_batches is { } batches)
            {
                await StopBatchesAsync(channel, batches, token).ConfigureAwait(false);
            }

            if (channel.IsOpen)
            {
                await channel.CloseAsync(token).ConfigureAwait(false);
            }
        }
        finally
        {
            Volatile.Write(ref _running, 0);

            if (_connection is { } connection)
            {
                connection.ConnectionShutdownAsync -= ConnectionShutdownAsync;
                connection.RecoverySucceededAsync -= RecoveredAsync;
            }

            _connection = null;
            await channel.DisposeAsync().ConfigureAwait(false);
            _channel = null;
            _native = null;
            _batches = null;
            _subscribed = false;
            _completion.TrySetResult();
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "RabbitMQ processing failed for {Source}.")]
    private static partial void ProcessingFailed(ILogger logger, Exception exception, string source);

    internal void DisposeCancellation()
    {
        _circuit?.Dispose();
        _abort.Dispose();
    }
}
