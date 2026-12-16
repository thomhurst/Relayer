using System.Buffers;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

// The batch pipeline's ProcessBatchAsync.
internal delegate ValueTask RabbitMqBatchReceiveDelegate(ReadOnlyMemory<RabbitMqDelivery> deliveries,
    Memory<Disposition> dispositions, CancellationToken cancellationToken);

internal delegate BatchReceiveExecutor<RabbitMqDelivery> RabbitMqBatchExecutorFactory(BatchReceiveDelegate<RabbitMqDelivery> singleReceive);

// RabbitMQ.Client delivers one message for each callback and reuses its body afterwards. The callbacks of a batch consumer
// copy the body and return, the core executor collects each batch, and one worker for each concurrent batch runs the handler.
internal sealed partial class RabbitMqConsumer
{
    private RabbitMqBatchReceiveDelegate? _receiveBatch;
    private RabbitMqBatchExecutorFactory? _createBatchExecutor;
    private BatchReceiver? _batches;

    internal void ConfigureBatch(RabbitMqBatchReceiveDelegate receive, RabbitMqBatchExecutorFactory createExecutor)
    {
        _receiveBatch = receive;
        _createBatchExecutor = createExecutor;
    }

    // Finishes the running batches, then returns the messages that no handler received.
    private async Task StopBatchesAsync(IChannel channel, BatchReceiver batches, CancellationToken token)
    {
        await batches.Completion.WaitAsync(token).ConfigureAwait(false);

        if (!channel.IsOpen)
        {
            return;
        }

        try
        {
            await batches.ReturnUnhandledAsync(token).ConfigureAwait(false);
        }
        catch (AlreadyClosedException)
        {
            // The broker returns unacknowledged messages when the channel closes.
        }
    }

    private sealed class BatchConsumer(RabbitMqConsumer owner, IChannel channel, BatchReceiver receiver) : NativeConsumer(owner, channel)
    {
        // The native dispatcher calls this before the first delivery of a subscription, also after recovery.
        public override Task HandleBasicConsumeOkAsync(string consumerTag, CancellationToken cancellationToken = default)
        {
            receiver.Subscribed();
            return base.HandleBasicConsumeOkAsync(consumerTag, cancellationToken);
        }

        // The native consumer creates the event arguments, as it does for a single message. They hold the copy instead of the
        // borrowed body, and their fields are read-only, so they cannot be pooled.
        public override Task HandleBasicDeliverAsync(string consumerTag, ulong deliveryTag, bool redelivered, string exchange,
            string routingKey, IReadOnlyBasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default)
        {
            var copy = ArrayPool<byte>.Shared.Rent(body.Length);
            body.CopyTo(copy);
            return base.HandleBasicDeliverAsync(consumerTag, deliveryTag, redelivered, exchange, routingKey, properties,
                copy.AsMemory(0, body.Length), cancellationToken);
        }

        // The workers cannot report a closed channel while they wait for messages or run handlers.
        public override Task HandleChannelShutdownAsync(object channel, ShutdownEventArgs reason)
        {
            receiver.ChannelClosed(reason);
            return base.HandleChannelShutdownAsync(channel, reason);
        }
    }

    // Lives from one start to the next stop.
    private sealed class BatchReceiver
    {
        private readonly RabbitMqConsumer _owner;
        private readonly IChannel _channel;
        private readonly CancellationToken _abort;
        private readonly CancellationTokenSource _stop = new();
        private readonly Channel<RabbitMqDelivery> _received;
        private readonly ChannelWait<RabbitMqDelivery> _wait;
        private readonly BatchReceiveExecutor<RabbitMqDelivery> _executor;

        // One worker collects at a time, so that each batch holds consecutive messages.
        private readonly SemaphoreSlim _collecting = new(1, 1);
        private int _collected;
        private ulong _unhandledTag;

        // Delivery tags keep rising across recovery. The native client ignores settlement of tags from a lost channel.
        private ulong _lastTag;
        private ulong _lostTag;
        private ulong _refusedTag;

        internal BatchReceiver(RabbitMqConsumer owner, IChannel channel)
        {
            _owner = owner;
            _channel = channel;
            _abort = owner._abort.Token;
            // The prefetch count bounds this queue. After recovery, the dispatchers of both channels can write briefly.
            _received = Channel.CreateUnbounded<RabbitMqDelivery>(new()
            {
                SingleReader = true,
                AllowSynchronousContinuations = false,
            });
            _wait = new(_received.Reader, owner._clock);
            _executor = owner._createBatchExecutor!(ReceiveAsync);
            var workers = new Task[owner.Declaration.Concurrency];

            for (var i = 0; i < workers.Length; i++)
            {
                workers[i] = Task.Run(RunAsync);
            }

            Completion = CompleteAsync(workers);
        }

        internal Task Completion
        {
            get;
        }

        private async Task CompleteAsync(Task[] workers)
        {
            await Task.WhenAll(workers).ConfigureAwait(false);
            _wait.Dispose();
        }

        // The broker delivers everything before this subscription again.
        internal void Subscribed()
        {
            Volatile.Write(ref _lostTag, Volatile.Read(ref _lastTag));
        }

        internal void ChannelClosed(ShutdownEventArgs reason)
        {
            // A stop closes the channel itself.
            if (!_stop.IsCancellationRequested)
            {
                _owner.ReportFailure(new AlreadyClosedException(reason), _channel);
            }
        }

        internal Task ReceivedAsync(object sender, BasicDeliverEventArgs message)
        {
            Volatile.Write(ref _lastTag, message.DeliveryTag);
            var delivery = new RabbitMqDelivery(_channel, message)
            {
                Endpoint = _owner._endpoint
            };

            if (!_received.Writer.TryWrite(delivery))
            {
                // The consumer is stopping.
                Volatile.Write(ref _refusedTag, message.DeliveryTag);
                ReleaseBody(delivery);
            }

            return Task.CompletedTask;
        }

        internal void Stop()
        {
            _stop.Cancel();
            // Ends the wait of the collecting worker.
            _received.Writer.TryComplete();
        }

        // Call after the workers end and the subscription is cancelled. Every other message of the channel is settled then,
        // so one native request can return all of these.
        internal async ValueTask ReturnUnhandledAsync(CancellationToken token)
        {
            while (_received.Reader.TryRead(out var delivery))
            {
                Leave(delivery);
            }

            var tag = Math.Max(_unhandledTag, Volatile.Read(ref _refusedTag));

            if (tag > Volatile.Read(ref _lostTag))
            {
                await _channel.BasicNackAsync(tag, true, true, token).ConfigureAwait(false);
            }
        }

        private void Leave(in RabbitMqDelivery delivery)
        {
            _unhandledTag = Math.Max(_unhandledTag, delivery.Message.DeliveryTag);
            ReleaseBody(delivery);
        }

        private static void ReleaseBody(in RabbitMqDelivery delivery)
        {
            if (MemoryMarshal.TryGetArray(delivery.Message.Body, out var body))
            {
                ArrayPool<byte>.Shared.Return(body.Array!);
            }
        }

        private async Task RunAsync()
        {
            // The activity that started the consumer is unrelated to the messages it will receive.
            Activity.Current = null;
            var deliveries = new RabbitMqDelivery[_executor.MaximumSize];
            var dispositions = new Disposition[deliveries.Length];

            while (!_stop.IsCancellationRequested)
            {
                try
                {
                    var count = KeepCurrent(deliveries, await CollectAsync(deliveries).ConfigureAwait(false));

                    if (count != 0)
                    {
                        await ProcessAsync(deliveries.AsMemory(0, count), dispositions.AsMemory(0, count)).ConfigureAwait(false);
                    }
                }
                catch (OperationCanceledException) when (_abort.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception error)
                {
                    if (_owner.ReportFailure(error, _channel))
                    {
                        return;
                    }
                }
            }
        }

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        private async ValueTask<int> CollectAsync(RabbitMqDelivery[] deliveries)
        {
            // Needs no cancellation token: a stop ends the current collection, and each waiting worker then ends in turn.
            await _collecting.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            _collected = 0;

            try
            {
                return await _executor.ReceiveAsync(deliveries, _stop.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (_stop.IsCancellationRequested)
            {
                for (var i = 0; i < _collected; i++)
                {
                    Leave(deliveries[i]);
                }

                return 0;
            }
            finally
            {
                _collecting.Release();
            }
        }

        private ValueTask<int> ReceiveAsync(Memory<RabbitMqDelivery> destination, TimeSpan maximumWait, CancellationToken stop)
        {
            if (_received.Reader.TryRead(out destination.Span[0]))
            {
                _collected++;
                return new(1);
            }

            // Nothing has started the batch deadline yet, so an empty batch waits for its first message without polling.
            if (_collected == 0)
            {
                maximumWait = Timeout.InfiniteTimeSpan;
            }

            return maximumWait == TimeSpan.Zero ? new(0) : WaitAsync(destination, maximumWait, stop);
        }

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        private async ValueTask<int> WaitAsync(Memory<RabbitMqDelivery> destination, TimeSpan maximumWait, CancellationToken stop)
        {
            var clock = _owner._clock;
            var started = clock.GetTimestamp();
            var remaining = maximumWait;

            do
            {
                if (maximumWait != Timeout.InfiniteTimeSpan)
                {
                    remaining = maximumWait - clock.GetElapsedTime(started);

                    if (remaining <= TimeSpan.Zero)
                    {
                        return 0;
                    }
                }

                await _wait.WaitAsync(remaining).ConfigureAwait(false);
                stop.ThrowIfCancellationRequested();
            }
            while (!_received.Reader.TryRead(out destination.Span[0]));

            _collected++;
            return 1;
        }

        // Drops the messages that a lost channel delivered. They cannot be acknowledged, and the broker delivers them again.
        private int KeepCurrent(RabbitMqDelivery[] deliveries, int count)
        {
            var lost = _channel.IsOpen ? Volatile.Read(ref _lostTag) : ulong.MaxValue;
            var kept = 0;

            for (var i = 0; i < count; i++)
            {
                if (deliveries[i].Message.DeliveryTag > lost)
                {
                    deliveries[kept++] = deliveries[i];
                }
                else
                {
                    ReleaseBody(deliveries[i]);
                }
            }

            return kept;
        }

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
        private async ValueTask ProcessAsync(Memory<RabbitMqDelivery> deliveries, Memory<Disposition> dispositions)
        {
            var slot = _owner.TrackHealth ? ReceiveHealth.Activate(_owner._active, _owner._clock) : -1;

            try
            {
                var previousFailure = Volatile.Read(ref _owner._processingFailure);
                dispositions.Span.Clear();

                try
                {
                    await _owner._receiveBatch!(deliveries, dispositions, _abort).ConfigureAwait(false);
                }
                catch (Exception error) when (_channel.IsOpen && !_abort.IsCancellationRequested)
                {
                    await RequeueAsync(error, deliveries, dispositions).ConfigureAwait(false);
                    return;
                }

                if (previousFailure is not null)
                {
                    Interlocked.CompareExchange(ref _owner._processingFailure, null, previousFailure);
                }
            }
            finally
            {
                if (slot >= 0)
                {
                    Volatile.Write(ref _owner._active[slot], 0);
                }

                foreach (ref readonly var delivery in deliveries.Span)
                {
                    ReleaseBody(delivery);
                }

                deliveries.Span.Clear();
            }
        }

        // Returns the messages that the pipeline did not settle, after the same backoff as a single message.
        private async ValueTask RequeueAsync(Exception error, ReadOnlyMemory<RabbitMqDelivery> deliveries, ReadOnlyMemory<Disposition> dispositions)
        {
            Interlocked.Increment(ref _owner._recovering);

            try
            {
                Volatile.Write(ref _owner._processingFailure, error);

                if (_owner._logger is { } logger)
                {
                    ProcessingFailed(logger, error, _owner.Declaration.Source);
                }

                if (AllSettled(dispositions.Span))
                {
                    return;
                }

                await Task.Delay(s_failureBackoff, _owner._clock, _abort).ConfigureAwait(false);

                for (var i = 0; i < deliveries.Length; i++)
                {
                    if (dispositions.Span[i].Kind != DispositionKind.SettledByHandler)
                    {
                        await _owner._endpoint.Settlement.SettleAsync(deliveries.Span[i], Disposition.Redeliver(TimeSpan.Zero), _abort).ConfigureAwait(false);
                    }
                }
            }
            finally
            {
                Interlocked.Decrement(ref _owner._recovering);
            }
        }

        private static bool AllSettled(ReadOnlySpan<Disposition> dispositions)
        {
            foreach (ref readonly var disposition in dispositions)
            {
                if (disposition.Kind != DispositionKind.SettledByHandler)
                {
                    return false;
                }
            }

            return true;
        }
    }
}
