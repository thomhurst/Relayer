using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

// The batch pipeline's ProcessBatchAsync.
internal delegate ValueTask RabbitMqBatchReceiveDelegate(ReadOnlyMemory<RabbitMqDelivery> deliveries,
    Memory<Disposition> dispositions, CancellationToken cancellationToken);

// RabbitMQ.Client delivers one message for each callback and reuses its body afterwards. The callbacks of a batch consumer
// copy the body and return, the core executor collects each batch, and one worker for each concurrent batch runs the handler.
internal sealed partial class RabbitMqConsumer
{
    private RabbitMqBatchReceiveDelegate? _receiveBatch;
    private Func<BatchReceiveDelegate<RabbitMqDelivery>, BatchReceiveExecutor<RabbitMqDelivery>>? _createBatchExecutor;
    private BatchReceiver? _batches;

    internal void ConfigureBatch(RabbitMqBatchReceiveDelegate receive, Func<BatchReceiveDelegate<RabbitMqDelivery>, BatchReceiveExecutor<RabbitMqDelivery>> createExecutor)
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
        private bool _started;

        // The native dispatcher calls this before the first delivery of a subscription, and again after each recovery.
        // A new subscription can follow a pause on the same channel, whose running batches must still settle.
        public override Task HandleBasicConsumeOkAsync(string consumerTag, CancellationToken cancellationToken = default)
        {
            if (_started)
            {
                receiver.Recovered();
            }

            _started = true;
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
    }

    // Lives from one start to the next stop.
    private sealed class BatchReceiver
    {
        private readonly RabbitMqConsumer _owner;
        private readonly IChannel _channel;
        private readonly CancellationToken _abort;
        // The prefetch count bounds its queue. After recovery, the dispatchers of both channels can write briefly.
        private readonly BatchCollector<RabbitMqDelivery> _collector;
        // The messages that no handler received and that are not yet returned.
        private readonly List<ulong> _unhandled = [];

        // Delivery tags keep rising across recovery. The native client ignores settlement of tags from a lost channel.
        private ulong _lastTag;
        private ulong _lostTag;
        private ulong _refusedTag;

        internal BatchReceiver(RabbitMqConsumer owner, IChannel channel)
        {
            _owner = owner;
            _channel = channel;
            _abort = owner._abort.Token;
            _collector = new(owner._clock, owner._createBatchExecutor!, Leave);
            Completion = _collector.RunAsync(owner.Declaration.Concurrency, RunAsync);
        }

        internal Task Completion
        {
            get;
        }

        // The broker delivers everything before this subscription again.
        internal void Recovered()
        {
            Volatile.Write(ref _lostTag, Volatile.Read(ref _lastTag));
        }

        internal Task ReceivedAsync(object sender, BasicDeliverEventArgs message)
        {
            Volatile.Write(ref _lastTag, message.DeliveryTag);
            var delivery = new RabbitMqDelivery(_channel, message)
            {
                Endpoint = _owner._endpoint
            };

            if (!_collector.TryAdd(delivery))
            {
                // The consumer is stopping.
                Volatile.Write(ref _refusedTag, message.DeliveryTag);
                ReleaseBody(delivery);
            }

            return Task.CompletedTask;
        }

        internal void Stop()
        {
            _collector.Stop();
        }

        internal void SetProbing(bool probing)
        {
            _collector.SingleDeliveries = probing;
        }

        // Call after the native dispatcher has handed over every message of a cancelled subscription. Batches can still run
        // on this channel, so each message is returned separately.
        internal async Task ReturnWaitingAsync(CancellationToken token)
        {
            await _collector.ReturnWaitingAsync().ConfigureAwait(false);

            foreach (var tag in TakeUnhandled())
            {
                await _channel.BasicNackAsync(tag, false, true, token).ConfigureAwait(false);
            }
        }

        // Call after the workers end and the subscription is cancelled. Every other message of the channel is settled then,
        // so one native request can return all of these.
        internal async ValueTask ReturnUnhandledAsync(CancellationToken token)
        {
            await _collector.Returned.ConfigureAwait(false);
            var tag = Volatile.Read(ref _refusedTag);

            foreach (var unhandled in TakeUnhandled())
            {
                tag = Math.Max(tag, unhandled);
            }

            if (tag > Volatile.Read(ref _lostTag))
            {
                await _channel.BasicNackAsync(tag, true, true, token).ConfigureAwait(false);
            }
        }

        private void Leave(RabbitMqDelivery delivery)
        {
            lock (_unhandled)
            {
                _unhandled.Add(delivery.Message.DeliveryTag);
            }

            ReleaseBody(delivery);
        }

        private ulong[] TakeUnhandled()
        {
            lock (_unhandled)
            {
                ulong[] tags = [.. _unhandled];
                _unhandled.Clear();
                return tags;
            }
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
            var deliveries = new RabbitMqDelivery[_collector.MaximumSize];
            var dispositions = new Disposition[deliveries.Length];

            while (!_collector.IsStopped)
            {
                try
                {
                    var count = KeepCurrent(deliveries, await _collector.CollectAsync(deliveries).ConfigureAwait(false));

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
                        if (_owner._endpoint.Settlement.BeforeRequeue is { } beforeRequeue)
                        {
                            await beforeRequeue(deliveries.Span[i]).WaitAsync(_abort).ConfigureAwait(false);
                        }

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
