using System.Runtime.CompilerServices;
using Google.Cloud.PubSub.V1;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.GooglePubSub;

// The batch pipeline's ProcessBatchAsync.
internal delegate ValueTask GooglePubSubBatchReceiveDelegate(ReadOnlyMemory<GooglePubSubDelivery> deliveries,
    Memory<Disposition> dispositions, CancellationToken cancellationToken);

// The native client calls back once for each message and takes one reply from each call. The callbacks of a batch consumer stay
// open until their message has a reply, so the client keeps extending the acknowledgement deadlines. The core collects each
// batch, and one worker for each concurrent batch runs the handler.
internal sealed partial class GooglePubSubConsumer
{
    private GooglePubSubBatchReceiveDelegate? _receiveBatch;
    private Func<BatchReceiveDelegate<GooglePubSubDelivery>, BatchReceiveExecutor<GooglePubSubDelivery>>? _createBatchExecutor;
    private TimeProvider _batchClock = TimeProvider.System;
    private int _batchConcurrency;
    private BatchReceiver? _batches;

    internal void ConfigureBatch(GooglePubSubBatchReceiveDelegate receive,
        Func<BatchReceiveDelegate<GooglePubSubDelivery>, BatchReceiveExecutor<GooglePubSubDelivery>> createExecutor, int concurrency, TimeProvider clock)
    {
        _receiveBatch = receive;
        _createBatchExecutor = createExecutor;
        _batchConcurrency = concurrency;
        _batchClock = clock;
    }

    private Task StartBatches(SubscriberClient native)
    {
        var batches = new BatchReceiver(this, native, clients);
        _batches = batches;
        return RunBatchesAsync(native.StartAsync(batches.ReceiveAsync), batches);
    }

    // The native client completes after every callback has its reply, so the workers have nothing left to do then.
    private static async Task RunBatchesAsync(Task subscriber, BatchReceiver batches)
    {
        try
        {
            await subscriber.ConfigureAwait(false);
        }
        finally
        {
            batches.Stop();
            await batches.Completion.ConfigureAwait(false);
        }
    }

    // Lives from one start to the next stop.
    private sealed class BatchReceiver
    {
        private readonly GooglePubSubConsumer _owner;
        private readonly SubscriberClient _native;
        private readonly IGooglePubSubClients _clients;
        private readonly BatchCollector<GooglePubSubDelivery> _collector;
        private readonly CancellationTokenSource _abort = new();
        private int _observed;

        internal BatchReceiver(GooglePubSubConsumer owner, SubscriberClient native, IGooglePubSubClients clients)
        {
            _owner = owner;
            _native = native;
            _clients = clients;
            // Native flow control bounds the queue.
            _collector = new(owner._batchClock, owner._createBatchExecutor!, delivery => Answer(delivery, SubscriberClient.Reply.Nack))
            {
                // The probe's subscriber gets one message until that message has a reply, so a batch could never fill.
                SingleDeliveries = owner._probing
            };
            Completion = _collector.RunAsync(owner._batchConcurrency, RunAsync);
        }

        internal Task Completion
        {
            get;
        }

        internal Task<SubscriberClient.Reply> ReceiveAsync(PubsubMessage message, CancellationToken token)
        {
            if (Volatile.Read(ref _observed) == 0 && Interlocked.Exchange(ref _observed, 1) == 0)
            {
                // Every callback gets the same token. The client cancels it to end a stop at its deadline and after a permanent failure.
                // It then waits for the open callbacks, so a batch that is still filling must not hold them.
                token.UnsafeRegister(static state => ((BatchReceiver)state!).Abort(), this);
            }

            var reply = _owner._replies.Rent();
            // The client needs one task for each open callback. It can continue on the worker, as after a single message.
            var completion = new TaskCompletionSource<SubscriberClient.Reply>();
            reply.Completion = completion;
            var delivery = new GooglePubSubDelivery(message, _native)
            {
                Reply = reply,
                Clients = _clients
            };

            if (!_collector.TryAdd(delivery))
            {
                // The consumer is stopping. The client still passes on the messages that it already holds.
                Answer(delivery, SubscriberClient.Reply.Nack);
            }

            return completion.Task;
        }

        // Ends the collection and returns the messages that no handler received. Running batches finish.
        internal void Stop()
        {
            _collector.Stop();
        }

        private void Abort()
        {
            _collector.Stop();
            _abort.Cancel();
        }

        private void Answer(in GooglePubSubDelivery delivery, SubscriberClient.Reply value)
        {
            var reply = delivery.Reply!;
            var completion = reply.Completion!;
            reply.Completion = null;
            reply.Value = null;
            _owner._replies.Return(reply);
            completion.SetResult(value);
        }

        private async Task RunAsync()
        {
            var deliveries = new GooglePubSubDelivery[_collector.MaximumSize];
            var dispositions = new Disposition[deliveries.Length];

            while (!_collector.IsStopped)
            {
                var count = await _collector.CollectAsync(deliveries).ConfigureAwait(false);

                if (count != 0)
                {
                    await ProcessAsync(deliveries.AsMemory(0, count), dispositions.AsMemory(0, count)).ConfigureAwait(false);
                }
            }
        }

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
        private async ValueTask ProcessAsync(Memory<GooglePubSubDelivery> deliveries, Memory<Disposition> dispositions)
        {
            var slot = _owner._active is { } active ? ReceiveHealth.Activate(active, _owner._healthClock) : -1;

            try
            {
                // As for a single message, a batch that was collected just before the circuit opened must not test recovery.
                if (!Volatile.Read(ref _owner._rejecting))
                {
                    await _owner._receiveBatch!(deliveries, dispositions, _abort.Token).ConfigureAwait(false);
                    Resolve(deliveries.Span, dispositions.Span);
                }
            }
            catch (Exception)
            {
                // The pipeline logged it. As for a single message, each message that is not settled returns to Pub/Sub.
            }
            finally
            {
                if (slot >= 0)
                {
                    Volatile.Write(ref _owner._active![slot], 0);
                }

                _owner.StopIfOpen();

                foreach (ref readonly var delivery in deliveries.Span)
                {
                    Answer(delivery, delivery.Reply!.Value ?? SubscriberClient.Reply.Nack);
                }

                deliveries.Span.Clear();
            }
        }

        // A message that the handler marked as settled has no reply yet.
        private static void Resolve(ReadOnlySpan<GooglePubSubDelivery> deliveries, ReadOnlySpan<Disposition> dispositions)
        {
            for (var i = 0; i < deliveries.Length; i++)
            {
                deliveries[i].Reply!.Value ??= GooglePubSubConsumer.Resolve(dispositions[i]);
            }
        }
    }
}
