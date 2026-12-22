using System.Diagnostics;
using System.Runtime.CompilerServices;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Relayer.Transports;

namespace Relayer.Nats;

// The batch pipeline's ProcessBatchAsync.
internal delegate ValueTask NatsBatchReceiveDelegate(ReadOnlyMemory<NatsDelivery> deliveries, Memory<Disposition> dispositions,
    CancellationToken cancellationToken);

// Runs a batch handler on native fetches. The pipeline starts the acknowledgements of a batch together through SettleBatchItemAsync.
internal sealed partial class NatsConsumerWorker
{
    private NatsBatchRequests? _batch;

    internal NatsBatchReceiveDelegate? ReceiveBatch
    {
        get; private set;
    }

    internal void ConfigureBatch(NatsBatchRequests batch, NatsBatchReceiveDelegate receive)
    {
        _batch = batch;
        ReceiveBatch = receive;
    }

    // Returns the client's own task when tracing is off. The acknowledgements of a batch overlap, so a pooled wrapper for each
    // one would outgrow its pool and allocate. A failure propagates: the core logs it and marks the shared process span once,
    // after every acknowledgement of the batch has ended.
    internal ValueTask SettleBatchItemAsync(MessageContext context)
    {
        var feature = context.Features.GetRequired<NativeMessage<NatsDelivery>>();

        if (feature.Disposition.Kind == DispositionKind.SettledByHandler)
        {
            return default;
        }

        // Only an open circuit selects Redeliver, as for single messages.
        if (feature.Disposition.Kind == DispositionKind.Redeliver && _circuit is not null)
        {
            return ReturnBatchItemAsync(feature.Message, context.CancellationToken);
        }

        if (feature.Disposition.Kind != DispositionKind.Complete)
        {
            throw new NotSupportedException(UnsupportedSettlement);
        }

        var parent = Activity.Current;
        var activity = _ack.Start();

        if (activity is null)
        {
            return feature.Message.Message.AckAsync(s_confirmed, context.CancellationToken);
        }

        var pending = AcknowledgeTracedAsync(activity, feature.Message, context.CancellationToken);
        // The acknowledgement owns its span. The next one of this batch must start under the process span again.
        Activity.Current = parent;
        return pending;
    }

    internal static void BatchItemSettled(MessageContext context)
    {
        context.Features.GetRequired<NativeMessage<NatsDelivery>>().Disposition = Disposition.SettledByHandler;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask AcknowledgeTracedAsync(Activity activity, NatsDelivery delivery, CancellationToken token)
    {
        using var scope = activity;

        try
        {
            await delivery.Message.AckAsync(s_confirmed, token).ConfigureAwait(false);
        }
        catch (Exception) when (!token.IsCancellationRequested)
        {
            MessageOperationTracing.Fail(activity, "_OTHER");
            throw;
        }
    }

    // Returns a message of a failed or rejected batch while the circuit is not closed.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ReturnBatchItemAsync(NatsDelivery delivery, CancellationToken token)
    {
        // The server offers a returned message to any open request, and a fetch that is being cancelled would discard it
        // until AckWait. So wait until the fetches of this consumer that the pause cancelled have ended. After a short break,
        // the circuit can open again during that wait and cancel newer fetches. A return that comes just before the pause sets
        // this task is safe without the wait, because a pause cancels no fetch in its first second.
        while (Volatile.Read(ref _circuitFetchesEnded) is { IsCompleted: false } ended)
        {
            await ended.WaitAsync(token).ConfigureAwait(false);
        }

        using var activity = _nak!.Start();

        try
        {
            await delivery.Message.NakAsync(s_confirmed, token).ConfigureAwait(false);
        }
        catch (Exception) when (!token.IsCancellationRequested)
        {
            MessageOperationTracing.Fail(activity, "_OTHER");
            throw;
        }
    }

    internal static void ValidateBatch(ConsumerConfig config, NatsBatchRequests batch, string stream, string name)
    {
        var location = $"NATS consumer '{stream}/{name}'";

        if (config.PriorityPolicy == ConsumerConfigPriorityPolicy.PinnedClient)
        {
            throw new NotSupportedException($"{location}: remove Batch and use IHandler<TMessage>, or choose another PriorityPolicy. The NATS client cannot fetch batches from a consumer with the pinned-client policy.");
        }

        if ((config.MaxBatch > 0 && batch.Size > config.MaxBatch) || (config.MaxAckPending > 0 && batch.Size > config.MaxAckPending))
        {
            throw new InvalidOperationException($"{location}: a batch of {batch.Size} can never fill, because the JetStream consumer allows MaxBatch={config.MaxBatch} and MaxAckPending={config.MaxAckPending}. Raise those limits or lower the batch size.");
        }

        if (config.MaxExpires > TimeSpan.Zero && batch.Wait > config.MaxExpires)
        {
            throw new InvalidOperationException($"{location}: the batch wait ({batch.Wait}) exceeds the JetStream consumer's MaxExpires ({config.MaxExpires}). Raise MaxExpires or shorten the wait.");
        }

        if (config.MaxExpires > TimeSpan.Zero && batch.Wait == TimeSpan.Zero && batch.First.Expires > config.MaxExpires)
        {
            throw new InvalidOperationException($"{location}: an idle consumer waits {batch.First.Expires} for the next message, which exceeds the JetStream consumer's MaxExpires. Set Settings.Expires to at most {config.MaxExpires}, or raise MaxExpires.");
        }

        if (batch.Wait >= config.AckWait)
        {
            throw new InvalidOperationException($"{location}: the batch wait ({batch.Wait}) must be shorter than the JetStream consumer's AckWait ({config.AckWait}). Otherwise the server delivers the first messages again before the batch is handled. AckWait must cover the wait and the handling of the whole batch.");
        }
    }

    private async Task ReceiveBatchesAsync(INatsJSConsumer consumer, NatsBatchRequests batch, int loop, bool probe, NatsPullWindow? window,
        CancellationToken stopping, CancellationToken processing)
    {
        var pull = window?.Token ?? stopping;
        var active = _active;
        var dispositions = new Disposition[batch.Size];
        using var receiver = new NatsBatchReceiver(consumer, batch, pull, stopping, probe);

        while (!pull.IsCancellationRequested)
        {
            if (window?.TryEnter() == false)
            {
                return;
            }

            int count;

            try
            {
                count = await receiver.ReceiveAsync().ConfigureAwait(false);
            }
            finally
            {
                window?.Leave();
            }

            if (count == 0)
            {
                if (probe && !_circuit!.IsProbeAvailable)
                {
                    // A batch that was already on its way tested recovery instead.
                    return;
                }

                continue;
            }

            if (active is not null)
            {
                Volatile.Write(ref active[loop], _clock!.GetUtcNow().UtcTicks);
            }

            try
            {
                await ReceiveBatch!(receiver.Deliveries, dispositions, processing).ConfigureAwait(false);
            }
            catch (Exception error) when (!processing.IsCancellationRequested)
            {
                // The messages that were not acknowledged before the failure stay with native AckWait.
                if (logger is not null)
                {
                    BatchProcessingFailed(logger, error, stream, name);
                }
            }
            finally
            {
                receiver.Clear();

                if (active is not null)
                {
                    Volatile.Write(ref active[loop], 0);
                }
            }

            if (probe)
            {
                return;
            }
        }
    }
}
