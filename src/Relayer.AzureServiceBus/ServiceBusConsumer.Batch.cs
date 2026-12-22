using System.Diagnostics;
using Azure.Messaging.ServiceBus;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.AzureServiceBus;

internal delegate ValueTask ServiceBusBatchReceiveDelegate(ServiceBusIncomingBatch batch, CancellationToken cancellationToken);

// The native processor calls back once for each message. The callbacks of a batch consumer stay open until their message is
// settled, so the processor keeps renewing its lock. The core collector fills each batch from the open callbacks.
internal sealed partial class ServiceBusConsumer
{
    private ServiceBusBatchReceiveDelegate? _receiveBatch;
    private Func<ProcessMessageEventArgs, CancellationToken, ValueTask>? _abandon;
    private Func<BatchReceiveDelegate<ServiceBusBatchDelivery>, BatchReceiveExecutor<ServiceBusBatchDelivery>>? _createBatchExecutor;
    private BatchReceiver? _batches;

    internal void ConfigureBatch(ServiceBusBatchReceiveDelegate receive, Func<ProcessMessageEventArgs, CancellationToken, ValueTask> abandon,
        Func<BatchReceiveDelegate<ServiceBusBatchDelivery>, BatchReceiveExecutor<ServiceBusBatchDelivery>> createExecutor)
    {
        _receiveBatch = receive;
        _abandon = abandon;
        _createBatchExecutor = createExecutor;
    }

    private static void ValidateBatch(ConsumerDefinition<ServiceBusConsumerOptions> consumer, Func<string, InvalidOperationException> invalid)
    {
        if (consumer.Options.SessionProcessorOptions is not null)
        {
            throw invalid("batch handlers do not support sessions, because several open callbacks in one session would lose its order. Use IHandler<TMessage> without Batch.");
        }

        var native = consumer.Options.ProcessorOptions;
        var required = (long)consumer.BatchSize * consumer.Concurrency;

        if (native.MaxConcurrentCalls != required)
        {
            throw invalid($"set ProcessorOptions.MaxConcurrentCalls to {required}, which is Batch({consumer.BatchSize}) times Concurrency({consumer.Concurrency}). It is {native.MaxConcurrentCalls}. Each message of a batch holds one native callback open, so fewer callbacks could never fill the batches.");
        }

        // Zero turns renewal off. The entity's own lock duration then limits the wait, and it is not known here.
        if (native.MaxAutoLockRenewalDuration > TimeSpan.Zero && consumer.BatchWait >= native.MaxAutoLockRenewalDuration)
        {
            throw invalid($"the batch wait of {consumer.BatchWait} must be shorter than ProcessorOptions.MaxAutoLockRenewalDuration ({native.MaxAutoLockRenewalDuration}). The native processor stops renewing message locks after that time. Shorten the wait or raise MaxAutoLockRenewalDuration.");
        }
    }

    private async Task StopBatchesAsync(BatchReceiver batches)
    {
        // Stop native receives first. Otherwise the messages returned below could arrive here again.
        var stopping = _processor!.StopProcessingAsync(CancellationToken.None);
        batches.Stop();
        batches.ReceivesStopped.TrySetResult();
        await stopping.ConfigureAwait(false);
        await batches.Completion.ConfigureAwait(false);
    }

    // Receives one message while the circuit tests recovery, so that a failed test uses one delivery attempt of one message.
    private void SetProbing(bool probing)
    {
        _probing = probing;
        _batches!.SetProbing(probing);
        var calls = probing ? 1 : checked(Declaration.BatchSize * Declaration.Concurrency);

        if (_processor!.MaxConcurrentCalls != calls)
        {
            _processor.UpdateConcurrency(calls);
        }
    }

    // A message that returns while the processor still receives would come straight back and use another delivery attempt.
    // The circuit always stops the processor soon after it leaves the closed state with a message to return.
    private Task WaitForPauseAsync()
    {
        return _circuit is { State: not 0 } ? _batches!.ReceivesStopped.Task : Task.CompletedTask;
    }

    // Lives from one start to the next stop.
    private sealed class BatchReceiver
    {
        private readonly ServiceBusConsumer _owner;
        private readonly CancellationToken _abort;
        private readonly BatchCollector<ServiceBusBatchDelivery> _collector;

        internal BatchReceiver(ServiceBusConsumer owner)
        {
            _owner = owner;
            _abort = owner._abort.Token;
            // MaxConcurrentCalls bounds its queue. The native stop waits for each callback, which carries the result of the abandon.
            _collector = new(owner._time, owner._createBatchExecutor!, delivery => _ = AbandonAsync(delivery));
            Completion = _collector.RunAsync(owner.Declaration.Concurrency, RunAsync);
        }

        internal Task Completion
        {
            get;
        }

        // Completes when a stop has cancelled the native receives.
        internal TaskCompletionSource ReceivesStopped
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // A single native callback can never fill a batch, so a probe must not wait for more messages.
        internal void SetProbing(bool probing)
        {
            _collector.SingleDeliveries = probing;
        }

        internal Task ReceivedAsync(ProcessMessageEventArgs args)
        {
            var delivery = new ServiceBusBatchDelivery(args);

            if (!_collector.TryAdd(delivery))
            {
                // The consumer is stopping.
                _ = AbandonAsync(delivery);
            }

            return delivery.Task;
        }

        // Abandons the messages that no handler received. Does not wait for running batches, so another consumer can take
        // these messages at once.
        internal void Stop()
        {
            _collector.Stop();
        }

        private async Task AbandonAsync(ServiceBusBatchDelivery delivery)
        {
            try
            {
                await _owner._abandon!(delivery.Args, _abort).ConfigureAwait(false);
                delivery.SetResult();
            }
            catch (Exception error)
            {
                Fail(delivery, error);
            }
        }

        private async Task RunAsync()
        {
            var deliveries = new ServiceBusBatchDelivery[_collector.MaximumSize];

            while (!_collector.IsStopped)
            {
                var count = await _collector.CollectAsync(deliveries).ConfigureAwait(false);

                if (count != 0)
                {
                    await ProcessAsync(deliveries.AsMemory(0, count)).ConfigureAwait(false);
                }
            }
        }

        private async ValueTask ProcessAsync(Memory<ServiceBusBatchDelivery> deliveries)
        {
            var slot = _owner.TrackHealth ? ReceiveHealth.Activate(_owner._active, _owner._time) : -1;
            Exception? failure = null;

            try
            {
                await _owner._receiveBatch!(new(deliveries), _abort).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                failure = error;
            }

            _owner.Deactivate(slot);

            if (failure is not null)
            {
                // The native processor abandons the messages of failed callbacks.
                await _owner.WaitForPauseAsync().ConfigureAwait(false);
            }

            foreach (var delivery in deliveries.Span)
            {
                if (failure is null || delivery.Settled)
                {
                    delivery.SetResult();
                }
                else
                {
                    Fail(delivery, failure);
                }
            }

            deliveries.Span.Clear();
        }

        // The native processor reports the error and abandons the message, as it does for a single-message handler.
        // It ignores a cancelled callback, whose message returns when its lock expires.
        private void Fail(ServiceBusBatchDelivery delivery, Exception error)
        {
            if (error is OperationCanceledException && _abort.IsCancellationRequested)
            {
                delivery.SetCanceled(_abort);
            }
            else
            {
                delivery.SetException(error);
            }
        }
    }
}

// One open native callback. Its task is the callback's result, so continuations must not run on the batch worker.
internal sealed class ServiceBusBatchDelivery(ProcessMessageEventArgs args) : TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
{
    internal ProcessMessageEventArgs Args
    {
        get;
    } = args;

    internal bool Settled
    {
        get; set;
    }
}

internal readonly struct ServiceBusIncomingBatch(ReadOnlyMemory<ServiceBusBatchDelivery> deliveries) : IIncomingBatch<ProcessMessageEventArgs>
{
    public int Count => deliveries.Length;

    public ProcessMessageEventArgs Get(int index)
    {
        return deliveries.Span[index].Args;
    }

    // The pipeline already settled the message. After a failed batch, it calls this only for the settled messages.
    public void Settle(int index, in Disposition disposition)
    {
        deliveries.Span[index].Settled = true;
    }
}
