using NATS.Client.Core;
using NATS.Client.JetStream;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Nats;

// Pauses by cancelling the token of the native ConsumeAsync call, which drains it. Resumes with a new call on the same
// durable consumer. Batch consumers cancel and restart their native fetches instead. The core policy decides when.
internal sealed partial class NatsConsumerWorker
{
    private ConsumerCircuit? _circuit;
    private EndpointTelemetry? _circuitTelemetry;
    private MessageOperationTracing? _nak;
    private TaskCompletionSource _circuitChanged = new(TaskCreationOptions.RunContinuationsAsynchronously);
    // Stops the pulls that started while the circuit was closed or half-open.
    private NatsPullWindow? _circuitPull;
    // Completes when no fetch of a batch consumer is left from before the last pause, or from an earlier one.
    private Task _circuitFetchesEnded = Task.CompletedTask;
    // 1 while a loop pulls the message that tests recovery.
    private int _probePulling;

    internal void ConfigureCircuit(ConsumerCircuitOptions options, ConsumePipeline pipeline, EndpointTelemetry telemetry,
        MessagingEndpoint endpoint, TimeProvider? time = null)
    {
        _circuitTelemetry = telemetry;
        _nak = new(tracing, endpoint, MessagingOperation.Settle, "nak");
        _circuit = new(options.FailureRatio, options.MinimumThroughput, options.SamplingDuration, options.BreakDuration,
            time ?? TimeProvider.System, () => CircuitChanged(false));
        pipeline.Circuit = _circuit;
        pipeline.CircuitChanged = CircuitChanged;
        // Relayer requires unlimited MaxDeliver, so a permanent failure at the head of the stream would fail every probe.
        pipeline.CircuitCountsRetryFailuresOnly = true;
        telemetry.RecordCircuitState(0);
    }

    internal void DisposeCircuit()
    {
        _circuit?.Dispose();
    }

    private void CircuitChanged(bool opened)
    {
        _circuitTelemetry!.RecordCircuitState(_circuit!.State);

        if (opened)
        {
            // Runs before the failed message returns to the stream, so idle loops have already been told to stop pulling.
            var window = Interlocked.Exchange(ref _circuitPull, new())!;
            // A short break can end, and its probe can fail, before the fetches of the previous pause have ended.
            var earlier = Volatile.Read(ref _circuitFetchesEnded);
            Volatile.Write(ref _circuitFetchesEnded, earlier.IsCompleted ? window.Ended : Task.WhenAll(earlier, window.Ended));
            window.Cancel();
        }

        Interlocked.Exchange(ref _circuitChanged, new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
    }

    private async Task RunCircuitAsync(INatsJSConsumer consumer, int loop, CancellationToken pull, CancellationToken processing)
    {
        // A probe pulls one message, so a failed probe returns only that message.
        var probeSettings = settings with
        {
            MaxMsgs = 1,
            MaxBytes = null,
            ThresholdMsgs = null,
            ThresholdBytes = null
        };

        while (true)
        {
            // Read both before the state, so a change after the state is read still ends the enumeration or the wait.
            var changed = Volatile.Read(ref _circuitChanged).Task;
            var window = Volatile.Read(ref _circuitPull)!;
            var receive = window.Token;

            // Read after the token: CancelPullAsync cancels this token first, then the current circuit token.
            if (pull.IsCancellationRequested)
            {
                return;
            }

            var probe = false;

            if (_circuit!.State != 0)
            {
                probe = _circuit.IsProbeAvailable && Interlocked.CompareExchange(ref _probePulling, 1, 0) == 0;

                if (!probe)
                {
                    await changed.WaitAsync(pull).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    continue;
                }
            }

            try
            {
                await (_batch is not null ? ReceiveBatchesAsync(consumer, _batch, loop, probe, window, pull, processing) : ReceiveAsync(consumer, probe ? probeSettings : settings, loop, probe, receive, processing)).ConfigureAwait(false);

                if (!probe && !receive.IsCancellationRequested)
                {
                    // The native enumeration ended by itself, as it can without a circuit breaker.
                    return;
                }
            }
            catch (Exception error) when (!processing.IsCancellationRequested && error is OperationCanceledException or NatsTimeoutException)
            {
                // The circuit opened, the consumer stopped or the connection dropped while the native call subscribed.
                // The next call waits for the native reconnect. A connection that failed permanently throws another error.
            }
            finally
            {
                if (probe)
                {
                    Volatile.Write(ref _probePulling, 0);
                }
            }
        }
    }
}
