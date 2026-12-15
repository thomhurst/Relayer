using NATS.Client.Core;
using NATS.Client.JetStream;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Nats;

// Pauses by cancelling the token of the native ConsumeAsync call, which drains it. Resumes with a new call on the same
// durable consumer. The core policy decides when.
internal sealed partial class NatsConsumerWorker
{
    private ConsumerCircuit? _circuit;
    private EndpointTelemetry? _circuitTelemetry;
    private MessageOperationTracing? _nak;
    private TaskCompletionSource _circuitChanged = new(TaskCreationOptions.RunContinuationsAsynchronously);
    // Stops the pull enumerations that started while the circuit was closed or half-open. It has no timer or linked
    // token, so it needs no disposal.
    private CancellationTokenSource? _circuitPull;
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
            Interlocked.Exchange(ref _circuitPull, new())!.Cancel();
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
            var receive = Volatile.Read(ref _circuitPull)!.Token;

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
                await ReceiveAsync(consumer, probe ? probeSettings : settings, loop, probe, receive, processing).ConfigureAwait(false);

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
