using System.Runtime.CompilerServices;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.AmazonSqs;

// SQS has no pause command. A consumer pauses when it stops calling ReceiveMessage; the core policy decides when.
internal sealed partial class SqsConsumer
{
    private ConsumerCircuit? _circuit;
    private EndpointTelemetry? _circuitTelemetry;
    private TaskCompletionSource _circuitChanged = new(TaskCreationOptions.RunContinuationsAsynchronously);
    // 1 while a worker polls for the message that tests recovery.
    private int _probePolling;

    internal void ConfigureCircuit(ConsumerCircuitOptions options, ConsumePipeline pipeline, EndpointTelemetry telemetry)
    {
        _circuitTelemetry = telemetry;
        _circuit = new(options.FailureRatio, options.MinimumThroughput, options.SamplingDuration, options.BreakDuration,
            _time, () => CircuitChanged(false));
        pipeline.Circuit = _circuit;
        pipeline.CircuitChanged = CircuitChanged;
        // A queue without a redrive policy has no delivery limit, so a permanent failure at its head would fail every probe.
        pipeline.CircuitCountsRetryFailuresOnly = true;
        pipeline.CircuitDecidesBeforeSettlement = true;
        telemetry.RecordCircuitState(0);
    }

    private void CircuitChanged(bool opened)
    {
        _circuitTelemetry!.RecordCircuitState(_circuit!.State);

        if (opened)
        {
            // Runs before the failed message returns to the queue. A pending long poll would receive it again at once.
            Volatile.Read(ref _run)?.CancelCircuitPolls();
        }

        Interlocked.Exchange(ref _circuitChanged, new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
    }

    // Waits until this worker may poll. Returns the token that cancels the poll when the circuit opens or the consumer stops.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<(CancellationToken Receive, bool Probe)> WaitForCircuitAsync(WorkerRun run, CancellationToken poll)
    {
        while (true)
        {
            // Read both before the state, so a change after the state is read still cancels the poll or ends the wait.
            var receive = run.CircuitToken;
            var changed = Volatile.Read(ref _circuitChanged).Task;

            if (_circuit!.State == 0)
            {
                return (receive, false);
            }

            if (_circuit.IsProbeAvailable && Interlocked.CompareExchange(ref _probePolling, 1, 0) == 0)
            {
                return (receive, true);
            }

            await changed.WaitAsync(poll).ConfigureAwait(false);
        }
    }
}
