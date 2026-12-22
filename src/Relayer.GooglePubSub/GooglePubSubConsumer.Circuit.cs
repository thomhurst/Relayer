using Google.Cloud.PubSub.V1;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.GooglePubSub;

// A native subscriber cannot pause, and its StopAsync is final. The circuit stops the subscriber and starts a new one
// after the break. The core policy decides when.
internal sealed partial class GooglePubSubConsumer
{
    private ConsumerCircuit? _circuit;
    private EndpointTelemetry? _circuitTelemetry;
    private TaskCompletionSource _circuitChanged = new(TaskCreationOptions.RunContinuationsAsynchronously);
    // The native client observes only its first StopAsync call. This source lets a later shutdown end a pause early.
    private CancellationTokenSource _abort = new();
    // The current subscriber has an open circuit. Messages that it already holds return without running a handler,
    // even when the break ends first, so they cannot overtake a returned message with the same ordering key.
    private bool _rejecting;
    private bool _subscriberStopped;
    private bool _probing;
    private bool _stopping;

    /// <summary>Creates the subscriber that tests recovery. Null when the normal subscriber already takes one message at a time.</summary>
    internal Func<SubscriberClient>? CreateProbe
    {
        get; init;
    }

    internal TimeSpan DisposeTimeout
    {
        get; init;
    } = SubscriberClient.DefaultDisposeTimeout;

    internal void ConfigureCircuit(ConsumerCircuitOptions options, ConsumePipeline pipeline, EndpointTelemetry telemetry, TimeProvider time)
    {
        _circuitTelemetry = telemetry;
        _circuit = new(options.FailureRatio, options.MinimumThroughput, options.SamplingDuration, options.BreakDuration,
            time, () => CircuitChanged(false));
        pipeline.Circuit = _circuit;
        pipeline.CircuitChanged = CircuitChanged;
        // A subscription has no delivery limit by default, so a permanent failure could fail every probe.
        pipeline.CircuitCountsRetryFailuresOnly = true;
        telemetry.RecordCircuitState(0);
    }

    private void CircuitChanged(bool opened)
    {
        var state = _circuit!.State;
        _circuitTelemetry!.RecordCircuitState(state);

        if (opened)
        {
            StopSubscriber(reject: true);
        }
        else if (state == 0)
        {
            lock (_lifecycle)
            {
                // Replace the probe's subscriber to restore the configured concurrency. Messages that it already holds run.
                if (_probing)
                {
                    StopSubscriber(reject: false);
                }
            }
        }

        SignalCircuit();
    }

    // Runs before the failed message returns. A subscriber that still pulls would receive that message again at once.
    private void StopSubscriber(bool reject)
    {
        lock (_lifecycle)
        {
            if (reject)
            {
                Volatile.Write(ref _rejecting, true);
            }

            if (_subscriberStopped || _stopping)
            {
                return;
            }

            _subscriberStopped = true;
            // The returned task is the subscriber's completion, which RunCircuitAsync awaits.
            _ = _native!.StopAsync(s_drain, _abort.Token);

            if (reject)
            {
                // The client waits for every open callback, so messages that wait for a batch must return now.
                // Only after the client stops pulling, so that they do not come back to this subscriber.
                // A probe's subscriber needs no stop when it succeeds: its messages never wait for a batch.
                _batches?.Stop();
            }
        }
    }

    // Another handler may have opened the circuit without having stopped the subscriber yet. Call before a message can return.
    private void StopIfOpen()
    {
        if (_circuit is { State: 1 })
        {
            StopSubscriber(reject: true);
        }
    }

    private void SignalCircuit()
    {
        Interlocked.Exchange(ref _circuitChanged, new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
    }

    // Spans every native subscriber of one run. A subscriber that fails permanently faults this task.
    private async Task RunCircuitAsync(Task subscriber)
    {
        while (true)
        {
            // Completes after running handlers end and their replies are sent, so no message is outstanding here when the next subscriber starts.
            await subscriber.ConfigureAwait(false);

            while (true)
            {
                // Read before the state, so a later change ends the wait.
                var changed = Volatile.Read(ref _circuitChanged).Task;

                lock (_lifecycle)
                {
                    // A handler can also stop the native subscriber itself. That is final, as without a circuit.
                    if (_stopping || !_subscriberStopped)
                    {
                        return;
                    }

                    if (_circuit!.State != 1)
                    {
                        subscriber = StartSubscriber();
                        break;
                    }
                }

                await changed.ConfigureAwait(false);
            }
        }
    }

    // Applies the shutdown's limit to a pause that the native client already observes as its only stop.
    private CancellationTokenRegistration LimitPause(CancellationToken? stopDeadline)
    {
        if (stopDeadline is { } deadline)
        {
            return deadline.UnsafeRegister(static abort => ((CancellationTokenSource)abort!).Cancel(), _abort);
        }

        // Cancel directly: the native client also treats a timeout of zero or less as an immediate stop.
        if (DisposeTimeout <= TimeSpan.Zero)
        {
            _abort.Cancel();
        }
        else
        {
            _abort.CancelAfter(DisposeTimeout < s_drain.Timeout ? DisposeTimeout : s_drain.Timeout.GetValueOrDefault());
        }

        return default;
    }
}
