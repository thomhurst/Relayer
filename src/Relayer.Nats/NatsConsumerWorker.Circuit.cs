using System.Collections.Concurrent;
using System.Diagnostics;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Nats;

// Pauses by cancelling the token of the native ConsumeAsync call, which drains it. Resumes with a new call on the same
// durable consumer. Batch consumers cancel and restart their native fetches instead. The core policy decides when.
internal sealed partial class NatsConsumerWorker
{
    // How long returned messages wait for the pulls of workers whose handlers still run.
    private static readonly TimeSpan s_returnLimit = TimeSpan.FromSeconds(1);
    private ConsumerCircuit? _circuit;
    private EndpointTelemetry? _circuitTelemetry;
    private MessageOperationTracing? _nak;
    private TaskCompletionSource _circuitChanged = new(TaskCreationOptions.RunContinuationsAsynchronously);
    // Stops the pulls that started while the circuit was closed or half-open.
    private NatsPullWindow? _circuitPull;
    // Completes when no pull is left from before the last pause, or from an earlier one.
    private Task _circuitPullsEnded = Task.CompletedTask;
    // The process spans of messages that wait to return. Boxed native messages must not be compared by value.
    private ConcurrentDictionary<object, ActivityContext>? _returnParents;
    // 1 while a loop pulls the message that tests recovery.
    private int _probePulling;

    internal void ConfigureCircuit(ConsumerCircuitOptions options, ConsumePipeline pipeline, EndpointTelemetry telemetry,
        MessagingEndpoint endpoint, TimeProvider? time = null)
    {
        _circuitTelemetry = telemetry;
        _nak = new(tracing, endpoint, MessagingOperation.Settle, "nak");
        _returnParents = new(ReferenceEqualityComparer.Instance);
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
            // Runs before the failed message returns to the stream, which waits for the pulls that end here.
            var window = Interlocked.Exchange(ref _circuitPull, new())!;
            // A short break can end, and its probe can fail, before the pulls of the previous pause have ended.
            var earlier = Volatile.Read(ref _circuitPullsEnded);
            Volatile.Write(ref _circuitPullsEnded, earlier.IsCompleted ? window.Ended : Task.WhenAll(earlier, window.Ended));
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
        var returned = new List<NatsDelivery>();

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

            var completed = false;

            try
            {
                if (_batch is not null)
                {
                    await ReceiveBatchesAsync(consumer, _batch, loop, probe, window, pull, processing).ConfigureAwait(false);
                }
                else if (window.TryEnter())
                {
                    try
                    {
                        await ReceiveAsync(consumer, probe ? probeSettings : settings, loop, probe, receive, processing, returned).ConfigureAwait(false);
                    }
                    finally
                    {
                        window.Leave();
                    }
                }

                // The native enumeration can end by itself, as it can without a circuit breaker.
                completed = !probe && !receive.IsCancellationRequested;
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

            if (returned.Count != 0)
            {
                await ReturnAsync(returned, processing).ConfigureAwait(false);
            }

            if (completed)
            {
                return;
            }
        }
    }

    // The pull loop returns the message when its own pull has ended. Keeps the process span, which ends before that.
    private void DeferReturn(NatsDelivery delivery)
    {
        if (Activity.Current is { } process)
        {
            _returnParents![delivery.Message] = process.Context;
        }
    }

    // The server offers a returned message to any open pull, and can lose it to one that is just ending until AckWait. So the
    // pulls that the pause cancelled end first. Each worker ends its own pull before it waits here, so workers never wait for
    // each other. Only a running handler can keep a pull open for longer, and the limit stops it from holding the messages.
    private async Task ReturnAsync(List<NatsDelivery> returned, CancellationToken processing)
    {
        var started = Stopwatch.GetTimestamp();

        while (!processing.IsCancellationRequested && Volatile.Read(ref _circuitPullsEnded) is { IsCompleted: false } ended)
        {
            var left = s_returnLimit - Stopwatch.GetElapsedTime(started);

            if (left <= TimeSpan.Zero)
            {
                break;
            }

            await ended.WaitAsync(left, processing).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        foreach (var delivery in returned)
        {
            _returnParents!.TryRemove(delivery.Message, out var parent);
            using var activity = _nak!.StartUnder(parent);

            try
            {
                await delivery.Message.NakAsync(s_confirmed, processing).ConfigureAwait(false);
            }
            catch (Exception error) when (!processing.IsCancellationRequested)
            {
                // Native AckWait owns the redelivery, as for a failed ACK.
                MessageOperationTracing.Fail(activity, "_OTHER");

                if (logger is not null)
                {
                    NakFailed(logger, error, stream, name);
                }
            }
        }

        returned.Clear();
    }
}
