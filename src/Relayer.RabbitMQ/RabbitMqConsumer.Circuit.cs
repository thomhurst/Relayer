using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

// Pauses with the native basic.cancel and resumes with basic.consume. The core policy decides when.
internal sealed partial class RabbitMqConsumer
{
    private ConsumerCircuit? _circuit;
    private EndpointTelemetry? _circuitTelemetry;
    private Channel<bool>? _control;
    private Task? _controlTask;
    private int _pauseRequested;
    // The current subscription has the probe's prefetch of one. Only the code that starts, controls or stops uses it.
    private bool _probing;

    internal void ConfigureCircuit(ConsumerCircuitOptions options, ConsumePipeline pipeline, EndpointTelemetry telemetry)
    {
        _circuitTelemetry = telemetry;
        _circuit = new(options.FailureRatio, options.MinimumThroughput, options.SamplingDuration, options.BreakDuration,
            _clock, () => SignalCircuit(false));
        pipeline.Circuit = _circuit;
        pipeline.CircuitChanged = SignalCircuit;
        // A classic queue has no delivery limit, so a permanent failure at its head would fail every probe.
        pipeline.CircuitCountsRetryFailuresOnly = true;
        // The batch pipeline records its outcome before it settles, so a message that returns while a probe is unfinished
        // was rejected. Without the wait it would come straight back to the probe subscription until the probe ends.
        // A single message can itself be the unfinished probe, so it must not wait for its own outcome.
        _endpoint.Settlement.BeforeRequeue = _receiveBatch is not null
            ? delivery => _circuit.State != 0 ? WaitForCancelAsync(delivery) : Task.CompletedTask
            : delivery => _circuit.State == 1 ? WaitForCancelAsync(delivery) : Task.CompletedTask;
        telemetry.RecordCircuitState(0);
    }

    // Callbacks and the policy timer only signal. One control task owns every native cancel and consume.
    private void SignalCircuit(bool opened)
    {
        if (opened)
        {
            Volatile.Write(ref _pauseRequested, 1);
        }

        _circuitTelemetry!.RecordCircuitState(_circuit!.State);
        Volatile.Read(ref _control)?.Writer.TryWrite(true);
    }

    // A message returned to the queue before the broker confirms the cancel would come straight back to this consumer.
    // The current subscription is the only one that can still be live.
    private Task WaitForCancelAsync(RabbitMqDelivery delivery)
    {
        return _native is { } native && string.Equals(native.Tag, delivery.Message.ConsumerTag, StringComparison.Ordinal)
            ? native.Cancelled.Task : Task.CompletedTask;
    }

    private async Task StartCircuitAsync(IConnection connection, IChannel channel, CancellationToken token)
    {
        var control = Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
        {
            SingleReader = true,
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.DropWrite,
        });
        Volatile.Write(ref _pauseRequested, 0);
        Volatile.Write(ref _control, control);

        // A consumer that stopped while its circuit was open stays paused until the break ends.
        if (_circuit!.State != 1)
        {
            await SubscribeAsync(channel, token).ConfigureAwait(false);
        }

        _controlTask = ControlAsync(connection, channel, control.Reader, _abort.Token);
    }

    private async Task StopCircuitAsync(CancellationToken token)
    {
        if (_controlTask is not { } control)
        {
            return;
        }

        _controlTask = null;
        _control!.Writer.TryComplete();
        await control.WaitAsync(token).ConfigureAwait(false);
    }

    private async Task ControlAsync(IConnection connection, IChannel channel, ChannelReader<bool> signals, CancellationToken token)
    {
        try
        {
            while (await signals.WaitToReadAsync(CancellationToken.None).ConfigureAwait(false))
            {
                signals.TryRead(out _);

                if (Volatile.Read(ref _stopping) != 0)
                {
                    return;
                }

                var shutdown = Volatile.Read(ref _connectionShutdown);

                try
                {
                    await ApplyCircuitAsync(channel, token).ConfigureAwait(false);
                }
                catch (Exception error) when (IsConnectionLoss(connection, shutdown, error))
                {
                    // The broker drops the subscription with the connection. Native recovery reopens the channel and
                    // signals again; it does not restore a cancelled subscription.
                }
            }
        }
        catch (Exception) when (Volatile.Read(ref _stopping) != 0)
        {
            // StopAsync closes the channel and reports its own failure.
        }
        catch (Exception error)
        {
            var failure = new InvalidOperationException(
                $"The circuit breaker could not pause or resume RabbitMQ consumer '{Declaration.Source}'. Recreate the host after correcting the cause.", error);

            if (_logger is { } logger)
            {
                CircuitControlFailed(logger, error, Declaration.Source);
            }

            Volatile.Write(ref _failure, failure);
            _completion.TrySetException(failure);
        }
    }

    private async Task ApplyCircuitAsync(IChannel channel, CancellationToken token)
    {
        // The circuit can open and offer a probe before this runs. The request still cancels the subscription,
        // which releases the deliveries that wait for it.
        var pause = Interlocked.Exchange(ref _pauseRequested, 0) != 0;
        var state = _circuit!.State;

        // A closed circuit also replaces the probe subscription to restore the configured prefetch.
        if (_subscribed && (pause || state == 1 || _probing && state == 0))
        {
            await CancelAsync(channel, _native!, token).ConfigureAwait(false);
        }

        // The queue keeps the messages during the break. This also discards what a lost connection left behind.
        if (!_subscribed && _batches is { } batches && _native is { } cancelled)
        {
            await cancelled.Unregistered.Task.WaitAsync(token).ConfigureAwait(false);
            await batches.ReturnWaitingAsync(token).ConfigureAwait(false);
        }

        if (!_subscribed && _circuit.State != 1)
        {
            await SubscribeAsync(channel, token).ConfigureAwait(false);
        }
    }

    private bool IsConnectionLoss(IConnection connection, ShutdownEventArgs? before, Exception error)
    {
        var shutdown = Volatile.Read(ref _connectionShutdown);
        return !connection.IsOpen || !ReferenceEquals(before, shutdown) ||
            error is OperationInterruptedException { ShutdownReason: { } reason } && ReferenceEquals(reason, shutdown);
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "RabbitMQ circuit control failed for {Source}.")]
    private static partial void CircuitControlFailed(ILogger logger, Exception exception, string source);
}
