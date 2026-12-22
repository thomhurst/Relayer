using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.AzureServiceBus;

// Owns native processor lifetime. The SDK owns receives, concurrency, sessions, reconnect and lock renewal.
internal sealed partial class ServiceBusConsumer : IAsyncDisposable
{
    private readonly ServiceBusProcessor? _processor;
    private readonly ServiceBusSessionProcessor? _sessions;
    private readonly Func<ProcessMessageEventArgs, CancellationToken, ValueTask>? _receive;
    private readonly Func<ProcessSessionMessageEventArgs, CancellationToken, ValueTask>? _receiveSession;
    private readonly TimeProvider _time;
    private readonly long[] _active;
    private readonly ILogger? _logger;
    private readonly CancellationTokenSource _abort = new();
    private readonly Channel<bool> _control = Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
    {
        SingleReader = true,
        AllowSynchronousContinuations = false,
        FullMode = BoundedChannelFullMode.DropWrite
    });
    private int _pauseRequested;
    private Task? _controlTask;
    private Exception? _controlFailure;
    private ConsumerCircuit? _circuit;
    // True while one native call tests recovery. Never for sessions. Written by the start, then by the control task.
    private bool _probing;
    private bool _reopened;
    // Completes when a stop has cancelled the native receives. Each start of a recovery test replaces it.
    private TaskCompletionSource? _receivesStopped;
    private EndpointTelemetry? _telemetry;
    private int _running;
    private int _disposed;

    internal IConsumerDefinition Declaration
    {
        get;
    }

    internal bool TrackHealth
    {
        get; set;
    }

    internal Counter<long>? ReceiverErrors
    {
        private get; set;
    }

    internal ServiceBusConsumer(IConsumerDefinition declaration, ServiceBusProcessor processor,
        Func<ProcessMessageEventArgs, CancellationToken, ValueTask>? receive, TimeProvider? timeProvider = null,
        ILogger? logger = null)
    {
        Declaration = declaration;
        _processor = processor;
        _receive = receive;
        _time = timeProvider ?? TimeProvider.System;
        _logger = logger;
        _active = new long[declaration.Concurrency];
        processor.ProcessMessageAsync += ProcessAsync;
        processor.ProcessErrorAsync += ErrorAsync;
    }

    internal ServiceBusConsumer(IConsumerDefinition declaration, ServiceBusSessionProcessor processor,
        Func<ProcessSessionMessageEventArgs, CancellationToken, ValueTask> receive, TimeProvider? timeProvider = null,
        ILogger? logger = null)
    {
        Declaration = declaration;
        _sessions = processor;
        _receiveSession = receive;
        _time = timeProvider ?? TimeProvider.System;
        _logger = logger;
        _active = new long[declaration.Concurrency];
        processor.ProcessMessageAsync += ProcessSessionAsync;
        processor.ProcessErrorAsync += ErrorAsync;
    }

    internal static void ValidateDeclaration(string name, ServiceBusTransportOptions transport,
        ConsumerDefinition<ServiceBusConsumerOptions> consumer, HandlerRegistry handlers)
    {
        var options = consumer.Options;
        ArgumentNullException.ThrowIfNull(options.ProcessorOptions);
        ArgumentNullException.ThrowIfNull(consumer.Failure);

        if (options.CircuitBreaker is { } circuit)
        {
            // Reuse the policy's exact validation before native clients/processors are constructed.
            circuit.Validate();
        }

        var subscription = options.Subscription;
        var queue = subscription is null ? transport.FindQueue(consumer.Source) : null;
        var subscriptionDeclaration = subscription is null ? null : transport.FindSubscription(consumer.Source, subscription);

        if (queue is null && subscriptionDeclaration is null)
        {
            throw Invalid("declare the native queue or topic/subscription in transport Options before consuming it.");
        }

        var requiresSession = queue?.RequiresSession ?? subscriptionDeclaration!.RequiresSession;

        if (requiresSession != (options.SessionProcessorOptions is not null))
        {
            throw Invalid("SessionProcessorOptions must be supplied exactly when the native queue/subscription declares RequiresSession=true.");
        }

        var sessions = options.SessionProcessorOptions;
        var automatic = sessions?.AutoCompleteMessages ?? options.ProcessorOptions.AutoCompleteMessages;
        var mode = sessions?.ReceiveMode ?? options.ProcessorOptions.ReceiveMode;

        if (automatic)
        {
            throw Invalid("AutoCompleteMessages must be false; Relayer settles only after durable handling.");
        }

        if (mode != ServiceBusReceiveMode.PeekLock)
        {
            throw Invalid("ReceiveMode must be PeekLock; ReceiveAndDelete cannot guarantee durable handling.");
        }

        if (consumer.SelectBatchHandler(handlers, "Service Bus", "Batch(maxSize, maxWait)", "a separate queue or subscription") is not null)
        {
            ValidateBatch(consumer, Invalid);
            return;
        }

        var concurrency = sessions is null ? options.ProcessorOptions.MaxConcurrentCalls
            : checked(sessions.MaxConcurrentSessions * sessions.MaxConcurrentCallsPerSession);

        if (consumer.Concurrency != concurrency)
        {
            throw Invalid($"Concurrency({concurrency}) must match the native processor concurrency; SDK options are passed through unchanged.");
        }

        InvalidOperationException Invalid(string reason)
        {
            return new($"Service Bus consumer '{consumer.Source}' on transport '{name}': {reason}");
        }
    }

    internal void ConfigureCircuit(ConsumerCircuitOptions options, ConsumePipeline pipeline, EndpointTelemetry telemetry,
        ServiceBusSettlement settlement)
    {
        if (_receiveBatch is not null)
        {
            settlement.BeforeAbandon = WaitForPauseAsync;
        }

        _telemetry = telemetry;
        _circuit = new ConsumerCircuit(options.FailureRatio, options.MinimumThroughput, options.SamplingDuration,
            options.BreakDuration, _time, SignalProbe);
        pipeline.Circuit = _circuit;
        pipeline.CircuitChanged = SignalCircuit;
        telemetry.RecordCircuitState(0);
    }

    // A bounded, asynchronous channel coalesces control requests. No native lifecycle operation runs on
    // a processor callback or policy timer; StopProcessingAsync can safely drain those callbacks here.
    private void SignalProbe()
    {
        SignalCircuit(false);
    }

    private void SignalCircuit(bool opened)
    {
        var state = _circuit!.State;

        if (opened)
        {
            Volatile.Write(ref _reopened, true);
            Volatile.Write(ref _pauseRequested, 1);
        }

        _telemetry?.RecordCircuitState(state);
        _control.Writer.TryWrite(true);
    }

    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (Volatile.Read(ref _controlFailure) is not null)
        {
            throw new InvalidOperationException("Recreate the application host after a Service Bus circuit control failure.");
        }

        if (_abort.IsCancellationRequested)
        {
            throw new InvalidOperationException("Recreate the application host after an aborted Service Bus drain.");
        }

        if (Interlocked.CompareExchange(ref _running, 1, 0) != 0)
        {
            throw new InvalidOperationException("The Service Bus processor is already running.");
        }

        try
        {
            var started = _circuit?.State != 1;

            if (started)
            {
                await StartNativeAsync(cancellationToken).ConfigureAwait(false);
            }

            if (_circuit is not null)
            {
                _controlTask = ControlAsync(started);
            }
        }
        catch
        {
            _batches?.Stop();
            Volatile.Write(ref _running, 0);
            throw;
        }
    }

    private Task StartNativeAsync(CancellationToken token)
    {
        if (_receiveBatch is not null)
        {
            _batches = new(this);
        }

        if (_circuit is { } circuit && _processor is not null)
        {
            SetProbing(circuit.State == 2);
        }

        return _processor is { } processor
                ? processor.StartProcessingAsync(token) : _sessions!.StartProcessingAsync(token);
    }

    private Task StopNativeAsync()
    {
        if (_batches is { } batches)
        {
            return StopBatchesAsync(batches);
        }

        var stopping = _processor is { } processor
                ? processor.StopProcessingAsync(CancellationToken.None) : _sessions!.StopProcessingAsync(CancellationToken.None);
        _receivesStopped?.TrySetResult();
        return stopping;
    }

    // Receives one message while the circuit tests recovery, so that a failed test uses one delivery attempt of one message.
    // Lowers the limit only before a start, because the running processor cancels the handlers above a lower limit.
    private void SetProbing(bool probing)
    {
        if (probing)
        {
            Volatile.Write(ref _reopened, false);
            _receivesStopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        _batches?.SetProbing(probing);
        Volatile.Write(ref _probing, probing);
        var configured = _receiveBatch is null ? Declaration.Concurrency : checked(Declaration.BatchSize * Declaration.Concurrency);
        var calls = probing ? 1 : configured;

        if (_processor!.MaxConcurrentCalls != calls)
        {
            _processor.UpdateConcurrency(calls);
        }
    }

    private async Task ControlAsync(bool started)
    {
        try
        {
            while (true)
            {
                await _control.Reader.ReadAsync().ConfigureAwait(false);

                if (Volatile.Read(ref _running) == 0)
                {
                    break;
                }

                if ((Interlocked.Exchange(ref _pauseRequested, 0) != 0 || _circuit?.State == 1) && started)
                {
                    started = false;
                    await StopNativeAsync().ConfigureAwait(false);
                }
                // Recovery may have become available while native stop was draining.
                if (_circuit?.State != 1 && !started && Volatile.Read(ref _running) != 0)
                {
                    await StartNativeAsync(_abort.Token).ConfigureAwait(false);
                    started = true;
                }

                if (_probing && started && _circuit?.State == 0)
                {
                    SetProbing(false);
                }
            }
        }
        catch (OperationCanceledException) when (_abort.IsCancellationRequested && Volatile.Read(ref _running) == 0)
        {
        }
        catch (Exception error)
        {
            _batches?.Stop();
            Volatile.Write(ref _controlFailure, error);
            Volatile.Write(ref _running, 0);

            if (_logger is { } logger)
            {
                CircuitControlFailed(logger, error, Declaration.Source);
            }

            throw;
        }
        finally
        {
            if (started)
            {
                try
                {
                    await StopNativeAsync().ConfigureAwait(false);
                }
                catch (Exception error) when (Volatile.Read(ref _controlFailure) is not null)
                {
                    // Preserve the original control failure if cleanup also fails.
                    if (_logger is { } logger)
                    {
                        CircuitControlFailed(logger, error, Declaration.Source);
                    }
                }
            }
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Service Bus circuit control failed for {Source}.")]
    private static partial void CircuitControlFailed(ILogger logger, Exception exception, string source);

    internal async Task StopAsync(CancellationToken cancellationToken)
    {
        // Native stop cancels its callback token immediately. Keep durable work alive until the host's
        // drain deadline instead; the native stop still owns receive shutdown and callback draining.
        using var registration = cancellationToken.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), _abort);
        Volatile.Write(ref _running, 0);
        _control.Writer.TryWrite(true);

        try
        {
            var stopping = _controlTask ?? StopNativeAsync();
            await stopping.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _abort.Cancel();
            throw;
        }
    }

    // The SDK callback must return a Task. AsTask is its smallest form: it allocates only when the pipeline
    // suspends, and a pipeline that finishes synchronously returns the cached completed Task.
    internal Task ProcessAsync(ProcessMessageEventArgs args)
    {
        if (_batches is { } batches)
        {
            return batches.ReceivedAsync(args);
        }

        var handling = TrackHealth ? ProcessTrackedAsync(args) : _receive!(args, _abort.Token);
        return Volatile.Read(ref _probing) ? FinishProbeAsync(handling, _receivesStopped!) : handling.AsTask();
    }

    // The processor receives again when its callback returns. After a failed test, the callback therefore stays open until
    // the receives are cancelled. The circuit would otherwise reject the next message, which uses a delivery attempt.
    // A reopened circuit always stops the processor, so this wait ends.
    private async Task FinishProbeAsync(ValueTask handling, TaskCompletionSource receivesStopped)
    {
        try
        {
            await handling.ConfigureAwait(false);
        }
        finally
        {
            if (Volatile.Read(ref _reopened))
            {
                await receivesStopped.Task.ConfigureAwait(false);
            }
        }
    }

    internal Task ProcessSessionAsync(ProcessSessionMessageEventArgs args)
    {
        return (TrackHealth ? ProcessSessionTrackedAsync(args) : _receiveSession!(args, _abort.Token)).AsTask();
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ProcessTrackedAsync(ProcessMessageEventArgs args)
    {
        var slot = ReceiveHealth.Activate(_active, _time);

        try
        {
            await _receive!(args, _abort.Token).ConfigureAwait(false);
        }
        finally
        {
            Deactivate(slot);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ProcessSessionTrackedAsync(ProcessSessionMessageEventArgs args)
    {
        var slot = ReceiveHealth.Activate(_active, _time);

        try
        {
            await _receiveSession!(args, _abort.Token).ConfigureAwait(false);
        }
        finally
        {
            Deactivate(slot);
        }
    }

    private void Deactivate(int slot)
    {
        if (slot >= 0)
        {
            Volatile.Write(ref _active[slot], 0);
        }
    }

    internal (bool IsIdle, DateTimeOffset LastProgressAt)? GetHealthState()
    {
        if (!TrackHealth)
        {
            return null;
        }

        if (Volatile.Read(ref _controlFailure) is { } failure)
        {
            throw new InvalidOperationException("Service Bus circuit control failed. Recreate the application host to resume consumption.", failure);
        }

        if (Volatile.Read(ref _running) == 0)
        {
            return null;
        }

        var oldest = long.MaxValue;

        for (var i = 0; i < _active.Length; i++)
        {
            var active = Volatile.Read(ref _active[i]);

            if (active != 0 && active < oldest)
            {
                oldest = active;
            }
        }

        return oldest == long.MaxValue ? (true, _time.GetUtcNow()) : (false, new DateTimeOffset(oldest, TimeSpan.Zero));
    }

    private Task ErrorAsync(ProcessErrorEventArgs args)
    {
        if (ReceiverErrors is { Enabled: true } counter && args.ErrorSource is ServiceBusErrorSource.Receive or ServiceBusErrorSource.AcceptSession)
        {
            TagList tags = new()
            {
                { "messaging.system", "servicebus" },
                { "messaging.destination.name", args.EntityPath },
                { "server.address", args.FullyQualifiedNamespace },
                { "relayer.servicebus.error_source", args.ErrorSource.ToString() },
            };
            counter.Add(1, in tags);
        }

        if (_logger is { } logger)
        {
            ProcessorFailed(logger, args.Exception, args.EntityPath, args.ErrorSource);
        }

        return Task.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Service Bus processor failed for {EntityPath} during {ErrorSource}.")]
    private static partial void ProcessorFailed(ILogger logger, Exception exception, string entityPath, ServiceBusErrorSource errorSource);

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        Volatile.Write(ref _running, 0);
        _abort.Cancel();

        try
        {
            try
            {
                await StopAsync(CancellationToken.None).ConfigureAwait(false);
            }
            finally
            {
                _circuit?.Dispose();

                if (_processor is { } processor)
                {
                    await processor.DisposeAsync().ConfigureAwait(false);
                }
                else
                {
                    await _sessions!.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
        finally
        {
            Volatile.Write(ref _running, 0);
            _abort.Dispose();
        }
    }
}
