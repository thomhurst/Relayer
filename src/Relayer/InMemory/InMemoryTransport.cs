using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.InMemory;

/// <summary>Receives one native delivery and returns the core's settlement decision.</summary>
public delegate ValueTask<Disposition> InMemoryReceiveDelegate(InMemoryDelivery delivery, CancellationToken cancellationToken);

/// <summary>A bounded, process-local native transport. Instances do not share state.</summary>
public sealed class InMemoryTransport : ITransport, ITransportSendTracing
{
    private readonly FrozenDictionary<string, InMemoryEndpoint> _endpoints;
    private readonly bool _tracingEnabled;
    private CancellationTokenSource? _stop;
    private CancellationTokenSource? _abort;
    private bool _frozen;
    private bool _disposed;
    private int _running;

    /// <summary>The OpenTelemetry messaging system identifier used by shared tracing.</summary>
    public const string MessagingSystem = "relayer.inmemory";

    /// <summary>Creates explicit native endpoints. No unknown destination is auto-created.</summary>
    public InMemoryTransport(string name, IReadOnlyDictionary<string, InMemoryEndpointOptions> endpoints, TimeProvider? timeProvider = null,
        MessageTracing? tracing = null, ILoggerFactory? loggerFactory = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(endpoints);
        Name = name;
        Clock = timeProvider ?? TimeProvider.System;
        var built = new Dictionary<string, InMemoryEndpoint>(StringComparer.Ordinal);

        foreach (var pair in endpoints)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(pair.Key);
            built.Add(pair.Key, new(name, pair.Key, pair.Value, Clock, tracing));
        }

        _endpoints = built.ToFrozenDictionary(StringComparer.Ordinal);

        if (tracing is not null)
        {
            _tracingEnabled = true;
            var logger = loggerFactory?.CreateLogger<InMemoryTransport>();

            foreach (var (destination, endpoint) in _endpoints)
            {
                endpoint.SendTracing = new(tracing, new()
                {
                    System = MessagingSystem,
                    Destination = destination
                },
                    (message, token) => SendCoreAsync(message.Destination == destination ? endpoint : Endpoint(message.Destination), message, token),
                    SendBatchCoreAsync, logger);
            }
        }
    }

    /// <inheritdoc />
    public string Name
    {
        get;
    }

    internal TimeProvider Clock
    {
        get;
    }

    internal void Observe(IRelayerObserver? observer)
    {
        foreach (var endpoint in _endpoints.Values)
        {
            endpoint.Observer = observer;
        }
    }

    /// <summary>Completes when all native loops stop and propagates unexpected processing or settlement failures.</summary>
    public Task Completion
    {
        get; private set;
    } = Task.CompletedTask;

    /// <inheritdoc />
    public TransportCapabilities GetCapabilities(string endpoint)
    {
        return Endpoint(endpoint).Capabilities;
    }

    /// <inheritdoc />
    public SendTracing? GetSendTracing(string destination)
    {
        return _tracingEnabled ? Endpoint(destination).SendTracing : null;
    }

    /// <inheritdoc />
    public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (!Enum.IsDefined(mode))
        {
            throw new ArgumentOutOfRangeException(nameof(mode));
        }
        // Explicit constructor declarations are the native entities; no external broker state is provisioned.
        return new(new TopologyReport(Array.Empty<string>()));
    }

    /// <summary>Registers native receivers before first start. Logs require a unique group per registration.</summary>
    /// <remarks>Ordered endpoints and logs require concurrency equal to Partitions, with one serial receiver per partition.</remarks>
    public void RegisterConsumer(string endpoint, InMemoryReceiveDelegate receive, string? group = null, int concurrency = 1)
    {
        ThrowIfFrozen();
        ArgumentNullException.ThrowIfNull(receive);
        Endpoint(endpoint).Register(receive, group, concurrency);
    }

    internal void RegisterBatchConsumer(string endpoint, InMemoryBatchReceiveDelegate receive, InMemoryBatchExecutorFactory createExecutor,
        string? group, int concurrency)
    {
        ThrowIfFrozen();
        Endpoint(endpoint).RegisterBatch(receive, createExecutor, group, concurrency);
    }

    private void ThrowIfFrozen()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (_frozen)
        {
            throw new InvalidOperationException("Register in-memory consumers before the first StartAsync.");
        }
    }

    internal int GetMaxOutstandingMessages(string endpoint)
    {
        return Endpoint(endpoint).MaxOutstandingMessages;
    }

    /// <summary>Reads independently owned native dead-letter snapshots.</summary>
    /// <remarks>Snapshots are unbounded and excluded from native admission capacity. Drain the reader to release their copied bodies.</remarks>
    public ChannelReader<InMemoryDeadLetter> DeadLetters(string endpoint)
    {
        return Endpoint(endpoint).DeadLetters.Reader;
    }

    /// <summary>Returns the last completed log position for one group and partition, or -1 before processing.</summary>
    public long GetCommittedPosition(string endpoint, string group, int partition)
    {
        return Endpoint(endpoint).GetCommittedPosition(group, partition);
    }

    /// <inheritdoc />
    public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        var endpoint = Endpoint(message.Destination);
        return endpoint.SendTracing is { } tracing ? tracing.SendAsync(message, cancellationToken) : SendCoreAsync(endpoint, message, cancellationToken);
    }

    private ValueTask SendCoreAsync(InMemoryEndpoint endpoint, OutgoingMessage message, CancellationToken cancellationToken)
    {
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            cancellationToken.ThrowIfCancellationRequested();

            if (message.IsTombstone)
            {
                throw new NotSupportedException($"Endpoint '{message.Destination}': in-memory endpoints cannot preserve native null values.");
            }

            var reservation = endpoint.ReserveAsync(cancellationToken);

            // Run user callbacks inside an async method to isolate changes to the execution context.
            if (!reservation.IsCompletedSuccessfully || message.HasNativeConfigurators)
            {
                return AwaitReservationAsync(reservation, endpoint, message, cancellationToken);
            }

            reservation.GetAwaiter().GetResult();
            return PublishAsync(endpoint, message, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }
        catch (Exception error)
        {
            return ValueTask.FromException(error);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask AwaitReservationAsync(ValueTask<byte> reservation, InMemoryEndpoint endpoint,
        OutgoingMessage message, CancellationToken cancellationToken)
    {
        await reservation.ConfigureAwait(false);
        await PublishAsync(endpoint, message, cancellationToken).ConfigureAwait(false);
    }

    private static ValueTask PublishAsync(InMemoryEndpoint endpoint, in OutgoingMessage message, CancellationToken cancellationToken)
    {
        var native = endpoint.Rent();

        try
        {
            native.Copy(message, endpoint.Capabilities.MaxMessageBytes.HasValue);
            message.ApplyNative(native);
            endpoint.ValidateSend(native);
            endpoint.SendTracing?.RecordNativeSend();
            var write = endpoint.EnqueueAsync(native, cancellationToken);

            return write.IsCompletedSuccessfully ? write : AwaitWriteAsync(write, endpoint, native);
        }
        catch
        {
            endpoint.Release(native);
            throw;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask AwaitWriteAsync(ValueTask write, InMemoryEndpoint endpoint, InMemoryMessage native)
    {
        try
        {
            await write.ConfigureAwait(false);
        }
        catch
        {
            endpoint.Release(native);
            throw;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendBatchCoreAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        ValidateBatch(messages, cancellationToken);
        // Native batches preserve input order and allow partial completion, as specified by ITransport.
        for (var i = 0; i < messages.Length; i++)
        {
            await SendCoreAsync(Endpoint(messages.Span[i].Destination), messages.Span[i], cancellationToken).ConfigureAwait(false);
        }
    }

    private void ValidateBatch(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        for (var i = 0; i < messages.Length; i++)
        {
            var message = messages.Span[i];

            if (messages.Length > Endpoint(message.Destination).Capabilities.MaxBatchSize)
            {
                throw new InvalidOperationException($"Endpoint '{message.Destination}': batch exceeds MaxBatchSize.");
            }
        }
    }

    /// <inheritdoc />
    /// <remarks>The total batch length must fit every destination's MaxBatchSize. Mixed destinations retain native input order and use separate single-message spans.</remarks>
    public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        if (messages.IsEmpty || GetSendTracing(messages.Span[0].Destination) is not { } tracing)
        {
            return SendBatchCoreAsync(messages, cancellationToken);
        }

        var destination = messages.Span[0].Destination;

        for (var i = 1; i < messages.Length; i++)
        {
            if (messages.Span[i].Destination != destination)
            {
                return SendMixedBatchAsync(messages, cancellationToken);
            }
        }

        return tracing.SendBatchAsync(messages, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendMixedBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        ValidateBatch(messages, cancellationToken);

        for (var i = 0; i < messages.Length; i++)
        {
            await SendAsync(messages.Span[i], cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (Interlocked.CompareExchange(ref _running, 1, 0) != 0)
        {
            throw new InvalidOperationException("The in-memory transport is already running or stopping.");
        }

        _frozen = true;
        _stop?.Dispose();
        _abort?.Dispose();
        _stop = new();
        _abort = new();
        var tasks = new List<Task>();
        // Native background receive loops must not inherit the caller's ambient producer Activity or scope.
        try
        {
            if (ExecutionContext.IsFlowSuppressed())
            {
                StartLoops(tasks);
            }
            else
            {
                using (ExecutionContext.SuppressFlow())
                {
                    StartLoops(tasks);
                }
            }
        }
        catch
        {
            _stop.Cancel();
            _abort.Cancel();
            Completion = ObserveCompletionAsync(Task.WhenAll(tasks));
            throw;
        }

        foreach (var task in tasks)
        {
            // A callback throwing OperationCanceledException can cancel its task independently of shutdown.
            _ = task.ContinueWith(static (_, state) =>
            {
                try
                {
                    ((CancellationTokenSource)state!).Cancel();
                }
                catch (ObjectDisposedException)
                { /* A completed run may already have been restarted or disposed. */
                }
            }, _stop,
                CancellationToken.None, TaskContinuationOptions.NotOnRanToCompletion | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }

        Completion = ObserveCompletionAsync(Task.WhenAll(tasks));
        return Task.CompletedTask;
    }

    private void StartLoops(List<Task> tasks)
    {
        foreach (var endpoint in _endpoints.Values)
        {
            endpoint.Start(tasks, _stop!.Token, _abort!.Token);
        }
    }

    private async Task ObserveCompletionAsync(Task loops)
    {
        try
        {
            await loops.ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Exchange(ref _running, 0);
        }
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_stop is null)
        {
            return;
        }

        _stop.Cancel(); // Stop fetching; allow current handlers to finish before settlement.
        using var registration = cancellationToken.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), _abort);

        try
        {
            await Completion.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // WaitAsync may unregister the abort callback while cancellation callbacks are still running.
            _abort!.Cancel();
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        try
        {
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception) when (Completion.IsFaulted || Completion.IsCanceled)
        { /* Completion and the hosted service report processing failures. */
        }
        finally
        {
            _disposed = true;
            _stop?.Dispose();
            _abort?.Dispose();

            foreach (var endpoint in _endpoints.Values)
            {
                endpoint.Dispose();
            }
        }
    }

    private InMemoryEndpoint Endpoint(string name)
    {
        return _endpoints.TryGetValue(name, out var endpoint) ? endpoint
                : throw new InvalidOperationException($"In-memory transport '{Name}' has no endpoint '{name}'. Declare it before building the transport.");
    }
}
