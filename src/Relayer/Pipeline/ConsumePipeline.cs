using System.Collections.Frozen;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Relayer.Transports;

namespace Relayer.Pipeline;

/// <summary>Durably handles a failed delivery. A successful return permits the receive layer to continue settlement.</summary>
public delegate ValueTask ConsumeFailureDelegate(MessageContext context, Exception error, FailureAction action);

/// <summary>A consumer's composed middleware and generated dispatch, shared across concurrent deliveries.</summary>
public sealed partial class ConsumePipeline
{
    internal RawMessageMapping? Raw
    {
        get; init;
    }

    internal BatchExecution? BatchExecution
    {
        get; init;
    }

    // Native durable failure delegates can reuse attempt buffering without a second retry runtime.
    internal bool BufferAttemptSends
    {
        get; set;
    }

    /// <summary>Whether this consumer dispatches a generated batch handler.</summary>
    public bool IsBatch => BatchExecution is not null;

    /// <summary>Processes one batch, with one scope per batch attempt and only failed items retried.</summary>
    /// <remarks>Optional native settlement callbacks run after all durable work. Keep context memory unchanged until completion. Only use settlement decisions after the entire call succeeds.</remarks>
    public ValueTask ProcessBatchAsync(ReadOnlyMemory<DefaultMessageContext> contexts, CancellationToken cancellationToken = default)
    {
        return Observer is { } observer ? observer.ProcessBatchAsync(this, contexts, cancellationToken)
                    : ProcessBatchCoreAsync(contexts, cancellationToken);
    }

    internal IServiceScopeFactory Scopes => _scopes;

    // Set when every handler is a singleton, so dispatch needs no delivery scope.
    internal IServiceProvider? SingletonHandlerServices
    {
        get;
    }

    internal ValueTask ProcessBatchCoreAsync(ReadOnlyMemory<DefaultMessageContext> contexts, CancellationToken cancellationToken)
    {
        return (BatchExecution ?? throw new InvalidOperationException("Build a batch consumer before using batch dispatch."))
                    .ProcessAsync(this, contexts, cancellationToken);
    }

    internal IRelayerObserver? Observer
    {
        get;
    }

    internal (string TransportName, string Source)? ReceiveEndpoint
    {
        get; set;
    }

    internal bool RestoresTenant
    {
        get;
    }
    private readonly ConsumeDelegate _process;
    private readonly IServiceScopeFactory _scopes;
    private readonly bool _scopesOnDemand;
    private readonly FrozenDictionary<MessageType, ConsumeDelegate> _dispatch;
    private readonly ConsumeFailureDelegate _failure;
    private readonly IFailureClassifier _classifier;
    private readonly DefaultFailureClassifier _fallbackClassifier = new();
    private readonly FailurePipeline? _failures;
    private readonly ConsumeDelegate? _pipeline;
    private readonly bool _hasTombstoneHandlers;
    private readonly Dictionary<WireString, int>? _wireIndex;
    private readonly SlotPool<DefaultMessageContext> _contexts;
    private readonly WireIdentity[] _wireIdentities;
    private readonly ConsumeDelegate? _settlement;
    private readonly Action<Disposition>? _validateSettlementRequest;
    private readonly ConsumeTracing? _tracing;
    private readonly ILogger? _logger;

    internal HeaderNames EnvelopeNames
    {
        get;
    } = new();
    private int _batchCursor;

    internal ConsumerCircuit? Circuit
    {
        get; set;
    }

    internal Action<bool>? CircuitChanged
    {
        get; set;
    }

    // Without native delivery limits (Kafka, RabbitMQ classic queues), permanent failures must dead-letter rather than be held by the circuit.
    internal bool CircuitCountsRetryFailuresOnly
    {
        get; set;
    }

    // The circuit returns these failures while it is open. All others follow the failure policy and count as handled.
    internal bool CircuitCounts(FailureAction action)
    {
        return Circuit is not null && (action == FailureAction.Retry || !CircuitCountsRetryFailuresOnly);
    }

    // Record the outcome before settlement, and settle deliveries that the circuit rejects. SQS deletes a received
    // batch together, so its successes would otherwise count only after every failure in that batch.
    internal bool CircuitDecidesBeforeSettlement
    {
        get; set;
    }

    // Set once before receives start. Buffered handler sends and failure copies for Source go to Target instead,
    // such as a transport's native transactional producer that commits them with the consumed offsets.
    internal (ITransport Source, ITransport Target)? SendRedirect
    {
        get; set;
    }

    internal ITransport Redirect(ITransport transport)
    {
        return SendRedirect is { } redirect && ReferenceEquals(transport, redirect.Source) ? redirect.Target : transport;
    }

    internal ConsumePipeline(IServiceScopeFactory scopes, FrozenDictionary<MessageType, ConsumeDelegate> dispatch,
        IReadOnlyList<IConsumeMiddleware> middleware, ConsumeFailureDelegate failure, IFailureClassifier classifier,
        int capacity, FailurePipeline? failures, EndpointTelemetry? telemetry, ConsumeDelegate? settlement, ConsumeTracing? tracing,
        IServiceProvider? singletonHandlerServices = null, Action<Disposition>? validateSettlementRequest = null,
        bool hasTombstoneHandlers = false)
    {
        _scopes = scopes;

        using (var scope = scopes.CreateScope())
        {
            Observer = scope.ServiceProvider.GetService<IRelayerObserver>();
            RestoresTenant = scope.ServiceProvider.GetService<TenantContextPool>() is not null;
        }

        SingletonHandlerServices = singletonHandlerServices;
        // Tenant restoration writes to a scoped service, so those consumers keep one scope per attempt.
        _scopesOnDemand = failures is not null && singletonHandlerServices is not null && !RestoresTenant;
        _failures = failures;
        ReceiveEndpoint = failures?.ReceiveEndpoint;
        _dispatch = dispatch;
        _hasTombstoneHandlers = hasTombstoneHandlers;
        _failure = failure;
        _classifier = classifier;
        Telemetry = telemetry;
        _settlement = settlement is not null && Observer is { } observer ? observer.WrapSettlement(settlement) : settlement;
        _validateSettlementRequest = validateSettlementRequest;
        _process = static context => ProcessCoreAsync((DefaultMessageContext)context);
        _tracing = tracing;
        _logger = telemetry?.Logger ?? tracing?.Logger;
        _contexts = new(capacity, capacity);
        _wireIdentities = new WireIdentity[dispatch.Count];
        // Small tables are cheaper to scan. Index both native representations without transcoding on receive.
        if (dispatch.Count > 8)
        {
            _wireIndex = new(dispatch.Count * 2, new WireComparer());
        }

        var identityIndex = 0;

        foreach (var pair in dispatch)
        {
            var identity = pair.Key;
            var text = identity.ToString();
            var utf8 = Encoding.UTF8.GetBytes(text);
            _wireIndex?.Add(new(text), identityIndex);
            _wireIndex?.TryAdd(new(utf8), identityIndex);
            _wireIdentities[identityIndex++] = new(identity, text, utf8, pair.Value);
        }

        for (var i = 0; i < capacity; i++)
        {
            _contexts.TryReturn(new DefaultMessageContext(this, i), i);
        }

        for (var i = middleware.Count - 1; i >= 0; i--)
        {
            var step = middleware[i];
            var next = _pipeline ?? InvokeHandlerAsync;
            _pipeline = context => step.InvokeAsync(context, next);
        }
    }

    /// <summary>Rents a context for one delivery. Populate native features, await processing, then dispose it.</summary>
    public DefaultMessageContext RentContext(in ConsumeMessage message, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(message.MessageId);
        ArgumentOutOfRangeException.ThrowIfLessThan(message.Attempt, 1);
        var context = RentContext();
        context.Initialize(message, cancellationToken);
        return context;
    }

    internal DefaultMessageContext RentContext()
    {
        return (IsBatch ? _contexts.TryRent(ref _batchCursor) : _contexts.TryRent()) ?? new DefaultMessageContext(this);
    }

    internal DefaultMessageContext RentContext(ReceiveMessageState message, CancellationToken cancellationToken)
    {
        var context = RentContext();
        context.Initialize(message, cancellationToken);
        return context;
    }

    internal string? ResolveKnownIdentity(WireString wire, out MessageType identity, out ConsumeDelegate? dispatch)
    {
        if (TryGetWireIdentity(wire, out var index))
        {
            ref readonly var match = ref _wireIdentities[index];
            identity = match.Identity;
            dispatch = match.Dispatch;
            return match.Text;
        }

        identity = default;
        dispatch = null;
        return null;
    }

    private bool TryGetWireIdentity(WireString wire, out int index)
    {
        if (_wireIndex is not null)
        {
            return _wireIndex.TryGetValue(wire, out index);
        }

        for (index = 0; index < _wireIdentities.Length; index++)
        {
            ref readonly var identity = ref _wireIdentities[index];

            if (wire.Text is { } text ? text == identity.Text : wire.Utf8.Span.SequenceEqual(identity.Utf8))
            {
                return true;
            }
        }

        return false;
    }

    internal static MessageType ParseUnknownIdentity(WireString wire)
    {
        // Unknown identities are an error path. Preserve them for the consume failure classifier.
        var unknown = wire.ToString();
        var separator = unknown.LastIndexOf(";v=", StringComparison.Ordinal);

        if (separator <= 0 || !int.TryParse(unknown.AsSpan(separator + 3), NumberStyles.None,
                CultureInfo.InvariantCulture, out var version) || version < 1)
        {
            throw new MessageEnvelopeException("The incoming message type must contain a stable name and positive version, for example 'orders;v=1'.");
        }

        return new(unknown[..separator], version);
    }

    internal sealed class WireComparer : IEqualityComparer<WireString>
    {
        public bool Equals(WireString x, WireString y)
        {
            return x.Text is { } text ? text == y.Text : y.Text is null && x.Utf8.Span.SequenceEqual(y.Utf8.Span);
        }

        public int GetHashCode(WireString wire)
        {
            if (wire.Text is { } text)
            {
                return text.GetHashCode();
            }

            var hash = new HashCode();
            hash.AddBytes(wire.Utf8.Span);
            return hash.ToHashCode();
        }
    }

    internal static ValueTask MissingValueHandler(MessageContext context)
    {
        throw MissingValue(context);
    }

    internal static MessageDeserializationException MissingValue(MessageContext context)
    {
        return new(context.MessageType,
            new InvalidOperationException("No handler is registered for this native value kind. Register IHandler<Tombstone<T>> for null values and IHandler<T> for non-null values."));
    }

    internal ConsumeDelegate ResolveDispatch(DefaultMessageContext context)
    {
        // Native receive already selected the delegate while decoding the wire identity.
        var dispatch = context.ResolvedDispatch;

        if (dispatch is null && !_dispatch.TryGetValue(context.MessageType, out dispatch))
        {
            throw new UnknownMessageTypeException(context.MessageType);
        }

        return !_hasTombstoneHandlers && context.IsTombstone ? MissingValueHandler : dispatch;
    }

    internal string GetWireIdentityText(MessageType messageType)
    {
        foreach (var identity in _wireIdentities)
        {
            if (identity.Identity == messageType)
            {
                return identity.Text;
            }
        }

        return messageType.ToString();
    }

    private readonly record struct WireIdentity(MessageType Identity, string Text, byte[] Utf8, ConsumeDelegate Dispatch);

    /// <summary>Processes one delivery in a fresh async DI scope, then invokes the configured native settlement callback.</summary>
    /// <remarks>Cancellation propagates. Failure-pipeline and scope-disposal errors propagate, preventing successful settlement.</remarks>
    public ValueTask ProcessAsync(DefaultMessageContext context)
    {
        if (IsBatch)
        {
            throw new InvalidOperationException("Use ProcessBatchAsync for a batch consumer.");
        }

        ArgumentNullException.ThrowIfNull(context);
        context.BeginProcessing(this);

        if (Observer is { } observer)
        {
            return observer.ProcessAsync(context, _process);
        }

        return ProcessCoreAsync(context);
    }

    private static ValueTask ProcessCoreAsync(DefaultMessageContext context)
    {
        return context.CoreProcessing.Start();
    }

    internal void ValidateSettlement(Disposition disposition)
    {
        _failures?.ValidateSettlement(disposition);
        _validateSettlementRequest?.Invoke(disposition);
    }

    internal EndpointTelemetry? Telemetry
    {
        get;
    }

    internal ConsumeDelegate? Settlement => _settlement;

    // The classifier is application code. Its own error must not replace the handler's error or leave the message without a decision.
    internal FailureAction Classify(DefaultMessageContext context, Exception error, CancellationToken batchCancellation = default)
    {
        try
        {
            var action = _classifier.Classify(error, context);

            if (Enum.IsDefined(action))
            {
                return action;
            }

            Log(context, new InvalidOperationException("IFailureClassifier returned an undefined FailureAction."), classification: true);
        }
        catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested || batchCancellation.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception classificationError)
        {
            Log(context, classificationError, classification: true);
        }

        return _fallbackClassifier.Classify(error, context);
    }

    internal void LogFailure(DefaultMessageContext context, Exception error)
    {
        if (ReferenceEquals(context.LoggedSettlementError, error))
        {
            context.LoggedSettlementError = null;
            return;
        }

        Observer?.Failed(context, error);

        if (context.TryConsumeNativeSettlementError(error))
        {
            return;
        }

        Log(context, error, classification: false);
    }

    private void Log(DefaultMessageContext context, Exception error, bool classification)
    {
        try
        {
            if (_logger?.IsEnabled(LogLevel.Error) != true)
            {
                return;
            }

            using var scope = _logger.BeginScope(ConsumeLog.CreateScope(context));
            var activity = Activity.Current;
            var traceId = activity?.TraceId.ToString();
            var spanId = activity?.SpanId.ToString();

            if (classification)
            {
                ConsumeLog.ClassificationFailed(_logger, error, traceId, spanId);
            }
            else
            {
                ConsumeLog.Failed(_logger, error, traceId, spanId);
            }
        }
        catch (Exception)
        {
            // A broken logging provider must not replace the delivery error or skip durable failure handling.
        }
    }

    internal void LogSettlementFailure(DefaultMessageContext context, Exception error)
    {
        context.LoggedSettlementError = null;
        LogFailure(context, error);
        context.LoggedSettlementError = error;
    }

    private static ValueTask InvokeHandlerAsync(MessageContext context)
    {
        return ((DefaultMessageContext)context).Dispatch(context);
    }

    internal void Return(DefaultMessageContext context)
    {
        // Every pooled context owns a fixed slot; overflow contexts (slot -1) are left for collection.
        _contexts.TryReturn(context, context.PoolSlot);
    }
}
