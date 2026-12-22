using Microsoft.Extensions.DependencyInjection;
using Relayer.Transports;

namespace Relayer.Pipeline;

/// <summary>A context rented from a consumer's pool. Dispose it after awaiting processing.</summary>
/// <remarks>Do not retain a context or use it after disposal. Native features can be populated before processing.</remarks>
public sealed class DefaultMessageContext : MessageContext, IDisposable
{
    private readonly ConsumePipeline _owner;
    private ConsumeMessage _message;
    private ReceiveMessageState? _receive;
    private CancellationToken _cancellation;
    private IServiceProvider? _services;
    private IServiceScope? _scope;
    private Sender? _sender;
    private ScopeDemand _demand;
    private readonly Lock _scopeGate = new();
    // 0: pooled, 1: rented, 2: processing, 3: processed. A delivery can run only once.
    private int _state;

    internal int PoolSlot
    {
        get;
    }

    internal DefaultMessageContext(ConsumePipeline owner, int poolSlot = -1)
    {
        _owner = owner;
        SendBuffer = new(owner);
        PoolSlot = poolSlot;
        Settlement = new(this, owner);
        CoreProcessing = new(owner, this);
    }

    // Only for a context that stays paired with one native feature, where nothing else populates features before processing.
    internal void PinFeatures<TIncoming>(NativeMessage<TIncoming> native)
    {
        Features.Set(native);
        Features.Set<ISettlementFeature>(Settlement);
        Features.Pin();
    }

    internal ConsumePipeline.CoreOperation CoreProcessing
    {
        get;
    }

    internal PendingSettlement Settlement
    {
        get;
    }

    internal bool CanRequestSettlement => Volatile.Read(ref _state) == 2 && (_services is not null || _demand != ScopeDemand.None);

    /// <inheritdoc />
    public override string MessageId => _receive?.MessageId ?? _message.MessageId;

    /// <inheritdoc />
    public override MessageType MessageType => _receive?.MessageType ?? _message.MessageType;

    /// <inheritdoc />
    public override MessageHeaders Headers => _receive ?? _message.Headers ?? MessageHeaders.Empty;

    /// <inheritdoc />
    public override int Attempt => _attempt > 0 ? _attempt : _receive?.Attempt ?? _message.Attempt;

    /// <inheritdoc />
    public override IServiceProvider Services => _services ?? OpenDemandedScope();

    // Singleton handlers resolve without forcing a delivery scope.
    internal IServiceProvider? SingletonHandlerServices => _owner.SingletonHandlerServices;

    /// <inheritdoc />
    public override MessageFeatures Features
    {
        get;
    } = new();

    /// <inheritdoc />
    public override CancellationToken CancellationToken => _cancellation;

    internal System.Buffers.ReadOnlySequence<byte> Body => _receive is { } receive ? receive.Body : _message.Body;

    internal bool IsTombstone => _receive?.IsTombstone ?? false;

    internal WireString? TombstoneKey => _receive?.TombstoneKey;
    private int _attempt;

    internal int Redeliveries
    {
        get; private set;
    }

    internal FailureHistory? FailureHistory
    {
        get; set;
    }

    private Disposition? _failureDisposition;

    internal Disposition? FailureDisposition
    {
        get
        {
            return _failureDisposition;
        }
        set
        {
            _failureDisposition = value;
        }
    }

    // Reads the kind in place, because this runs for every settled message and the disposition is a large struct.
    internal bool DeadLettersNatively => Nullable.GetValueRefOrDefaultRef(in _failureDisposition).Kind == DispositionKind.DeadLetter;

    internal Disposition ObservedDisposition => _receive?.Disposition ?? FailureDisposition ?? Disposition.Complete;

    internal void ApplyFailureDisposition()
    {
        if (FailureDisposition is { } disposition)
        {
            _receive?.SetDisposition(disposition);
        }
    }

    internal AttemptSendBuffer SendBuffer
    {
        get;
    }

    internal AttemptSendBuffer? ActiveAttemptBuffer => _sender?.AttemptBuffer;

    internal void InitializeAttempts()
    {
        _attempt = Math.Max(Attempt, checked(FailureMetadata.ReadCount(Headers, FailureHeaders.Attempts) + 1));
        Redeliveries = FailureMetadata.ReadCount(Headers, FailureHeaders.Redeliveries);
    }

    internal void NextAttempt()
    {
        _attempt = checked(Attempt + 1);
    }

    internal ConsumeDelegate? ResolvedDispatch => _receive?.ResolvedDispatch;

    internal ConsumeDelegate Dispatch
    {
        get; set;
    } = null!;

    internal EndpointTelemetry? Telemetry => _owner.Telemetry;

    internal HeaderNames EnvelopeNames => _receive?.EnvelopeNames ?? _owner.EnvelopeNames;

    internal (string TransportName, string Source)? ReceiveEndpoint => _owner.ReceiveEndpoint;

    internal MessageOperationTracing? ProcessTracing => _receive?.ProcessTracing;

    internal string? TracePartitionId => _receive?.TracePartitionId;

    internal void EnrichActivity(System.Diagnostics.Activity activity)
    {
        _receive?.EnrichActivity(activity);
    }

    internal Exception? ScopeCleanupError
    {
        get; set;
    }

    internal Exception? LoggedSettlementError
    {
        get; set;
    }

    internal void LogSettlementFailure(Exception error)
    {
        _owner.LogSettlementFailure(this, error);
    }

    internal ITransport RedirectSend(ITransport transport)
    {
        return _owner.Redirect(transport);
    }

    internal bool TryConsumeNativeSettlementError(Exception error)
    {
        return _receive?.TryConsumeLoggedSettlementError(error) == true;
    }

    // Read raw native fields so malformed envelopes remain loggable without parsing required fields.
    internal string? GetLogMessageId()
    {
        if (_receive is null)
        {
            return _message.MessageId;
        }

        return _receive.GetLogMessageId();
    }

    internal string? GetLogMessageType()
    {
        if (_receive is null)
        {
            return _owner.GetWireIdentityText(_message.MessageType);
        }

        return _receive.GetLogMessageType();
    }

    internal void Initialize(in ConsumeMessage message, CancellationToken cancellationToken)
    {
        _message = message;
        _cancellation = cancellationToken;
        _state = 1;
    }

    internal void Initialize(ReceiveMessageState receive, CancellationToken cancellationToken)
    {
        _receive = receive;
        _cancellation = cancellationToken;
        _state = 1;
    }

    internal void BeginProcessing(ConsumePipeline owner)
    {
        if (!ReferenceEquals(owner, _owner) || Interlocked.CompareExchange(ref _state, 2, 1) != 1)
        {
            throw new InvalidOperationException("The context must be rented from this pipeline and cannot be processed concurrently or after disposal.");
        }

        if (!Features.IsPinned)
        {
            Features.Set<ISettlementFeature>(Settlement);
        }
    }

    internal void SetServices(IServiceProvider services)
    {
        _services = services;

        if (_owner.RestoresTenant)
        {
            services.GetRequiredService<TenantContext>().Id = Headers.TryGetValue(TenantContext.HeaderName, out var tenant) ? tenant : default;
        }
    }

    internal void ClearServices()
    {
        _services = null;
        _demand = ScopeDemand.None;
    }

    internal void CreateScope()
    {
        _scope = _owner.Scopes.CreateScope();
    }

    internal void BindScope()
    {
        SetServices(_scope!.ServiceProvider);
    }

    // The attempt's sends stay in its buffer until the handler, middleware and scope disposal succeed.
    internal void AttachSender()
    {
        AttachSender(_scope!.ServiceProvider);
    }

    internal void AttachSender(IServiceProvider services)
    {
        var service = services.GetService<ISender>();

        if (service is not null && service is not Sender)
        {
            throw new InvalidOperationException("The failure pipeline requires Relayer's scoped ISender to buffer failed-attempt sends.");
        }

        _sender = (Sender?)service;

        if (_sender is not null)
        {
            _sender.AttemptBuffer = SendBuffer;
        }
    }

    internal void DemandScope()
    {
        _services = null;
        _demand = ScopeDemand.Open;
    }

    private IServiceProvider OpenDemandedScope()
    {
        // Concurrent handler work can race here. Only consumers without a scoped handler reach this path.
        lock (_scopeGate)
        {
            if (_services is { } services)
            {
                return services;
            }

            if (_demand != ScopeDemand.Open)
            {
                throw new InvalidOperationException("Services are available only during message processing.");
            }
            // Publish last: a reader holding these services must never reach an unattached sender.
            // Tenant restoration keeps eager scopes, so SetServices has nothing further to do here.
            if (_scope is null)
            {
                CreateScope();
            }

            AttachSender();
            var provider = _scope!.ServiceProvider;
            Volatile.Write(ref _services, provider);
            return provider;
        }
    }

    internal ValueTask DisposeScopeAsync()
    {
        IServiceScope? scope;

        if (_demand == ScopeDemand.None)
        {
            scope = _scope;
        }
        else
        {
            lock (_scopeGate)
            {
                scope = _scope;
                _demand = ScopeDemand.Closed;
            }
        }

        _scope = null;
        return scope is null ? default : new AsyncServiceScope(scope).DisposeAsync();
    }

    // Disposers can send too. Keep the buffer and sender reserved until all disposal ends.
    internal void EndAttemptSender()
    {
        var sender = _sender;
        _sender = null;
        sender?.EndAttempt();
    }

    internal void EndProcessing()
    {
        _services = null;
        _demand = ScopeDemand.None;
        Volatile.Write(ref _state, 3);
    }

    /// <summary>Clears message references and native features, then returns this context to its consumer.</summary>
    public void Dispose()
    {
        if (Reset())
        {
            _owner.Return(this);
        }
    }

    /// <summary>Clears this context for its next delivery without returning it to the consumer's pool.</summary>
    /// <returns>False when the context was not in use.</returns>
    internal bool Reset()
    {
        var previous = Volatile.Read(ref _state);

        if (previous == 0)
        {
            return false;
        }

        if (previous == 2 || Interlocked.CompareExchange(ref _state, 0, previous) != previous)
        {
            throw new InvalidOperationException("Await message processing before disposing its context.");
        }

        Settlement.Clear();

        // These structs are large and usually unset, so checks are cheaper than clearing them for every delivery.
        if (_receive is null)
        {
            _message = default;
        }

        if (FailureDisposition.HasValue)
        {
            FailureDisposition = null;
        }

        _attempt = 0;
        Redeliveries = 0;
        FailureHistory = null;
        SendBuffer.Clear();
        _receive = null;
        _cancellation = default;
        _services = null;
        _scope = null;
        _sender = null;
        _demand = ScopeDemand.None;
        Dispatch = null!;
        LoggedSettlementError = null;
        ScopeCleanupError = null;
        Features.Reset();
        return true;
    }

    private enum ScopeDemand : byte
    {
        None,
        Open,
        Closed
    }
}
