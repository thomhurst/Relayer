using System.Buffers;
using System.Collections.Frozen;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading.Tasks.Sources;
using Relayer.InMemory;
using Relayer.Outbox;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer;

internal readonly record struct ReplyMetadata(WireString ReplyTo, WireString CorrelationId);

/// <summary>The send entry point for a message type: one route, or a fan-out over several.</summary>
internal abstract class SendTarget<TMessage>
{
    internal abstract ValueTask SendAsync(TMessage message, Action<SendOptions>? configure,
        IOutboxEnlistment? outbox, CancellationToken callerToken, AttemptSendBuffer? buffer,
        ReplyMetadata reply = default, WireString tenant = default);
}

/// <summary>Enlists one outbox row per route in the caller's transaction, sharing one envelope identity (#802).</summary>
internal sealed class FanOutSendTarget<TMessage>(SendRoute<TMessage>[] routes) : SendTarget<TMessage>
{
    internal override ValueTask SendAsync(TMessage message, Action<SendOptions>? configure,
        IOutboxEnlistment? outbox, CancellationToken callerToken, AttemptSendBuffer? buffer,
        ReplyMetadata reply = default, WireString tenant = default)
    {
        // Direct sends to several destinations cannot be atomic, so only the outbox fans out.
        if (outbox is null)
        {
            throw new InvalidOperationException($"Message '{routes[0].MessageType}' has {routes.Length} send routes, and sending to several routes requires an active outbox transaction. Begin an outbox transaction and use SendAsync or SendViaOutboxAsync.");
        }

        return SendAllAsync(message, configure, outbox, callerToken, reply, tenant);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendAllAsync(TMessage message, Action<SendOptions>? configure,
        IOutboxEnlistment outbox, CancellationToken callerToken, ReplyMetadata reply, WireString tenant)
    {
        var metadata = MessageEnvelopeMetadata.Create(Activity.Current?.Context ?? default);

        for (var i = 0; i < routes.Length; i++)
        {
            // Rows need distinct keys; the first keeps the message ID so lookups by ID still find a row.
            var rowId = i == 0 ? metadata.MessageId : Guid.CreateVersion7();
            await routes[i].SendAsync(message, configure, outbox, callerToken, null, reply, tenant, metadata, rowId).ConfigureAwait(false);
        }
    }
}

internal sealed class UnsupportedFanOutTombstoneTarget<TMessage>(MessageType messageType) : SendTarget<Tombstone<TMessage>>
{
    internal override ValueTask SendAsync(Tombstone<TMessage> message, Action<SendOptions>? configure,
        IOutboxEnlistment? outbox, CancellationToken callerToken, AttemptSendBuffer? buffer,
        ReplyMetadata reply = default, WireString tenant = default)
    {
        throw new InvalidOperationException($"Typed tombstones require a single fixed send route. Message '{messageType}' has several send routes.");
    }
}

internal static class SendRouteTimeout
{
    internal static TimeSpan RoundUpTimerDelay(TimeSpan duration)
    {
        // CancelAfter truncates fractional milliseconds when it programs the system timer.
        return TimeSpan.FromMilliseconds(Math.Ceiling(duration.TotalMilliseconds));
    }

    internal static bool HasExpired(CancellationToken callerToken, CancellationTokenSource timeout)
    {
        return !callerToken.IsCancellationRequested && timeout.IsCancellationRequested;
    }

    internal static TimeoutException CreateException(OperationCanceledException? cancellation = null)
    {
        return new TimeoutException(
            "The send exceeded its route timeout. Check broker connectivity or increase SendRouteOptions.Timeout.", cancellation);
    }
}

internal static class SendRetention
{
    /// <summary>Idle send state kept per pool. Covers native clients that allow about 1,000 unconfirmed sends.</summary>
    internal const int MaxIdle = 1024;
}

internal sealed class SendRoute<TMessage> : SendTarget<TMessage>
{
    private readonly ITransport _transport;
    private readonly string _destination;
    private readonly byte[] _destinationUtf8;
    private readonly MessageType _messageType;
    private readonly SendRouteOptions _options;
    private readonly IOrderingKeySelector<TMessage>? _orderingKey;
    private readonly IMessageSerializer _serializer;
    private readonly Action<TMessage, IBufferWriter<byte>>? _serialize;
    private readonly SendDelegate _pipeline;
    private readonly TransportCapabilities _capabilities;
    private readonly TimeProvider _deliveryClock;
    private readonly MessageEnvelope _envelope;
    private readonly SendTracing? _tracing;
    private readonly string _wireType;
    private readonly SlotPool<Operation> _operations = new(capacity: SendRetention.MaxIdle);
    private readonly bool _isTombstone;
    // Set once at startup, before the route is published, when the destination is chosen per message.
    private Func<TMessage, string>? _selector;
    private FrozenDictionary<string, SendRoute<TMessage>>? _targets;

    internal SendRouteOptions Options => _options;

    internal TimeSpan TimerDelay
    {
        get;
    }

    internal MessageType MessageType => _messageType;

    // A selected destination does not come from the reply address, so selector routes cannot carry replies.
    internal bool MatchesDestination(WireString address)
    {
        return _selector is null && (address.Text is { } text
                ? string.Equals(text, _destination, StringComparison.Ordinal)
                : address.Utf8.Span.SequenceEqual(_destinationUtf8));
    }

    internal void RouteBy(Func<TMessage, string> selector, SendRoute<TMessage>[] targets)
    {
        var map = new Dictionary<string, SendRoute<TMessage>>(targets.Length, StringComparer.Ordinal);

        foreach (var target in targets)
        {
            map.Add(target._destination, target);
        }

        _targets = map.ToFrozenDictionary(StringComparer.Ordinal);
        _selector = selector;
    }

    // A tombstone carries only a key, so a per-message destination cannot be selected for it.
    internal SendRoute<Tombstone<TMessage>>? CreateTombstoneRoute()
    {
        return _selector is null && _capabilities.Tombstones
                ? new(_transport, _destination, _messageType, _options, new TombstoneKeySelector<TMessage>(),
                    _serializer, _pipeline, _capabilities, isTombstone: true) : null;
    }

    internal SendRoute(ITransport transport, string destination, MessageType messageType, SendRouteOptions options,
        IOrderingKeySelector<TMessage>? orderingKey, IMessageSerializer serializer, SendDelegate pipeline,
        TransportCapabilities capabilities, bool isTombstone = false)
    {
        _isTombstone = isTombstone;
        _transport = transport;
        _destination = destination;
        _destinationUtf8 = Encoding.UTF8.GetBytes(destination);
        _messageType = messageType;
        _options = options;
        TimerDelay = SendRouteTimeout.RoundUpTimerDelay(options.Timeout);
        _orderingKey = orderingKey;
        _serializer = serializer;
        // Bind once so calling the serializer does not depend on the runtime's shared generic dispatch cache.
        _serialize = isTombstone ? null : serializer.BindWriter<TMessage>();
        _pipeline = pipeline;
        _capabilities = capabilities;
        _deliveryClock = (ITransportWrapper.Unwrap(transport) as InMemoryTransport)?.Clock ?? TimeProvider.System;
        _envelope = new(messageType, options.Source, options.HeaderNames, options.EnvelopeMode);
        _tracing = (transport as ITransportSendTracing)?.GetSendTracing(destination);
        _wireType = messageType.ToString();
    }

    internal override ValueTask SendAsync(TMessage message, Action<SendOptions>? configure,
        IOutboxEnlistment? outbox, CancellationToken callerToken, AttemptSendBuffer? buffer,
        ReplyMetadata reply = default, WireString tenant = default)
    {
        return SendAsync(message, configure, outbox, callerToken, buffer, reply, tenant, default, default);
    }

    internal ValueTask SendAsync(TMessage message, Action<SendOptions>? configure,
        IOutboxEnlistment? outbox, CancellationToken callerToken, AttemptSendBuffer? buffer,
        ReplyMetadata reply, WireString tenant, MessageEnvelopeMetadata metadata, Guid rowId)
    {
        var route = this;
        var timerDelay = TimerDelay;

        if (_selector is { } selector)
        {
            var started = Stopwatch.GetTimestamp();
            route = Select(selector(message));
            var remaining = _options.Timeout - Stopwatch.GetElapsedTime(started);

            if (remaining <= TimeSpan.Zero)
            {
                return callerToken.IsCancellationRequested
                    ? ValueTask.FromCanceled(callerToken)
                    : ValueTask.FromException(SendRouteTimeout.CreateException());
            }

            timerDelay = SendRouteTimeout.RoundUpTimerDelay(remaining);
        }

        return route.Rent().Start(message, configure, outbox, callerToken, buffer, reply, tenant, metadata, rowId, timerDelay);
    }

    private SendRoute<TMessage> Select(string destination)
    {

        if (destination is not null && _targets!.TryGetValue(destination, out var route))
        {
            return route;
        }

        throw new InvalidOperationException($"The destination selector for '{_messageType}' on transport '{_transport.Name}' returned {(destination is null ? "null" : $"'{destination}'")}, which the route does not declare. Add it to the route's destinations.");
    }

    private Operation Rent()
    {
        return _operations.TryRent() ?? new Operation(this);
    }

    private void Return(Operation operation)
    {
        // Large messages and bursts cannot permanently enlarge the idle pool (D52).
        if (operation.CanRetain &&
            (operation.IsCompact ? _operations.TryReturn(operation) : _operations.TryReturnToPage(operation)))
        {
            return;
        }

        operation.Timeout.Dispose();
    }

    private sealed class Operation : SendContext, ISendOperation, IValueTaskSource
    {
        private readonly SendRoute<TMessage> _route;
        private readonly Action _continuation;
        private ManualResetValueTaskSourceCore<bool> _completion;
        private ConfiguredValueTaskAwaitable.ConfiguredValueTaskAwaiter _pending;
        private CancellationToken _callerToken;
        private CancellationTokenRegistration _registration;
        private long _deadline;
        private int _timerArmed;
        private TMessage _message = default!;
        private IOutboxEnlistment? _outbox;
        private AttemptSendBuffer? _buffer;
        private MessageEnvelopeMetadata _metadata;
        private Guid _rowId;
        private ReplyMetadata _reply;
        private WireString _tenant;
        private string? _messageId;
        private Activity? _activity;
        private bool _tracingStarted;
        private readonly ArrayBufferWriter<byte> _body = new(256);
        private readonly ArrayBufferWriter<byte> _key = new(64);
        private readonly SendHeaders _headers = new();

        internal Operation(SendRoute<TMessage> route)
        {
            _route = route;
            _continuation = Complete;
        }

        internal bool CanRetain => _body.Capacity <= 64 * 1024 && _key.Capacity <= 4 * 1024 &&
            _headers.CanRetain && Options.CanRetain;

        // Only small bodies are kept at full pool capacity; larger ones stay limited to the pool's first page.
        internal bool IsCompact => _body.Capacity <= 16 * 1024;

        internal CancellationTokenSource Timeout
        {
            get; private set;
        } = new();

        public override object Message => _message!;

        public string TransportName => _route._transport.Name;

        public string Destination => _route._destination;

        public bool UsesOutbox => _outbox is not null;

        public override MessageType MessageType => _route._messageType;

        public override string MessageId => _messageId ??= _metadata.MessageId.ToString("D");

        public override SendOptions Options
        {
            get;
        } = new();

        public override CancellationToken CancellationToken
        {
            get
            {
                if (Volatile.Read(ref _timerArmed) == 0)
                {
                    ArmTimer();
                }

                return Timeout.Token;
            }
        }

        // Most sends never observe the token (buffered handler sends, synchronous middleware), so the timer and the
        // caller registration are armed only when something reads it. The deadline is still measured from Start.
        private void ArmTimer()
        {
            if (Interlocked.CompareExchange(ref _timerArmed, 1, 0) != 0)
            {
                return;
            }

            var remaining = Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), _deadline);

            if (remaining > TimeSpan.Zero)
            {
                Timeout.CancelAfter(SendRouteTimeout.RoundUpTimerDelay(remaining));
            }
            else
            {
                Timeout.Cancel();
            }

            _registration = _callerToken.UnsafeRegister(static state => ((Operation)state!).Timeout.Cancel(), this);
        }

        private void ThrowIfCancellationRequested()
        {
            if (Volatile.Read(ref _timerArmed) != 0)
            {
                Timeout.Token.ThrowIfCancellationRequested();
                return;
            }

            _callerToken.ThrowIfCancellationRequested();

            if (Stopwatch.GetTimestamp() >= _deadline)
            {
                CancellationToken.ThrowIfCancellationRequested();
            }
        }

        internal ValueTask Start(TMessage message, Action<SendOptions>? configure, IOutboxEnlistment? outbox, CancellationToken callerToken, AttemptSendBuffer? buffer, ReplyMetadata reply, WireString tenant,
            MessageEnvelopeMetadata metadata, Guid rowId, TimeSpan timerDelay)
        {
            _reply = reply;
            _tenant = tenant;
            _message = message;
            _outbox = outbox;
            _buffer = buffer;
            _callerToken = callerToken;
            _metadata = metadata.MessageId == Guid.Empty ? MessageEnvelopeMetadata.Create(Activity.Current?.Context ?? default) : metadata;
            _rowId = rowId == Guid.Empty ? _metadata.MessageId : rowId;
            _deadline = Stopwatch.GetTimestamp() + (long)(timerDelay.TotalSeconds * Stopwatch.Frequency);
            var previousActivity = Activity.Current;
            Exception? error = null;

            try
            {
                configure?.Invoke(Options);
                ThrowIfCancellationRequested();
                _pending = _route._pipeline(this).ConfigureAwait(false).GetAwaiter();

                if (!_pending.IsCompleted)
                {
                    _completion.Reset();
                    var version = _completion.Version;
                    _pending.UnsafeOnCompleted(_continuation);
                    return new ValueTask(this, version);
                }

                _pending.GetResult();
            }
            catch (Exception exception)
            {
                error = Translate(exception);
                _route._tracing?.Fail(_activity, error);
            }
            finally
            {
                // Middleware can leave its own activity current; skip the AsyncLocal write when nothing changed.
                if (!ReferenceEquals(Activity.Current, previousActivity))
                {
                    Activity.Current = previousActivity;
                }
            }

            Reset();
            _route.Return(this);

            if (error is OperationCanceledException)
            {
                return ValueTask.FromCanceled(callerToken.IsCancellationRequested ? callerToken : new CancellationToken(true));
            }

            return error is null ? ValueTask.CompletedTask : ValueTask.FromException(error);
        }

        private void Complete()
        {
            Exception? error = null;

            try
            {
                _pending.GetResult();
            }
            catch (Exception exception)
            {
                error = Translate(exception);

                if (error is OperationCanceledException cancellation && _callerToken.IsCancellationRequested &&
                    cancellation.CancellationToken != _callerToken)
                {
                    error = new OperationCanceledException(cancellation.Message, cancellation, _callerToken);
                }

                _route._tracing?.Fail(_activity, error);
            }

            Reset();
            // Cleanup precedes completion: an inline caller continuation may immediately rent this operation again.
            if (error is null)
            {
                _completion.SetResult(true);
            }
            else
            {
                _completion.SetException(error);
            }
        }

        private Exception Translate(Exception exception)
        {
            if (exception is not OperationCanceledException cancellation)
            {
                return exception;
            }

            var expired = Volatile.Read(ref _timerArmed) == 0
                ? !_callerToken.IsCancellationRequested && Stopwatch.GetTimestamp() >= _deadline
                : SendRouteTimeout.HasExpired(_callerToken, Timeout);
            return expired ? SendRouteTimeout.CreateException(cancellation) : exception;
        }

        public void GetResult(short token)
        {
            // An operation remains reserved until the caller consumes its ValueTask, even if transport completion was earlier.
            try
            {
                _completion.GetResult(token);
            }
            finally
            {
                _route.Return(this);
            }
        }

        public ValueTaskSourceStatus GetStatus(short token)
        {
            return _completion.GetStatus(token);
        }

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        {
            _completion.OnCompleted(continuation, state, token, flags);
        }

        public ValueTask DispatchAsync()
        {
            ThrowIfCancellationRequested();

            if (!_tracingStarted && _route._tracing is { } tracing)
            {
                var external = default(ActivityContext);

                if (_route._options.EnvelopeMode == MessageEnvelopeMode.Raw &&
                    Options.Headers.TryGetValue(_route._options.HeaderNames.TraceParent, out var parent))
                {
                    Options.Headers.TryGetValue(_route._options.HeaderNames.TraceState, out var state);
                    ActivityContext.TryParse(parent, state, true, out external);
                }

                _activity = tracing.Start(external, _outbox is not null || _buffer is not null);
                _metadata = _metadata with
                {
                    CreationContext = external != default ? external : _activity?.Context ?? _metadata.CreationContext
                };
                _tracingStarted = true;
            }

            if (_route._options.TransactionRequirement == SendTransactionRequirement.Native && _outbox is not null)
            {
                throw new InvalidOperationException($"Send route '{_route._messageType}' on transport '{_route._transport.Name}' to endpoint '{_route._destination}' requires native transactions. Use SendWithoutOutboxAsync with the native client's transaction configuration; database outbox durability does not provide native broker transactions.");
            }

            if (_route._options.TransactionRequirement == SendTransactionRequirement.Outbox && _outbox is null)
            {
                throw new InvalidOperationException($"Send route '{_route._messageType}' on transport '{_route._transport.Name}' to endpoint '{_route._destination}' requires an active outbox transaction. Begin or select the outbox transaction and use SendAsync or SendViaOutboxAsync.");
            }

            if (Options.OrderingKey is not null && !_route._capabilities.OrderedByKey)
            {
                throw new InvalidOperationException($"Send route '{_route._messageType}' on transport '{_route._transport.Name}' to endpoint '{_route._destination}' specifies an OrderingKey, but the endpoint does not support OrderedByKey. Configure an endpoint with native ordering or remove the OrderingKey override.");
            }

            if (Options.DeliverAt is { } deliverAt)
            {
                var ordered = Options.OrderingKey is not null || _route._orderingKey is not null;
                bool supported;

                if (_outbox is null)
                {
                    supported = _route._capabilities.MaxDeliveryDelay is { } maxDelay && deliverAt - _route._deliveryClock.GetUtcNow() <= maxDelay;
                }
                else
                {
                    supported = ordered ? _outbox.SupportsOrderedScheduling : _outbox.SupportsScheduling;
                }

                if (!supported)
                {
                    var guidance = (_outbox as IOutboxSchedulingGuidance)?.GetSchedulingGuidance(ordered);
                    throw new InvalidOperationException($"Send route '{_route._messageType}' on transport '{_route._transport.Name}' to endpoint '{_route._destination}' cannot execute DeliverAt. Use sufficient native MaxDeliveryDelay for direct sends, or an active outbox transaction with a matching due-row dispatch worker.{(guidance is null ? null : " " + guidance)}");
                }
            }

            if (_outbox is not null && _route._isTombstone)
            {
                throw new InvalidOperationException("Native tombstones cannot yet be persisted in the outbox. Use SendWithoutOutboxAsync.");
            }

            if (_outbox is not null && Options.HasNativeConfigurators)
            {
                // Reject before serialization or any durable side effect.
                new OutgoingMessage(_route._destination, default, options: Options).ValidateForOutbox();
            }
            // Middleware may retry next after a completed failure. Keep the identity, rebuild the payload.
            _body.Clear();
            _headers.Clear();
            _key.Clear();

            if (!_route._isTombstone)
            {
                _route._serialize!(_message, _body);
            }

            _route._envelope.WriteToEmpty(_headers, _metadata);

            if (!_route._isTombstone)
            {
                _headers.Append(new("content-type", new WireString(_route._serializer.ContentType)));
            }

            foreach (var header in Options.Headers)
            {
                if (!_tenant.IsEmpty && header.Key == TenantContext.HeaderName)
                {
                    throw new InvalidOperationException("SendOptions.Headers cannot override the scoped tenant. Set TenantContext.Id in an authorized scope instead.");
                }

                if (_route._options.EnvelopeMode == MessageEnvelopeMode.CloudEvents && IsEnvelopeHeader(header.Key))
                {
                    throw new InvalidOperationException("SendOptions.Headers cannot override CloudEvents or creation-context headers. Use route envelope settings or raw mode.");
                }

                _headers.Add(header.Key, new WireString(header.Value));
            }

            if (!_tenant.IsEmpty)
            {
                _headers.Add(TenantContext.HeaderName, _tenant);
            }

            if (!_reply.ReplyTo.IsEmpty)
            {
                _headers.Add(_route._options.HeaderNames.ReplyTo, _reply.ReplyTo);
            }

            if (!_reply.CorrelationId.IsEmpty)
            {
                _headers.Add(_route._options.HeaderNames.CorrelationId, _reply.CorrelationId);
            }

            var outgoing = new OutgoingMessage(_route._destination, _body.WrittenMemory, _headers.Written,
                Options.OrderingKey is { } key ? new WireString(key) : _route._orderingKey?.Select(_message, _key), Options.DeliverAt, Options, _route._isTombstone)
            {
                OmitCreationContext = _route._options.EnvelopeMode == MessageEnvelopeMode.Raw
            };

            if (_activity is { IsAllDataRequested: true } activity)
            {
                if (_route._options.EnvelopeMode == MessageEnvelopeMode.Raw)
                {
                    SendTracing.SetIdentityTags(activity, outgoing, _route._options.HeaderNames);
                }
                else
                {
                    activity.SetTag("messaging.message.id", MessageId);
                    activity.SetTag("cloudevents.event_type", _route._wireType);
                    activity.SetTag("cloudevents.event_source", _route._options.Source);
                }

                if (_route._tracing!.IncludeBodySize)
                {
                    activity.SetTag("messaging.message.body.size", _body.WrittenCount);
                }

                if (!_reply.CorrelationId.IsEmpty)
                {
                    activity.SetTag("messaging.message.conversation_id", _reply.CorrelationId.ToString());
                }
                else if (Options.Headers.TryGetValue(_route._options.HeaderNames.CorrelationId, out var correlation))
                {
                    activity.SetTag("messaging.message.conversation_id", correlation);
                }
            }

            if (_buffer is null && _outbox is null && _route._tracing is not null)
            {
                outgoing = outgoing.WithTracingStarted(_activity);
            }

            ThrowIfCancellationRequested();

            if (_outbox is null && _buffer is not null)
            {
                _buffer.Add(_route._transport, outgoing, _route.TimerDelay);
                return ValueTask.CompletedTask;
            }

            return _outbox is null
                ? _route._transport.SendAsync(outgoing, CancellationToken)
                : _outbox.EnlistAsync(new OutboxRecord(_rowId, _route._transport.Name,
                    _route._wireType, outgoing, _metadata.Time), CancellationToken);
        }

        private bool IsEnvelopeHeader(string name)
        {
            var names = _route._options.HeaderNames;
            return name == names.Id || name == names.Type || name == names.Source || name == names.Time ||
                name == names.SpecVersion || name == names.TraceParent || name == names.TraceState;
        }

        internal void Reset()
        {
            if (_activity is not null)
            {
                var current = Activity.Current;
                _activity.Dispose();

                if (!ReferenceEquals(current, _activity))
                {
                    Activity.Current = current;
                }

                _activity = null;
            }

            _tracingStarted = false;

            if (_timerArmed != 0)
            {
                // Dispose waits for a caller cancellation callback before its source can be reused.
                _registration.Dispose();
                _registration = default;
                Timeout.CancelAfter(System.Threading.Timeout.InfiniteTimeSpan);

                if (!Timeout.TryReset())
                {
                    Timeout.Dispose();
                    Timeout = new();
                }

                _timerArmed = 0;
            }

            _message = default!;
            _outbox = null;
            _buffer = null;
            _metadata = default;
            _rowId = default;
            _reply = default;
            _tenant = default;
            _messageId = null;
            _pending = default;
            _callerToken = default;
            Options.Reset();
            _body.Clear();
            _key.Clear();
            _headers.Clear();
        }
    }
}

/// <summary>Reusable storage for the transport-neutral envelope. Values remain valid through send completion.</summary>
/// <remarks>Header value buffers grow on demand; operations with oversized storage are discarded after completion.</remarks>
internal sealed class SendHeaders : IMessageHeaderWriter<SendHeaders>, IMessageHeaderReader<SendHeaders>
{
    private KeyValuePair<string, WireString>[] _entries = new KeyValuePair<string, WireString>[8];
    private byte[]? _envelopeBuffer;
    private byte[]?[] _values = new byte[8][];
    private int _count;
    private bool _oversizedValue;

    internal Memory<byte> EnvelopeBuffer => _envelopeBuffer ??= new byte[36 + 28 + 55];

    internal bool CanRetain => _entries.Length <= 64 && !_oversizedValue;

    internal ReadOnlyMemory<KeyValuePair<string, WireString>> Written => _entries.AsMemory(0, _count);

    public static bool TryGetHeader(SendHeaders message, string name, out WireString value)
    {
        var index = message.Find(name);
        value = index >= 0 ? message._entries[index].Value : default;
        return index >= 0;
    }

    internal void Append(KeyValuePair<string, WireString> header)
    {
        int index = Append();
        _entries[index] = header;
    }

    internal void Add(string name, WireString value)
    {
        var index = Find(name);

        if (index < 0)
        {
            index = Append();
        }

        _entries[index] = new(name, value);
    }

    public static void SetHeader(SendHeaders message, string name, ReadOnlySpan<char> value)
    {
        var index = message.Find(name);

        if (index < 0)
        {
            index = message.Append();
        }

        message.Encode(index, name, value);
    }

    internal void AppendEncoded(string name, ReadOnlySpan<char> value)
    {
        Encode(Append(), name, value);
    }

    private void Encode(int index, string name, ReadOnlySpan<char> value)
    {
        var length = Encoding.UTF8.GetByteCount(value);
        var buffer = _values[index];

        if (buffer is null || buffer.Length < length)
        {
            buffer = new byte[Math.Max(128, length)];
            _values[index] = buffer;

            if (buffer.Length > 4 * 1024)
            {
                _oversizedValue = true;
            }
        }

        Encoding.UTF8.GetBytes(value, buffer);
        _entries[index] = new(name, new WireString(buffer.AsMemory(0, length)));
    }

    public static void RemoveHeader(SendHeaders message, string name)
    {
        var index = message.Find(name);

        if (index >= 0)
        {
            // Keep value storage at its index: existing header slices must not be overwritten.
            Array.Copy(message._entries, index + 1, message._entries, index, message._count - index - 1);
            Array.Copy(message._values, index + 1, message._values, index, message._count - index - 1);
            message._entries[--message._count] = default;
            message._values[message._count] = null;
        }
    }

    private int Find(string name)
    {
        for (var i = 0; i < _count; i++)
        {
            if (_entries[i].Key == name)
            {
                return i;
            }
        }

        return -1;
    }

    private int Append()
    {
        if (_count == _entries.Length)
        {
            Array.Resize(ref _entries, _count * 2);
            Array.Resize(ref _values, _count * 2);
        }

        return _count++;
    }

    internal void Clear()
    {
        Array.Clear(_entries, 0, _count);
        _count = 0;
    }
}
