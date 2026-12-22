using System.Collections.Frozen;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Transports;

namespace Relayer.Pipeline;

internal sealed class BatchExecution
{
    private readonly IServiceScopeFactory _scopes;
    private readonly BatchDispatcher _dispatch;
    private readonly MessageType _identity;
    private readonly FrozenSet<MessageType>? _additionalIdentities;
    private readonly ConsumeFailureDelegate _failure;
    private readonly IFailureClassifier _classifier;
    private readonly FailurePipeline? _failures;
    private readonly ActivitySource? _source;
    private readonly ConsumeTracing? _tracing;
    private readonly string _spanName;
    private readonly string _destination;
    private readonly KeyValuePair<string, object?>[] _batchCountTags;
    private readonly SlotPool<State> _states;
    private readonly Action<MessageContext>? _settledConcurrently;
    private readonly IConsumeBatchTransaction? _transaction;

    internal int Size
    {
        get;
    }

    internal BatchExecution(IServiceScopeFactory scopes, BatchDispatcher dispatch, MessageType identity,
        IConsumerDefinition consumer, ConsumeFailureDelegate failure, IFailureClassifier classifier,
        FailurePipeline? failures, ActivitySource? source, ConsumeTracing? tracing, FrozenSet<MessageType>? additionalIdentities,
        Action<MessageContext>? settledConcurrently = null, IConsumeBatchTransaction? transaction = null)
    {
        _settledConcurrently = settledConcurrently;
        _scopes = scopes;
        _dispatch = dispatch;
        _identity = identity;
        _additionalIdentities = additionalIdentities;
        _failure = failure;
        _classifier = classifier;
        _failures = failures;
        _source = source;
        _tracing = tracing;
        _transaction = transaction;
        Size = consumer.BatchSize;
        _destination = consumer.Source;
        _spanName = "process " + consumer.Source;
        _batchCountTags = new KeyValuePair<string, object?>[Size];

        for (var i = 0; i < Size; i++)
        {
            _batchCountTags[i] = new("messaging.batch.message_count", i + 1);
        }

        _states = new(consumer.Concurrency, consumer.Concurrency);

        for (var i = 0; i < consumer.Concurrency; i++)
        {
            _states.TryReturn(NewState(), i);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask ProcessAsync(ConsumePipeline owner, ReadOnlyMemory<DefaultMessageContext> contexts, CancellationToken cancellationToken)
    {
        if (contexts.Length > Size)
        {
            throw new ArgumentOutOfRangeException(nameof(contexts), "Batch exceeds the consumer's configured maximum size.");
        }

        if (contexts.IsEmpty)
        {
            return;
        }

        cancellationToken.ThrowIfCancellationRequested();
        var state = Rent();
        var begun = 0;
        var telemetry = owner.Telemetry;
        var startedAt = 0L;
        Activity? activity = null;
        var unrecovered = false;
        var pendingFailure = false;
        Exception? loggedFailure = null;
        var circuit = owner.Circuit;
        var admitted = true;
        var probe = false;
        var outcomesPending = false;

        try
        {
            for (; begun < contexts.Length; begun++)
            {
                contexts.Span[begun].BeginProcessing(owner);
            }

            if (circuit is not null)
            {
                admitted = outcomesPending = circuit.TryEnter(out probe);
            }

            var count = 0;

            if (admitted)
            {
                startedAt = telemetry is { DurationEnabled: true } ? Stopwatch.GetTimestamp() : 0;
                activity = StartActivity(contexts, state);
                telemetry?.RecordConsumed(contexts.Length);
            }
            else
            {
                for (var i = 0; i < contexts.Length; i++)
                {
                    contexts.Span[i].FailureDisposition = Disposition.Redeliver(TimeSpan.Zero);
                }
            }

            for (var i = 0; admitted && i < contexts.Length; i++)
            {
                var context = contexts.Span[i];
                Exception? error = null;

                try
                {
                    context.CancellationToken.ThrowIfCancellationRequested();

                    if (context.MessageType != _identity && _additionalIdentities?.Contains(context.MessageType) != true)
                    {
                        throw new UnknownMessageTypeException(context.MessageType);
                    }

                    // Throws when the native body is unreadable, so that only this message fails.
                    _ = context.ResolvedDispatch;

                    if (_failures is not null)
                    {
                        context.InitializeAttempts();
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested || context.CancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception failure)
                {
                    error = failure;
                }

                if (error is null)
                {
                    state.Active[count++] = context;
                }
                else
                {
                    unrecovered = true;
                    owner.LogFailure(context, error);
                    loggedFailure = error;
                    await HandleFailureAsync(owner, state, context, error).ConfigureAwait(false);
                }
            }

            var retry = 0;

            while (count > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                Array.Clear(state.Errors, 0, count);
                var scope = new AsyncServiceScope(_scopes.CreateScope());
                Sender? sender = null;
                var buffer = state.Active[0].SendBuffer;
                var committed = false;

                try
                {
                    for (var i = 0; i < count; i++)
                    {
                        state.Active[i].CancellationToken.ThrowIfCancellationRequested();
                        state.Active[i].SetServices(scope.ServiceProvider);
                    }

                    var service = scope.ServiceProvider.GetService<ISender>();

                    if (service is not null && service is not Sender)
                    {
                        throw new InvalidOperationException("Batch execution requires Relayer's scoped ISender to buffer failed-attempt sends.");
                    }

                    sender = (Sender?)service;

                    if (sender is not null)
                    {
                        sender.AttemptBuffer = buffer;
                    }

                    if (retry != 0)
                    {
                        telemetry?.RecordRetry(count);
                    }

                    var active = state.Active.AsMemory(0, count);
                    var errors = state.Errors.AsMemory(0, count);

                    if (_transaction is null)
                    {
                        await _dispatch.InvokeAsync(active, errors, cancellationToken).ConfigureAwait(false);
                    }
                    else
                    {
                        try
                        {
                            var linked = state.LinkCancellation(count, cancellationToken);
                            committed = await _dispatch.InvokeAsync(active, errors, _transaction, linked, cancellationToken).ConfigureAwait(false);
                        }
                        finally
                        {
                            state.UnlinkCancellation();
                        }
                    }
                }
                finally
                {
                    try
                    {
                        await scope.DisposeAsync().ConfigureAwait(false);
                    }
                    finally
                    {
                        sender?.EndAttempt();
                    }
                }

                cancellationToken.ThrowIfCancellationRequested();
                var failed = 0;
                var redirected = 0;

                for (var i = 0; i < count; i++)
                {
                    state.Active[i].CancellationToken.ThrowIfCancellationRequested();

                    if (state.Errors[i] is not null)
                    {
                        failed++;
                    }
                    else if (state.Active[i].Settlement.Request is { Kind: not DispositionKind.Complete })
                    {
                        redirected++;
                    }
                }

                // A commit means that every message the handler received succeeded, so its sends are complete.
                if (committed || (failed == 0 && redirected == 0))
                {
                    await state.FlushAsync(buffer, count, cancellationToken).ConfigureAwait(false);
                    pendingFailure = false;
                }
                else if (_transaction is null && failed + redirected < count && !buffer.IsEmpty)
                {
                    // One scoped sender cannot attribute output to individual items. Fail the
                    // whole attempt so discarded sends never accompany successful settlement.
                    var error = new InvalidOperationException("A partially failed or manually redirected batch has buffered sends that cannot be attributed to individual messages. The whole attempt failed; use per-message durable outbox transactions for independent success.");

                    for (var i = 0; i < count; i++)
                    {
                        state.Errors[i] ??= error;
                    }

                    failed = count;
                }

                if (failed != 0)
                {
                    pendingFailure = true;

                    // Abort before any item in this attempt can publish a failure copy or schedule redelivery.
                    for (var i = 0; i < count; i++)
                    {
                        var context = state.Active[i];

                        if (state.Errors[i] is { } error && context.ObservedDisposition.Kind == DispositionKind.SettledByHandler)
                        {
                            cancellationToken.ThrowIfCancellationRequested();
                            context.CancellationToken.ThrowIfCancellationRequested();
                            context.ClearServices();
                            context.Settlement.Clear();
                            owner.LogFailure(context, error);
                            loggedFailure = error;
                            ExceptionDispatchInfo.Throw(error);
                        }
                    }
                }

                cancellationToken.ThrowIfCancellationRequested();
                buffer.Clear();
                var pending = 0;

                for (var i = 0; i < count; i++)
                {
                    var context = state.Active[i];
                    context.CancellationToken.ThrowIfCancellationRequested();
                    context.ClearServices();

                    if (state.Errors[i] is not { } error)
                    {
                        if (context.Settlement.Request is { } request)
                        {
                            if (_failures is null || request.Kind == DispositionKind.Complete)
                            {
                                context.FailureDisposition = request;
                            }
                            else
                            {
                                await _failures.HandleSettlementAsync(context, request).ConfigureAwait(false);
                            }
                        }

                        continue;
                    }

                    context.Settlement.Clear();
                    owner.LogFailure(context, error);
                    loggedFailure = error;

                    var action = _classifier.Classify(error, context);

                    if (_failures is not null)
                    {
                        action = _failures.RecordFailure(context, error, action);

                        if (action == FailureAction.Retry && _failures.CanRetry(retry))
                        {
                            context.NextAttempt();
                            state.Active[pending++] = context;
                            continue;
                        }

                        unrecovered = true;

                        if (owner.CircuitCounts(action))
                        {
                            state.CircuitFailures.Add((context, error, action));
                        }
                        else
                        {
                            await _failures.HandleAsync(context, error, action).ConfigureAwait(false);
                        }
                    }
                    else
                    {
                        unrecovered = true;
                        await _failure(context, error, action).ConfigureAwait(false);
                    }
                }

                count = pending;

                if (count > 0)
                {
                    await _failures!.WaitRetryAsync(retry++, cancellationToken).ConfigureAwait(false);
                }
            }

            if (outcomesPending)
            {
                outcomesPending = false;
                RecordCircuitOutcomes(owner, circuit!, probe, contexts, state.CircuitFailures.Count);

                foreach (var (context, error, action) in state.CircuitFailures)
                {
                    if (circuit!.State != 0)
                    {
                        context.FailureDisposition = Disposition.Redeliver(TimeSpan.Zero);
                    }
                    else
                    {
                        await _failures!.HandleAsync(context, error, action).ConfigureAwait(false);
                    }
                }
            }

            if (_settledConcurrently is { } settled)
            {
                loggedFailure = await SettleConcurrentlyAsync(owner, settled, contexts, state, cancellationToken).ConfigureAwait(false);

                if (loggedFailure is not null)
                {
                    ExceptionDispatchInfo.Throw(loggedFailure);
                }
            }
            else if (owner.Settlement is { } settle)
            {
                for (var i = 0; i < contexts.Length; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var context = contexts.Span[i];
                    context.CancellationToken.ThrowIfCancellationRequested();
                    context.ClearServices();
                    context.ApplyFailureDisposition();

                    try
                    {
                        await settle(context).ConfigureAwait(false);
                        RecordNativeDeadLetter(context);
                    }
                    catch (Exception error)
                    {
                        if (error is not OperationCanceledException || !context.CancellationToken.IsCancellationRequested)
                        {
                            owner.LogFailure(context, error);
                        }

                        loggedFailure = error;
                        throw;
                    }
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested || DeliveryCancelled(contexts))
        {
            throw;
        }
        catch (Exception error)
        {
            unrecovered = true;

            if (!ReferenceEquals(loggedFailure, error))
            {
                owner.LogFailure(contexts.Span[0], error);
            }

            throw;
        }
        finally
        {
            var batchFailed = unrecovered || pendingFailure;

            try
            {
                try
                {
                    if (outcomesPending)
                    {
                        // The batch did not reach a decision, so the broker redelivers every message.
                        RecordCircuitOutcomes(owner, circuit!, probe, contexts, contexts.Length);
                    }

                    // Recorded before the span ends, so that exemplars can refer to it.
                    if (startedAt != 0)
                    {
                        telemetry!.RecordDuration(Stopwatch.GetElapsedTime(startedAt), batchFailed);
                    }
                }
                finally
                {
                    if (batchFailed)
                    {
                        MessageOperationTracing.Fail(activity, "_OTHER");
                    }

                    activity?.Dispose();
                }
            }
            finally
            {
                for (var i = 0; i < begun; i++)
                {
                    contexts.Span[i].SendBuffer.Clear();
                    contexts.Span[i].EndProcessing();
                }

                Array.Clear(state.Active);
                Array.Clear(state.Errors);
                state.Links.Clear();
                state.CircuitFailures.Clear();
                _states.TryReturn(state);
            }
        }
    }

    // Counts every message once, in one step for the whole batch.
    private static void RecordCircuitOutcomes(ConsumePipeline owner, ConsumerCircuit circuit, bool probe,
        ReadOnlyMemory<DefaultMessageContext> contexts, int failures)
    {
        bool opened;

        if (probe)
        {
            var failed = failures != 0;

            for (var i = 0; !failed && i < contexts.Length; i++)
            {
                // As for a single message, a handler that requests another delivery has not shown recovery.
                failed = contexts.Span[i].Settlement.Request is { Kind: DispositionKind.Redeliver };
            }

            opened = circuit.Complete(probe: true, failed);
        }
        else
        {
            opened = circuit.CompleteBatch(contexts.Length, failures);
        }

        if (opened || probe)
        {
            owner.CircuitChanged?.Invoke(opened);
        }
    }

    // For clients where each settlement is a network round trip. Every started settlement finishes before this returns,
    // and one failure does not stop the others. Calls settled for each success, so that the settlement delegate can return
    // the client's task without a wrapper of its own. Returns the first failure, after logging each one.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private static async ValueTask<Exception?> SettleConcurrentlyAsync(ConsumePipeline owner, Action<MessageContext> settled,
        ReadOnlyMemory<DefaultMessageContext> contexts, State state, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var settle = owner.Settlement!;

        for (var i = 0; i < contexts.Length; i++)
        {
            var context = contexts.Span[i];
            context.ClearServices();
            context.ApplyFailureDisposition();

            try
            {
                state.Settlements[i] = settle(context);
            }
            catch (Exception error)
            {
                state.Settlements[i] = ValueTask.FromException(error);
            }
        }

        Exception? first = null;

        for (var i = 0; i < contexts.Length; i++)
        {
            try
            {
                await state.Settlements[i].ConfigureAwait(false);
                RecordNativeDeadLetter(contexts.Span[i]);
                settled(contexts.Span[i]);
            }
            catch (Exception error)
            {
                var context = contexts.Span[i];

                if (error is not OperationCanceledException || !context.CancellationToken.IsCancellationRequested)
                {
                    owner.LogFailure(context, error);
                }

                first ??= error;
            }
            finally
            {
                state.Settlements[i] = default;
            }
        }

        return first;
    }

    // The failure pipeline counts dead-letter copies. A native dead-letter counts only after its settlement succeeds.
    private static void RecordNativeDeadLetter(DefaultMessageContext context)
    {
        if (context.DeadLettersNatively)
        {
            context.Telemetry?.RecordDeadLettered();
        }
    }

    private async ValueTask HandleFailureAsync(ConsumePipeline owner, State state, DefaultMessageContext context, Exception error)
    {
        var action = _classifier.Classify(error, context);

        if (_failures is null)
        {
            await _failure(context, error, action).ConfigureAwait(false);
        }
        else
        {
            action = _failures.RecordFailure(context, error, action);

            if (owner.CircuitCounts(action))
            {
                state.CircuitFailures.Add((context, error, action));
            }
            else
            {
                await _failures.HandleAsync(context, error, action).ConfigureAwait(false);
            }
        }
    }

    private static bool DeliveryCancelled(ReadOnlyMemory<DefaultMessageContext> contexts)
    {
        for (var i = 0; i < contexts.Length; i++)
        {
            if (contexts.Span[i].CancellationToken.IsCancellationRequested)
            {
                return true;
            }
        }

        return false;
    }

    private Activity? StartActivity(ReadOnlyMemory<DefaultMessageContext> contexts, State state)
    {
        if (_tracing is not null)
        {
            return _tracing.StartBatch(contexts, state.Tags, state.Links, _batchCountTags[contexts.Length - 1]);
        }

        if (_source is null || !_source.HasListeners())
        {
            return null;
        }

        for (var i = 0; i < contexts.Length; i++)
        {
            var context = contexts.Span[i];
            var creation = MessageCreationContext.Read<MessageHeaders, CreationHeaderReader>(context.Headers, context.EnvelopeNames);

            if (creation != default)
            {
                state.Links.Add(new(creation));
            }
        }

        state.Tags[^1] = _batchCountTags[contexts.Length - 1];
        // ActivitySource consumes these reusable sampling inputs synchronously.
        return _source.StartActivity(_spanName, ActivityKind.Consumer, Activity.Current?.Context ?? default,
            state.Tags, state.Links);
    }

    private State Rent()
    {
        if (_states.TryRent() is { } state)
        {
            return state;
        }

        return NewState();
    }

    private State NewState()
    {
        return new State(Size, _destination, _tracing, _settledConcurrently is not null);
    }

    private readonly struct CreationHeaderReader : IMessageHeaderReader<MessageHeaders>
    {
        public static bool TryGetHeader(MessageHeaders message, string name, out WireString value)
        {
            return message.TryGetValue(name, out value);
        }
    }

    private sealed class State(int size, string destination, ConsumeTracing? tracing, bool settleConcurrently)
    {
        internal readonly DefaultMessageContext[] Active = new DefaultMessageContext[size];
        internal readonly Exception?[] Errors = new Exception[size];
        internal readonly ValueTask[] Settlements = settleConcurrently ? new ValueTask[size] : [];
        internal readonly List<ActivityLink> Links = new(size);
        // Failures that wait until the circuit has counted the whole batch. Only with a circuit breaker.
        internal readonly List<(DefaultMessageContext Context, Exception Error, FailureAction Action)> CircuitFailures = [];
        internal readonly KeyValuePair<string, object?>[] Tags = tracing?.CreateBatchTags() ??
        [
            new("messaging.operation.type", "process"), new("messaging.operation.name", "process"),
            new("messaging.destination.name", destination), default
        ];
        private CancellationTokenSource _linkedCancellation = new();
        private readonly CancellationTokenRegistration[] _registrations = new CancellationTokenRegistration[size + 1];
        private int _registered;

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
        internal async ValueTask FlushAsync(AttemptSendBuffer buffer, int count, CancellationToken cancellationToken)
        {
            if (buffer.IsEmpty)
            {
                return;
            }

            try
            {
                await buffer.FlushAsync(LinkCancellation(count, cancellationToken)).ConfigureAwait(false);
            }
            finally
            {
                UnlinkCancellation();
            }
        }

        /// <summary>Combines the batch call's token with those of its deliveries, until <see cref="UnlinkCancellation"/>.</summary>
        internal CancellationToken LinkCancellation(int count, CancellationToken cancellationToken)
        {
            // Reuse the source and registration storage; replace only after cancellation.
            if (!_linkedCancellation.TryReset())
            {
                _linkedCancellation.Dispose();
                _linkedCancellation = new();
            }

            if (cancellationToken.CanBeCanceled)
            {
                _registrations[_registered++] = Register(cancellationToken);
            }

            var previous = cancellationToken;

            for (var i = 0; i < count; i++)
            {
                var token = Active[i].CancellationToken;

                if (token.CanBeCanceled && token != cancellationToken && token != previous)
                {
                    _registrations[_registered++] = Register(token);
                    previous = token;
                }
            }

            return _linkedCancellation.Token;
        }

        internal void UnlinkCancellation()
        {
            for (var i = 0; i < _registered; i++)
            {
                _registrations[i].Dispose();
                _registrations[i] = default;
            }

            _registered = 0;
        }

        private CancellationTokenRegistration Register(CancellationToken token)
        {
            return token.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), _linkedCancellation);
        }
    }
}
