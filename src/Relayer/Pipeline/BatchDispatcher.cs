using System.Collections;
using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Pipeline;

internal abstract class BatchDispatcher
{
    internal abstract ValueTask InvokeAsync(ReadOnlyMemory<DefaultMessageContext> contexts,
        Memory<Exception?> errors, CancellationToken cancellationToken);

    /// <summary>Runs the handler inside <paramref name="transaction"/>.</summary>
    /// <returns>True when the transaction committed. Any errors then belong to messages that had no part in it.</returns>
    internal abstract ValueTask<bool> InvokeAsync(ReadOnlyMemory<DefaultMessageContext> contexts, Memory<Exception?> errors,
        IConsumeBatchTransaction transaction, CancellationToken transactionCancellation, CancellationToken cancellationToken);
}

internal sealed class BatchDispatcher<TMessage> : BatchDispatcher
{
    private readonly BatchHandlerDescriptor<TMessage> _descriptor;
    private readonly SerializedReader<TMessage> _reader;
    private readonly FrozenDictionary<MessageType, UpcastReader<TMessage>>? _upcastReaders;
    private readonly SlotPool<State> _states;
    private readonly int _size;

    internal BatchDispatcher(BatchHandlerDescriptor<TMessage> descriptor, IMessageSerializer serializer, int size, int concurrency,
        Dictionary<MessageType, UpcastReader> readers)
    {
        _descriptor = descriptor;
        _reader = new(serializer);

        if (readers.Count != 0)
        {
            _upcastReaders = readers.ToFrozenDictionary(pair => pair.Key, pair => (UpcastReader<TMessage>)pair.Value);
        }

        _size = size;
        _states = new(concurrency, concurrency);

        for (var i = 0; i < concurrency; i++)
        {
            _states.TryReturn(new State(this, size), i);
        }
    }

    internal override ValueTask InvokeAsync(ReadOnlyMemory<DefaultMessageContext> contexts,
        Memory<Exception?> errors, CancellationToken cancellationToken)
    {
        var state = Read(contexts, errors, cancellationToken);

        if (state.Count == 0)
        {
            Return(state);
            return default;
        }

        return InvokeHandlerAsync(state, returnState: true);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal override async ValueTask<bool> InvokeAsync(ReadOnlyMemory<DefaultMessageContext> contexts, Memory<Exception?> errors,
        IConsumeBatchTransaction transaction, CancellationToken transactionCancellation, CancellationToken cancellationToken)
    {
        var state = Read(contexts, errors, cancellationToken);

        try
        {
            if (state.Count == 0)
            {
                return false;
            }

            state.BeginTransaction(transactionCancellation);
            Exception? failure = null;

            try
            {
                await transaction.InvokeBatchAsync(state).ConfigureAwait(false);

                if (!state.RolledBack)
                {
                    return true;
                }
            }
            catch (OperationCanceledException) when (transactionCancellation.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception error)
            {
                failure = error;
            }

            state.FailRolledBack(failure);
            return false;
        }
        finally
        {
            Return(state);
        }
    }

    private State Read(ReadOnlyMemory<DefaultMessageContext> contexts, Memory<Exception?> errors, CancellationToken cancellationToken)
    {
        var state = Rent();
        state.Begin(contexts, errors, cancellationToken);

        try
        {
            for (var i = 0; i < contexts.Length; i++)
            {
                var context = contexts.Span[i];

                try
                {
                    if (context.IsTombstone)
                    {
                        // Some serializers read an absent body as a default message.
                        throw ConsumePipeline.MissingValue(context);
                    }

                    var message = _upcastReaders is { } readers && readers.TryGetValue(context.MessageType, out var reader)
                        ? reader.Read(context) : _reader.Read(context);
                    state.Items[state.Size] = new(message, context, state, state.Generation, i);
                    state.Indexes[state.Size++] = i;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception error)
                {
                    errors.Span[i] = error;
                }
            }

            return state;
        }
        catch
        {
            Return(state);
            throw;
        }
    }

    // A transaction boundary still needs the state after the handler, so its caller returns it.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask InvokeHandlerAsync(State state, bool returnState)
    {
        try
        {
            BatchResult result;

            try
            {
                var handler = _descriptor.Resolve(state.Services);
                result = await _descriptor.DispatchAsync(handler, state.Batch, state.HandlerCancellation).ConfigureAwait(false);
                ArgumentNullException.ThrowIfNull(result);
            }
            catch (OperationCanceledException) when (state.HandlerCancellation.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception error)
            {
                state.FailAll(error);
                return;
            }

            if (result.Error is { } failure)
            {
                state.FailAll(failure);
            }
        }
        finally
        {
            if (returnState)
            {
                Return(state);
            }
        }
    }

    private void Return(State state)
    {
        state.End();
        _states.TryReturn(state);
    }

    private State Rent()
    {
        if (_states.TryRent() is { } state)
        {
            return state;
        }

        return new State(this, _size);
    }

    private sealed class State : ConsumeBatchAttempt, IReadOnlyList<BatchItem<TMessage>>, IBatchItemFailureTarget
    {
        private readonly BatchDispatcher<TMessage> _owner;
        private ReadOnlyMemory<DefaultMessageContext> _contexts;
        private Memory<Exception?> _errors;
        private CancellationToken _transactionCancellation;
        // Allocated only for consumers with a transaction boundary.
        private Placement[]? _placements;

        internal readonly BatchItem<TMessage>[] Items;
        // The delivery that each item came from.
        internal readonly int[] Indexes;
        internal readonly Batch<TMessage> Batch;
        internal int Size;

        internal State(BatchDispatcher<TMessage> owner, int size)
        {
            _owner = owner;
            Items = new BatchItem<TMessage>[size];
            Indexes = new int[size];
            Batch = new(this);
        }

        internal long Generation
        {
            get; private set;
        }

        internal CancellationToken HandlerCancellation
        {
            get; private set;
        }

        internal bool RolledBack
        {
            get; private set;
        }

        internal override int Count => Size;

        internal override IServiceProvider Services => _contexts.Span[0].Services;

        internal override CancellationToken CancellationToken => _transactionCancellation;

        int IReadOnlyCollection<BatchItem<TMessage>>.Count => Size;

        public BatchItem<TMessage> this[int index]
        {
            get
            {
                return (uint)index < (uint)Size ? Items[index] : throw new ArgumentOutOfRangeException(nameof(index));
            }
        }

        internal void Begin(ReadOnlyMemory<DefaultMessageContext> contexts, Memory<Exception?> errors, CancellationToken cancellationToken)
        {
            Generation = checked(Generation + 1);
            _contexts = contexts;
            _errors = errors;
            HandlerCancellation = cancellationToken;
        }

        internal void BeginTransaction(CancellationToken cancellationToken)
        {
            _placements ??= new Placement[Items.Length];
            _transactionCancellation = cancellationToken;
        }

        internal void End()
        {
            Array.Clear(Items, 0, _contexts.Length);

            if (_placements is not null)
            {
                Array.Clear(_placements, 0, _contexts.Length);
            }

            Size = 0;
            RolledBack = false;
            _contexts = default;
            _errors = default;
            HandlerCancellation = default;
            _transactionCancellation = default;
        }

        public void Fail(long generation, int index, Exception exception)
        {
            if (generation != Generation || _errors.IsEmpty)
            {
                throw new InvalidOperationException("A batch item can only be marked as failed during the handler invocation that supplied it.");
            }

            _errors.Span[index] = exception;
        }

        internal void FailAll(Exception error)
        {
            for (var i = 0; i < Size; i++)
            {
                _errors.Span[Indexes[i]] = error;
            }
        }

        internal override string GetMessageId(int index)
        {
            return _contexts.Span[Indexes[index]].MessageId;
        }

        internal override void Fail(int index, Exception error)
        {
            _errors.Span[Indexes[index]] = error;
            _placements![index] = Placement.Settled;
        }

        internal override void CompleteHandled(int index)
        {
            Complete(_contexts.Span[Indexes[index]]);
            _placements![index] = Placement.Settled;
        }

        internal override void CompleteRepeat(int index)
        {
            _placements![index] = Placement.Repeat;
        }

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        internal override async ValueTask<bool> DispatchAsync()
        {
            var readable = Size;
            KeepHandlerItems();

            if (Size != 0)
            {
                await _owner.InvokeHandlerAsync(this, returnState: false).ConfigureAwait(false);
                // A late Fail call must not change an outcome that is about to commit.
                Generation = checked(Generation + 1);
            }

            for (var i = 0; i < Size; i++)
            {
                if (_errors.Span[Indexes[i]] is not null || IsRedirected(_contexts.Span[Indexes[i]]))
                {
                    RolledBack = true;
                }
            }

            // Failure handling after a rollback covers the repeats as well as the handler's messages.
            Size = readable;

            if (RolledBack)
            {
                return false;
            }

            // Scope disposal runs after the commit and must not change these outcomes.
            for (var i = 0; i < Size; i++)
            {
                if (_placements![i] != Placement.Settled)
                {
                    Complete(_contexts.Span[Indexes[i]]);
                }
            }

            return true;
        }

        // Moves the other messages behind the handler's, so the handler sees one contiguous batch in delivery order.
        private void KeepHandlerItems()
        {
            var kept = 0;

            for (var i = 0; i < Size; i++)
            {
                if (_placements![i] != Placement.Handler)
                {
                    continue;
                }

                if (kept != i)
                {
                    (Items[kept], Items[i]) = (Items[i], Items[kept]);
                    (Indexes[kept], Indexes[i]) = (Indexes[i], Indexes[kept]);
                    (_placements[kept], _placements[i]) = (_placements[i], _placements[kept]);
                }

                kept++;
            }

            Size = kept;
        }

        internal void FailRolledBack(Exception? error)
        {
            for (var i = 0; i < Size; i++)
            {
                var index = Indexes[i];

                if (_placements![i] == Placement.Settled || _errors.Span[index] is not null || IsRedirected(_contexts.Span[index]))
                {
                    continue;
                }

                _errors.Span[index] = error ??= new InvalidOperationException(
                    "Another message in this batch failed, or its handler asked to retry or dead-letter it. The database transaction of the whole batch rolled back, so this message follows the failure policy too.",
                    FirstError());
            }
        }

        private Exception? FirstError()
        {
            for (var i = 0; i < Size; i++)
            {
                if (_placements![i] == Placement.Handler && _errors.Span[Indexes[i]] is { } error)
                {
                    return error;
                }
            }

            return null;
        }

        private static bool IsRedirected(DefaultMessageContext context)
        {
            return context.Settlement.Request is { Kind: not DispositionKind.Complete };
        }

        private static void Complete(DefaultMessageContext context)
        {
            if (context.Settlement.Request is null)
            {
                context.Settlement.Complete();
            }
        }

        public IEnumerator<BatchItem<TMessage>> GetEnumerator()
        {
            for (var i = 0; i < Size; i++)
            {
                yield return Items[i];
            }
        }

        IEnumerator IEnumerable.GetEnumerator()
        {
            return GetEnumerator();
        }

        private enum Placement : byte
        {
            Handler,
            Repeat,
            // Has its own outcome, whether or not the transaction commits.
            Settled
        }
    }
}
