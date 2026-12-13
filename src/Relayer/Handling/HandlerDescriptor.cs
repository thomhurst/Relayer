using System.Buffers;
using Relayer.Serialization;

namespace Relayer.Pipeline;

/// <summary>Generated handler metadata, selected once when composing a consumer.</summary>
/// <param name="handlerType">The concrete handler type. Used only during configuration.</param>
/// <param name="messageType">The handled CLR type. Used only during configuration.</param>
/// <param name="isBatch">Whether this descriptor dispatches batches.</param>
public abstract class HandlerDescriptor(Type handlerType, Type messageType, bool isBatch)
{
    /// <summary>The concrete handler type.</summary>
    public Type HandlerType
    {
        get;
    } = handlerType;

    /// <summary>The handled CLR type, never the wire identity.</summary>
    public Type MessageType
    {
        get;
    } = messageType;

    /// <summary>Whether this descriptor dispatches batches.</summary>
    public bool IsBatch
    {
        get;
    } = isBatch;

    /// <summary>Resolves the handler from the message's DI scope before dispatch.</summary>
    public abstract IHandlerMarker Resolve(IServiceProvider services);

    internal virtual bool IsTombstone => false;

    internal virtual ConsumeDelegate CreateConsumeDelegate(IMessageSerializer serializer)
    {
        throw new InvalidOperationException("A batch handler cannot be composed as a single-message consumer.");
    }

    internal virtual ConsumeDelegate CreateUpcastDelegate(UpcastReader reader)
    {
        throw new InvalidOperationException("A batch handler cannot be composed as a single-message consumer.");
    }

    internal virtual BatchDispatcher CreateBatchDispatcher(IMessageSerializer serializer, int size, int concurrency,
        Dictionary<MessageType, UpcastReader> readers)
    {
        throw new InvalidOperationException("Select a generated batch handler when composing batch consumption.");
    }
}

/// <summary>A generated, typed single-message dispatcher. Cache it when composing the pipeline.</summary>
public abstract class HandlerDescriptor<TMessage>(Type handlerType)
    : HandlerDescriptor(handlerType, typeof(TMessage), false)
{
    /// <summary>Invokes the resolved handler without reflection, lookup, or intermediate tasks.</summary>
    public abstract ValueTask DispatchAsync(
        IHandlerMarker handler, TMessage message, MessageContext context, CancellationToken cancellationToken);

    internal override ConsumeDelegate CreateConsumeDelegate(IMessageSerializer serializer)
    {
        return new Dispatch(serializer is JsonMessageSerializer json
                    ? json.CreateDeserializer<TMessage>() : serializer.Deserialize<TMessage>, this).InvokeAsync;
    }

    internal sealed override ConsumeDelegate CreateUpcastDelegate(UpcastReader reader)
    {
        return new UpcastDispatch((UpcastReader<TMessage>)reader, this).InvokeAsync;
    }

    // Descriptors can be shared by several providers. Keep the cache on the composed delegate.
    internal abstract class HandlerDispatch(HandlerDescriptor<TMessage> descriptor)
    {
        private volatile IHandlerMarker? _singleton;

        protected ValueTask InvokeHandlerAsync(DefaultMessageContext context, TMessage message)
        {
            var handler = _singleton ?? ResolveHandler(context);
            return descriptor.DispatchAsync(handler, message, context, context.CancellationToken);
        }

        private IHandlerMarker ResolveHandler(DefaultMessageContext context)
        {
            if (context.SingletonHandlerServices is not { } services)
            {
                return descriptor.Resolve(context.Services);
            }

            // Concurrent first deliveries can resolve the same DI singleton. Publish only after success.
            _singleton = descriptor.Resolve(services);
            return _singleton;
        }
    }

    private sealed class UpcastDispatch(UpcastReader<TMessage> reader, HandlerDescriptor<TMessage> descriptor)
        : HandlerDispatch(descriptor)
    {
        public ValueTask InvokeAsync(MessageContext context)
        {
            var incoming = (DefaultMessageContext)context;
            var message = reader.Read(incoming);
            return InvokeHandlerAsync(incoming, message);
        }
    }

    private sealed class Dispatch(Func<ReadOnlySequence<byte>, TMessage> deserialize, HandlerDescriptor<TMessage> descriptor)
        : HandlerDispatch(descriptor)
    {
        public ValueTask InvokeAsync(MessageContext context)
        {
            var incoming = (DefaultMessageContext)context;
            TMessage message;

            try
            {
                message = deserialize(incoming.Body);
            }
            catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception error)
            {
                throw new MessageDeserializationException(context.MessageType, error);
            }

            return InvokeHandlerAsync(incoming, message);
        }
    }
}

/// <summary>A generated, typed batch dispatcher. Cache it when composing the pipeline.</summary>
public abstract class BatchHandlerDescriptor<TMessage>(Type handlerType)
    : HandlerDescriptor(handlerType, typeof(TMessage), true)
{
    /// <summary>Invokes the resolved handler, preserving its per-message results.</summary>
    public abstract ValueTask<BatchResult> DispatchAsync(
        IHandlerMarker handler, Batch<TMessage> batch, CancellationToken cancellationToken);

    internal sealed override BatchDispatcher CreateBatchDispatcher(IMessageSerializer serializer, int size, int concurrency,
        Dictionary<MessageType, UpcastReader> readers)
    {
        return new BatchDispatcher<TMessage>(this, serializer, size, concurrency, readers);
    }
}

/// <summary>A generated dispatcher for a native null-value record, without body deserialization.</summary>
public abstract class TombstoneHandlerDescriptor<T>(Type handlerType) : HandlerDescriptor<Tombstone<T>>(handlerType)
{
    internal sealed override bool IsTombstone => true;

    internal sealed override ConsumeDelegate CreateConsumeDelegate(IMessageSerializer serializer)
    {
        return new TombstoneDispatch(this).InvokeAsync;
    }

    private sealed class TombstoneDispatch(TombstoneHandlerDescriptor<T> descriptor) : HandlerDispatch(descriptor)
    {
        internal ValueTask InvokeAsync(MessageContext context)
        {
            var incoming = (DefaultMessageContext)context;
            var key = incoming.TombstoneKey ?? throw new MessageEnvelopeException("A typed tombstone requires a non-null native key.");
            return InvokeHandlerAsync(incoming, Tombstone.For<T>(key));
        }
    }
}
