using System.Buffers;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.AMQP;
using RabbitMQ.Stream.Client.Reliable;
using Relayer.Transports;

namespace Relayer.RabbitMQ.Streams;

// The native producer reports a confirmation with the message instances it was given.
internal sealed class RabbitMqStreamMessage(Data data, RabbitMqStreamSendOperation operation) : Message(data)
{
    internal RabbitMqStreamSendOperation Operation
    {
        get;
    } = operation;

    // Super-stream routing reads this on the native send path.
    internal string RoutingKey => Operation.RoutingKey;
}

// One confirmed publish. The native client serializes the message on a background loop and can still hold it after
// a confirmation timeout, so the body is an owned pooled copy and only a confirmed operation is reused.
internal sealed class RabbitMqStreamSendOperation : IValueTaskSource
{
    // Idle operations keep small bodies only, so one burst of large messages does not pin their buffers.
    private const int MaxRetainedBody = 4096;
    private readonly RabbitMqStreamProducer _producer;
    private readonly Action _sent;
    private readonly ApplicationProperties _applicationProperties = [];
    private readonly Properties _properties = new();
    private ManualResetValueTaskSourceCore<bool> _completion = new() { RunContinuationsAsynchronously = true };
    private ConfiguredValueTaskAwaitable.ConfiguredValueTaskAwaiter _sending;
    private CancellationTokenRegistration _cancellation;
    private SendTracing.NativeSendOperation _duration;
    private ExecutionContext? _context;
    private byte[] _body = [];
    private int _completed;
    // The native send call and the caller each hold the operation.
    private int _holders;
    private bool _confirmed;
    private bool _failed;

    internal RabbitMqStreamSendOperation(RabbitMqStreamProducer producer)
    {
        _producer = producer;
        _sent = ObserveSend;
    }

    internal string RoutingKey
    {
        get; private set;
    } = "";

    internal RabbitMqStreamMessage Prepare(OutgoingMessage message, HeaderNames names, bool route)
    {
        var body = message.Body;

        if (_body.Length < body.Length)
        {
            var previous = _body;
            _body = ArrayPool<byte>.Shared.Rent(body.Length);

            if (previous.Length != 0)
            {
                ArrayPool<byte>.Shared.Return(previous);
            }
        }

        body.CopyTo(_body);
        var native = new RabbitMqStreamMessage(new Data(new ReadOnlySequence<byte>(_body, 0, body.Length)), this)
        {
            ApplicationProperties = _applicationProperties,
            Properties = _properties,
        };
        message.ApplyNative<Message>(native);
        var headers = native.ApplicationProperties ??= _applicationProperties;
        string? id = null;

        foreach (var header in message.Headers.Span)
        {
            var value = header.Value.ToString();

            if (header.Key == "content-type")
            {
                (native.Properties ??= _properties).ContentType = value;
                continue;
            }

            headers[header.Key] = value;

            if (header.Key == names.Id)
            {
                id = value;
            }
        }

        // An unkeyed message needs a routing key only to pick a super-stream partition; its ID spreads the load.
        RoutingKey = route ? message.OrderingKey?.ToString() ?? id ?? "" : "";
        return native;
    }

    internal ValueTask Start(Producer native, RabbitMqStreamMessage message, SendTracing.NativeSendOperation duration, CancellationToken token)
    {
        _duration = duration;
        // Confirmations arrive on a native thread. Metric exemplars need the sender's activity.
        _context = duration.IsEnabled ? ExecutionContext.Capture() : null;
        _holders = 2;
        var version = _completion.Version;

        try
        {
            _sending = native.Send(message).ConfigureAwait(false).GetAwaiter();
        }
        catch (Exception error)
        {
            Complete(error);
            Release();
            return new(this, version);
        }

        if (_sending.IsCompleted)
        {
            ObserveSend();
        }
        else
        {
            _sending.UnsafeOnCompleted(_sent);
        }

        // A reconnecting native producer blocks its callers. Cancelling only stops the wait: the copied message stays valid.
        if (token.CanBeCanceled)
        {
            _cancellation = token.UnsafeRegister(static (state, cancelled) =>
                ((RabbitMqStreamSendOperation)state!).Complete(new OperationCanceledException(cancelled)), this);
        }

        return new(this, version);
    }

    private void ObserveSend()
    {
        try
        {
            _sending.GetResult();
        }
        catch (Exception error)
        {
            Complete(error);
        }

        _sending = default;
        Release();
    }

    internal void Confirm(ConfirmationStatus status)
    {
        Complete(status == ConfirmationStatus.Confirmed ? null : new RabbitMqStreamsPublishException(_producer.Destination, status));
    }

    private void Complete(Exception? error)
    {
        if (Interlocked.Exchange(ref _completed, 1) != 0)
        {
            return;
        }

        try
        {
            if (_context is { } context)
            {
                _failed = error is not null;
                ExecutionContext.Run(context, static state =>
                {
                    var operation = (RabbitMqStreamSendOperation)state!;
                    operation._duration.Complete(operation._failed);
                }, this);
            }
        }
        catch (Exception telemetryError)
        {
            error ??= telemetryError;
        }

        _producer.Complete();

        if (error is null)
        {
            _confirmed = true;
            _completion.SetResult(true);
        }
        else
        {
            _completion.SetException(error);
        }
    }

    public void GetResult(short token)
    {
        if (_completion.GetStatus(token) == ValueTaskSourceStatus.Pending)
        {
            throw new InvalidOperationException("The RabbitMQ stream publish has not completed.");
        }

        // Waits for a running cancellation callback, so it cannot observe a reused operation.
        _cancellation.Dispose();
        _cancellation = default;

        try
        {
            _completion.GetResult(token);
        }
        finally
        {
            Release();
        }
    }

    private void Release()
    {
        // An unconfirmed message can still be queued in the native client. Leave its storage to the garbage collector.
        if (Interlocked.Decrement(ref _holders) != 0 || !_confirmed)
        {
            return;
        }

        if (_body.Length > MaxRetainedBody)
        {
            ArrayPool<byte>.Shared.Return(_body);
            _body = [];
        }

        _applicationProperties.Clear();
        ResetProperties(_properties);
        RoutingKey = "";
        _duration = default;
        _context = null;
        _confirmed = false;
        _completed = 0;
        _completion.Reset();
        _producer.Return(this);
    }

    private static void ResetProperties(Properties properties)
    {
        properties.MessageId = null;
        properties.UserId = null;
        properties.To = null;
        properties.Subject = null;
        properties.ReplyTo = null;
        properties.CorrelationId = null;
        properties.ContentType = null;
        properties.ContentEncoding = null;
        properties.AbsoluteExpiryTime = default;
        properties.CreationTime = default;
        properties.GroupId = null;
        properties.GroupSequence = 0;
        properties.ReplyToGroupId = null;
    }

    public ValueTaskSourceStatus GetStatus(short token)
    {
        return _completion.GetStatus(token);
    }

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        _completion.OnCompleted(continuation, state, token, flags);
    }
}
