using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using System.Threading.Tasks.Sources;
using RabbitMQ.Client;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

// Retain at most 256 idle operations, returned only after the caller consumes completion.
internal sealed class RabbitMqSendPool
{
    private readonly SlotPool<RabbitMqSendOperation> _operations = new(capacity: 256);

    internal RabbitMqSendOperation Rent()
    {
        return _operations.TryRent() ?? new(this);
    }

    internal void Return(RabbitMqSendOperation operation)
    {
        _operations.TryReturn(operation);
    }
}

internal sealed class RabbitMqSendOperation : IValueTaskSource
{
    private readonly RabbitMqSendPool? _pool;
    private readonly Action _continuation;
    private ManualResetValueTaskSourceCore<bool> _completion;
    private ConfiguredValueTaskAwaitable<RabbitMqPublisher>.ConfiguredValueTaskAwaiter _lease;
    private ConfiguredValueTaskAwaitable.ConfiguredValueTaskAwaiter _pending;
    private ExecutionContext? _context;
    private Channel<RabbitMqPublisher> _publishers = null!;
    private IConnection _connection = null!;
    private RabbitMqNativeTransport _transport = null!;
    private RabbitMqSendEndpoint _endpoint = null!;
    private RabbitMqPublisher? _publisher;
    private OutgoingMessage _message;
    private ReadOnlyMemory<OutgoingMessage> _batch;
    private int _batchIndex;
    private Exception? _batchError;
    private ConfiguredValueTaskAwaitable.ConfiguredValueTaskAwaiter[] _batchSends = [];
    private int _batchCount;
    private bool _borrowed;
    private bool _traceBatchMessages;
    private CancellationToken _token;
    private long _started;
    private Stage _stage;
    private int _consumed;

    private enum Stage
    {
        Lease,
        Recover,
        Publish,
        BatchLease,
        BatchRecover,
        BatchDrain
    }

    internal RabbitMqSendOperation(RabbitMqSendPool? pool = null)
    {
        _pool = pool;
        _continuation = Resume;
        _completion.Reset();
    }

    internal ValueTask Start(RabbitMqNativeTransport transport, RabbitMqSendEndpoint endpoint, OutgoingMessage message,
        IConnection connection, Channel<RabbitMqPublisher> publishers, CancellationToken token)
    {
        _consumed = 0;
        _borrowed = false;
        _transport = transport;
        _endpoint = endpoint;
        _message = message;
        _connection = connection;
        _publishers = publishers;
        _token = token;
        _stage = Stage.Lease;

        try
        {
            _lease = publishers.Reader.ReadAsync(token).ConfigureAwait(false).GetAwaiter();

            if (_lease.IsCompleted)
            {
                Advance();
            }
            else
            {
                _context = ExecutionContext.Capture();
                _lease.UnsafeOnCompleted(_continuation);
            }
        }
        catch (Exception error)
        {
            Finish(error);
        }

        return Completion();
    }

    internal ValueTask StartBorrowed(RabbitMqSendEndpoint endpoint,
        RabbitMqPublisher publisher, OutgoingMessage message, CancellationToken token)
    {
        _consumed = 0;
        _borrowed = true;
        _endpoint = endpoint;
        _publisher = publisher;
        _message = message;
        _token = token;
        _stage = Stage.Recover;
        _pending = ValueTask.CompletedTask.ConfigureAwait(false).GetAwaiter();
        Advance();
        return Completion();
    }

    private ValueTask Completion()
    {
        var version = _completion.Version;

        if (_completion.GetStatus(version) != ValueTaskSourceStatus.Succeeded)
        {
            return new(this, version);
        }

        Release();
        return ValueTask.CompletedTask;
    }

    internal ValueTask StartBatch(RabbitMqNativeTransport transport, ReadOnlyMemory<OutgoingMessage> messages,
        IConnection connection, Channel<RabbitMqPublisher> publishers, CancellationToken token, bool traceMessages)
    {
        _consumed = 0;
        _borrowed = false;
        _context = ExecutionContext.Capture();
        _transport = transport;
        _connection = connection;
        _publishers = publishers;
        _batch = messages;
        _batchIndex = 0;
        _batchCount = 0;
        _batchError = null;
        _traceBatchMessages = traceMessages;
        _token = token;
        _stage = Stage.BatchLease;

        try
        {
            _lease = publishers.Reader.ReadAsync(token).ConfigureAwait(false).GetAwaiter();

            if (_lease.IsCompleted)
            {
                Advance();
            }
            else
            {
                _lease.UnsafeOnCompleted(_continuation);
            }
        }
        catch (Exception error)
        {
            Finish(error);
        }

        return new(this, _completion.Version);
    }

    private void Resume()
    {
        if (_context is null)
        {
            Advance();
        }
        else
        {
            ExecutionContext.Run(_context, static state => ((RabbitMqSendOperation)state!).Advance(), this);
        }
    }

    private void Advance()
    {
        try
        {
            while (true)
            {
                switch (_stage)
                {
                    case Stage.BatchLease:
                        _publisher = _lease.GetResult();
                        _lease = default;
                        _stage = Stage.BatchRecover;
                        _pending = (_publisher.Channel.IsOpen ? ValueTask.CompletedTask :
                            _transport.ReplacePublisherChannelAsync(_publisher, _connection, _token)).ConfigureAwait(false).GetAwaiter();
                        if (!_pending.IsCompleted)
                        {
                            _pending.UnsafeOnCompleted(_continuation);
                            return;
                        }

                        break;
                    case Stage.BatchRecover:
                        _pending.GetResult();
                        _pending = default;
                        _batchSends = _publisher!.BatchSends(_batch.Length);
                        // RabbitMQ.Client 7.3.0 releases its publish semaphore before awaiting native confirms.
                        // Each slot owns its mutable properties until its native call completes. Native flow control
                        // can suspend before serialization, so reusing the leased publisher's properties is unsafe.
                        try
                        {
                            RabbitMqSendEndpoint? endpoint = null;

                            for (var i = 0; i < _batch.Length; i++)
                            {
                                _token.ThrowIfCancellationRequested();
                                var send = _transport.SendBatchItemAsync(_batch.Span[i], _publisher!.BatchSlot(i),
                                    ref endpoint, _token, _traceBatchMessages).ConfigureAwait(false).GetAwaiter();
                                _batchSends[_batchCount++] = send;
                            }
                        }
                        catch (Exception error)
                        {
                            _batchError = error;
                        }

                        _stage = Stage.BatchDrain;
                        break;
                    case Stage.BatchDrain:
                        while (_batchIndex < _batchCount)
                        {
                            ref var send = ref _batchSends[_batchIndex];

                            if (!send.IsCompleted)
                            {
                                send.UnsafeOnCompleted(_continuation);
                                return;
                            }

                            try
                            {
                                send.GetResult();
                            }
                            catch (Exception error)
                            {
                                _batchError ??= error;
                            }

                            send = default;
                            _batchIndex++;
                        }

                        Finish(_batchError);
                        return;
                    case Stage.Lease:
                        _publisher = _lease.GetResult();
                        _lease = default;
                        _stage = Stage.Recover;
                        _pending = (_publisher.Channel.IsOpen ? ValueTask.CompletedTask :
                            _transport.ReplacePublisherChannelAsync(_publisher, _connection, _token)).ConfigureAwait(false).GetAwaiter();
                        if (!_pending.IsCompleted)
                        {
                            _context ??= ExecutionContext.Capture();
                            _pending.UnsafeOnCompleted(_continuation);
                            return;
                        }

                        break;
                    case Stage.Recover:
                        _pending.GetResult();
                        _publisher!.Prepare(_message);
                        // Native configuration can outlast the deadline. Use one sample for headers and routing.
                        var delay = _endpoint.Delay(_message.DeliverAt);
                        _publisher.ApplyDelay(delay);
                        _token.ThrowIfCancellationRequested();

                        _endpoint.Telemetry?.RecordSent();
                        _started = Stopwatch.GetTimestamp();
                        _context = null;
                        _stage = Stage.Publish;
                        _pending = _publisher.Channel.BasicPublishAsync(delay > 0 ? _endpoint.DelayedExchange! : _endpoint.Exchange,
                            _endpoint.RoutingKey, mandatory: delay == 0, _publisher.Properties, _message.Body, _token)
                            .ConfigureAwait(false).GetAwaiter();
                        if (!_pending.IsCompleted)
                        {
                            _pending.UnsafeOnCompleted(_continuation);
                            return;
                        }

                        break;
                    case Stage.Publish:
                        _pending.GetResult();
                        Finish(null);
                        return;
                }
            }
        }
        catch (Exception error)
        {
            Finish(error);
        }
    }

    private void Finish(Exception? error)
    {
        if (_publisher is { } publisher)
        {
            try
            {
                if (_stage == Stage.Publish)
                {
                    _endpoint.Telemetry?.RecordDuration(Stopwatch.GetElapsedTime(_started), error is not null);
                }
            }
            catch (Exception telemetryError)
            {
                error ??= telemetryError;
            }
            finally
            {
                publisher.Clear();
                _publisher = null;

                if (!_borrowed)
                {
                    _publishers.Writer.TryWrite(publisher);
                }
            }
        }

        _message = default;
        _batch = default;
        _batchError = null;
        _batchSends = [];
        _pending = default;
        _lease = default;

        if (error is null)
        {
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
            throw new InvalidOperationException("The RabbitMQ send has not completed.");
        }

        if (Interlocked.Exchange(ref _consumed, 1) != 0)
        {
            throw new InvalidOperationException("Consume the RabbitMQ send ValueTask only once.");
        }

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
        _context = null;
        _transport = null!;
        _connection = null!;
        _publishers = null!;
        _endpoint = null!;
        _token = default;
        // Detach the caller's continuation and any exception before retaining this operation.
        _completion.Reset();
        _pool?.Return(this);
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
