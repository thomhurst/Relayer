using System.Buffers;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using Relayer.Transports;

namespace Relayer.RabbitMQ.Streams;

// One declared destination and its reliable native producer, which owns batching, in-flight limits,
// confirmations, partition routing and reconnection.
internal sealed partial class RabbitMqStreamProducer
{
    internal const int PublishWindow = 100;
    internal const string HeaderPrefix = "cloudEvents:";
    private static readonly HeaderNames s_names = new(HeaderPrefix);
    // Covers the native default of 1000 in-flight messages. A slot scan would slow down with that many in flight.
    private const int MaxIdleOperations = 1024;
    private readonly ConcurrentQueue<RabbitMqStreamSendOperation> _idle = new();
    private readonly Func<ProducerConfig, ProducerConfig>? _configure;
    private readonly ILogger<Producer>? _logger;
    private Producer? _native;
    private bool _isSuperStream;
    private Task? _closing;
    private long _pending;
    private TaskCompletionSource? _drained;

    internal RabbitMqStreamProducer(string destination, MessagingEndpoint endpoint, MessageTracing tracing,
        Func<ProducerConfig, ProducerConfig>? configure, ILogger<Producer>? logger)
    {
        Destination = destination;
        _configure = configure;
        _logger = logger;
        Tracing = new(tracing, endpoint, SendCoreAsync, SendBatchCoreAsync, headerNames: s_names);
    }

    internal string Destination
    {
        get;
    }

    /// <summary>The streams that a send can reach, as of the last open.</summary>
    internal string[] Partitions
    {
        get; private set;
    } = [];

    internal bool IsOpen => Volatile.Read(ref _native) is not null;

    internal SendTracing Tracing
    {
        get;
    }

    internal async Task OpenAsync(StreamSystem system, RabbitMqStreamEndpoint endpoint)
    {
        var baseline = new ProducerConfig(system, Destination)
        {
            ConfirmationHandler = Confirm,
            SuperStreamConfig = endpoint.IsSuperStream ? new SuperStreamConfig { Routing = GetRoutingKey } : null,
        };
        var config = baseline;

        if (_configure is not null)
        {
            config = _configure(baseline) ?? throw Invalid("ConfigureProducer must return a configuration.");

            if (!ReferenceEquals(config.StreamSystem, system) || config.Stream != Destination || config.ConfirmationHandler != baseline.ConfirmationHandler)
            {
                throw Invalid("ConfigureProducer must keep the supplied stream and ConfirmationHandler. Use 'config with { ... }'.");
            }

            if (config.SuperStreamConfig is { Enabled: true } != endpoint.IsSuperStream)
            {
                throw Invalid("ConfigureProducer must keep SuperStreamConfig enabled for a super stream and unset for a stream.");
            }
        }

        _isSuperStream = endpoint.IsSuperStream;
        Partitions = endpoint.Partitions;
        _drained = null;
        _native = await RabbitMqStreamEndpoint.CreateDetachedAsync(() => Producer.Create(config, _logger)).ConfigureAwait(false);

        InvalidOperationException Invalid(string reason)
        {
            return new($"RabbitMQ stream destination '{Destination}': {reason}");
        }
    }

    private static string GetRoutingKey(Message message)
    {
        return ((RabbitMqStreamMessage)message).RoutingKey;
    }

    private static Task Confirm(MessagesConfirmation confirmation)
    {
        foreach (var message in confirmation.Messages)
        {
            ((RabbitMqStreamMessage)message).Operation.Confirm(confirmation.Status);
        }

        return Task.CompletedTask;
    }

    private ValueTask SendCoreAsync(OutgoingMessage message, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();

        if (message.DeliverAt is not null || message.IsTombstone)
        {
            throw new NotSupportedException("RabbitMQ Streams has no scheduled sends or tombstones. Use the durable outbox for scheduling.");
        }

        // Count the send before reading the producer, so a close either waits for it or rejects it.
        Interlocked.Increment(ref _pending);

        try
        {
            var native = Volatile.Read(ref _native) ??
                throw new InvalidOperationException($"Start the RabbitMQ Streams transport before sending to '{Destination}'.");
            var operation = _idle.TryDequeue(out var idle) ? idle : new(this);
            var prepared = operation.Prepare(message, s_names, _isSuperStream);
            Tracing.RecordNativeSend();
            return operation.Start(native, prepared, Tracing.StartNativeSend(), token);
        }
        catch
        {
            Complete();
            throw;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendBatchCoreAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token)
    {
        if (messages.IsEmpty)
        {
            return;
        }

        var pending = ArrayPool<ValueTask>.Shared.Rent(Math.Min(messages.Length, PublishWindow));

        try
        {
            while (!messages.IsEmpty)
            {
                var size = Math.Min(messages.Length, PublishWindow);
                var started = 0;
                Exception? failure = null;

                try
                {
                    // The native producer aggregates consecutive sends into publish frames and preserves their order.
                    for (; started < size; started++)
                    {
                        pending[started] = SendCoreAsync(messages.Span[started], token);
                    }
                }
                catch (Exception error)
                {
                    failure = error;
                }

                for (var i = 0; i < started; i++)
                {
                    try
                    {
                        await pending[i].ConfigureAwait(false);
                    }
                    catch (Exception error)
                    {
                        failure ??= error;
                    }
                }

                if (failure is not null)
                {
                    ExceptionDispatchInfo.Capture(failure).Throw();
                }

                messages = messages[size..];
            }
        }
        finally
        {
            ArrayPool<ValueTask>.Shared.Return(pending, clearArray: true);
        }
    }

    internal void Complete()
    {
        if (Interlocked.Decrement(ref _pending) == 0)
        {
            Volatile.Read(ref _drained)?.TrySetResult();
        }
    }

    internal void Return(RabbitMqStreamSendOperation operation)
    {
        if (_idle.Count < MaxIdleOperations)
        {
            _idle.Enqueue(operation);
        }
    }

    // Returns the native close, which can outlast the token while the client reconnects.
    internal async Task<Task> CloseAsync(CancellationToken token)
    {
        if (Interlocked.Exchange(ref _native, null) is not { } native)
        {
            return _closing ?? Task.CompletedTask;
        }

        var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Interlocked.Exchange(ref _drained, drained);

        if (Interlocked.Read(ref _pending) == 0)
        {
            drained.TrySetResult();
        }

        try
        {
            await drained.Task.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Closing the native producer fails the remaining sends as unconfirmed.
        }

        return _closing = CloseNativeAsync(native);
    }

    // Never faults: every send has completed, so a connection that fails to close must not fail the shutdown.
    private async Task CloseNativeAsync(Producer native)
    {
        try
        {
            await Task.Run(native.Close, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            if (_logger is not null)
            {
                CloseFailed(_logger, error, Destination);
            }
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The RabbitMQ Streams producer for {Destination} did not close its connection cleanly.")]
    private static partial void CloseFailed(ILogger logger, Exception exception, string destination);
}
