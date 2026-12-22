using System.Diagnostics;
using Google.Cloud.PubSub.V1;
using Relayer.Transports;

namespace Relayer.GooglePubSub;

internal sealed partial class GooglePubSubConsumer(Func<SubscriberClient> create, MessageTracing tracing, string topic, IGooglePubSubClients clients, string? subscription = null) : IAsyncDisposable
{
    private static readonly Task<SubscriberClient.Reply> s_ack = Task.FromResult(SubscriberClient.Reply.Ack);
    private static readonly Task<SubscriberClient.Reply> s_nack = Task.FromResult(SubscriberClient.Reply.Nack);
    // Running handlers finish unless the caller's token cancels the stop. The client also limits a stop to this time.
    // Its default, MaxTotalAckExtension, cancels handlers at once when it is 30 seconds or less.
    private static readonly SubscriberClient.ShutdownOptions s_drain = new()
    {
        Mode = SubscriberClient.ShutdownMode.WaitForProcessing,
        Timeout = TimeSpan.FromMilliseconds(int.MaxValue),
    };
    private readonly MessageOperationTracing _ack = new(tracing, new() { System = "gcp_pubsub", Destination = topic, Subscription = subscription }, MessagingOperation.Settle, "ack");
    private readonly MessageOperationTracing _nack = new(tracing, new() { System = "gcp_pubsub", Destination = topic, Subscription = subscription }, MessagingOperation.Settle, "nack");
    private readonly Lock _lifecycle = new();
    private SubscriberClient? _native;
    private Task? _shutdown;
    private CancellationToken _stopDeadline;
    private readonly GooglePubSubPool<GooglePubSubReply> _replies = new(static () => new());

    internal Func<GooglePubSubDelivery, CancellationToken, ValueTask<Disposition>> Receive
    {
        get; set;
    } = null!;

    internal Task Completion
    {
        get; private set;
    } = Task.CompletedTask;

    internal void Start()
    {
        lock (_lifecycle)
        {
            if (_native is not null || _shutdown is { IsCompleted: false } || !Completion.IsCompleted)
            {
                throw new InvalidOperationException("Pub/Sub subscriber is already running or shutting down.");
            }

            if (Completion.IsFaulted || Completion.IsCanceled || _shutdown is { IsCompletedSuccessfully: false })
            {
                throw new InvalidOperationException("Recreate the application host after a failed Pub/Sub subscriber.");
            }

            _shutdown = null;
            _stopping = false;

            if (_circuit is null)
            {
                Completion = StartSubscriber();
                return;
            }

            _abort = new();
            // A consumer that stopped while its circuit was open stays paused until the break ends.
            _subscriberStopped = _circuit.State == 1;
            Completion = RunCircuitAsync(_subscriberStopped ? Task.CompletedTask : StartSubscriber());
        }
    }

    private Task StartSubscriber()
    {
        _probing = CreateProbe is not null && _circuit is { State: not 0 };
        _native = _probing ? CreateProbe!() : create();
        _subscriberStopped = false;
        Volatile.Write(ref _rejecting, false);

        if (ExecutionContext.IsFlowSuppressed())
        {
            return StartNative(_native);
        }

        using (ExecutionContext.SuppressFlow())
        {
            return StartNative(_native);
        }
    }

    private Task StartNative(SubscriberClient native)
    {
        return _receiveBatch is null ? native.StartAsync(HandleAsync) : StartBatches(native);
    }

    private Task<SubscriberClient.Reply> HandleAsync(PubsubMessage message, CancellationToken token)
    {
        if (Volatile.Read(ref _rejecting))
        {
            return s_nack;
        }

        var reply = _replies.Rent();
        var asynchronous = false;

        try
        {
            if (_active is { } active)
            {
                reply.HealthSlot = ReceiveHealth.Activate(active, _healthClock);
            }

            var operation = Receive(new(message, _native!)
            {
                Reply = reply,
                Clients = clients
            }, token);

            if (!operation.IsCompletedSuccessfully)
            {
                asynchronous = true;
                return AwaitAsync(operation, reply);
            }

            var disposition = operation.GetAwaiter().GetResult();
            return (reply.Value ?? Resolve(disposition)) == SubscriberClient.Reply.Ack ? s_ack : s_nack;
        }
        finally
        {
            if (!asynchronous)
            {
                Return(reply);
            }
        }
    }

    private async Task<SubscriberClient.Reply> AwaitAsync(ValueTask<Disposition> operation, GooglePubSubReply reply)
    {
        try
        {
            var disposition = await operation.ConfigureAwait(false);
            return reply.Value ?? Resolve(disposition);
        }
        finally
        {
            Return(reply);
        }
    }

    private void Return(GooglePubSubReply reply)
    {
        if (reply.HealthSlot >= 0)
        {
            Volatile.Write(ref _active![reply.HealthSlot], 0);
            reply.HealthSlot = -1;
        }

        reply.Value = null;
        _replies.Return(reply);

        // Another handler may have opened the circuit without having stopped the subscriber yet. Stop it before this message can return.
        if (_circuit is { State: 1 })
        {
            StopSubscriber(reject: true);
        }
    }

    internal ValueTask SettleContextAsync(MessageContext context)
    {
        var feature = context.Features.GetRequired<NativeMessage<GooglePubSubDelivery>>();
        var result = SettleAsync(feature.Message, feature.Disposition, context.CancellationToken);
        feature.Disposition = Disposition.SettledByHandler;
        return result;
    }

    internal ValueTask SettleAsync(GooglePubSubDelivery delivery, Disposition disposition, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var reply = Resolve(disposition);

        if (delivery.Reply is null)
        {
            throw new InvalidOperationException("Settlement requires an active Pub/Sub callback.");
        }

        if (delivery.Reply.Value is not null)
        {
            throw new InvalidOperationException("This Pub/Sub callback already has a settlement decision.");
        }
        // The native callback Reply queues acknowledgement; it does not confirm a broker RPC.
        using var activity = (reply == SubscriberClient.Reply.Ack ? _ack : _nack).Start();
        delivery.Reply.Value = reply;
        return default;
    }

    internal static SubscriberClient.Reply Resolve(Disposition disposition)
    {
        return disposition.Kind switch
        {
            DispositionKind.Complete or DispositionKind.SettledByHandler => SubscriberClient.Reply.Ack,
            DispositionKind.Redeliver when disposition.Delay == TimeSpan.Zero && disposition.Headers.IsEmpty => SubscriberClient.Reply.Nack,
            _ => throw new NotSupportedException("Pub/Sub callback settlement supports Ack or immediate Nack only. Persist failure copies before returning Ack; Nack cannot change attributes."),
        };
    }

    internal Task StopAsync(CancellationToken token)
    {
        lock (_lifecycle)
        {
            // Native cancellation signals the handler. Bound the caller's wait independently.
            return GetOrStartShutdown(token).WaitAsync(token);
        }
    }

    private Task GetOrStartShutdown(CancellationToken? stopDeadline)
    {
        if (_shutdown is not null)
        {
            return _shutdown;
        }

        // A paused consumer that was restarted has no subscriber yet.
        if (_native is null && Completion.IsCompleted)
        {
            return Task.CompletedTask;
        }

        _stopping = true;
        _stopDeadline = stopDeadline.GetValueOrDefault();
        _shutdown = ShutdownAsync(_native, stopDeadline);
        return _shutdown;
    }

    private async Task ShutdownAsync(SubscriberClient? native, CancellationToken? stopDeadline)
    {
        try
        {
            using var pauseLimit = _circuit is null ? default : LimitPause(stopDeadline);

            // The SDK's StopAsync and DisposeAsync both return the subscriber's shutdown completion.
            if (native is not null)
            {
                Task stopped;

                try
                {
                    stopped = stopDeadline is { } token ? native.StopAsync(s_drain, token) : native.DisposeAsync().AsTask();
                }
                finally
                {
                    // Only after the client stops pulling, so that returned messages do not come back to this subscriber.
                    _batches?.Stop();
                }

                await stopped.ConfigureAwait(false);
            }

            if (_circuit is not null)
            {
                SignalCircuit();
                await Completion.ConfigureAwait(false);
            }
            else if (_batches is not null)
            {
                await Completion.ConfigureAwait(false);
            }
        }
        catch when (!Completion.IsCompleted)
        {
            // The SDK can invoke cancellation callbacks before returning its shutdown task.
            // Keep the subscriber alive until those callbacks and native shutdown finish.
            await Task.WhenAny(Completion).ConfigureAwait(false);
            throw;
        }
        finally
        {
            lock (_lifecycle)
            {
                _native = null;
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        Task shutdown;
        CancellationToken stopDeadline;

        lock (_lifecycle)
        {
            shutdown = GetOrStartShutdown(null);
            stopDeadline = _stopDeadline;
        }

        try
        {
            await shutdown.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopDeadline.IsCancellationRequested &&
            (Completion.IsCanceled || Completion.Exception?.InnerExceptions.All(static error => error is OperationCanceledException) == true))
        {
            // The SDK can report a hard stop as a canceled task or as cancellation exceptions from its channels.
        }
        finally
        {
            _circuit?.Dispose();
        }
    }
}
