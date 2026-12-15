using System.Diagnostics;
using System.Runtime.CompilerServices;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

internal sealed class RabbitMqSettlement(MessageTracing tracing, MessagingEndpoint endpoint)
{
    private readonly MessageOperationTracing _ack = new(tracing, endpoint, MessagingOperation.Settle, "ack");
    private readonly MessageOperationTracing _nack = new(tracing, endpoint, MessagingOperation.Settle, "nack");

    // Set by a consumer with a circuit breaker: delays a requeue until the broker stops sending to that consumer.
    internal Func<RabbitMqDelivery, Task>? BeforeRequeue
    {
        get; set;
    }

    internal ValueTask SettleAsync(MessageContext context)
    {
        var native = context.Features.GetRequired<NativeMessage<RabbitMqDelivery>>();
        var settlement = native.Message.Endpoint?.Settlement ?? this;
        var pending = native.Disposition.Kind == DispositionKind.Redeliver && settlement.BeforeRequeue is { } beforeRequeue
            ? settlement.RequeueAsync(beforeRequeue(native.Message), native.Message, native.Disposition, context.CancellationToken)
            : settlement.SettleAsync(native.Message, native.Disposition, context.CancellationToken);

        if (!pending.IsCompletedSuccessfully)
        {
            return MarkSettledAsync(native, pending);
        }

        pending.GetAwaiter().GetResult();
        native.Disposition = Disposition.SettledByHandler;
        return default;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask MarkSettledAsync(NativeMessage<RabbitMqDelivery> native, ValueTask pending)
    {
        await pending.ConfigureAwait(false);
        native.Disposition = Disposition.SettledByHandler;
    }

    private async ValueTask RequeueAsync(Task ready, RabbitMqDelivery delivery, Disposition disposition, CancellationToken token)
    {
        await ready.WaitAsync(token).ConfigureAwait(false);
        await SettleAsync(delivery, disposition, token).ConfigureAwait(false);
    }

    internal ValueTask SettleAsync(RabbitMqDelivery delivery, Disposition disposition, CancellationToken token)
    {
        if (disposition.Kind == DispositionKind.SettledByHandler)
        {
            return default;
        }

        if (disposition.Kind == DispositionKind.Redeliver && disposition.Delay != TimeSpan.Zero)
        {
            return ValueTask.FromException(new NotSupportedException("RabbitMQ nack can only requeue immediately. Use in-process retries or durable scheduled copies."));
        }

        var ack = disposition.Kind == DispositionKind.Complete;

        if (!ack && disposition.Kind is not (DispositionKind.Redeliver or DispositionKind.DeadLetter))
        {
            return ValueTask.FromException(new InvalidOperationException("Unknown RabbitMQ settlement disposition."));
        }

        var parent = Activity.Current;
        var activity = (ack ? _ack : _nack).Start();

        if (activity is null)
        {
            return SettleNativeAsync(delivery, disposition.Kind, token);
        }

        var pending = SettleTracedAsync(activity, delivery, disposition.Kind, token);
        // The async continuation owns the settlement activity. Restore the caller's context on suspension.
        Activity.Current = parent;
        return pending;
    }

    private static ValueTask SettleNativeAsync(RabbitMqDelivery delivery, DispositionKind kind, CancellationToken token)
    {
        return kind == DispositionKind.Complete
            ? delivery.Channel.BasicAckAsync(delivery.Message.DeliveryTag, false, token)
            : delivery.Channel.BasicNackAsync(delivery.Message.DeliveryTag, false, kind == DispositionKind.Redeliver, token);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask SettleTracedAsync(Activity activity, RabbitMqDelivery delivery,
        DispositionKind kind, CancellationToken token)
    {
        using var scope = activity;

        if (activity.IsAllDataRequested)
        {
            RabbitMqMessageBinding.EnrichActivity(activity, delivery);
        }

        try
        {
            await SettleNativeAsync(delivery, kind, token).ConfigureAwait(false);
        }
        catch
        {
            MessageOperationTracing.Fail(activity, "_OTHER");
            throw;
        }
    }
}
