using System.Diagnostics;
using System.Runtime.CompilerServices;
using Amazon.SQS;
using Amazon.SQS.Model;
using Relayer.Transports;

namespace Relayer.AmazonSqs;

internal sealed class SqsSettlement(MessageTracing tracing, MessagingEndpoint endpoint)
{
    internal const int MaxVisibilitySeconds = 43_200;

    private readonly MessageOperationTracing _delete = new(tracing, endpoint, MessagingOperation.Settle, "delete");
    private readonly MessageOperationTracing _visibility = new(tracing, endpoint, MessagingOperation.Settle, "change_visibility");

    private readonly EndpointTelemetry? _visibilityMetrics = CreateMetrics(tracing, endpoint, "change_visibility");

    internal EndpointTelemetry? DeleteMetrics
    {
        get;
    } = CreateMetrics(tracing, endpoint, "delete");

    private static EndpointTelemetry? CreateMetrics(MessageTracing tracing, MessagingEndpoint endpoint, string operation)
    {
        return tracing.Instrumentation?.CreateEndpoint(new()
        {
            System = endpoint.System,
            Destination = endpoint.Destination,
            OperationName = operation,
            ServerAddress = endpoint.ServerAddress,
            ServerPort = endpoint.ServerPort
        });
    }

    internal ValueTask SettleAsync(MessageContext context)
    {
        var native = context.Features.GetRequired<NativeMessage<SqsDelivery>>();
        return SettleAsync(native.Message, native.Disposition, context.CancellationToken);
    }

    internal ValueTask SettleAsync(SqsDelivery delivery, Disposition disposition, CancellationToken token)
    {
        if (disposition.Kind == DispositionKind.Complete && delivery.BatchSlot is { } batch)
        {
            var parent = Activity.Current;
            var activity = _delete.Start();

            if (activity is { IsAllDataRequested: true })
            {
                SqsMessageBinding.EnrichActivity(activity, delivery);
            }

            Activity.Current = parent;
            return batch.DeleteAsync(activity);
        }

        return SettleSingleAsync(delivery, disposition, token);
    }

    // The settlement callback of a batch handler's pipeline.
    internal ValueTask SettleBatchItemAsync(MessageContext context)
    {
        var native = context.Features.GetRequired<NativeMessage<SqsDelivery>>();
        return native.Message.HandlerBatch!.SettleAsync(this, native.Message, native.Disposition, context.CancellationToken);
    }

    // One native request has one span and one duration. The batch keeps each entry's error.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask DeleteBatchAsync(SqsHandlerBatch batch, IAmazonSQS client, DeleteMessageBatchRequest request, CancellationToken token)
    {
        using var activity = _delete.Start(new()
        {
            BatchCount = request.Entries.Count
        });
        activity?.SetTag("aws.sqs.queue.url", request.QueueUrl);
        var started = DeleteMetrics is { DurationEnabled: true } ? Stopwatch.GetTimestamp() : 0;
        DeleteMessageBatchResponse? deleted = null;
        Exception? failure = null;

        try
        {
            deleted = await client.DeleteMessageBatchAsync(request, token).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            failure = error;
        }

        TimeSpan? duration = started == 0 ? null : Stopwatch.GetElapsedTime(started);
        var failed = batch.ReadDeleteResults(deleted, failure);
        activity?.SetTag("aws.request_id", deleted?.ResponseMetadata?.RequestId ?? (failure as AmazonSQSException)?.RequestId);

        if (failed)
        {
            MessageOperationTracing.Fail(activity, (failure as AmazonSQSException)?.ErrorCode ?? "_OTHER");
        }

        if (duration is { } elapsed)
        {
            DeleteMetrics!.RecordDuration(elapsed, failed);
        }

        // An aborted drain is not a settlement failure.
        token.ThrowIfCancellationRequested();
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SettleSingleAsync(SqsDelivery delivery, Disposition disposition, CancellationToken token)
    {
        if (disposition.Kind == DispositionKind.SettledByHandler)
        {
            return;
        }

        if (disposition.Kind is not (DispositionKind.Complete or DispositionKind.Redeliver))
        {
            throw new NotSupportedException("SQS cannot dead-letter a specific message with metadata. Configure Failure.DeadLetterEndpoint to copy durably before deletion.");
        }

        var delete = disposition.Kind == DispositionKind.Complete;
        using var activity = (delete ? _delete : _visibility).Start();

        if (activity is { IsAllDataRequested: true })
        {
            SqsMessageBinding.EnrichActivity(activity, delivery);
        }

        var metrics = delete ? DeleteMetrics : _visibilityMetrics;
        long started = 0;
        var failed = true;

        try
        {
            if (!delete)
            {
                delivery.Visibility.VisibilityTimeout = VisibilitySeconds(delivery, disposition.Delay);
            }

            started = metrics is { DurationEnabled: true } ? Stopwatch.GetTimestamp() : 0;

            if (delete)
            {
                var response = await delivery.Client.DeleteMessageAsync(delivery.Delete, token).ConfigureAwait(false);
                activity?.SetTag("aws.request_id", response.ResponseMetadata?.RequestId);
            }
            else
            {
                var response = await delivery.Client.ChangeMessageVisibilityAsync(delivery.Visibility, token).ConfigureAwait(false);
                activity?.SetTag("aws.request_id", response.ResponseMetadata?.RequestId);
            }

            failed = false;
        }
        catch (AmazonSQSException error)
        {
            activity?.SetTag("aws.request_id", error.RequestId);
            MessageOperationTracing.Fail(activity, error.ErrorCode ?? "_OTHER");
            throw;
        }
        catch
        {
            MessageOperationTracing.Fail(activity, "_OTHER");
            throw;
        }
        finally
        {
            if (started != 0)
            {
                metrics!.RecordDuration(Stopwatch.GetElapsedTime(started), failed);
            }
        }
    }

    internal static int VisibilitySeconds(SqsDelivery delivery, TimeSpan delay)
    {
        if (delay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(delay));
        }

        var seconds = checked((int)Math.Ceiling(delay.TotalSeconds));
        // SQS measures the ceiling from the original ReceiveMessage request, not a visibility change.
        var remaining = TimeSpan.FromSeconds(MaxVisibilitySeconds) - delivery.Time.GetElapsedTime(delivery.ReceivedAt);

        if (seconds > MaxVisibilitySeconds || TimeSpan.FromSeconds(seconds) >= remaining)
        {
            throw new InvalidOperationException("SQS visibility redelivery exceeds the remaining twelve-hour receive deadline. Use a shorter delay or durable outbox scheduling.");
        }

        return seconds;
    }
}
