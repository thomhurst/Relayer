using System.Runtime.CompilerServices;

namespace Relayer;

internal sealed class RequestClient<TRequest, TResponse>(SendPipeline pipeline, RequestReplies<TRequest, TResponse> replies, TenantContext? tenant = null)
    : IRequestClient<TRequest, TResponse>
{
    private readonly SendRoute<TRequest> _route = pipeline.GetRoute<TRequest>();

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<TResponse> RequestAsync(TRequest request, TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        var clock = replies.Clock;

        if ((timeout < TimeSpan.FromMilliseconds(1) && (timeout <= TimeSpan.Zero || clock == TimeProvider.System))
            || timeout.TotalMilliseconds > uint.MaxValue - 1)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout),
                "A request requires a positive timeout of at most 4294967294 ms. TimeProvider.System requires at least 1 ms.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (_route.Options.EnvelopeMode != MessageEnvelopeMode.CloudEvents || _route.Options.TransactionRequirement == SendTransactionRequirement.Outbox)
        {
            throw new InvalidOperationException("Requests require CloudEvents and an immediate send route without an outbox transaction requirement.");
        }

        var pending = replies.Reserve();

        try
        {
            // CancelAfter uses the system clock. Only custom clocks need a separate timer when linking.
            using var deadline = clock != TimeProvider.System && cancellationToken.CanBeCanceled
                ? new CancellationTokenSource(timeout, clock) : null;
            using var cancellation = deadline is not null
                ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token)
                : cancellationToken.CanBeCanceled
                    ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
                    : new CancellationTokenSource(clock == TimeProvider.System ? SystemTimerDelay.RoundUp(timeout) : timeout, clock);

            if (clock == TimeProvider.System && cancellationToken.CanBeCanceled)
            {
                cancellation.CancelAfter(SystemTimerDelay.RoundUp(timeout));
            }

            try
            {
                // Do not wait on a handler's send buffer or an uncommitted outbox transaction.
                await _route.SendAsync(request, null, null, cancellation.Token, null,
                    new(new(replies.Destination), new(pending.Correlation)), tenant?.Id ?? default).ConfigureAwait(false);
                cancellation.Token.ThrowIfCancellationRequested();
                return await pending.Completion.Task.WaitAsync(cancellation.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException(cancellationToken);
            }
            catch (OperationCanceledException error) when (cancellation.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException("The request exceeded its timeout while sending or waiting for a reply.", error);
            }
        }
        finally
        {
            replies.Release(pending);
        }
    }
}
