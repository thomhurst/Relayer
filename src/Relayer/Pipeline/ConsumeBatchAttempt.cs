namespace Relayer.Pipeline;

// A transaction boundary that can also surround one batch handler call. BuildBatch accepts it as the only middleware.
internal interface IConsumeBatchTransaction
{
    // Returning normally means the transaction committed, unless DispatchAsync returned false.
    ValueTask InvokeBatchAsync(ConsumeBatchAttempt attempt);

    /// <summary>Why this boundary's configuration cannot surround a batch, or null. It fails startup.</summary>
    string? BatchRejection => null;
}

/// <summary>The readable messages of one batch attempt, before the handler receives them.</summary>
/// <remarks>Borrowed only until the boundary returns. Indexes stay stable until <see cref="DispatchAsync"/>.</remarks>
internal abstract class ConsumeBatchAttempt
{
    internal abstract int Count
    {
        get;
    }

    internal abstract IServiceProvider Services
    {
        get;
    }

    // Cancelled with the batch call or any of its deliveries.
    internal abstract CancellationToken CancellationToken
    {
        get;
    }

    internal abstract string GetMessageId(int index);

    /// <summary>Fails one message without the handler. The others continue.</summary>
    internal abstract void Fail(int index, Exception error);

    /// <summary>Completes a message that an earlier transaction handled, even if this one rolls back.</summary>
    internal abstract void CompleteHandled(int index);

    /// <summary>Completes a second copy of a message in this batch, only if this transaction commits.</summary>
    internal abstract void CompleteRepeat(int index);

    /// <summary>Calls the handler with the messages that are left, if any.</summary>
    /// <returns>False when a message failed or asked for another outcome, so the transaction must roll back.</returns>
    internal abstract ValueTask<bool> DispatchAsync();
}
