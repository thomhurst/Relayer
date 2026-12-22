using System.Data;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox.MySql;

/// <summary>Configures an atomic MySQL consumer unit of work.</summary>
public static class MySqlConsumerExtensions
{
    /// <summary>Commits business writes, inbox identity and outgoing messages before settlement.</summary>
    /// <remarks>
    /// Register AddRelayerMySqlOutbox and add this boundary before other middleware. The data source
    /// remains application-owned. Use the scoped MySqlOutbox.CurrentTransaction.Connection for business
    /// commands; handlers must not complete the transaction. Inbox deduplication is opt-in.
    /// Consumer identities are stable UTF-8 strings of at most 768 bytes. On a batch consumer, one transaction surrounds
    /// each handler call, and the boundary must be the only middleware. When one message of a batch fails, the whole batch
    /// rolls back and every message in it follows the failure policy.
    /// </remarks>
    public static ConsumePipelineBuilder MySql(this ConsumePipelineBuilder builder, MySqlDataSource dataSource,
        string consumer, bool inbox = false, IsolationLevel isolationLevel = IsolationLevel.Unspecified)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(dataSource);
        var identity = MySqlInbox.EncodeConsumer(consumer);

        return builder.Use(services =>
        {
            _ = services.GetRequiredService<MySqlOutbox>();
            return new MySqlConsumer(dataSource, consumer, identity, inbox, isolationLevel,
                services.GetRequiredService<RelayerInstrumentation>());
        });
    }
}

internal sealed class MySqlConsumer(MySqlDataSource dataSource, string consumer, byte[] identity, bool inbox,
    IsolationLevel isolationLevel, RelayerInstrumentation instrumentation) : IConsumeTransactionMiddleware, IConsumeInbox, IConsumeBatchTransaction
{
    private readonly SlotPool<MySqlInboxBatch>? _batches = inbox ? new() : null;
    private readonly MySqlTransactionCheck _check = new();

    public bool Inbox => inbox;

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
    {
        var id = inbox ? InboxBatch.ParseMessageId(context.MessageId) : default;
        var cancellation = context.CancellationToken;
        var outbox = context.Services.GetRequiredService<MySqlOutbox>();
        await using var transaction = (MySqlOutboxTransaction)await outbox.BeginTransactionAsync(dataSource, isolationLevel, cancellation).ConfigureAwait(false);
        transaction.ConsumerOwned = true;

        if (inbox && !await outbox.TryInsertInboxAsync(transaction, identity, id, cancellation).ConfigureAwait(false))
        {
            RequestCompletion(context);
            await transaction.CommitConsumerAsync(null, cancellation).ConfigureAwait(false);
            instrumentation.RecordInboxDuplicate(consumer);
            return;
        }

        await next(context).ConfigureAwait(false);

        EnsureOwned(outbox, transaction);
        cancellation.ThrowIfCancellationRequested();

        if (context.Features.Get<ISettlementFeature>()?.RequestedDisposition is { Kind: not DispositionKind.Complete })
        {
            return; // Native disposal rolls back before ordinary failure handling and settlement.
        }

        RequestCompletion(context);
        await transaction.CommitConsumerAsync(_check, cancellation).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    async ValueTask IConsumeBatchTransaction.InvokeBatchAsync(ConsumeBatchAttempt attempt)
    {
        var records = inbox ? _batches!.TryRent() ?? new(identity) : null;

        try
        {
            if (records is not null && !records.Read(attempt))
            {
                return;
            }

            var cancellation = attempt.CancellationToken;
            var outbox = attempt.Services.GetRequiredService<MySqlOutbox>();
            await using var transaction = (MySqlOutboxTransaction)await outbox.BeginTransactionAsync(dataSource, isolationLevel, cancellation).ConfigureAwait(false);
            transaction.ConsumerOwned = true;
            var repeats = 0;

            if (records is not null)
            {
                await outbox.InsertInboxBatchAsync(transaction, records, cancellation).ConfigureAwait(false);
                (var handled, repeats) = records.ExcludeDuplicates(attempt);

                if (handled != 0)
                {
                    // These complete even if this transaction rolls back, so a retry does not count them again.
                    instrumentation.RecordInboxDuplicates(consumer, handled);
                }
            }

            if (!await attempt.DispatchAsync().ConfigureAwait(false))
            {
                return; // Native disposal rolls back before failure handling.
            }

            EnsureOwned(outbox, transaction);
            cancellation.ThrowIfCancellationRequested();
            await transaction.CommitConsumerAsync(_check, cancellation).ConfigureAwait(false);

            if (repeats != 0)
            {
                instrumentation.RecordInboxDuplicates(consumer, repeats);
            }
        }
        finally
        {
            if (records is not null)
            {
                records.Clear();
                _batches!.TryReturn(records);
            }
        }
    }

    private static void EnsureOwned(MySqlOutbox outbox, MySqlOutboxTransaction transaction)
    {
        if (!ReferenceEquals(outbox.CurrentTransaction, transaction))
        {
            throw new InvalidOperationException("The handler disposed the MySQL consumer transaction. Let Relayer own its lifecycle.");
        }
    }

    private static void RequestCompletion(MessageContext context)
    {
        if (context.Features.Get<ISettlementFeature>() is { RequestedDisposition: null } settlement)
        {
            settlement.Complete();
        }
    }
}
