using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox.EntityFrameworkCore;

internal sealed class EntityFrameworkCoreConsumer<TContext>(string consumer, bool inbox, bool outbox,
    OutboxConfiguration configuration, RelayerInstrumentation instrumentation, IsolationLevel? isolationLevel = null,
    bool scopedValidation = false, bool explicitOptions = false, bool requireOutbox = false,
    string? batchRejection = null) : IConsumeTransactionMiddleware, IConsumeInbox, IConsumeBatchTransaction where TContext : DbContext
{
    private readonly IsolationLevel _isolationLevel = isolationLevel ?? configuration.DefaultIsolationLevel;

    // Delivery scopes can replace the configuration. Only the consumer owns reusable commands.
    private readonly SlotPool<DbCommand>? _inboxCommands = inbox || scopedValidation ? new() : null;
    private readonly SlotPool<InboxBatch>? _batches = inbox && batchRejection is null ? new() : null;

    public string? BatchRejection => batchRejection;

    internal bool ScopedValidation => scopedValidation;

    // A tenant-scoped boundary enables the inbox in the delivery scope when the selected context has
    // AddRelayerOutbox, so composition cannot rule one out.
    public bool Inbox => inbox || scopedValidation;

    internal EntityFrameworkCoreConsumerSettings Resolve(DbContext db)
    {
        return scopedValidation
                ? OutboxConfiguration.ValidateConsumer(db, inbox, configuration, explicitOptions, requireOutbox)
                : new(inbox, outbox, configuration);
    }

    public ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
    {
        var db = context.Services.GetRequiredService<TContext>();
        return InvokeAsync(context, next, db, Resolve(db));
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next, TContext db,
        EntityFrameworkCoreConsumerSettings settings, EntityFrameworkCoreConsumeOperation? operation = null)
    {
        var cancellation = context.CancellationToken;
        var messageId = settings.Inbox ? InboxBatch.ParseMessageId(context.MessageId) : default;
        RequireNoTransaction(db);
        var transaction = await db.Database.BeginTransactionAsync(_isolationLevel, cancellation).ConfigureAwait(false);
        InboxCommitVerification? verification = null;

        try
        {
            if (settings.Inbox)
            {
                var current = InboxConfiguration(context.Services, db, settings);
                // The native provider insert waits on the unique key for overlapping transactions.
                var insert = await current.InsertInboxAsync(_inboxCommands!, db.Database.GetDbConnection(), transaction.GetDbTransaction(),
                    consumer, messageId, operation is not null, cancellation).ConfigureAwait(false);

                if (!insert.Inserted)
                {
                    RequestCompletion(context);
                    await transaction.CommitAsync(cancellation).ConfigureAwait(false);
                    instrumentation.RecordInboxDuplicate(consumer);
                    return;
                }

                if (operation is not null)
                {
                    verification = new(current, messageId, insert.Marker);
                }
            }

            await next(context).ConfigureAwait(false);

            RequireOwned(db, transaction);
            var disposition = context.Features.Get<ISettlementFeature>()?.RequestedDisposition;

            if (disposition is { Kind: not DispositionKind.Complete })
            {
                await transaction.RollbackAsync(cancellation).ConfigureAwait(false);
            }
            else
            {
                RequestCompletion(context);

                if (operation is not null)
                {
                    operation.CommitVerification = verification;
                }

                await PrepareCommitAsync(context.Services, settings, transaction, cancellation).ConfigureAwait(false);
                await transaction.CommitAsync(cancellation).ConfigureAwait(false);
            }
        }
        finally
        {
            // Disposal rolls back on every exception and cancellation path before failure handling runs.
            await transaction.DisposeAsync().ConfigureAwait(false);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask InvokeBatchAsync(ConsumeBatchAttempt attempt)
    {
        var records = _batches is null ? null : _batches.TryRent() ?? configuration.CreateInboxBatch(consumer);

        try
        {
            if (records is not null && !records.Read(attempt))
            {
                return;
            }

            var cancellation = attempt.CancellationToken;
            var db = attempt.Services.GetRequiredService<TContext>();
            RequireNoTransaction(db);
            var settings = Resolve(db);
            // Disposal rolls back on every path that does not commit, before failure handling runs.
            var transaction = await db.Database.BeginTransactionAsync(_isolationLevel, cancellation).ConfigureAwait(false);
            await using var ownership = transaction.ConfigureAwait(false);
            var repeats = 0;

            if (records is not null)
            {
                await InboxConfiguration(attempt.Services, db, settings)
                    .InsertInboxBatchAsync(records, transaction.GetDbTransaction(), cancellation).ConfigureAwait(false);
                (var handled, repeats) = records.ExcludeDuplicates(attempt);

                if (handled != 0)
                {
                    // These complete even if this transaction rolls back, so a retry does not count them again.
                    instrumentation.RecordInboxDuplicates(consumer, handled);
                }
            }

            if (!await attempt.DispatchAsync().ConfigureAwait(false))
            {
                return;
            }

            RequireOwned(db, transaction);
            cancellation.ThrowIfCancellationRequested();
            await PrepareCommitAsync(attempt.Services, settings, transaction, cancellation).ConfigureAwait(false);
            await transaction.CommitAsync(cancellation).ConfigureAwait(false);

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

    private static void RequireNoTransaction(TContext db)
    {
        if (db.Database.CurrentTransaction is not null || System.Transactions.Transaction.Current is not null)
        {
            throw new InvalidOperationException("The EF Core consumer must own its transaction. Do not nest database consumer middleware or use an ambient transaction.");
        }
    }

    private static void RequireOwned(TContext db, IDbContextTransaction transaction)
    {
        if (!ReferenceEquals(db.Database.CurrentTransaction, transaction))
        {
            throw new InvalidOperationException("The handler ended or replaced the consumer transaction. Save changes in the handler and let Relayer commit.");
        }
    }

    // An outbox context can bind reloaded options in a new scope. Its interceptor has registered
    // the exact configuration with this transaction; never write the inbox to a different schema.
    private static OutboxConfiguration InboxConfiguration(IServiceProvider services, TContext db, EntityFrameworkCoreConsumerSettings settings)
    {
        return settings.Outbox ? services.GetRequiredService<EntityFrameworkCoreOutbox>().Get(db, settings.Configuration).Configuration : settings.Configuration;
    }

    private static ValueTask PrepareCommitAsync(IServiceProvider services, EntityFrameworkCoreConsumerSettings settings,
        IDbContextTransaction transaction, CancellationToken cancellationToken)
    {
        var native = transaction.GetDbTransaction();
        var hasMessages = settings.Outbox && services.GetRequiredService<EntityFrameworkCoreOutbox>().HasMessages(native);
        return settings.Configuration.PrepareConsumerCommitAsync(native, hasMessages, cancellationToken);
    }

    private static void RequestCompletion(MessageContext context)
    {
        // Fix the outcome before commit. Scope disposers cannot reject work that is already durable.
        if (context.Features.Get<ISettlementFeature>() is { RequestedDisposition: null } settlement)
        {
            settlement.Complete();
        }
    }
}
