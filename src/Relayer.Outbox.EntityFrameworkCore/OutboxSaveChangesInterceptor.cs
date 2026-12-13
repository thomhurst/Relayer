using System.Runtime.CompilerServices;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;

namespace Relayer.Outbox.EntityFrameworkCore;

internal sealed class OutboxSaveChangesInterceptor(EntityFrameworkCoreOutbox outbox, OutboxConfiguration configuration, IServiceProvider services)
    : SaveChangesInterceptor
{
    internal IServiceProvider Services
    {
        get;
    } = services;

    internal EntityFrameworkCoreOutbox Outbox
    {
        get;
    } = outbox;

    internal OutboxConfiguration Configuration
    {
        get;
    } = configuration;

    private DbContext? _validatedWriter;

    private OutboxContext? Saving(DbContext context)
    {
        Configuration.TenantBinding?.Validate();
        var state = Outbox.Find(context);

        // A plain save needs writer validation but no transaction or row storage.
        if (state is null && !ReferenceEquals(_validatedWriter, context))
        {
            Configuration.ValidateWriter(context);
            _validatedWriter = context;
        }

        return state;
    }

    private static bool NeedsTransaction(OutboxContext state, InterceptionResult<int> result)
    {
        state.CheckTransaction();
        state.EnsureTransactionAvailable();

        if (result.HasResult)
        {
            state.DiscardUnsaved();
            return false;
        }

        if (state.Count > 0 && state.Context.Database.CurrentTransaction is null)
        {
            return true;
        }

        state.BeginSave();
        return false;
    }

    public override InterceptionResult<int> SavingChanges(DbContextEventData eventData, InterceptionResult<int> result)
    {
        if (Saving(eventData.Context!) is not { } state)
        {
            return result;
        }

        // EF can throw during change detection before it reports save failures.
        if (state.OwnedTransaction is { } unfinished)
        {
            state.DisposeOwnedTransaction(unfinished);
        }

        if (NeedsTransaction(state, result))
        {
            try
            {
                ValidateExecutionStrategy(state.Context);
                state.OwnedTransaction = state.Context.Database.BeginTransaction();
                state.BeginSave();
            }
            catch
            {
                state.Clear();
                throw;
            }
        }

        return result;
    }

    public override ValueTask<InterceptionResult<int>> SavingChangesAsync(DbContextEventData eventData,
        InterceptionResult<int> result, CancellationToken cancellationToken = default)
    {
        if (Saving(eventData.Context!) is { } state)
        {
            if (state.OwnedTransaction is { } unfinished)
            {
                return RestartAsync(state, unfinished, result);
            }

            if (NeedsTransaction(state, result))
            {
                return BeginAsync(state, result, cancellationToken);
            }
        }

        return new(result);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private static async ValueTask<InterceptionResult<int>> RestartAsync(OutboxContext state, IDbContextTransaction unfinished,
        InterceptionResult<int> result)
    {
        await state.DisposeOwnedTransactionAsync(unfinished).ConfigureAwait(false);
        NeedsTransaction(state, result);
        return result;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private static async ValueTask<InterceptionResult<int>> BeginAsync(OutboxContext state, InterceptionResult<int> result,
        CancellationToken cancellationToken)
    {
        try
        {
            ValidateExecutionStrategy(state.Context);
            state.OwnedTransaction = await state.Context.Database.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            state.BeginSave();
            return result;
        }
        catch
        {
            state.Clear();
            throw;
        }
    }

    private static void ValidateExecutionStrategy(DbContext context)
    {
        if (context.Database.CreateExecutionStrategy().RetriesOnFailure)
        {
            throw new InvalidOperationException("Relayer outbox requires an explicit transaction with a retrying EF Core execution strategy. " +
                "Wrap the complete unit in Database.CreateExecutionStrategy().Execute/ExecuteAsync, create a fresh scoped DbContext for each attempt, " +
                "and begin and commit an explicit transaction inside the strategy delegate.");
        }
    }

    public override int SavedChanges(SaveChangesCompletedEventData eventData, int result)
    {
        if (Outbox.Find(eventData.Context!) is not { Saving: true } state)
        {
            return result;
        }

        state.Saved();

        if (state.OwnedTransaction is { } transaction)
        {
            try
            {
                transaction.Commit();
            }
            finally
            {
                state.DisposeOwnedTransaction(transaction);
            }
        }

        return result;
    }

    public override ValueTask<int> SavedChangesAsync(SaveChangesCompletedEventData eventData,
        int result, CancellationToken cancellationToken = default)
    {
        if (Outbox.Find(eventData.Context!) is { Saving: true } state)
        {
            state.Saved();

            if (state.OwnedTransaction is { } transaction)
            {
                return CommitAsync(state, transaction, result, cancellationToken);
            }
        }

        return new(result);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private static async ValueTask<int> CommitAsync(OutboxContext state, IDbContextTransaction transaction, int result,
        CancellationToken cancellationToken)
    {
        try
        {
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return result;
        }
        finally
        {
            await state.DisposeOwnedTransactionAsync(transaction).ConfigureAwait(false);
        }
    }

    public override void SaveChangesFailed(DbContextErrorEventData eventData)
    {
        Failed(eventData.Context!);
    }

    public override Task SaveChangesFailedAsync(DbContextErrorEventData eventData, CancellationToken cancellationToken = default)
    {
        return FailedAsync(eventData.Context!);
    }

    public override void SaveChangesCanceled(DbContextEventData eventData)
    {
        Failed(eventData.Context!);
    }

    public override Task SaveChangesCanceledAsync(DbContextEventData eventData, CancellationToken cancellationToken = default)
    {
        return FailedAsync(eventData.Context!);
    }

    private void Failed(DbContext context)
    {
        if (Outbox.Find(context) is not { } state)
        {
            return;
        }

        if (state.OwnedTransaction is { } transaction)
        {
            state.DisposeOwnedTransaction(transaction);
        }
        else if (state.Transaction is { } explicitTransaction)
        {
            if (!state.FinishFailedSave())
            {
                Outbox.Invalidate(explicitTransaction);
            }
        }
        else
        {
            state.Clear();
        }
    }

    private async Task FailedAsync(DbContext context)
    {
        if (Outbox.Find(context) is not { } state)
        {
            return;
        }

        if (state.OwnedTransaction is { } transaction)
        {
            await state.DisposeOwnedTransactionAsync(transaction).ConfigureAwait(false);
        }
        else if (state.Transaction is { } explicitTransaction)
        {
            if (!state.FinishFailedSave())
            {
                Outbox.Invalidate(explicitTransaction);
            }
        }
        else
        {
            state.Clear();
        }
    }
}
