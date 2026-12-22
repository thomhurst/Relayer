using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer;

/// <summary>Configures atomic SQL Server handling with the scoped ADO.NET outbox.</summary>
public static class SqlServerConsumerExtensions
{
    /// <summary>Owns one transaction around handling, optionally deduplicating by consumer and original UUIDv7.</summary>
    /// <remarks>
    /// Register first. Register AddRelayerSqlServerOutbox and use SqlServerOutbox.CurrentTransaction.Connection
    /// for business commands. Handlers must not complete or replace the transaction. For EF Core, use
    /// Relayer.Outbox.SqlServer.EntityFrameworkCore. This boundary does not support automatic retries
    /// or ambient transactions. On a batch consumer, one transaction surrounds each handler call, and the boundary must be
    /// the only middleware. When one message of a batch fails, the whole batch rolls back and every message in it follows
    /// the failure policy.
    /// The native connection string passes through unchanged. Keep consumer identities stable across replicas.
    /// </remarks>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public static ConsumePipelineBuilder SqlServer(this ConsumePipelineBuilder builder, string consumer,
        string connectionString, bool inbox = false)
    {
        ArgumentNullException.ThrowIfNull(builder);
        SqlServerInbox.ValidateConsumer(consumer);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _ = new SqlConnectionStringBuilder(connectionString);
        return builder.Use(services =>
        {
            var outbox = services.GetRequiredService<SqlServerOutbox>();
            var options = services.GetRequiredService<IOptionsSnapshot<SqlServerOutboxOptions>>().Value;
            return new Boundary(consumer, connectionString, outbox.Table, inbox ? new(options) : null, services.GetRequiredService<RelayerInstrumentation>());
        });
    }

    private sealed class Boundary(string consumer, string connectionString, string outboxTable, SqlServerInbox? inbox,
        RelayerInstrumentation instrumentation) : IConsumeTransactionMiddleware, IConsumeInbox, IConsumeBatchTransaction
    {
        private readonly SlotPool<DbCommand>? _commands = inbox is null ? null : new();
        private readonly SlotPool<SqlServerInboxBatch>? _batches = inbox is null ? null : new();

        public bool Inbox => inbox is not null;

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
        public async ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
        {
            var id = inbox is null ? default : InboxBatch.ParseMessageId(context.MessageId);
            var outbox = GetOutbox(context.Services);
            var cancellation = context.CancellationToken;
            await using var transaction = (SqlServerOutboxTransaction)await outbox.BeginTransactionAsync(
                connectionString, IsolationLevel.ReadCommitted, cancellation).ConfigureAwait(false);
            transaction.ConsumerOwned = true;

            if (inbox is not null)
            {
                var native = transaction.Unwrap(transaction.Connection);

                if (!(await inbox.TryInsertAsync(_commands!, native, consumer, id, captureMarker: false, cancellation).ConfigureAwait(false)).Inserted)
                {
                    RequestCompletion(context);
                    transaction.ConsumerOwned = false;
                    await transaction.CommitAsync(cancellation).ConfigureAwait(false);
                    instrumentation.RecordInboxDuplicate(consumer);
                    return;
                }
            }

            await next(context).ConfigureAwait(false);

            EnsureOwned(outbox, transaction);
            transaction.ConsumerOwned = false;

            if (context.Features.Get<ISettlementFeature>()?.RequestedDisposition is { Kind: not DispositionKind.Complete })
            {
                await transaction.RollbackAsync(cancellation).ConfigureAwait(false);
            }
            else
            {
                RequestCompletion(context);
                await transaction.CommitAsync(cancellation).ConfigureAwait(false);
            }
        }

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
        async ValueTask IConsumeBatchTransaction.InvokeBatchAsync(ConsumeBatchAttempt attempt)
        {
            var records = inbox is null ? null : _batches!.TryRent() ?? new(consumer);

            try
            {
                if (records is not null && !records.Read(attempt))
                {
                    return;
                }

                var cancellation = attempt.CancellationToken;
                var outbox = GetOutbox(attempt.Services);
                await using var transaction = (SqlServerOutboxTransaction)await outbox.BeginTransactionAsync(
                    connectionString, IsolationLevel.ReadCommitted, cancellation).ConfigureAwait(false);
                transaction.ConsumerOwned = true;
                var repeats = 0;

                if (records is not null)
                {
                    await inbox!.InsertBatchAsync(records, transaction.Unwrap(transaction.Connection), cancellation).ConfigureAwait(false);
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
                transaction.ConsumerOwned = false;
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

        private SqlServerOutbox GetOutbox(IServiceProvider services)
        {
            var outbox = services.GetRequiredService<SqlServerOutbox>();

            if (outbox.Table != outboxTable)
            {
                throw new InvalidOperationException("SQL Server consumer schema or prefix changed after composition. Restart the consumer pipeline with matching deployed outbox options.");
            }

            return outbox;
        }

        private static void EnsureOwned(SqlServerOutbox outbox, SqlServerOutboxTransaction transaction)
        {
            if (!ReferenceEquals(outbox.CurrentTransaction, transaction))
            {
                throw new InvalidOperationException("The handler ended the SQL Server consumer transaction. Let Relayer complete it.");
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
}
