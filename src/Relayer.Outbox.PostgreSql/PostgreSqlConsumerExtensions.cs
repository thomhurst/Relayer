using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql;

/// <summary>Configures atomic PostgreSQL handling with the scoped ADO.NET outbox.</summary>
public static class PostgreSqlConsumerExtensions
{
    private static readonly UTF8Encoding s_strictUtf8 = new(false, throwOnInvalidBytes: true);

    /// <summary>Owns one transaction around handling, optionally deduplicating by consumer and original UUIDv7.</summary>
    /// <remarks>
    /// Register first, before other middleware. Register AddRelayerPostgreSqlOutbox and use
    /// PostgreSqlOutbox.CurrentTransaction.Connection for business commands. Handlers must not complete the transaction.
    /// The data source remains application-owned. Keep consumer identities stable across replicas and restarts.
    /// For EF Core, use Relayer.Outbox.PostgreSql.EntityFrameworkCore. This boundary does not support automatic
    /// retries. On a batch consumer, one transaction surrounds each handler call, and the boundary must be the only middleware.
    /// When one message of a batch fails, the whole batch rolls back and every message in it follows the failure policy.
    /// </remarks>
    public static ConsumePipelineBuilder PostgreSql(this ConsumePipelineBuilder builder, NpgsqlDataSource dataSource,
        string consumer, bool inbox = false, IsolationLevel isolationLevel = IsolationLevel.Unspecified)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(dataSource);
        ValidateConsumer(consumer);

        return builder.Use(services =>
        {
            if (services.GetService<PostgreSqlOutboxWriterRegistration>() is null)
            {
                throw new InvalidOperationException("The PostgreSQL consumer transaction needs the scoped outbox. Call AddRelayerPostgreSqlOutbox during service registration.");
            }

            // A tenant exists only in a delivery scope, so its outbox cannot be created during composition.
            if (services.GetService<TenantContext>() is null)
            {
                _ = services.GetRequiredService<PostgreSqlOutbox>();
            }

            return new PostgreSqlConsumer(dataSource, consumer, inbox, isolationLevel,
                services.GetRequiredService<RelayerInstrumentation>());
        });
    }

    private static void ValidateConsumer(string consumer)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumer);

        try
        {
            _ = s_strictUtf8.GetByteCount(consumer);
        }
        catch (EncoderFallbackException error)
        {
            throw new ArgumentException("Consumer identities must be valid Unicode text.", nameof(consumer), error);
        }

        if (consumer.Contains('\0'))
        {
            throw new ArgumentException("PostgreSQL text cannot contain NUL, so consumer identities cannot either.", nameof(consumer));
        }
    }
}

internal sealed class PostgreSqlConsumer(NpgsqlDataSource dataSource, string consumer, bool inbox,
    IsolationLevel isolationLevel, RelayerInstrumentation instrumentation) : IConsumeTransactionMiddleware, IConsumeInbox, IConsumeBatchTransaction
{
    private readonly SlotPool<DbCommand>? _commands = inbox ? new() : null;
    private readonly SlotPool<PostgreSqlInboxBatch>? _batches = inbox ? new() : null;
    private PostgreSqlInbox? _lastInbox;

    public bool Inbox => inbox;

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
    {
        var id = inbox ? ParseMessageId(context.MessageId) : default;
        var cancellation = context.CancellationToken;
        var outbox = context.Services.GetRequiredService<PostgreSqlOutbox>();
        await using var transaction = (PostgreSqlOutboxTransaction)await outbox.BeginTransactionAsync(dataSource, isolationLevel, cancellation).ConfigureAwait(false);
        transaction.ConsumerOwned = true;

        if (inbox)
        {
            var insert = await GetInbox(outbox).TryInsertAsync(_commands!, transaction.Unwrap(transaction.Connection),
                consumer, id, captureMarker: false, cancellation).ConfigureAwait(false);

            if (!insert.Inserted)
            {
                RequestCompletion(context);
                await transaction.CommitConsumerAsync(cancellation).ConfigureAwait(false);
                instrumentation.RecordInboxDuplicate(consumer);
                return;
            }
        }

        await next(context).ConfigureAwait(false);

        EnsureOwned(outbox, transaction);
        cancellation.ThrowIfCancellationRequested();

        if (context.Features.Get<ISettlementFeature>()?.RequestedDisposition is { Kind: not DispositionKind.Complete })
        {
            return; // Native disposal rolls back before ordinary failure handling and settlement.
        }

        RequestCompletion(context);
        await transaction.CommitConsumerAsync(cancellation).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    async ValueTask IConsumeBatchTransaction.InvokeBatchAsync(ConsumeBatchAttempt attempt)
    {
        var records = inbox ? _batches!.TryRent() ?? new(consumer) : null;

        try
        {
            if (records is not null && !records.Read(attempt))
            {
                return;
            }

            var cancellation = attempt.CancellationToken;
            var outbox = attempt.Services.GetRequiredService<PostgreSqlOutbox>();
            await using var transaction = (PostgreSqlOutboxTransaction)await outbox.BeginTransactionAsync(dataSource, isolationLevel, cancellation).ConfigureAwait(false);
            transaction.ConsumerOwned = true;
            var repeats = 0;

            if (records is not null)
            {
                await GetInbox(outbox).InsertBatchAsync(records, transaction.Unwrap(transaction.Connection), cancellation).ConfigureAwait(false);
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
            await transaction.CommitConsumerAsync(cancellation).ConfigureAwait(false);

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

    private static void EnsureOwned(PostgreSqlOutbox outbox, PostgreSqlOutboxTransaction transaction)
    {
        if (!ReferenceEquals(outbox.CurrentTransaction, transaction))
        {
            throw new InvalidOperationException("The handler disposed the PostgreSQL consumer transaction. Let Relayer own its lifecycle.");
        }
    }

    // A delivery scope can select another tenant's schema or reloaded names. Keep only the last one, so retention
    // does not grow with the number of tenants.
    private PostgreSqlInbox GetInbox(PostgreSqlOutbox outbox)
    {
        var current = Volatile.Read(ref _lastInbox);

        if (current is null || !current.Matches(outbox.Schema, outbox.TablePrefix))
        {
            current = new(outbox.Schema, outbox.TablePrefix);
            Volatile.Write(ref _lastInbox, current);
        }

        return current;
    }

    internal static Guid ParseMessageId(string messageId)
    {
        if (!Guid.TryParse(messageId, out var id) || id == Guid.Empty || id.Version != 7)
        {
            throw new MessageEnvelopeException("Inbox processing requires the original non-empty UUIDv7 message ID.");
        }

        return id;
    }

    private static void RequestCompletion(MessageContext context)
    {
        if (context.Features.Get<ISettlementFeature>() is { RequestedDisposition: null } settlement)
        {
            settlement.Complete();
        }
    }
}
