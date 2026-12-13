using System.Data;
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
    /// for business commands. Handlers must not complete or replace the transaction. No EF Core integration,
    /// automatic retry strategy, ambient transactions or batch consumers are supported.
    /// The native connection string passes through unchanged. Keep consumer identities stable across replicas.
    /// </remarks>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public static ConsumePipelineBuilder SqlServer(this ConsumePipelineBuilder builder, string consumer,
        string connectionString, bool inbox = false)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumer);

        if (consumer.Length > 256 || consumer.EndsWith(' '))
        {
            throw new ArgumentException("Consumer identities must fit 256 UTF-16 code units and must not end in a space.", nameof(consumer));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _ = new SqlConnectionStringBuilder(connectionString);
        return builder.Use(services =>
        {
            var outbox = services.GetRequiredService<SqlServerOutbox>();
            var options = services.GetRequiredService<IOptionsSnapshot<SqlServerOutboxOptions>>().Value;
            var table = SqlServerOutboxSchema.InboxTable(options);
            var insert = inbox ? $"INSERT INTO {table} (consumer, message_id) SELECT @consumer, CONVERT(uniqueidentifier, @id) WHERE NOT EXISTS (SELECT 1 FROM {table} WITH (UPDLOCK, HOLDLOCK) WHERE consumer = @consumer AND message_id = CONVERT(uniqueidentifier, @id)); SELECT @@ROWCOUNT" : null;
            return new Boundary(consumer, connectionString, outbox.Table, insert, services.GetRequiredService<RelayerInstrumentation>());
        });
    }

    private sealed class Boundary(string consumer, string connectionString, string outboxTable, string? insert,
        RelayerInstrumentation instrumentation) : IConsumeTransactionMiddleware, IConsumeInbox
    {
        private readonly SlotPool<SqlCommand>? _commands = insert is null ? null : new();

        public bool Inbox => insert is not null;

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
        public async ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
        {
            var id = default(Guid);

            if (insert is not null && (!Guid.TryParse(context.MessageId, out id) || id == Guid.Empty || id.Version != 7))
            {
                throw new MessageEnvelopeException("Inbox processing requires the original non-empty UUIDv7 message ID.");
            }

            var outbox = context.Services.GetRequiredService<SqlServerOutbox>();

            if (outbox.Table != outboxTable)
            {
                throw new InvalidOperationException("SQL Server consumer schema or prefix changed after composition. Restart the consumer pipeline with matching deployed outbox options.");
            }

            var cancellation = context.CancellationToken;
            await using var transaction = (SqlServerOutboxTransaction)await outbox.BeginTransactionAsync(
                connectionString, IsolationLevel.ReadCommitted, cancellation).ConfigureAwait(false);
            transaction.ConsumerOwned = true;

            if (insert is not null)
            {
                // Native serializable key-range locking waits for an overlapping owner before checking its committed key.
                // UPDLOCK prevents two absent-key readers from taking shared ranges and then deadlocking on insert.
                var native = transaction.Unwrap(transaction.Connection);

                if (!await TryInsertAsync(native, id, cancellation).ConfigureAwait(false))
                {
                    RequestCompletion(context);
                    transaction.ConsumerOwned = false;
                    await transaction.CommitAsync(cancellation).ConfigureAwait(false);
                    instrumentation.RecordInboxDuplicate(consumer);
                    return;
                }
            }

            await next(context).ConfigureAwait(false);

            if (!ReferenceEquals(outbox.CurrentTransaction, transaction))
            {
                throw new InvalidOperationException("The handler ended the SQL Server consumer transaction. Let Relayer complete it.");
            }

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
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        private async ValueTask<bool> TryInsertAsync(SqlTransaction transaction, Guid id, CancellationToken cancellation)
        {
            var command = _commands!.TryRent() ?? CreateCommand();

            try
            {
                command.Connection = transaction.Connection;
                command.Transaction = transaction;
                // SqlClient takes object values. SQL Server's binary UUID layout matches Guid.TryWriteBytes.
                id.TryWriteBytes((byte[])command.Parameters[1].Value);

                // Read @@ROWCOUNT without boxing, even when NOCOUNT suppresses affected-row tokens.
                var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow, cancellation).ConfigureAwait(false);

                await using (reader.ConfigureAwait(false))
                {
                    if (!await reader.ReadAsync(cancellation).ConfigureAwait(false))
                    {
                        throw new InvalidOperationException("The SQL Server inbox insert returned no row count.");
                    }

                    return reader.GetInt32(0) != 0;
                }
            }
            finally
            {
                command.Transaction = null;
                command.Connection = null;
                _commands.TryReturn(command);
            }
        }

        private SqlCommand CreateCommand()
        {
            var command = new SqlCommand(insert!);
            command.Parameters.Add("@consumer", SqlDbType.NVarChar, 256).Value = consumer;
            command.Parameters.Add("@id", SqlDbType.Binary, 16).Value = new byte[16];
            return command;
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
