using System.Runtime.CompilerServices;
using MySqlConnector;

namespace Relayer.Outbox.MySql;

/// <summary>Makes a consumer transaction fail before its commit when MySQL has already ended it.</summary>
/// <remarks>
/// InnoDB ends the complete transaction on a deadlock, and a caller can swallow that error. Later statements then commit
/// on their own, and COMMIT succeeds with nothing to commit. Outside a transaction MySQL ignores SAVEPOINT and rejects
/// RELEASE. The outbox insert carries these statements, so only a unit without messages needs this extra round trip.
/// </remarks>
internal sealed class MySqlTransactionCheck
{
    private const string Savepoint = "relayer_commit";

    internal const string Sql = $"SAVEPOINT {Savepoint}; RELEASE SAVEPOINT {Savepoint}";

    private readonly SlotPool<MySqlCommand> _commands = new();

    // MySqlTransaction.SaveAsync and ReleaseAsync would need one round trip each.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask ExecuteAsync(MySqlTransaction transaction, CancellationToken cancellationToken)
    {
        var command = _commands.TryRent() ?? new(Sql);

        try
        {
            command.Connection = transaction.Connection;
            command.Transaction = transaction;
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (MySqlException error) when (IsTransactionEnded(error))
        {
            throw TransactionEnded(error);
        }
        finally
        {
            command.Transaction = null;
            command.Connection = null;
            _commands.TryReturn(command);
        }
    }

    // A trigger on the outbox table can raise the same error code for its own missing routine.
    internal static bool IsTransactionEnded(MySqlException error)
    {
        return error.ErrorCode == MySqlErrorCode.StoredProcedureDoesNotExist && error.Message.Contains(Savepoint, StringComparison.Ordinal);
    }

    internal static InvalidOperationException TransactionEnded(MySqlException error)
    {
        return new("MySQL ended the transaction before Relayer committed it. A deadlock discards all work in the transaction, " +
            "and DDL commits it implicitly. Let database errors leave the unit of work, then roll back and retry the complete unit.", error);
    }
}
