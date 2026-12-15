using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using MySqlConnector;

namespace Relayer.Outbox.EntityFrameworkCore;

// EF owns exception unwrapping, the retry budget and exhaustion. The existing consumer wrapper
// supplies a fresh scope/transaction per callback; a deadlock always rolls back the complete transaction.
internal sealed class MySqlConflictExecutionStrategy(DbContext context)
    : ExecutionStrategy(context, maxRetryCount: 3, maxRetryDelay: TimeSpan.Zero)
{
    protected override bool ShouldRetryOn(Exception exception)
    {
        // The provider's non-retrying strategy wraps transient command failures in InvalidOperationException.
        // A SaveChanges wrapper may be nested inside it; only unwrap these provider/EF wrappers.
        while (exception is InvalidOperationException or DbUpdateException && exception.InnerException is { } inner)
        {
            exception = inner;
        }

        return exception is MySqlException { ErrorCode: MySqlErrorCode.LockDeadlock };
    }

    protected override bool ShouldVerifySuccessOn(Exception exception)
    {
        return false;
    }
}
