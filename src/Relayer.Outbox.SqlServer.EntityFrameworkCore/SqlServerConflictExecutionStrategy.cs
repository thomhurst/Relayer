using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;

namespace Relayer.Outbox.EntityFrameworkCore;

// EF owns exception unwrapping, the retry budget and exhaustion. The existing consumer wrapper
// supplies a fresh scope/transaction per callback; a database conflict always rolls back.
internal sealed class SqlServerConflictExecutionStrategy(DbContext context)
    : ExecutionStrategy(context, maxRetryCount: 3, maxRetryDelay: TimeSpan.Zero)
{
    private const int Deadlock = 1205;
    private const int SnapshotUpdateConflict = 3960;

    protected override bool ShouldRetryOn(Exception exception)
    {
        // EF's non-retrying strategy wraps transient command failures in InvalidOperationException.
        // A SaveChanges wrapper may be nested inside it; only unwrap these provider/EF wrappers.
        while (exception is InvalidOperationException or DbUpdateException && exception.InnerException is { } inner)
        {
            exception = inner;
        }

        if (exception is not SqlException error)
        {
            return false;
        }

        // SQL Server can report the conflict after another error from the same batch.
        foreach (SqlError item in error.Errors)
        {
            if (item.Number is Deadlock or SnapshotUpdateConflict)
            {
                return true;
            }
        }

        return false;
    }

    protected override bool ShouldVerifySuccessOn(Exception exception)
    {
        return false;
    }
}
