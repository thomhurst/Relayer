using MySqlConnector;

namespace Relayer.Outbox.MySql.Tests;

internal static class Deadlock
{
    /// <summary>Makes MySQL end the caller's transaction with error 1213, and swallows the error as a handler could.</summary>
    /// <param name="source">Opens the competing connection.</param>
    /// <param name="execute">Runs a statement in the caller's transaction, which must have changed fewer than nine rows.</param>
    internal static async Task EndTransactionAsync(MySqlDataSource source, Func<string, Task> execute)
    {
        await execute("INSERT INTO orders VALUES (1000)");

        // InnoDB rolls back the transaction that changed fewer rows, so the larger one always survives.
        await using var connection = await source.OpenConnectionAsync();
        await using var larger = await connection.BeginTransactionAsync();
        await using var fill = new MySqlCommand("INSERT INTO orders VALUES (2000), (2001), (2002), (2003), (2004), (2005), (2006), (2007), (2008)", connection, larger);
        await fill.ExecuteNonQueryAsync();
        await using var wait = new MySqlCommand("INSERT INTO orders VALUES (1000)", connection, larger);
        var waiting = wait.ExecuteNonQueryAsync();
        var error = await Assert.That(async () => await execute("INSERT INTO orders VALUES (2000)")).Throws<MySqlException>();
        await Assert.That(error!.ErrorCode).IsEqualTo(MySqlErrorCode.LockDeadlock);
        await waiting;
        await larger.RollbackAsync();
    }
}
