using MySqlConnector;

namespace Relayer.Outbox.MySql.Tests;

internal static class Deadlock
{
    /// <summary>Makes MySQL end the caller's transaction with error 1213, and swallows the error as a handler could.</summary>
    /// <param name="source">Opens the competing connection.</param>
    /// <param name="execute">Runs a statement in the caller's transaction, which must have changed far fewer than 100 rows.</param>
    /// <param name="table">A table with one integer key.</param>
    internal static async Task EndTransactionAsync(MySqlDataSource source, Func<string, Task> execute, string table = "orders")
    {
        await execute($"INSERT INTO {table} VALUES (1000)");

        // InnoDB rolls back the transaction that changed fewer rows, so the larger one always survives.
        await using var connection = await source.OpenConnectionAsync();
        await using var larger = await connection.BeginTransactionAsync();
        await using var fill = new MySqlCommand($"INSERT INTO {table} VALUES " + string.Join(", ", Enumerable.Range(2000, 100).Select(static id => $"({id})")), connection, larger);
        await fill.ExecuteNonQueryAsync();
        await using var wait = new MySqlCommand($"INSERT INTO {table} VALUES (1000)", connection, larger);
        var waiting = wait.ExecuteNonQueryAsync();
        var error = await Assert.That(async () => await execute($"INSERT INTO {table} VALUES (2000)")).Throws<MySqlException>();
        await Assert.That(error!.ErrorCode).IsEqualTo(MySqlErrorCode.LockDeadlock);
        await waiting;
        await larger.RollbackAsync();
    }

    /// <summary>Counts the statements in the test's database that checked for a live transaction before a commit.</summary>
    internal static async Task<long> CountChecksAsync(MySqlDataSource source)
    {
        await using var command = source.CreateCommand("SELECT CAST(COALESCE(SUM(COUNT_STAR), 0) AS SIGNED) FROM performance_schema.events_statements_summary_by_digest " +
            "WHERE SCHEMA_NAME = DATABASE() AND DIGEST_TEXT LIKE 'RELEASE SAVEPOINT%relayer_commit%'");
        return (long)(await command.ExecuteScalarAsync())!;
    }
}
