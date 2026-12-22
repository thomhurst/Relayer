using System.Diagnostics;
using Microsoft.Data.SqlClient;

namespace Relayer.Outbox.SqlServer.Tests;

// One database per test on the shared server. Bulk copy and schema creation must not contend in master.
internal sealed class SqlServerTestDatabase(SqlServerFixture fixture, string prefix) : IAsyncDisposable
{
    private readonly string _name = TestContext.Current!.Isolation.GetIsolatedName(prefix);
    private bool _created;

    private string Identifier => Quote(_name);

    private string DroppingIdentifier => Quote(_name + "_dropping");

    internal string ConnectionString => new SqlConnectionStringBuilder(fixture.ConnectionString) { InitialCatalog = _name }.ConnectionString;

    internal async Task Create()
    {
        await using var admin = new SqlConnection(fixture.ConnectionString);
        await admin.OpenAsync();
        await using var create = new SqlCommand($"CREATE DATABASE {Identifier}", admin);
        // Concurrent CREATE DATABASE operations can briefly conflict on SQL Server's
        // model database (1807). Retry that native provisioning conflict only; tests
        // and their isolated databases still run concurrently.
        var provisioning = Stopwatch.StartNew();

        while (true)
        {
            try
            {
                await create.ExecuteNonQueryAsync();
                break;
            }
            catch (SqlException exception) when (exception.Number == 1807 && provisioning.Elapsed < TimeSpan.FromSeconds(30))
            {
                await Task.Delay(100);
            }
        }

        _created = true;
    }

    internal async Task<SqlConnection> Open()
    {
        var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    internal async Task Execute(string sql)
    {
        await using var connection = await Open();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    internal async Task<long> Scalar(string sql)
    {
        await using var connection = await Open();
        await using var command = new SqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    public async ValueTask DisposeAsync()
    {
        if (!_created)
        {
            return;
        }

        // Cleared first, so that disposing again after a failure does not hide the first error.
        _created = false;

        using (var pool = new SqlConnection(ConnectionString))
        {
            SqlConnection.ClearPool(pool);
        }

        await using var admin = new SqlConnection(fixture.ConnectionString);
        await admin.OpenAsync();

        // A login that has already started, for example when SqlClient's pool replaces a broken connection, can survive
        // SINGLE_USER and still hold the database at DROP. Renaming needs exclusive access and hides the database from
        // later logins. A login can also deadlock with these statements; the priority makes the login the victim.
        await using var drop = new SqlCommand($"""
            SET DEADLOCK_PRIORITY HIGH;
            USE {Identifier};
            ALTER DATABASE {Identifier} SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
            ALTER DATABASE {Identifier} MODIFY NAME = {DroppingIdentifier};
            USE master;
            DROP DATABASE {DroppingIdentifier};
            """, admin);
        await drop.ExecuteNonQueryAsync();
    }

    private static string Quote(string name)
    {
        return "[" + name.Replace("]", "]]") + "]";
    }
}
