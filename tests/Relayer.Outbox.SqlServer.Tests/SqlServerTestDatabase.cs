using System.Diagnostics;
using Microsoft.Data.SqlClient;

namespace Relayer.Outbox.SqlServer.Tests;

// One database per test on the shared server. Bulk copy and schema creation must not contend in master.
internal sealed class SqlServerTestDatabase(SqlServerFixture fixture, string prefix) : IAsyncDisposable
{
    private readonly string _name = TestContext.Current!.Isolation.GetIsolatedName(prefix);
    private bool _created;

    private string Identifier => "[" + _name.Replace("]", "]]") + "]";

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

        using (var pool = new SqlConnection(ConnectionString))
        {
            SqlConnection.ClearPool(pool);
        }

        await using var admin = new SqlConnection(fixture.ConnectionString);
        await admin.OpenAsync();
        // End remaining server sessions before dropping this test's isolated database.
        await using var drop = new SqlCommand($"ALTER DATABASE {Identifier} SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE {Identifier}", admin);
        await drop.ExecuteNonQueryAsync();
        _created = false;
    }
}
