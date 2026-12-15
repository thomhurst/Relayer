using MySqlConnector;

namespace Relayer.Outbox.MySql;

// Created only by registrations that install an actual hosted due-row dispatcher.
internal sealed class MySqlSchedulingWorker(MySqlDataSource dataSource, string tablePrefix, int? orderedLanes = null)
    : OutboxSchedulingWorker<MySqlConnection>("", tablePrefix, orderedLanes)
{
    private readonly MySqlDatabaseTarget _target = new(new MySqlConnectionStringBuilder(dataSource.ConnectionString));

    internal override bool MatchesDatabase(MySqlConnection writer)
    {
        return _target.Matches(writer);
    }

    internal static string Guidance(bool ordered)
    {
        return ordered
            ? "Register AddRelayerMySqlOrderedDispatch with the same server, port, database, table prefix and lane count as this outbox."
            : "Register AddRelayerMySqlMaintenance with the same server, port, database and table prefix as this outbox.";
    }
}

internal sealed class MySqlDatabaseTarget(MySqlConnectionStringBuilder settings)
{
    private string? _matchedConnectionString;

    public override string ToString()
    {
        return Describe(settings, settings.Database);
    }

    internal static string Describe(MySqlConnection connection)
    {
        return Describe(new MySqlConnectionStringBuilder(connection.ConnectionString), connection.Database);
    }

    private static string Describe(MySqlConnectionStringBuilder target, string database)
    {
        return $"database '{database}' on '{target.Server}:{target.Port}'";
    }

    internal bool Matches(MySqlConnection writer)
    {
        // ChangeDatabase can change the active database without changing the connection string.
        if (settings.Database.Length == 0 || writer.Database != settings.Database)
        {
            return false;
        }

        var connectionString = writer.ConnectionString;

        if (connectionString == Volatile.Read(ref _matchedConnectionString))
        {
            return true;
        }

        var target = new MySqlConnectionStringBuilder(connectionString);

        if (!StringComparer.OrdinalIgnoreCase.Equals(target.Server, settings.Server) || target.Port != settings.Port)
        {
            return false;
        }

        Volatile.Write(ref _matchedConnectionString, connectionString);
        return true;
    }
}
