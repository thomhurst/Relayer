using Microsoft.Data.SqlClient;

namespace Relayer.Outbox.SqlServer;

// Created only by registrations that install an actual hosted due-row dispatcher.
internal sealed class SqlServerSchedulingWorker(string connectionString, string? schema, string tablePrefix, int? orderedLanes = null)
    : OutboxSchedulingWorker<SqlConnection>(schema ?? "dbo", tablePrefix, orderedLanes)
{
    private readonly SqlServerDatabaseTarget _target = new(new SqlConnectionStringBuilder(connectionString));

    internal override bool MatchesDatabase(SqlConnection writer)
    {
        return _target.Matches(writer);
    }

    internal static string Guidance(bool ordered)
    {
        return ordered
            ? "Register AddRelayerSqlServerOrderedDispatch with the same server, database (Initial Catalog), schema, table prefix and lane count as this outbox."
            : "Register AddRelayerSqlServerMaintenance with the same server, database (Initial Catalog), schema and table prefix as this outbox.";
    }
}

internal readonly record struct SqlServerDatabaseTarget(string DataSource, string Database)
{
    internal SqlServerDatabaseTarget(SqlConnectionStringBuilder settings)
        : this(settings.DataSource, settings.InitialCatalog)
    {
    }

    // An ordered worker can omit Initial Catalog. Its login's default database is then unknown, so it matches no writer.
    internal bool Matches(SqlConnection writer)
    {
        return Database.Length != 0 && StringComparer.OrdinalIgnoreCase.Equals(writer.DataSource, DataSource) &&
            StringComparer.Ordinal.Equals(writer.Database, Database);
    }
}
