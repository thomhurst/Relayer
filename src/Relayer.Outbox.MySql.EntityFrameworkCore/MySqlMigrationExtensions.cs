using Microsoft.EntityFrameworkCore.Migrations;
using Relayer.Outbox.MySql;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Installs the shared MySQL schema from an application-owned EF Core migration.</summary>
public static class MySqlMigrationExtensions
{
    /// <summary>Adds the idempotent MySQL creation script to a migration.</summary>
    /// <remarks>
    /// Call only from a MySQL migration. Relayer owns these tables outside the EF model snapshot.
    /// The script comes from the installed Relayer version each time EF runs or scripts the migration.
    /// MySQL commits implicitly around each CREATE TABLE, so a failed migration does not remove tables it already created.
    /// There is no automatic destructive Down operation. This does not register transaction interceptors.
    /// </remarks>
    public static void CreateRelayerMySqlSchema(this MigrationBuilder migrationBuilder,
        MySqlOutboxOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(migrationBuilder);

        // Several EF Core providers support MySQL. Their names all contain the database's name.
        if (migrationBuilder.ActiveProvider?.Contains("MySql", StringComparison.OrdinalIgnoreCase) != true)
        {
            throw new InvalidOperationException($"CreateRelayerMySqlSchema requires a MySQL EF Core provider; active provider: '{migrationBuilder.ActiveProvider ?? "none"}'. " +
                "For PostgreSQL migrations, use CreateRelayerPostgreSqlSchema. For SQL Server migrations, use CreateRelayerSqlServerSchema.");
        }

        migrationBuilder.Sql(MySqlOutboxSchema.CreateScript(options));
    }
}
