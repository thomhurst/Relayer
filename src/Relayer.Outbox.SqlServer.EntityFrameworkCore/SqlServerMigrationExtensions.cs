using Microsoft.EntityFrameworkCore.Migrations;
using Relayer.Outbox.SqlServer;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Installs the shared SQL Server schema from an application-owned EF Core migration.</summary>
public static class SqlServerMigrationExtensions
{
    /// <summary>Adds the idempotent SQL Server creation script to a migration.</summary>
    /// <remarks>
    /// Call only from a SQL Server migration. Relayer owns these tables outside the EF model snapshot.
    /// The script comes from the installed Relayer version each time EF runs or scripts the migration.
    /// There is no automatic destructive Down operation. This does not register transaction interceptors.
    /// </remarks>
    public static void CreateRelayerSqlServerSchema(this MigrationBuilder migrationBuilder,
        SqlServerOutboxOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(migrationBuilder);

        if (migrationBuilder.ActiveProvider != SqlServerOutboxConfiguration.ProviderName)
        {
            throw new InvalidOperationException($"CreateRelayerSqlServerSchema requires the {SqlServerOutboxConfiguration.ProviderName} EF Core provider. " +
                "For PostgreSQL migrations, use CreateRelayerPostgreSqlSchema.");
        }

        migrationBuilder.Sql(SqlServerOutboxSchema.CreateScript(options));
    }
}
