using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;

namespace Relayer.Outbox.SqlServer;

// The setting of one registered worker, so that workers on the same tables cannot disagree.
internal sealed record SqlServerSentHistory(SqlServerDatabaseTarget Target, string Schema, string TablePrefix, bool Retain)
{
    internal static void Register(IServiceCollection services, string connectionString, SqlServerOutboxOptions options)
    {
        var added = new SqlServerSentHistory(new(new SqlConnectionStringBuilder(connectionString)), options.Schema ?? "dbo",
            options.TablePrefix, options.RetainSentMessages);

        foreach (var descriptor in services)
        {
            if (!descriptor.IsKeyedService && descriptor.ImplementationInstance is SqlServerSentHistory existing &&
                existing.Retain != added.Retain && existing.SharesStore(added))
            {
                throw new InvalidOperationException($"SQL Server outbox workers for {SqlServerOutboxSchema.Table(options)} use different RetainSentMessages settings. " +
                    "Set the same value for direct dispatch, ordered dispatch and maintenance.");
            }
        }

        services.AddSingleton(added);
    }

    private bool SharesStore(SqlServerSentHistory other)
    {
        // Without Initial Catalog the database is unknown until the login completes.
        return Target.Database.Length != 0 && Target.Database == other.Target.Database &&
            StringComparer.OrdinalIgnoreCase.Equals(Target.DataSource, other.Target.DataSource) &&
            Schema == other.Schema && TablePrefix == other.TablePrefix;
    }

    // Call before a worker sends: a completion that fails after the send would send the message again and again.
    internal static async Task ValidateWorkerAsync(string connectionString, SqlServerOutboxOptions options,
        CancellationToken cancellationToken)
    {
        if (!options.RetainSentMessages)
        {
            return;
        }

        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await ValidateTableAsync(connection, options, cancellationToken).ConfigureAwait(false);
        // Deletes nothing, but SQL Server still rejects a missing permission, or a trigger or constraint on the history table.
        await using var complete = new SqlCommand(SqlServerDispatchSql.Complete(options, "1 = 0", "SYSUTCDATETIME()"), connection);
        await complete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    internal static async Task ValidateTableAsync(SqlConnection connection, SqlServerOutboxOptions options,
        CancellationToken cancellationToken)
    {
        var table = SqlServerOutboxSchema.SentTable(options);
        await using var command = new SqlCommand("SELECT OBJECT_ID(@table, N'U')", connection);
        command.Parameters.AddWithValue("@table", table);

        if (await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not int)
        {
            throw new InvalidOperationException($"Sent history requires SQL Server table {table}, which does not exist or is not visible to this login. " +
                "Run SqlServerOutboxSchema.CreateScript for this schema and table prefix, or grant access to the table.");
        }
    }
}
