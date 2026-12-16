using System.Data;
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;

namespace Relayer.Outbox.MySql;

// The setting of one registered worker, so that workers on the same tables cannot disagree.
internal sealed record MySqlSentHistory(string Server, uint Port, string Database, string TablePrefix, bool Retain)
{
    internal static void Register(IServiceCollection services, MySqlDataSource source, MySqlOutboxOptions options)
    {
        var target = new MySqlConnectionStringBuilder(source.ConnectionString);
        var added = new MySqlSentHistory(target.Server, target.Port, target.Database, options.TablePrefix, options.RetainSentMessages);

        foreach (var descriptor in services)
        {
            if (!descriptor.IsKeyedService && descriptor.ImplementationInstance is MySqlSentHistory existing &&
                existing.Retain != added.Retain && existing.SharesStore(added))
            {
                throw new InvalidOperationException($"MySQL outbox workers for {MySqlOutboxSchema.Table(options)} use different RetainSentMessages settings. " +
                    "Set the same value for direct dispatch, ordered dispatch and maintenance.");
            }
        }

        services.AddSingleton(added);
    }

    private bool SharesStore(MySqlSentHistory other)
    {
        // Without Database the selected database is unknown until a connection opens.
        return Database.Length != 0 && Database == other.Database && Port == other.Port &&
            StringComparer.OrdinalIgnoreCase.Equals(Server, other.Server) && TablePrefix == other.TablePrefix;
    }

    // With history, run both statements in one transaction. The first one locks the claimed row, so the second one depends
    // only on its outcome: a lost claim changes neither table, even when the claim expires between the statements.
    internal static string Complete(MySqlOutboxOptions options, string fenced)
    {
        var table = MySqlOutboxSchema.Table(options);
        return options.RetainSentMessages
            ? $"{Record(options, fenced)}; DELETE FROM {table} WHERE id = @id AND ROW_COUNT() > 0"
            : $"DELETE FROM {table} WHERE {fenced}";
    }

    // An application can reuse a message ID. The record then describes the latest send, as on PostgreSQL.
    private static string Record(MySqlOutboxOptions options, string predicate)
    {
        return $"""
            INSERT INTO {MySqlOutboxSchema.SentTable(options)} (id, destination, sent_at)
            SELECT o.id, o.destination, UTC_TIMESTAMP(6) FROM {MySqlOutboxSchema.Table(options)} AS o WHERE {predicate} FOR UPDATE
            ON DUPLICATE KEY UPDATE destination = o.destination, sent_at = UTC_TIMESTAMP(6)
            """;
    }

    // Call before a worker sends: a completion that fails after the send would send the message again and again.
    internal static async Task ValidateWorkerAsync(MySqlDataSource source, MySqlOutboxOptions options,
        CancellationToken cancellationToken)
    {
        if (!options.RetainSentMessages)
        {
            return;
        }

        await using var connection = await source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        // Records nothing, but MySQL still rejects a missing table or permission.
        await using var record = new MySqlCommand(Record(options, "FALSE"), connection, transaction);

        try
        {
            await record.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (MySqlException error) when (error.ErrorCode == MySqlErrorCode.NoSuchTable)
        {
            throw MissingTable(options, error);
        }
    }

    internal static InvalidOperationException MissingTable(MySqlOutboxOptions options, MySqlException error)
    {
        return new($"Sent history requires MySQL table {MySqlOutboxSchema.SentTable(options)}. {error.Message}. " +
            "Run MySqlOutboxSchema.CreateScript for this table prefix in the selected database.", error);
    }
}
