using System.Data.Common;
using System.Globalization;
using MySqlConnector;
using Npgsql;
using Relayer.Outbox.MySql;
using Relayer.Outbox.PostgreSql;
using Relayer.Outbox.SqlServer;

namespace Relayer.Tool;

internal static class MessageLocateCommand
{
    internal const string Usage = """
        dotnet relayer message locate --id <UUID> [--provider postgres] [--schema public] [--prefix relayer_] [--sent-history] (uses RELAYER_POSTGRES_CONNECTION_STRING)
        dotnet relayer message locate --id <UUID> --provider sqlserver [--schema dbo] [--prefix relayer_] [--sent-history] (uses RELAYER_SQLSERVER_CONNECTION_STRING)
        dotnet relayer message locate --id <UUID> --provider mysql [--prefix relayer_] (uses RELAYER_MYSQL_CONNECTION_STRING)
        """;

    public static async Task<int> RunAsync(string[] args, TextWriter output, TextWriter error, Func<string, string?> environment)
    {
        string? id = null, schema = null;
        var provider = "postgres";
        var prefix = "relayer_";
        var sentHistory = false;
        var seen = new HashSet<string>(StringComparer.Ordinal);

        for (var i = 2; i < args.Length; i++)
        {
            var option = args[i];

            if (!seen.Add(option))
            {
                return RelayerCommand.Fail(error, "Repeated lookup option.");
            }

            if (option == "--sent-history")
            {
                sentHistory = true;
                continue;
            }

            if (i + 1 == args.Length || (TakesValue(option) && (TakesValue(args[i + 1]) || args[i + 1] == "--sent-history")))
            {
                return RelayerCommand.Fail(error, $"Incomplete lookup option: {option}.");
            }

            switch (option)
            {
                case "--id":
                    id = args[i + 1];
                    break;
                case "--provider":
                    provider = args[i + 1];
                    break;
                case "--schema":
                    schema = args[i + 1];
                    break;
                case "--prefix":
                    prefix = args[i + 1];
                    break;
                default:
                    return RelayerCommand.Fail(error, $"Unknown lookup option: {option}");
            }

            i++;
        }

        (string Name, string Variable)? selected = provider switch
        {
            "postgres" => ("PostgreSQL", "RELAYER_POSTGRES_CONNECTION_STRING"),
            "sqlserver" => ("SQL Server", "RELAYER_SQLSERVER_CONNECTION_STRING"),
            "mysql" => ("MySQL", "RELAYER_MYSQL_CONNECTION_STRING"),
            _ => null
        };

        if (selected is not { } database)
        {
            return RelayerCommand.Fail(error, $"Unknown provider: {provider}. {RelayerCommand.SupportedProviders}");
        }

        if (sentHistory && provider == "mysql")
        {
            return RelayerCommand.Fail(error, "--sent-history is not supported with --provider mysql. Only PostgreSQL and SQL Server can keep sent history.");
        }

        if (schema is not null && provider == "mysql")
        {
            return RelayerCommand.Fail(error, "--schema is not supported with --provider mysql. Select the database in the connection string.");
        }

        if (!Guid.TryParse(id, out var messageId) || messageId == Guid.Empty)
        {
            return RelayerCommand.Fail(error, "Provide --id with a nonempty message UUID.");
        }

        var connectionString = environment(database.Variable);

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return RelayerCommand.Fail(error, $"Set {database.Variable} to the target database connection string.");
        }

        try
        {
            Write(output, provider switch
            {
                "sqlserver" => await FindSqlServerAsync(connectionString, schema, prefix, sentHistory, messageId).ConfigureAwait(false),
                "mysql" => await FindMySqlAsync(connectionString, prefix, messageId).ConfigureAwait(false),
                _ => await FindPostgreSqlAsync(connectionString, schema, prefix, sentHistory, messageId).ConfigureAwait(false)
            }, keepsHistory: provider != "mysql");
            return 0;
        }
        catch (ArgumentException exception)
        {
            return RelayerCommand.Fail(error, exception.Message);
        }
        catch (InvalidOperationException exception)
        {
            return RelayerCommand.Fail(error, exception.Message);
        }
        catch (DbException)
        {
            return RelayerCommand.Fail(error, $"{database.Name} lookup failed. Check database access and apply the Relayer schema first.");
        }
    }

    private static async Task<Location> FindPostgreSqlAsync(string connectionString, string? schema, string prefix, bool sentHistory, Guid messageId)
    {
        await using var source = NpgsqlDataSource.Create(connectionString);
        var found = await new PostgreSqlMessageLookup(source, new()
        {
            Schema = schema,
            TablePrefix = prefix,
            RetainSentMessages = sentHistory
        }).FindAsync(messageId).ConfigureAwait(false);
        return new(found.MessageId, found.State, found.Destination, found.DeliverAt, found.ClaimToken, found.ClaimExpiresAt,
            found.Attempts, found.LastError, found.SentAt, found.FailedAt, found.Lane, found.LaneOwner, found.LaneExpiresAt,
            found.EarlierRows, [.. found.InboxReceipts.Select(static receipt => (receipt.Consumer, receipt.ProcessedAt))]);
    }

    private static async Task<Location> FindSqlServerAsync(string connectionString, string? schema, string prefix, bool sentHistory, Guid messageId)
    {
        var found = await new SqlServerMessageLookup(connectionString, new()
        {
            Schema = schema,
            TablePrefix = prefix,
            RetainSentMessages = sentHistory
        }).FindAsync(messageId).ConfigureAwait(false);
        return new(found.MessageId, found.State, found.Destination, found.DeliverAt, found.ClaimToken, found.ClaimExpiresAt,
            found.Attempts, found.LastError, found.SentAt, found.FailedAt, found.Lane, found.LaneOwner, found.LaneExpiresAt,
            found.EarlierRows, [.. found.InboxReceipts.Select(static receipt => (receipt.Consumer, receipt.ProcessedAt))]);
    }

    private static async Task<Location> FindMySqlAsync(string connectionString, string prefix, Guid messageId)
    {
        await using var source = new MySqlDataSource(connectionString);
        var found = await new MySqlMessageLookup(source, new()
        {
            TablePrefix = prefix
        }).FindAsync(messageId).ConfigureAwait(false);
        return new(found.MessageId, found.State, found.Destination, found.DeliverAt, found.ClaimToken, found.ClaimExpiresAt,
            found.Attempts, found.LastError, SentAt: null, found.FailedAt, found.Lane, found.LaneOwner, found.LaneExpiresAt,
            found.EarlierRows, [.. found.InboxReceipts.Select(static receipt => (receipt.Consumer, receipt.ProcessedAt))]);
    }

    private static void Write(TextWriter output, Location result, bool keepsHistory)
    {
        output.WriteLine($"Message: {result.MessageId}\nState: {result.State}");

        if (result.State == "not present")
        {
            output.WriteLine(keepsHistory
                ? "May mean never committed, history disabled, or history expired; inbox receipts are independent evidence."
                : "May mean never committed, or already sent; inbox receipts are independent evidence.");
        }

        if (result.Destination is not null)
        {
            output.WriteLine($"Destination: {result.Destination}");
        }

        if (result.DeliverAt is { } due)
        {
            output.WriteLine($"Due: {due:O}");
        }

        if (result.ClaimToken is { } token)
        {
            output.WriteLine($"Claim: {token}; expires: {result.ClaimExpiresAt:O}");
        }

        output.WriteLine($"Attempts: {result.Attempts}; last error: {result.LastError}");

        if (result.SentAt is { } sent)
        {
            output.WriteLine($"Sent: {sent:O}");
        }

        if (result.FailedAt is { } failed)
        {
            output.WriteLine($"Failed: {failed:O}");
        }

        if (result.Lane is { } lane)
        {
            output.WriteLine($"Lane: {lane.ToString(CultureInfo.InvariantCulture)}; owner: {result.LaneOwner}; expires: {result.LaneExpiresAt:O}; earlier rows: {result.EarlierRows?.ToString(CultureInfo.InvariantCulture) ?? "unknown"}");
        }

        foreach (var (consumer, processedAt) in result.InboxReceipts)
        {
            output.WriteLine($"Inbox: {consumer}; processed: {processedAt:O}");
        }
    }

    private static bool TakesValue(string argument)
    {
        return argument is "--id" or "--provider" or "--schema" or "--prefix";
    }

    // The three stores return the same facts through their own public types.
    private sealed record Location(
        Guid MessageId, string State, string? Destination, DateTimeOffset? DeliverAt, Guid? ClaimToken,
        DateTimeOffset? ClaimExpiresAt, int Attempts, string? LastError, DateTimeOffset? SentAt, DateTimeOffset? FailedAt,
        int? Lane, string? LaneOwner, DateTimeOffset? LaneExpiresAt, long? EarlierRows,
        IReadOnlyList<(string Consumer, DateTimeOffset ProcessedAt)> InboxReceipts);
}
