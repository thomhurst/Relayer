using System.Globalization;
using Npgsql;
using Relayer.Outbox.MySql;
using Relayer.Outbox.PostgreSql;
using Relayer.Outbox.SqlServer;

namespace Relayer.Tool;

internal static class RelayerCommand
{
    private const string SupportedProviders = "Supported --provider values: postgres, sqlserver, mysql.";

    public static async Task<int> RunAsync(string[] args, TextWriter output, TextWriter error)
    {
        if (args.Length >= 2 && args[0] == "topology" && args[1] == "export")
        {
            return await TopologyExportCommand.RunAsync(args, output, error).ConfigureAwait(false);
        }

        if (args.Length < 2 || args[0] != "message" || args[1] != "locate")
        {
            return Run(args, output, error);
        }

        string? id = null, schema = null;
        var prefix = "relayer_";
        var sentHistory = false;
        var seen = new HashSet<string>(StringComparer.Ordinal);

        for (var i = 2; i < args.Length; i++)
        {
            if (!seen.Add(args[i]))
            {
                return Fail(error, "Repeated lookup option.");
            }

            if (args[i] == "--sent-history")
            {
                sentHistory = true;
                continue;
            }

            if (i + 1 == args.Length
                || (args[i] is "--id" or "--schema" or "--prefix"
                    && args[i + 1] is "--id" or "--schema" or "--prefix" or "--sent-history"))
            {
                return Fail(error, $"Incomplete lookup option: {args[i]}.");
            }

            switch (args[i])
            {
                case "--id":
                    id = args[i + 1];
                    break;
                case "--schema":
                    schema = args[i + 1];
                    break;
                case "--prefix":
                    prefix = args[i + 1];
                    break;
                default:
                    return Fail(error, $"Unknown lookup option: {args[i]}");
            }

            i++;
        }

        if (!Guid.TryParse(id, out var messageId) || messageId == Guid.Empty)
        {
            return Fail(error, "Provide --id with a nonempty message UUID.");
        }

        var connectionString = Environment.GetEnvironmentVariable("RELAYER_POSTGRES_CONNECTION_STRING");

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return Fail(error, "Set RELAYER_POSTGRES_CONNECTION_STRING to the target database connection string.");
        }

        try
        {
            await using var source = NpgsqlDataSource.Create(connectionString);
            var result = await new PostgreSqlMessageLookup(source, new()
            {
                Schema = schema,
                TablePrefix = prefix,
                RetainSentMessages = sentHistory
            })
                .FindAsync(messageId).ConfigureAwait(false);
            output.WriteLine($"Message: {result.MessageId}\nState: {result.State}");

            if (result.State == "not present")
            {
                output.WriteLine("May mean never committed, history disabled, or history expired; inbox receipts are independent evidence.");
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

            foreach (var receipt in result.InboxReceipts)
            {
                output.WriteLine($"Inbox: {receipt.Consumer}; processed: {receipt.ProcessedAt:O}");
            }

            return 0;
        }
        catch (ArgumentException exception)
        {
            return Fail(error, exception.Message);
        }
        catch (InvalidOperationException exception)
        {
            return Fail(error, exception.Message);
        }
        catch (NpgsqlException)
        {
            return Fail(error, "PostgreSQL lookup failed. Check database access and apply the Relayer schema first.");
        }
    }

    public static int Run(string[] args, TextWriter output, TextWriter error)
    {
        if (args is ["--help"] or ["-h"])
        {
            output.WriteLine(TopologyExportCommand.Usage);
            output.WriteLine("dotnet relayer message locate --id <UUID> [--schema public] [--prefix relayer_] [--sent-history] (uses RELAYER_POSTGRES_CONNECTION_STRING)");
            output.WriteLine("dotnet relayer db script --provider postgres [--schema public] [--prefix relayer_]");
            output.WriteLine("dotnet relayer db script --provider sqlserver [--schema dbo] [--prefix relayer_]");
            output.WriteLine("dotnet relayer db script --provider mysql [--prefix relayer_]");
            return 0;
        }

        if (args.Length < 2 || args[0] != "db" || args[1] != "script")
        {
            return Fail(error, "Expected: topology export, db script or message locate. Run --help for usage.");
        }

        string? provider = null;
        string? schema = null;
        var prefix = "relayer_";
        var seen = new HashSet<string>(StringComparer.Ordinal);

        for (var i = 2; i < args.Length; i += 2)
        {
            string option = args[i];

            if (i + 1 == args.Length || !IsScriptOption(option) || IsScriptOption(args[i + 1]) || !seen.Add(option))
            {
                return Fail(error, $"Unknown, repeated or incomplete option: {option}");
            }

            switch (option)
            {
                case "--provider":
                    provider = args[i + 1];
                    break;
                case "--schema":
                    schema = args[i + 1];
                    break;
                case "--prefix":
                    prefix = args[i + 1];
                    break;
            }
        }

        if (provider is null)
        {
            return Fail(error, $"Missing --provider. {SupportedProviders}");
        }

        if (provider == "mysql" && schema is not null)
        {
            return Fail(error, "--schema is not supported with --provider mysql. Apply the script to the database that holds the tables.");
        }

        try
        {
            var script = provider switch
            {
                "postgres" => PostgreSqlOutboxSchema.CreateScript(new() { Schema = schema, TablePrefix = prefix }),
                "sqlserver" => SqlServerOutboxSchema.CreateScript(new() { Schema = schema, TablePrefix = prefix }),
                "mysql" => MySqlOutboxSchema.CreateScript(new() { TablePrefix = prefix }),
                _ => null
            };

            if (script is null)
            {
                return Fail(error, $"Unknown provider: {provider}. {SupportedProviders}");
            }

            output.Write(script);
            return 0;
        }
        catch (ArgumentException exception)
        {
            return Fail(error, exception.Message);
        }
    }

    private static bool IsScriptOption(string argument)
    {
        return argument is "--provider" or "--schema" or "--prefix";
    }

    private static int Fail(TextWriter error, string message)
    {
        error.WriteLine(message);
        return 1;
    }
}
