using Relayer.Outbox.MySql;
using Relayer.Outbox.PostgreSql;
using Relayer.Outbox.SqlServer;

namespace Relayer.Tool;

internal static class RelayerCommand
{
    internal const string SupportedProviders = "Supported --provider values: postgres, sqlserver, mysql.";

    public static async Task<int> RunAsync(string[] args, TextWriter output, TextWriter error,
        Func<string, string?>? environment = null)
    {
        if (args.Length >= 2 && args[0] == "topology" && args[1] == "export")
        {
            return await TopologyExportCommand.RunAsync(args, output, error).ConfigureAwait(false);
        }

        if (args.Length >= 2 && args[0] == "message" && args[1] == "locate")
        {
            return await MessageLocateCommand.RunAsync(args, output, error, environment ?? Environment.GetEnvironmentVariable).ConfigureAwait(false);
        }

        return Run(args, output, error);
    }

    public static int Run(string[] args, TextWriter output, TextWriter error)
    {
        if (args is ["--help"] or ["-h"])
        {
            output.WriteLine(TopologyExportCommand.Usage);
            output.WriteLine(MessageLocateCommand.Usage);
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

    internal static int Fail(TextWriter error, string message)
    {
        error.WriteLine(message);
        return 1;
    }
}
