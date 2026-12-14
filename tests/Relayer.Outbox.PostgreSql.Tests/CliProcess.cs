using System.Diagnostics;
using Relayer.Tool;

namespace Relayer.Outbox.PostgreSql.Tests;

internal static class CliProcess
{
    internal static ProcessStartInfo CreateStartInfo()
    {
        // The test output relies on ASP.NET Core's shared framework for some CLI dependencies.
        var assembly = typeof(CliProcess).Assembly.Location;
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };
        start.ArgumentList.Add("exec");
        start.ArgumentList.Add("--runtimeconfig");
        start.ArgumentList.Add(Path.ChangeExtension(assembly, ".runtimeconfig.json"));
        start.ArgumentList.Add("--depsfile");
        start.ArgumentList.Add(Path.ChangeExtension(assembly, ".deps.json"));
        start.ArgumentList.Add(typeof(RelayerCommand).Assembly.Location);

        return start;
    }
}
