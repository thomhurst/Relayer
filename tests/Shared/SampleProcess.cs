using System.Diagnostics;
using System.Text;

namespace Relayer.TestFixtures;

internal static class SampleProcess
{
    internal static async Task<string> RunAsync(
        string sample,
        CancellationToken token,
        Dictionary<string, string>? environment = null,
        string? argument = null,
        Func<string, bool>? stopWhen = null)
    {
        var configuration = new DirectoryInfo(AppContext.BaseDirectory).Parent!.Name;
        var directory = Path.GetFullPath($"../../../../../samples/{sample}/bin/{configuration}/net10.0", AppContext.BaseDirectory);
        var start = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = directory,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
        };
        start.ArgumentList.Add($"{sample}.dll");

        if (argument is not null)
        {
            start.ArgumentList.Add(argument);
        }

        if (environment is not null)
        {
            foreach (var (key, value) in environment)
            {
                start.Environment[key] = value;
            }
        }

        using var process = Process.Start(start)!;
        var output = new StringBuilder();
        var error = process.StandardError.ReadToEndAsync();

        try
        {
            while (await process.StandardOutput.ReadLineAsync(token) is { } line)
            {
                output.AppendLine(line);

                if (stopWhen?.Invoke(line) == true)
                {
                    return output.ToString();
                }
            }

            await process.WaitForExitAsync(token);

            if (process.ExitCode != 0 || stopWhen is not null)
            {
                throw new InvalidOperationException($"{sample} exited unexpectedly with code {process.ExitCode}.");
            }

            return output.ToString();
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }

            await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
            Console.WriteLine($"{sample} {argument}{Environment.NewLine}{output}{await error.WaitAsync(TimeSpan.FromSeconds(10))}");
        }
    }
}
