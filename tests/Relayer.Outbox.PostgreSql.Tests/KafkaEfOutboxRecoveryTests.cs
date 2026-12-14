extern alias KafkaSample;

using System.Diagnostics;
using Dapper;
using Dekaf.Admin;
using Npgsql;

namespace Relayer.Outbox.PostgreSql.Tests;

[ClassDataSource<KafkaInboxBroker>(Shared = SharedType.PerTestSession)]
public class KafkaEfOutboxRecoveryTests(KafkaInboxBroker broker)
{
    [Test]
    public async Task Committed_order_survives_restart_and_billing_retries_before_committing_one_receipt()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        var topic = TestContext.Current!.Isolation.GetIsolatedName("sample-orders").ToLowerInvariant();
        await using var database = new PostgreSqlFixture();
        await database.StartAsync();
        await broker.Started.WaitAsync(token);
        await using var admin = new AdminClientBuilder().WithBootstrapServers(broker.Bootstrap).Build();
        await admin.CreateTopicsAsync([
            new() { Name = topic, NumPartitions = 1, ReplicationFactor = 1 },
            new() { Name = topic + ".errors", NumPartitions = 1, ReplicationFactor = 1 }
        ], cancellationToken: token);

        try
        {
            await using var connection = new NpgsqlConnection(database.ConnectionString);
            await connection.OpenAsync(token);
            var order = database.Database;
            await RunSampleAsync("--CommitOnly", order, topic, database.ConnectionString, token);

            var id = await connection.QuerySingleAsync<Guid>(new CommandDefinition("""
                SELECT id FROM relayer_outbox
                WHERE status = 'pending' AND destination = @topic
                  AND EXISTS (SELECT FROM "Orders" WHERE "Id" = @order)
                  AND NOT EXISTS (SELECT FROM relayer_inbox)
                """, new
            {
                topic,
                order
            }, cancellationToken: token));

            await RunSampleAsync("--FailFirstFor", order, topic, database.ConnectionString, token, async process =>
            {
                var received = $"Received committed order {order}";
                await ReadUntilAsync(process, received, token);
                await ReadUntilAsync(process, "Simulated failure after logging and before inbox commit.", token);
                await ReadUntilAsync(process, received, token);

                const string Recovered = """
                    SELECT EXISTS (SELECT FROM "Orders" WHERE "Id" = @order)
                       AND NOT EXISTS (SELECT FROM relayer_outbox)
                       AND (SELECT count(*) FROM relayer_inbox
                            WHERE consumer = 'sample-billing' AND message_id = @id) = 1
                    """;
                var query = new CommandDefinition(Recovered, new
                {
                    order,
                    id
                }, cancellationToken: token);

                while (!await connection.QuerySingleAsync<bool>(query))
                {
                    await Assert.That(process.HasExited).IsFalse();
                    await Task.Delay(100, token);
                }
            });
        }
        finally
        {
            await admin.DeleteTopicsAsync([topic, topic + ".errors"]);
        }
    }

    private async Task RunSampleAsync(string option, string order, string topic, string connectionString,
        CancellationToken token, Func<Process, Task>? verifyRecovery = null)
    {
        var start = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true
        };
        start.Environment["ConnectionStrings__Orders"] = connectionString;
        start.Environment["Kafka__BootstrapServers"] = broker.Bootstrap;
        start.Environment["Kafka__OrdersTopic"] = topic;
        start.Environment["Kafka__BillingGroup"] = topic;
        // The sample targets net10.0, but the copied dependencies match the test project's target.
        var assembly = typeof(KafkaEfOutboxRecoveryTests).Assembly.Location;
        start.ArgumentList.Add("exec");
        start.ArgumentList.Add("--runtimeconfig");
        start.ArgumentList.Add(Path.ChangeExtension(assembly, ".runtimeconfig.json"));
        start.ArgumentList.Add("--depsfile");
        start.ArgumentList.Add(Path.ChangeExtension(assembly, ".deps.json"));
        start.ArgumentList.Add(typeof(KafkaSample::OrderPlaced).Assembly.Location);
        start.ArgumentList.Add("--urls");
        start.ArgumentList.Add("http://127.0.0.1:0");
        start.ArgumentList.Add(option);
        start.ArgumentList.Add(order);

        using var process = Process.Start(start)!;
        var errors = process.StandardError.ReadToEndAsync();

        try
        {
            if (verifyRecovery is null)
            {
                Console.WriteLine(await process.StandardOutput.ReadToEndAsync(token));
                await process.WaitForExitAsync(token);
                await Assert.That(process.ExitCode).IsEqualTo(0);
            }
            else
            {
                await verifyRecovery(process);
            }
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync();
            }

            Console.WriteLine(await errors);
        }
    }

    private static async Task ReadUntilAsync(Process process, string expected, CancellationToken token)
    {
        while (await process.StandardOutput.ReadLineAsync(token) is { } line)
        {
            Console.WriteLine(line);

            if (line.Contains(expected, StringComparison.Ordinal))
            {
                return;
            }
        }

        throw new InvalidOperationException($"Sample exited before logging '{expected}'.");
    }
}
