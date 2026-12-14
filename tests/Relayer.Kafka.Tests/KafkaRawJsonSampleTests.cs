using System.Diagnostics;
using Dekaf.Admin;
using Relayer.TestFixtures;

namespace Relayer.Kafka.Tests;

public class KafkaRawJsonSampleTests
{
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public required KafkaHeaderSnapshotBroker Broker
    {
        get; init;
    }

    [Test]
    public async Task Late_consumer_reports_both_versions_in_order_with_the_same_trace_parent()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await Broker.Started.WaitAsync(token);
        var isolation = TestContext.Current!.Isolation;
        var topic = isolation.GetIsolatedName("raw-orders").ToLowerInvariant();

        await using (var admin = new AdminClientBuilder().WithBootstrapServers(Broker.Bootstrap).Build())
        {
            await admin.CreateTopicsAsync([
                new() { Name = topic, NumPartitions = 1, ReplicationFactor = 1 },
                new() { Name = topic + ".dead-letter", NumPartitions = 1, ReplicationFactor = 1 }
            ], cancellationToken: token);
        }

        var environment = new Dictionary<string, string>
        {
            ["KAFKA_BOOTSTRAP"] = Broker.Bootstrap,
            ["KAFKA_RAW_TOPIC"] = topic,
            ["KAFKA_RAW_GROUP"] = isolation.GetIsolatedName("billing-shadow"),
        };
        await SampleProcess.RunAsync("KafkaRawJson", token, environment, argument: "produce");

        var orders = new List<string>();
        await SampleProcess.RunAsync("KafkaRawJson", token, environment, stopWhen: line =>
        {
            if (line.StartsWith("orders.placed;", StringComparison.Ordinal))
            {
                orders.Add(line);
            }

            return orders.Count == 2;
        });

        var parent = orders[0].Split(' ')[^3];
        await Assert.That(ActivityContext.TryParse(parent, null, out _)).IsTrue();
        await Assert.That(orders[0]).IsEqualTo($"orders.placed;v=1 123 checkout-42 {parent} at 0/0");
        await Assert.That(orders[1]).IsEqualTo($"orders.placed;v=2 123 GBP checkout-42 {parent} at 0/1");
    }
}
