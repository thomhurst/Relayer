using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Relayer.Aspire.Tests;

public class DeclaredRoutesTests
{
    [Test]
    public async Task Sample_links_the_outbox_to_the_selected_handler_and_separates_same_named_destinations()
    {
        var api = Read("api");
        var dispatcher = Read("dispatcher");
        var billing = Read("billing");
        using var client = new HttpClient(new SnapshotHandler(billing));
        var received = await DeclaredRoutes.Fetch(client, "http://billing", CancellationToken.None);
        var diagram = DeclaredRoutes.Draw(api, dispatcher, received).ReplaceLineEndings("\n");

        await Assert.That(diagram).Contains("Declared routes (not observed traffic)");
        await Assert.That(diagram).Contains("sample.kafka-order;v=1\n  api (no ordering key) -> Kafka (events) / orders");
        await Assert.That(diagram).Contains("sample.servicebus-order;v=1\n  api (no ordering key) -> Service Bus (commands) / orders");
        await Assert.That(diagram).Contains("sample.billing-order;v=1\n  api (no ordering key) -> outbox (orders) -> " +
            "dispatcher (no ordering key) -> Service Bus (commands) / billing-orders\n    -> billing / BillingHandler");
        await Assert.That(diagram).Contains("no sessions");
        await Assert.That(diagram).Contains("retry delays: 200 ms, jitter 20%");
        await Assert.That(diagram).Contains("native dead-letter queue");
        await Assert.That(diagram).Contains("middleware: 0 local configuration steps, Service Bus settlement");
        await Assert.That(diagram).DoesNotContain("Incomplete");
        await Assert.That(diagram).IsEqualTo(DeclaredRoutes.Draw(api.Reverse().ToArray(), dispatcher, billing).ReplaceLineEndings("\n"));

        var json = JsonSerializer.Serialize(new[] { api, dispatcher, billing });
        await Assert.That(json).DoesNotContain("secret");
        await Assert.That(json).DoesNotContain("SharedAccessKey");
        await Assert.That(json).DoesNotContain("Fail");
        await Assert.That(diagram).DoesNotContain("secret");
    }

    [Test]
    public async Task Missing_services_leave_visible_gaps_without_error_details()
    {
        using var client = new HttpClient(new SnapshotHandler(null));
        var missing = await DeclaredRoutes.Fetch(client, "http://secret", CancellationToken.None);
        var diagram = DeclaredRoutes.Draw(Read("api"), missing, Read("billing"));
        await Assert.That(diagram).Contains("Incomplete coverage. Unavailable: dispatcher");
        await Assert.That(diagram).Contains("[dispatcher declaration missing]");
        await Assert.That(diagram).Contains("BillingHandler");
        await Assert.That(diagram).DoesNotContain("secret");

        using var empty = new HttpClient(new SnapshotHandler([]));
        await Assert.That(await DeclaredRoutes.Fetch(empty, "http://billing", CancellationToken.None)).IsNull();

        var partial = DeclaredRoutes.Draw(Read("api"), Read("dispatcher"), missing);
        await Assert.That(partial).Contains("Incomplete coverage. Unavailable: billing");
        await Assert.That(partial).DoesNotContain("BillingHandler");
    }

    private static DeclaredRoutes.Declaration[] Read(string role)
    {
        var services = new ServiceCollection();
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:kafka"] = "secret:9092",
            ["ConnectionStrings:servicebus"] = "Endpoint=sb://secret/;SharedAccessKeyName=test;SharedAccessKey=secret"
        }).Build();
        SampleMessaging.Register(services, configuration, role);
        using var provider = services.BuildServiceProvider();
        return DeclaredRoutes.Read(provider, role);
    }

    private sealed class SnapshotHandler(DeclaredRoutes.Declaration[]? snapshot) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            return Task.FromResult(snapshot is null
                ? new HttpResponseMessage(HttpStatusCode.ServiceUnavailable) { Content = new StringContent("secret") }
                : new HttpResponseMessage(HttpStatusCode.OK) { Content = JsonContent.Create(snapshot) });
        }
    }
}
