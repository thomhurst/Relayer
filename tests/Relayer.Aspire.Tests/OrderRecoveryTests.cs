using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json.Serialization;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Dotnet;
using Aspire.Hosting.Testing;
using Microsoft.Extensions.DependencyInjection;
using TUnit.Core.Interfaces;

namespace Relayer.Aspire.Tests;

[ClassDataSource<OrderRecoveryFixture>(Shared = SharedType.PerTestSession)]
public class OrderRecoveryTests(OrderRecoveryFixture fixture)
{
    [Test]
    public async Task Committed_order_ages_until_dispatch_then_reaches_billing_with_its_original_trace()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        var app = fixture.App;
        using var api = app.CreateHttpClient("api");
        using var response = await api.PostAsync("/orders", null, token);
        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
        var receipt = await response.Content.ReadFromJsonAsync<Receipt>(token);
        var traceId = ActivityTraceId.CreateFromString(receipt!.TraceId);

        var first = await ReadOutboxAsync();
        await Assert.That(first.Pending).IsEqualTo(1);
        await Assert.That(first.OldestSeconds).IsNotNull();

        Snapshot current;

        do
        {
            await Task.Delay(250, token);
            current = await ReadOutboxAsync();
            await Assert.That(current.Pending).IsEqualTo(1);
            await Assert.That(current.OldestSeconds).IsNotNull();
        }
        while (current.OldestSeconds <= first.OldestSeconds + 1);

        var start = await app.ResourceCommands.ExecuteCommandAsync("dispatcher", KnownResourceCommands.StartCommand, token);
        await Assert.That(start.Success).IsTrue();

        while ((current = await ReadOutboxAsync()).Pending != 0)
        {
            await Task.Delay(250, token);
        }

        await Assert.That(current.OldestSeconds).IsNull();
        await WaitForBillingAsync(app, traceId, token);

        async Task<Snapshot> ReadOutboxAsync()
        {
            return (await api.GetFromJsonAsync<Snapshot>("/outbox", token))!;
        }
    }

    private static async Task WaitForBillingAsync(DistributedApplication app, ActivityTraceId traceId, CancellationToken token)
    {
        var logs = app.Services.GetRequiredService<ResourceLoggerService>();
        var billing = await app.ResourceNotifications.WaitForResourceHealthyAsync("billing", token);
        var scope = $"TraceId:{traceId}";

        await foreach (var batch in logs.WatchAsync(billing.ResourceId).WithCancellation(token))
        {
            foreach (var line in batch)
            {
                if (line.Content.Contains("Processing billing request", StringComparison.Ordinal))
                {
                    await Assert.That(line.Content).Contains(scope);
                    return;
                }
            }
        }

        throw new InvalidOperationException("Billing stopped before processing the order.");
    }

    private sealed record Receipt(string TraceId);

    private sealed record Snapshot([property: JsonRequired] long Pending, [property: JsonRequired] double? OldestSeconds);
}

// Only this scenario starts the sample. Aspire owns fresh PostgreSQL and emulator containers and assigns ports.
public sealed class OrderRecoveryFixture : IAsyncInitializer, IAsyncDisposable
{
    public DistributedApplication App
    {
        get; private set;
    } = null!;

    public async Task InitializeAsync()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(4));
        var token = timeout.Token;
        var builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.RelayerSample_AppHost>(token);

        // Aspire's TCP proxy can accept a connection without forwarding it, which stalls a health check until the
        // deadline (#2179). Connect every client directly. Ports stay dynamic.
        foreach (var endpoint in builder.Resources.SelectMany(resource => resource.Annotations.OfType<EndpointAnnotation>()))
        {
            endpoint.IsProxied = false;
            endpoint.TargetHost = IPAddress.Loopback.ToString();
        }

        builder.CreateResourceBuilder<DotnetProjectResource>("dispatcher").WithExplicitStart();
        builder.CreateResourceBuilder<DotnetProjectResource>("billing")
            .WithEnvironment("Logging__Console__FormatterName", "simple")
            .WithEnvironment("Logging__Console__FormatterOptions__SingleLine", "true")
            .WithEnvironment("Logging__Console__FormatterOptions__IncludeScopes", "true");

        App = await builder.BuildAsync(token);

        try
        {
            await App.StartAsync(token);
            await App.ResourceNotifications.WaitForResourceHealthyAsync("api", token);
        }
        catch
        {
            await DisposeAsync();
            throw;
        }
    }

    public ValueTask DisposeAsync()
    {
        return App.DisposeAsync();
    }
}
