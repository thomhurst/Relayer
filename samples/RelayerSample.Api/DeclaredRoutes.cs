using System.Text;
using System.Text.Json;
using Relayer;
using Relayer.AzureServiceBus;
using Relayer.Kafka;
using Relayer.Pipeline;
using Relayer.Transports;

internal static class DeclaredRoutes
{
    internal sealed record Route(string Transport, string Destination, string Message);

    internal sealed record Declaration(Route Route, string? Handler, string Settings, bool ViaOutbox = false);

    internal static void Map(WebApplication app, string role)
    {
        if (role != "api")
        {
            app.MapGet("/routes", () => Read(app.Services, role));
            return;
        }

        var client = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false })
        {
            Timeout = TimeSpan.FromSeconds(3)
        };
        app.Lifetime.ApplicationStopped.Register(client.Dispose);

        app.MapGet("/routes", async (CancellationToken token) =>
        {
            var dispatcher = Fetch(client, app.Configuration["DispatcherUrl"], token);
            var billing = Fetch(client, app.Configuration["BillingUrl"], token);
            return Results.Text(Draw(Read(app.Services, role), await dispatcher, await billing), "text/plain");
        });
    }

    internal static async Task<Declaration[]?> Fetch(HttpClient client, string? endpoint, CancellationToken token)
    {
        if (string.IsNullOrEmpty(endpoint))
        {
            return null;
        }

        try
        {
            var snapshot = await client.GetFromJsonAsync<Declaration[]>($"{endpoint}/routes", token);
            return snapshot is { Length: > 0 } && snapshot.All(item => item is
            { Route: { Transport: not null, Destination: not null, Message: not null }, Settings: not null })
                ? snapshot
                : null;
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception error) when (error is HttpRequestException or JsonException)
        {
            // A stopped role or an unavailable endpoint leaves a gap. Never expose response bodies or URLs.
            return null;
        }
    }

    // Project only the sample's declarations. Native options, message instances and delegates stay local.
    internal static Declaration[] Read(IServiceProvider services, string role)
    {
        var topology = services.GetRequiredService<ITopology>();
        var messages = services.GetRequiredService<MessageTypeRegistry>();
        var handlers = services.GetRequiredService<HandlerRegistry>();
        var declarations = new List<Declaration>();

        foreach (var transport in topology.Transports)
        {
            var kind = transport.OptionsType == typeof(KafkaTransportOptions) ? "Kafka"
                : transport.OptionsType == typeof(ServiceBusTransportOptions) ? "Service Bus"
                : throw new InvalidOperationException("Unknown sample transport.");

            Route Identify(string destination, Type type)
            {
                if (!messages.TryGetMessageType(type, out var message))
                {
                    throw new InvalidOperationException("Missing wire identity.");
                }

                return new Route($"{kind} ({transport.Name})", destination, message.ToString());
            }

            foreach (var route in transport.Routes)
            {
                // SendViaOutboxAsync is a call-site choice, not part of the transport declaration.
                var viaOutbox = role == "api" && route.MessageType == typeof(BillingOrder);
                declarations.Add(new(Identify(route.Destination, route.MessageType), null,
                    route.HasOrderingKey ? "ordering key" : "no ordering key", viaOutbox));
            }

            foreach (var consumer in transport.Consumers.Cast<ConsumerDefinition<ServiceBusConsumerOptions>>())
            {
                var ordering = consumer.Options.SessionProcessorOptions is null ? "no sessions" : "sessions";
                var policy = consumer.Failure;
                var middleware = services.GetServices<IConsumeMiddleware>().Select(item => item.GetType().Name);
                var jitter = FormattableString.Invariant($"{policy.Jitter * 100:G}%");
                var settings = $"{ordering}, concurrency {consumer.Concurrency}\n" +
                    $"    retry delays: {Delays(policy.RetryDelays)}, jitter {jitter}\n" +
                    $"    redelivery delays: {Delays(policy.RedeliveryDelays)}, native dead-letter queue\n" +
                    $"    middleware: {consumer.PipelineConfiguration.Count} local configuration steps, " +
                    string.Join(" -> ", middleware.Append("Service Bus settlement"));

                foreach (var handler in handlers.Descriptors.Where(consumer.Selects))
                {
                    declarations.Add(new(Identify(consumer.Source, handler.MessageType), handler.HandlerType.Name, settings));
                }
            }
        }

        return declarations.ToArray();
    }

    private static string Delays(TimeSpan[]? delays)
    {
        return delays switch
        {
            null => "default",
            [] => "none",
            _ => string.Join(", ", delays.Select(delay => FormattableString.Invariant($"{delay.TotalMilliseconds} ms")))
        };
    }

    internal static string Draw(Declaration[] api, Declaration[]? dispatcher, Declaration[]? billing)
    {
        var diagram = new StringBuilder("Declared routes (not observed traffic)\n");

        if (dispatcher is null || billing is null)
        {
            diagram.AppendLine("Incomplete coverage. Unavailable:" +
                (dispatcher is null ? " dispatcher" : "") + (billing is null ? " billing" : ""));
        }

        var declarations = api.Select(item => (Service: "api", Item: item))
            .Concat((dispatcher ?? []).Select(item => (Service: "dispatcher", Item: item)))
            .Concat((billing ?? []).Select(item => (Service: "billing", Item: item)));

        foreach (var group in declarations.GroupBy(entry => entry.Item.Route)
                     .OrderBy(group => group.Key.Transport, StringComparer.Ordinal)
                     .ThenBy(group => group.Key.Destination, StringComparer.Ordinal)
                     .ThenBy(group => group.Key.Message, StringComparer.Ordinal))
        {
            diagram.AppendLine().AppendLine(group.Key.Message).Append("  ");

            foreach (var (service, item) in group.Where(entry => entry.Item.Handler is null))
            {
                diagram.Append($"{service} ({item.Settings}) -> ");

                if (item.ViaOutbox)
                {
                    diagram.Append("outbox (orders) -> ");

                    if (!group.Any(entry => entry.Service == "dispatcher"))
                    {
                        diagram.Append("[dispatcher declaration missing] -> ");
                    }
                }
            }

            diagram.AppendLine($"{group.Key.Transport} / {group.Key.Destination}");

            foreach (var (service, item) in group.Where(entry => entry.Item.Handler is not null))
            {
                diagram.AppendLine($"    -> {service} / {item.Handler}").AppendLine($"    {item.Settings}");
            }
        }

        return diagram.ToString();
    }
}
