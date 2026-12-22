using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.AzureServiceBus;

/// <summary>Registers named Service Bus transports with native topology declarations and processors.</summary>
public static class ServiceBusBuilderExtensions
{
    /// <summary>Declares native queue/topic sending and queue or subscription processors.</summary>
    public static IRelayerBuilder ServiceBus(this IRelayerBuilder builder, string name,
        Action<TransportBuilder<ServiceBusTransportOptions, ServiceBusConsumerOptions>> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);
        builder.Services.TryAddSingleton<ServiceBusTopologyExporter>();
        builder.AddTransport<ServiceBusTransportOptions, ServiceBusConsumerOptions>(name, transport =>
        {
            transport.SetRouteDestinationNormalizer(static destination => destination.ToUpperInvariant(),
                normalizeConsumerSources: true);
            transport.SendDefaults = new()
            {
                HeaderNames = ServiceBusMessageBinding.CloudEventsHeaders
            };
            configure(transport);
        });
        builder.Services.AddKeyedSingleton<ServiceBusSendTransport>(name, (provider, _) =>
        {
            var configuration = provider.GetRequiredService<RelayerConfiguration>();
            var definition = configuration.Transports.Single(item => item.Name == name);
            var declaredOptions = provider.GetRequiredService<IOptionsMonitor<ServiceBusTransportOptions>>().Get(name);
            var options = declaredOptions;

            if ((options.Client is null) == string.IsNullOrWhiteSpace(options.ConnectionString))
            {
                throw new InvalidOperationException($"Service Bus transport '{name}': configure exactly one of Client or ConnectionString.");
            }

            ArgumentNullException.ThrowIfNull(options.ClientOptions);
            var mode = definition.TopologyMode ?? configuration.TopologyMode;
            // With no topology checks, the routes and consumers already name every entity (#853).
            if (mode == TopologyMode.None)
            {
                options = options.WithImpliedDeclarations(definition.Routes.Select(route => route.Destination), definition.Consumers);
            }

            ServiceBusSendTransport.ValidateDeclarations(name, options, definition.Routes.Select(route => route.Destination));

            var handlers = provider.GetRequiredService<HandlerRegistry>();

            foreach (var consumer in definition.Consumers)
            {
                ServiceBusConsumer.ValidateDeclaration(name, options, (ConsumerDefinition<ServiceBusConsumerOptions>)consumer, handlers);
            }

            ValidateHostedRouteHeaders(definition, handlers);

            var admin = options.AdministrationClient;

            if (mode == TopologyMode.Provision && admin is null)
            {
                admin = options.ConnectionString is { } connection ? new ServiceBusAdministrationClient(connection)
                    : throw new InvalidOperationException($"Service Bus transport '{name}': Provision requires AdministrationClient when using a caller-owned Client.");
            }
            // Validate never constructs or calls an administration client.
            var client = options.Client ?? new ServiceBusClient(options.ConnectionString!, options.ClientOptions);
            var logging = provider.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance;
            return new ServiceBusSendTransport(name, client, options.Client is null, options,
                definition.Routes.Select(route => route.Destination), mode, admin,
                provider.GetRequiredService<MessageTracing>(), logging, definition.Consumers, definition.Routes,
                provider.GetRequiredService<MessageTypeRegistry>(), declaredOptions);
        });
        builder.Services.AddSingleton<ITransport>(provider => provider.GetRequiredKeyedService<ServiceBusSendTransport>(name));
        builder.Services.AddKeyedSingleton<IDeadLetterManager>(name, (provider, _) =>
        {
            var transport = provider.GetRequiredKeyedService<ServiceBusSendTransport>(name);
            var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
            return new ServiceBusDeadLetterManager(transport.Client, definition.Consumers);
        });
        builder.Services.AddKeyedSingleton<ServiceBusHostedService>(name, (provider, _) => new ServiceBusHostedService(provider, name));
        builder.Services.AddKeyedSingleton<IConsumerControl>(name, (provider, key) => provider.GetRequiredKeyedService<ServiceBusHostedService>(key));
        builder.Services.AddSingleton<IHostedService>(provider => provider.GetRequiredKeyedService<ServiceBusHostedService>(name));
        return builder;
    }

    private static void ValidateHostedRouteHeaders(TransportDefinition definition, HandlerRegistry handlers)
    {
        string receiveTypeHeader = ServiceBusMessageBinding.CloudEventsHeaders.Type;

        foreach (var route in definition.Routes)
        {
            string sendTypeHeader = route.SendOptions.HeaderNames.Type;

            if (route.SendOptions.EnvelopeMode == MessageEnvelopeMode.CloudEvents &&
                sendTypeHeader != receiveTypeHeader &&
                definition.Consumers.Any(consumer =>
                    string.Equals(consumer.Source, route.Destination, StringComparison.OrdinalIgnoreCase) &&
                    handlers.Descriptors.Any(handler => handler.MessageType == route.MessageType && consumer.Selects(handler))))
            {
                throw new InvalidOperationException(
                    $"Service Bus transport '{definition.Name}': the CloudEvents send route for '{route.MessageType.Name}' " +
                    $"to destination '{route.Destination}' writes '{sendTypeHeader}'. Hosted consumers require '{receiveTypeHeader}'. " +
                    "Use the Service Bus default SendRouteOptions.HeaderNames.");
            }
        }
    }

    /// <summary>Customises the native outgoing Service Bus message immediately before sending.</summary>
    public static SendOptions ServiceBus(this SendOptions options, Action<ServiceBusMessage> configure)
    {
        return options.ConfigureNative(configure);
    }

    /// <summary>
    /// Customises the native Service Bus message for every send on this route, including outbox dispatch of stored rows.
    /// The callback gets the serialized send (body, headers, ordering key), not the message object, so dispatch never deserializes.
    /// It runs before a per-send callback and before CloudEvents properties are written. Use a static lambda; do not retain either argument.
    /// </summary>
    /// <remarks>The route must use the CloudEvents envelope: dispatch identifies the route by its type header.</remarks>
    public static RouteBuilder<TMessage> ServiceBus<TMessage>(this RouteBuilder<TMessage> route,
        Action<OutgoingMessage, ServiceBusMessage> configure)
    {
        ArgumentNullException.ThrowIfNull(route);
        return route.ConfigureNative(typeof(ServiceBusTransportOptions), configure);
    }
}

/// <summary>Native processor configuration and the common durable failure policy.</summary>
public sealed class ServiceBusConsumerOptions
{
    /// <summary>The subscription when Source names a topic; null means Source names a queue.</summary>
    public string? Subscription
    {
        get; set;
    }

    /// <summary>Native non-session options, passed unchanged. Auto-complete and ReceiveAndDelete are unsupported.
    /// MaxConcurrentCalls must match Concurrency, or the batch size times Concurrency for a batch handler.</summary>
    public ServiceBusProcessorOptions ProcessorOptions
    {
        get; set;
    } = new()
    {
        AutoCompleteMessages = false
    };

    /// <summary>Selects a native session processor when non-null. Disable AutoCompleteMessages and use PeekLock.
    /// Batch handlers do not support sessions.</summary>
    public ServiceBusSessionProcessorOptions? SessionProcessorOptions
    {
        get; set;
    }

    /// <summary>Optional failure-rate circuit. Stops native processing while open and admits one recovery probe.
    /// Startup rejects it on a consumer with a batch handler.</summary>
    public ConsumerCircuitOptions? CircuitBreaker
    {
        get; set;
    }
}
