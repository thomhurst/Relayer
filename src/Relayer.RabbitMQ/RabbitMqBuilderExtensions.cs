using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

/// <summary>Registers native RabbitMQ connections, topology, confirmed sends and durable consumers.</summary>
public static class RabbitMqBuilderExtensions
{
    /// <summary>Configures native basic properties for one send. The object is borrowed until send completion.</summary>
    public static SendOptions RabbitMQ(this SendOptions options, Action<BasicProperties> configure)
    {
        return options.ConfigureNative(configure);
    }

    /// <summary>Registers a named RabbitMQ connection and explicitly declared consumers.</summary>
    public static IRelayerBuilder RabbitMQ(this IRelayerBuilder builder, string name,
        Action<TransportBuilder<RabbitMqTransportOptions, RabbitMqConsumerOptions>> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(configure);
        builder.AddTransport<RabbitMqTransportOptions, RabbitMqConsumerOptions>(name, transport =>
        {
            transport.SetRouteDestinationNormalizer(static destination =>
            {
                var (exchange, routingKey) = RabbitMqSendEndpoint.ParseDestination(destination);
                return exchange + ":" + routingKey;
            });
            transport.SendDefaults = new()
            {
                HeaderNames = new("cloudEvents:")
            };
            configure(transport);
        });
        builder.Services.AddSingleton<ITransport>(provider =>
        {
            var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
            var options = provider.GetRequiredService<IOptionsMonitor<RabbitMqTransportOptions>>().Get(name);
            var handlers = provider.GetRequiredService<HandlerRegistry>();

            foreach (var declaration in definition.Consumers)
            {
                RabbitMqConsumer.Validate((ConsumerDefinition<RabbitMqConsumerOptions>)declaration, handlers, options.Queues);
            }

            return new RabbitMqNativeTransport(name,
                options,
                definition.Routes.Select(route => route.Destination).Concat(definition.Consumers.SelectMany(declaration =>
                    new[] { declaration.Source, declaration.Failure.DeadLetterEndpoint ?? RabbitMqConsumer.DefaultDeadLetterEndpoint(declaration.Source) })), provider.GetRequiredService<MessageTracing>(), provider.GetRequiredService<RelayerInstrumentation>(),
                provider.GetService<ILogger<RabbitMqNativeTransport>>());
        });
        builder.Services.AddKeyedSingleton<IDeadLetterManager>(name, (provider, _) =>
        {
            var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
            return new RabbitMqDeadLetterManager(RabbitMqNativeTransport.Resolve(provider, name), definition.Consumers);
        });
        builder.Services.AddKeyedSingleton<RabbitMqConsumerControl>(name, (provider, _) => new RabbitMqConsumerControl(provider, name));
        builder.Services.AddKeyedSingleton<IConsumerControl>(name, (provider, key) => provider.GetRequiredKeyedService<RabbitMqConsumerControl>(key));
        builder.Services.AddSingleton<IHostedService>(provider => new RabbitMqHostedService(provider.GetRequiredKeyedService<RabbitMqConsumerControl>(name)));
        return builder;
    }
}

/// <summary>Native consumer channel, QoS and failure configuration.</summary>
public sealed class RabbitMqConsumerOptions
{
    /// <summary>Native channel options. ConsumerDispatchConcurrency must match Concurrency, or stay 1 for a batch handler.</summary>
    public CreateChannelOptions ChannelOptions
    {
        get; set;
    } = new(false, false, consumerDispatchConcurrency: 1);

    /// <summary>Native per-consumer prefetch count; zero means unlimited. A batch handler needs at least the batch size times Concurrency.</summary>
    public ushort PrefetchCount
    {
        get; set;
    } = 1;

    /// <summary>Native exclusive-consumer flag.</summary>
    public bool Exclusive
    {
        get; set;
    }

    /// <summary>Optional circuit breaker that pauses this consumer when most of its messages fail. Disabled by default.</summary>
    /// <remarks>Opening cancels the native consumer, so the queue keeps its messages. After the break, one message tests recovery.
    /// Counts each message, also those of a batch handler. Only failures classified as retryable count.
    /// Startup rejects a queue declared with AutoDelete, because the broker deletes it on cancel.</remarks>
    public ConsumerCircuitOptions? CircuitBreaker
    {
        get; set;
    }

    /// <summary>Native consume arguments passed unchanged.</summary>
    public IDictionary<string, object?>? Arguments
    {
        get; set;
    }
}
