using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.Transports;

namespace Relayer.RabbitMQ.Streams;

/// <summary>Registers named RabbitMQ Streams transports backed by the native stream client.</summary>
public static class RabbitMqStreamsBuilderExtensions
{
    /// <summary>Registers stream topology, confirmed sends and consumers that resume from broker-stored offsets.</summary>
    /// <remarks>Routes and consumers accept the name of a stream or a super stream.</remarks>
    public static IRelayerBuilder RabbitMQStreams(this IRelayerBuilder builder, string name,
        Action<TransportBuilder<RabbitMqStreamsOptions, RabbitMqStreamsConsumerOptions>> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(configure);
        builder.AddTransport<RabbitMqStreamsOptions, RabbitMqStreamsConsumerOptions>(name, transport =>
        {
            transport.SendDefaults = new()
            {
                HeaderNames = new(RabbitMqStreamProducer.HeaderPrefix)
            };
            configure(transport);
        });
        builder.Services.AddKeyedSingleton<RabbitMqStreamsTransport>(name, (provider, _) => new(name,
            provider.GetRequiredService<IOptionsMonitor<RabbitMqStreamsOptions>>().Get(name),
            provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name),
            provider.GetRequiredService<MessageTracing>(), provider.GetService<ILoggerFactory>()));
        builder.Services.AddSingleton<ITransport>(provider => provider.GetRequiredKeyedService<RabbitMqStreamsTransport>(name));
        builder.Services.AddKeyedSingleton<RabbitMqStreamsHostedService>(name, (provider, _) => new RabbitMqStreamsHostedService(provider, name));
        builder.Services.AddKeyedSingleton<IConsumerControl>(name, (provider, key) => provider.GetRequiredKeyedService<RabbitMqStreamsHostedService>(key));
        builder.Services.AddSingleton<IHostedService>(provider => provider.GetRequiredKeyedService<RabbitMqStreamsHostedService>(name));
        return builder;
    }
}
