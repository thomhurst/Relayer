using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Relayer.HealthChecks;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

/// <summary>Registers optional native health adapters without adding health dependencies to the transport.</summary>
public static class RabbitMqHealthServiceCollectionExtensions
{
    /// <summary>Registers native read-only connectivity and receiver liveness under the exact RabbitMQ transport name.</summary>
    /// <remarks>Also call AddRelayerHealthChecks to register the checks. Call before starting the application host.</remarks>
    public static IServiceCollection AddRelayerRabbitMqHealthProviders(this IServiceCollection services, string name)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        services.TryAddKeyedSingleton<ITransportHealthProbe>(name, (provider, _) =>
            new RabbitMqHealthProvider(RabbitMqNativeTransport.Resolve(provider, name)));
        services.TryAddKeyedSingleton<IConsumerHealthProvider>(name, (provider, _) =>
            new RabbitMqHealthProvider(RabbitMqNativeTransport.Resolve(provider, name)));

        if (!services.Any(descriptor => descriptor.ServiceType == typeof(HealthRegistration) && Equals(descriptor.ServiceKey, name)))
        {
            services.AddKeyedSingleton(name, new HealthRegistration());
            services.AddSingleton<IHostedService>(provider => new RabbitMqHealthStartup(provider, name));
        }

        return services;
    }

    private sealed class HealthRegistration;

    private sealed class RabbitMqHealthStartup(IServiceProvider provider, string name) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var transport = RabbitMqNativeTransport.Resolve(provider, name);
            transport.HealthTracking = true;
            return Task.CompletedTask;
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StartedAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StoppingAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StoppedAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }
    }

    private sealed class RabbitMqHealthProvider(RabbitMqNativeTransport transport) : ITransportHealthProbe, IConsumerHealthProvider
    {
        public ValueTask<HealthCheckResult> CheckAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (!transport.IsConnected)
            {
                return ValueTask.FromResult(HealthCheckResult.Unhealthy("Native RabbitMQ connection is closed or recovering."));
            }

            foreach (var consumer in transport.Consumers)
            {
                if (!consumer.HasUsableChannel)
                {
                    return ValueTask.FromResult(HealthCheckResult.Unhealthy($"Native RabbitMQ channel of consumer '{consumer.Declaration.Source}' is closed or recovering."));
                }
            }

            return ValueTask.FromResult(HealthCheckResult.Healthy("Native RabbitMQ connection and consumer channels are open."));
        }

        public ValueTask<ConsumerHealthState?> GetStateAsync(IConsumerDefinition consumer, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();

            foreach (var receiver in transport.Consumers)
            {
                if (!ReferenceEquals(receiver.Declaration, consumer))
                {
                    continue;
                }

                var state = receiver.GetHealthState();
                return ValueTask.FromResult<ConsumerHealthState?>(state is { } value ? new(value.IsIdle, value.LastProgressAt) : null);
            }

            return ValueTask.FromResult<ConsumerHealthState?>(null);
        }
    }
}
