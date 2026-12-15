using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using NATS.Client.Core;
using Relayer.HealthChecks;
using Relayer.Transports;

namespace Relayer.Nats;

/// <summary>Registers optional native health adapters without adding health dependencies to the transport.</summary>
public static class NatsHealthServiceCollectionExtensions
{
    /// <summary>Registers native read-only connectivity and consumer liveness under the exact NATS transport name.</summary>
    /// <remarks>Also call AddRelayerHealthChecks to register the checks. Call before starting the application host.</remarks>
    public static IServiceCollection AddRelayerNatsHealthProviders(this IServiceCollection services, string name)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        services.TryAddKeyedSingleton<ITransportHealthProbe>(name, (provider, _) =>
            new NatsHealthProvider(provider.GetRequiredKeyedService<NatsNativeTransport>(name)));
        services.TryAddKeyedSingleton<IConsumerHealthProvider>(name, (provider, _) =>
            new NatsHealthProvider(provider.GetRequiredKeyedService<NatsNativeTransport>(name)));

        if (!services.Any(descriptor => descriptor.ServiceType == typeof(HealthRegistration) && Equals(descriptor.ServiceKey, name)))
        {
            services.AddKeyedSingleton(name, new HealthRegistration());
            services.AddSingleton<IHostedService>(provider => new NatsHealthStartup(provider, name));
        }

        return services;
    }

    private sealed class HealthRegistration;

    private sealed class NatsHealthStartup(IServiceProvider provider, string name) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            provider.GetRequiredKeyedService<NatsNativeTransport>(name).HealthTracking = true;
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

    private sealed class NatsHealthProvider(NatsNativeTransport transport) : ITransportHealthProbe, IConsumerHealthProvider
    {
        public ValueTask<HealthCheckResult> CheckAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(transport.Connection?.ConnectionState switch
            {
                NatsConnectionState.Open => HealthCheckResult.Healthy("Native NATS connection is open."),
                { } state => HealthCheckResult.Unhealthy($"Native NATS connection is not open. Its state is {state}."),
                null => HealthCheckResult.Unhealthy("NATS transport is not started.")
            });
        }

        public ValueTask<ConsumerHealthState?> GetStateAsync(IConsumerDefinition consumer, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();

            foreach (var worker in transport.Consumers)
            {
                if (!ReferenceEquals(worker.Declaration, consumer))
                {
                    continue;
                }

                var state = worker.GetHealthState();

                // Without a connection, waiting for a message does not mean that the consumer can receive one.
                return ValueTask.FromResult<ConsumerHealthState?>(
                    state is { } value && transport.Connection?.ConnectionState == NatsConnectionState.Open
                        ? new(value.IsIdle, value.LastProgressAt)
                        : null);
            }

            return ValueTask.FromResult<ConsumerHealthState?>(null);
        }
    }
}
