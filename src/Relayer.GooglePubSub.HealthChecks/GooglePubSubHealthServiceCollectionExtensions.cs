using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Relayer.HealthChecks;
using Relayer.Transports;

namespace Relayer.GooglePubSub;

/// <summary>Registers optional native health adapters without adding health dependencies to the transport.</summary>
public static class GooglePubSubHealthServiceCollectionExtensions
{
    /// <summary>Registers native read-only connectivity and subscriber liveness under the exact Pub/Sub transport name.</summary>
    /// <remarks>
    /// Also call AddRelayerHealthChecks to register the checks. Call before starting the application host.
    /// The connectivity check needs the pubsub.topics.get and pubsub.subscriptions.get permissions.
    /// </remarks>
    public static IServiceCollection AddRelayerGooglePubSubHealthProviders(this IServiceCollection services, string name)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        services.TryAddKeyedSingleton<ITransportHealthProbe>(name, (provider, _) =>
            new GooglePubSubHealthProvider(provider.GetRequiredKeyedService<GooglePubSubTransport>(name)));
        services.TryAddKeyedSingleton<IConsumerHealthProvider>(name, (provider, _) =>
            new GooglePubSubHealthProvider(provider.GetRequiredKeyedService<GooglePubSubTransport>(name)));

        if (!services.Any(descriptor => descriptor.ServiceType == typeof(HealthRegistration) && Equals(descriptor.ServiceKey, name)))
        {
            services.AddKeyedSingleton(name, new HealthRegistration());
            services.AddSingleton<IHostedService>(provider => new GooglePubSubHealthStartup(provider, name));
        }

        return services;
    }

    private sealed class HealthRegistration;

    // Every StartingAsync runs before the transport's StartAsync creates its consumers.
    private sealed class GooglePubSubHealthStartup(IServiceProvider provider, string name) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            provider.GetRequiredKeyedService<GooglePubSubTransport>(name).HealthTracking = true;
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

    private sealed class GooglePubSubHealthProvider(GooglePubSubTransport transport) : ITransportHealthProbe, IConsumerHealthProvider
    {
        public async ValueTask<HealthCheckResult> CheckAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // A declared subscription always has a declared topic.
            if (transport.DeclaredTopics.Count == 0)
            {
                return HealthCheckResult.Unhealthy("Native Pub/Sub connectivity could not be verified. Declare at least one topic in GooglePubSubTransportOptions.Topics.");
            }

            var resource = "";

            try
            {
                foreach (var topic in transport.DeclaredTopics)
                {
                    resource = topic.ToString();
                    await transport.PublisherApi.GetTopicAsync(topic, cancellationToken).ConfigureAwait(false);
                }

                foreach (var subscription in transport.DeclaredSubscriptions)
                {
                    resource = subscription;
                    await transport.SubscriberApi.GetSubscriptionAsync(subscription, cancellationToken).ConfigureAwait(false);
                }

                return HealthCheckResult.Healthy("Native Pub/Sub topics and subscriptions are accessible.");
            }
            catch (Exception error) when (!cancellationToken.IsCancellationRequested)
            {
                return HealthCheckResult.Unhealthy($"Native Pub/Sub connectivity failed for '{resource}': {error.Message}", error);
            }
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
