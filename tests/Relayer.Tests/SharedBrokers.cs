using System.Text;
using Azure.Messaging.ServiceBus.Administration;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Images;
using DotNet.Testcontainers.Networks;

namespace Relayer.Tests;

// Broker containers shared by the whole test session. Each starts on first use, so a filtered
// run starts only what it needs, and tests isolate themselves inside it.
public static class SharedBrokers
{
    internal static SessionResource<IContainer> RabbitMq
    {
        get;
    } = new(() => StartRabbitMqAsync(false));

    internal static SessionResource<IContainer> RabbitMqWithDelayedPlugin
    {
        get;
    } = new(() => StartRabbitMqAsync(true));

    internal static SessionResource<IContainer> Floci
    {
        get;
    } = new(async () =>
    {
        using var provisioning = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        var container = CreateFlociContainer();

        try
        {
            await container.StartAsync(provisioning.Token);
            return container;
        }
        catch
        {
            await container.DisposeAsync();
            throw;
        }
    });

    internal static async Task<string> FlociUrlAsync(CancellationToken token)
    {
        var container = await Floci.Value.WaitAsync(token);
        return GetFlociUrl(container);
    }

    private const int FlociPort = 4566;

    internal static string GetFlociUrl(IContainer container)
    {
        return $"http://{container.Hostname}:{container.GetMappedPublicPort(FlociPort)}";
    }

    internal static IContainer CreateFlociContainer()
    {
        var builder = new ContainerBuilder("floci/floci:nightly")
            .WithImagePullPolicy(PullPolicy.Always)
            .WithPortBinding(FlociPort, true)
            .WithWaitStrategy(Wait.ForUnixContainer()
                .UntilHttpRequestIsSucceeded(request => request.ForPort(FlociPort).ForPath("/health")));

        if (OperatingSystem.IsLinux())
        {
            builder = builder.WithPortBinding("20000-29999", FlociPort.ToString());
        }

        return builder.Build();
    }

    internal static SessionResource<ServiceBusStack> ServiceBus
    {
        get;
    } = new(() => ServiceBusStack.StartAsync());

    private static async Task<IContainer> StartRabbitMqAsync(bool delayedPlugin)
    {
        using var provisioning = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        return await RabbitMqTopologyTests.Broker.StartContainerAsync(delayedPlugin, shared: true, provisioning.Token);
    }

    [After(TestSession)]
    public static async Task StopAsync()
    {
        await RabbitMq.ResetAsync();
        await RabbitMqWithDelayedPlugin.ResetAsync();
        await Floci.ResetAsync();
        await ServiceBus.ResetAsync();
    }
}

internal sealed class SessionResource<T>(Func<Task<T>> start) where T : IAsyncDisposable
{
    private Lazy<Task<T>> _value = new(start);

    internal Task<T> Value => Volatile.Read(ref _value).Value;

    // Like TUnit's own per-session instances, a later session in this process starts afresh.
    internal async Task ResetAsync()
    {
        var value = Interlocked.Exchange(ref _value, new(start));

        if (!value.IsValueCreated)
        {
            return;
        }
        // Wait for a startup still in flight (every test may have given up on it) so its containers are not left behind.
        T resource;

        try
        {
            resource = await value.Value;
        }
        // A failed startup already cleaned up and failed the tests that needed it.
        catch
        {
            return;
        }

        await resource.DisposeAsync();
    }
}

// Floci owns the Artemis sidecar. The proxy keeps both client endpoints stable across restarts.
internal sealed class ServiceBusStack(INetwork brokerNetwork, INetwork clientNetwork, IContainer emulator, IContainer proxy) : IAsyncDisposable
{
    internal IContainer Emulator => emulator;

    internal IContainer Proxy => proxy;

    internal string ConnectionString => ConnectionStringFor(5672);

    internal string AdministrationConnectionString => ConnectionStringFor(4577);

    private string ConnectionStringFor(int port)
    {
        return $"Endpoint=sb://{proxy.Hostname}:{proxy.GetMappedPublicPort(port)};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=devkey;UseDevelopmentEmulator=true;";
    }

    internal static async Task<ServiceBusStack> StartAsync(byte[]? topology = null)
    {
        using var provisioning = new CancellationTokenSource(TimeSpan.FromMinutes(15));
        // The full Artemis container name must fit in a 63-character DNS label.
        var resourceNamespace = Guid.NewGuid().ToString("N");
        // Floci asks Docker to publish the sidecar's AMQP and admin ports. Keep the broker
        // on an internal network so only the fixture's loopback client endpoints are published.
        var brokerNetworkName = $"relayer-{resourceNamespace}";
        var brokerNetwork = new NetworkBuilder().WithName(brokerNetworkName)
            .WithCreateParameterModifier(static parameters => parameters.Internal = true)
            .WithOption("com.docker.network.bridge.gateway_mode_ipv4", "isolated").Build();
        var clientNetwork = new NetworkBuilder().Build();
        var emulatorBuilder = new ContainerBuilder("floci/floci-az:0.18.0@sha256:2fd1b14fb921e5039c81cb4faa1ae6d8c2cb4610c32ac1defc5f3cee8a394cfe")
            .WithCreateParameterModifier(BindLoopback).WithNetwork(clientNetwork).WithNetwork(brokerNetwork).WithNetworkAliases("servicebus").WithPortBinding(4577, true)
            .WithBindMount(TestcontainersSettings.DockerSocketOverride ?? "/var/run/docker.sock", "/var/run/docker.sock")
            .WithEnvironment("FLOCI_AZ_DOCKER_RESOURCE_NAMESPACE", resourceNamespace)
            .WithEnvironment("FLOCI_AZ_SERVICES_DOCKER_NETWORK", brokerNetworkName)
            .WithEnvironment("FLOCI_AZ_SERVICES_SERVICE_BUS_MOCKED", "false")
            .WithEnvironment("FLOCI_AZ_SERVICES_SERVICE_BUS_START_ON_BOOT", "true")
            .WithEnvironment("FLOCI_AZ_SERVICES_SERVICE_BUS_AMQP_PORT", "0")
            .WithEnvironment("FLOCI_AZ_SERVICES_SERVICE_BUS_AMQP_TLS_PORT", "0")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(request => request.ForPort(4577).ForPath("/ready")));

        if (topology is not null)
        {
            emulatorBuilder = emulatorBuilder.WithResourceMapping(topology, FilePath.Of("/ServiceBus_Emulator/ConfigFiles/Config.json"));
        }

        var proxyBuilder = new ContainerBuilder("ghcr.io/shopify/toxiproxy@sha256:5d3dae09bc185dcc5ff6cf43abf6062a4a720aff0c4306a471e773acdcd107aa")
            .WithCreateParameterModifier(BindLoopback).WithNetwork(clientNetwork).WithNetwork(brokerNetwork).WithPortBinding(5672, true).WithPortBinding(4577, true)
            .WithResourceMapping(Encoding.UTF8.GetBytes($$"""
                [
                  { "name": "amqp", "listen": "0.0.0.0:5672", "upstream": "floci-az-{{resourceNamespace}}-servicebus-default:5672", "enabled": true },
                  { "name": "management", "listen": "0.0.0.0:4577", "upstream": "servicebus:4577", "enabled": true }
                ]
                """), FilePath.Of("/proxies.json"))
            .WithCommand("-host=127.0.0.1", "-config", "/proxies.json")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Populated proxies from file"));

        if (OperatingSystem.IsLinux())
        {
            emulatorBuilder = emulatorBuilder.WithPortBinding("20000-29999", "4577");
            proxyBuilder = proxyBuilder.WithPortBinding("20000-29999", "5672").WithPortBinding("20000-29999", "4577");
        }

        var emulator = emulatorBuilder.Build();
        var proxy = proxyBuilder.Build();
        var stack = new ServiceBusStack(brokerNetwork, clientNetwork, emulator, proxy);
        await StartWithCleanupAsync(() => ServiceBusStartupDiagnostics.StartAsync(async token =>
        {
            await brokerNetwork.CreateAsync(token);
            await clientNetwork.CreateAsync(token);
            await emulator.StartAsync(token);
            await proxy.StartAsync(token);
        }, emulator, proxy, provisioning.Token), stack.DisposeAsync, provisioning.Token, ReportCleanupFailure);
        return stack;

        static void BindLoopback(Docker.DotNet.Models.CreateContainerParameters parameters)
        {
            foreach (var binding in parameters.HostConfig!.PortBindings!.Values.SelectMany(bindings => bindings))
            {
                binding.HostIP = "127.0.0.1";
            }
        }
    }

    internal static async Task StartWithCleanupAsync(Func<Task> start, Func<ValueTask> cleanup,
        CancellationToken provisioning, Action<Exception> reportCleanupFailure)
    {
        try
        {
            await start();
        }
        catch (OperationCanceledException error) when (provisioning.IsCancellationRequested)
        {
            await CleanupFailedStartupAsync();
            throw new TimeoutException("Service Bus emulator provisioning exceeded 15 minutes (image pulls and container readiness).", error);
        }
        catch
        {
            await CleanupFailedStartupAsync();
            throw;
        }

        async Task CleanupFailedStartupAsync()
        {
            try
            {
                await cleanup();
            }
            catch (Exception cleanupError)
            {
                try
                {
                    reportCleanupFailure(cleanupError);
                }
                catch (Exception)
                { /* Preserve the startup failure even if output is unavailable. */
                }
            }
        }
    }

    private static void ReportCleanupFailure(Exception error)
    {
        Console.Error.WriteLine($"Service Bus startup cleanup failed: {error}");
    }

    // The properties of the emulator's configured queues, within its documented TTL and size quotas.
    internal Task CreateQueueAsync(string name, bool requiresSession, CancellationToken token, TimeSpan? lockDuration = null)
    {
        return new ServiceBusAdministrationClient(AdministrationConnectionString).CreateQueueAsync(new CreateQueueOptions(name)
        {
            RequiresSession = requiresSession,
            LockDuration = lockDuration ?? TimeSpan.FromMinutes(1),
            MaxDeliveryCount = 10,
            DefaultMessageTimeToLive = TimeSpan.FromHours(1),
            MaxSizeInMegabytes = 100,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10)
        }, token);
    }

    public async ValueTask DisposeAsync()
    {
        // Dispose in reverse dependency order, including when startup or graceful shutdown fails.
        await using var brokerBridge = brokerNetwork;
        await using var clientBridge = clientNetwork;
        await using var floci = emulator;
        await using var endpoints = proxy;

        if (floci.State == TestcontainersStates.Running)
        {
            // Floci removes the Artemis sidecar during graceful shutdown.
            await floci.StopAsync();
        }
    }
}
