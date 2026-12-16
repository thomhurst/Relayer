using System.Net;
using System.Net.Sockets;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Relayer.HealthChecks;
using Relayer.Transports;

namespace Relayer.GooglePubSub.Tests;

public sealed class GooglePubSubHealthTests
{
    private static readonly TimeSpan s_stall = TimeSpan.FromMinutes(5);

    [Test]
    public async Task Consumer_is_idle_then_active_then_stalled_then_unavailable_after_stop()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await CreateAppAsync(token, concurrency: 2);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        app.Control.Handle = (value, _) => value == 1 ? new(release.Task) : default;
        await Assert.That((await CheckAsync(app, "relayer.consumer", token)).Status).IsEqualTo(HealthStatus.Unhealthy);

        await app.Host.StartAsync(token);
        var transport = await CheckAsync(app, "relayer.transport", token);
        await Assert.That(transport.Status).IsEqualTo(HealthStatus.Healthy).Because(transport.Description!);
        var idle = await CheckAsync(app, "relayer.consumer", token);
        await Assert.That(idle.Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That(idle.Description!).Contains("Consumer is idle.");

        await app.PublishAsync(token, (1, ""));
        await app.Control.Values.Reader.ReadAsync(token);
        var active = await CheckAsync(app, "relayer.consumer", token);
        await Assert.That(active.Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That(active.Description!).Contains("Active consumer is making progress.");

        // A message that completes in the other slot does not hide the stalled handler.
        app.Clock.Offset = s_stall;
        await app.PublishAsync(token, (2, ""));
        await app.Control.Values.Reader.ReadAsync(token);
        await PubSubCircuitApp.WaitAsync(() => app.Calls.Acknowledged == 1, token);
        var stalled = await CheckAsync(app, "relayer.consumer", token);
        await Assert.That(stalled.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(stalled.Description!).Contains("Active consumer has made no progress");

        release.SetResult();
        await PubSubCircuitApp.WaitAsync(() => app.Consumer.GetHealthState() is { IsIdle: true }, token);

        await app.Host.StopAsync(token);
        var stopped = await CheckAsync(app, "relayer.consumer", token);
        await Assert.That(stopped.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(stopped.Description!).Contains("Consumer state is unavailable.");
    }

    [Test]
    public async Task Consumer_paused_by_its_circuit_is_idle()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await CreateAppAsync(token);
        app.Control.Handle = static (_, _) => throw new RpcException(new(StatusCode.Unavailable, "database"));
        await app.PublishAsync(token, (1, ""));
        await app.Host.StartAsync(token);
        await app.WaitForPauseAsync(1, token);

        var paused = await CheckAsync(app, "relayer.consumer", token);

        await Assert.That(paused.Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That(paused.Description!).Contains("Consumer is idle.");
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Missing_resource_is_unhealthy_and_named(bool topic)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var app = await CreateAppAsync(token);
        await Assert.That((await CheckAsync(app, "relayer.transport", token)).Status).IsEqualTo(HealthStatus.Healthy);

        if (topic)
        {
            await app.Broker.Publisher.DeleteTopicAsync(app.Topic, token);
        }
        else
        {
            await app.Broker.Subscriber.DeleteSubscriptionAsync(app.Subscription, token);
        }

        var result = await CheckAsync(app, "relayer.transport", token);

        await Assert.That(result.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(result.Description!).Contains($"'{(topic ? app.Topic : app.Subscription)}'");
        await Assert.That(((RpcException)result.Exception!).StatusCode).IsEqualTo(StatusCode.NotFound);
    }

    [Test]
    public async Task Unreachable_service_is_unhealthy()
    {
        // A bound socket that does not listen refuses connections, and no other process can claim its port.
        using var refused = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        refused.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        using var channel = GrpcChannel.ForAddress($"http://{refused.LocalEndPoint}");
        await using var services = CreateProbe(channel, TopicName.FromProjectTopic("relayer-test", "unreachable"));
        var probe = services.GetRequiredKeyedService<ITransportHealthProbe>("events");
        using var limit = new CancellationTokenSource(TimeSpan.FromMinutes(2));

        var result = await probe.CheckAsync(limit.Token);

        await Assert.That(result.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(((RpcException)result.Exception!).StatusCode).IsEqualTo(StatusCode.Unavailable);
    }

    [Test]
    public async Task Connectivity_requires_a_declared_topic_and_propagates_cancellation()
    {
        using var channel = GrpcChannel.ForAddress("http://localhost");
        await using var services = CreateProbe(channel);
        var probe = services.GetRequiredKeyedService<ITransportHealthProbe>("events");

        var result = await probe.CheckAsync(default);

        await Assert.That(result.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(result.Description!).Contains("Declare at least one topic");
        await Assert.That(async () => await probe.CheckAsync(new(true))).Throws<OperationCanceledException>();
    }

    [Test]
    public async Task Failed_subscriber_reports_its_native_error()
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var native = new FailingSubscriber();
        await using var worker = new GooglePubSubConsumer(() => native, tracing, "projects/test/topics/orders", null!);
        worker.EnableHealthTracking(1, TimeProvider.System);
        await Assert.That(worker.GetHealthState()).IsNull();
        worker.Start();
        await Assert.That(worker.GetHealthState()!.Value.IsIdle).IsTrue();
        var failure = new RpcException(new(StatusCode.PermissionDenied, "denied"));

        native.Completion.SetException(failure);

        var error = await Assert.That(() => worker.GetHealthState()).Throws<InvalidOperationException>();
        await Assert.That(error!.InnerException).IsSameReferenceAs(failure);
    }

    [Test]
    public async Task Consumer_without_tracking_reports_unavailable_state()
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var native = new FailingSubscriber();
        await using var worker = new GooglePubSubConsumer(() => native, tracing, "projects/test/topics/orders", null!);
        worker.Start();

        await Assert.That(worker.GetHealthState()).IsNull();
    }

    private static Task<PubSubCircuitApp> CreateAppAsync(CancellationToken token, int concurrency = 1)
    {
        return PubSubCircuitApp.CreateAsync(token, concurrency, services: static services =>
        {
            // Repeated registration keeps one provider of each kind.
            services.AddRelayerGooglePubSubHealthProviders("events");
            services.AddRelayerGooglePubSubHealthProviders("events");
            services.AddRelayerHealthChecks(new RelayerHealthCheckOptions { ConsumerStallTimeout = s_stall });
        });
    }

    private static ServiceProvider CreateProbe(GrpcChannel channel, params TopicName[] topics)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddRelayer(relayer => relayer.GooglePubSub("events", transport => transport.Options.Configure(options =>
        {
            options.Publisher = new PublisherServiceApiClientImpl(new Publisher.PublisherClient(channel), null, null);
            options.Subscriber = new SubscriberServiceApiClientImpl(new Subscriber.SubscriberClient(channel), null, null);

            foreach (var topic in topics)
            {
                options.Topics.Add(topic);
            }
        })));
        services.AddRelayerGooglePubSubHealthProviders("events");
        return services.BuildServiceProvider();
    }

    private static async Task<HealthReportEntry> CheckAsync(PubSubCircuitApp app, string name, CancellationToken token)
    {
        var report = await app.Host.Services.GetRequiredService<HealthCheckService>()
            .CheckHealthAsync(registration => registration.Name == name, token);
        return report.Entries[name];
    }

    private sealed class FailingSubscriber : SubscriberClient
    {
        internal TaskCompletionSource Completion
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override Task StartAsync(Func<PubsubMessage, CancellationToken, Task<Reply>> handlerAsync)
        {
            return Completion.Task;
        }

        public override ValueTask DisposeAsync()
        {
            Completion.TrySetResult();
            return default;
        }
    }
}
