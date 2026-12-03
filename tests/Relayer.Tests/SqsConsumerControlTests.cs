using System.Diagnostics;
using System.Text;
using System.Threading.Channels;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.AmazonSqs;
using Relayer.HealthChecks;
using Relayer.Transports;

namespace Relayer.Tests;

public sealed class SqsConsumerControlTests
{
    [Test]
    public async Task Deferred_consumers_start_and_stop_through_the_keyed_control()
    {
        using var client = new SqsReceiveTests.ReceiveClient();
        await using var provider = Provider(client, autoStart: false);
        var control = provider.GetRequiredKeyedService<IConsumerControl>("sqs");

        await ServiceBusReceiveTests.Start(provider);
        await Assert.That(client.Polls).IsEqualTo(0);

        // A worker issues its first long poll synchronously inside start.
        await control.StartAsync(default);
        await control.StartAsync(default);
        await Assert.That(client.Polls).IsEqualTo(1);

        await control.StopAsync(default);
        await control.StopAsync(default);
        await control.StartAsync(default);
        await Assert.That(client.Polls).IsEqualTo(2);
        await ServiceBusReceiveTests.Stop(provider);
        await Assert.That(async () => await control.StartAsync(default)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Liveness_is_unavailable_until_all_receive_workers_start()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var token = deadline.Token;
        using var client = new SqsReceiveTests.ReceiveClient();
        using var release = new ManualResetEventSlim();
        var configuring = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var provider = Provider(client, autoStart: false, concurrency: 2, configureReceive: _ =>
        {
            configuring.TrySetResult();
            release.Wait(token);
        });
        await ServiceBusReceiveTests.Start(provider, token);
        var control = provider.GetRequiredKeyedService<IConsumerControl>("sqs");
        var health = provider.GetRequiredKeyedService<IConsumerHealthProvider>("sqs");
        var declaration = provider.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers.Single();
        await Assert.That(await health.GetStateAsync(declaration, token)).IsNull();

        var start = Task.Run(() => control.StartAsync(token));

        try
        {
            await configuring.Task.WaitAsync(token);
            await Assert.That(await health.GetStateAsync(declaration, token)).IsNull();
        }
        finally
        {
            release.Set();
            await start;
        }

        await Assert.That(client.Polls).IsEqualTo(2);
        await Assert.That((await health.GetStateAsync(declaration, token))!.Value.IsIdle).IsTrue();
        await control.StopAsync(token);
        await Assert.That(await health.GetStateAsync(declaration, token)).IsNull();
        await ServiceBusReceiveTests.Stop(provider);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Process_spans_follow_each_producer_after_a_traced_consumer_start(bool autoStart)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var token = deadline.Token;
        using var client = new SqsReceiveTests.ReceiveClient();
        await using var provider = Provider(client, autoStart);
        var tracing = provider.GetRequiredService<MessageTracing>();
        var processed = Channel.CreateUnbounded<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (activity.OperationName == "process orders")
                {
                    processed.Writer.TryWrite(activity);
                }
            }
        };
        ActivitySource.AddActivityListener(listener);

        try
        {
            using (var startup = new Activity("start consumer").SetIdFormat(ActivityIdFormat.W3C).Start())
            {
                await ServiceBusReceiveTests.Start(provider, token);

                if (!autoStart)
                {
                    await provider.GetRequiredKeyedService<IConsumerControl>("sqs").StartAsync(token);
                }

                await Assert.That(Activity.Current).IsSameReferenceAs(startup);
            }

            for (int i = 0; i < 2; i++)
            {
                var traceId = ActivityTraceId.CreateRandom();
                var parentId = ActivitySpanId.CreateRandom();
                var message = SqsReceiveTests.Message("""{"Value":2}""", 1);
                message.MessageAttributes["traceparent"] = new()
                {
                    DataType = "String",
                    StringValue = $"00-{traceId}-{parentId}-01"
                };
                await client.Deliveries.Writer.WriteAsync(message, token);
                var process = await processed.Reader.ReadAsync(token);

                await Assert.That(process.TraceId).IsEqualTo(traceId);
                await Assert.That(process.ParentSpanId).IsEqualTo(parentId);
                var link = process.Links.Single().Context;
                await Assert.That(link.TraceId).IsEqualTo(traceId);
                await Assert.That(link.SpanId).IsEqualTo(parentId);
            }
        }
        finally
        {
            await ServiceBusReceiveTests.Stop(provider);
        }
    }

    [Test]
    public async Task Control_fails_before_the_host_starts_and_after_it_stops()
    {
        using var client = new SqsReceiveTests.ReceiveClient();
        await using var provider = Provider(client, autoStart: false);
        var control = provider.GetRequiredKeyedService<IConsumerControl>("sqs");

        await Assert.That(async () => await control.StartAsync(default)).Throws<InvalidOperationException>();
        await ServiceBusReceiveTests.Start(provider);
        await ServiceBusReceiveTests.Stop(provider);
        await Assert.That(async () => await control.StartAsync(default)).Throws<InvalidOperationException>();
        await Assert.That(client.Polls).IsEqualTo(0);
    }

    [Test]
    public async Task Auto_started_consumers_can_be_paused_and_resumed()
    {
        using var client = new SqsReceiveTests.ReceiveClient();
        await using var provider = Provider(client);
        var control = provider.GetRequiredKeyedService<IConsumerControl>("sqs");

        await ServiceBusReceiveTests.Start(provider);
        await control.StartAsync(default);
        await Assert.That(client.Polls).IsEqualTo(1);
        await control.StopAsync(default);
        await control.StartAsync(default);
        await Assert.That(client.Polls).IsEqualTo(2);
        await ServiceBusReceiveTests.Stop(provider);
    }

    [Test]
    public async Task Floci_consumer_receives_only_after_the_deferred_start()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = deadline.Token;
        using var client = new AmazonSQSClient(new BasicAWSCredentials("test", "test"), new AmazonSQSConfig
        {
            ServiceURL = await SharedBrokers.FlociUrlAsync(token),
            AuthenticationRegion = "us-east-1",
        });
        var source = TestContext.Current!.Isolation.GetIsolatedName("deferred");
        var dead = TestContext.Current!.Isolation.GetIsolatedName("deferred-dead");
        var control = new SqsReceiveFlociTests.Control();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(control);
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AmazonSqs("sqs", sqs =>
            {
                sqs.TopologyMode = TopologyMode.Provision;
                sqs.Options.Configure(options =>
                {
                    options.SqsClient = client;
                    options.AutoStartConsumers = false;
                    options.Queues.Add(new(source));
                    options.Queues.Add(new(dead));
                });
                sqs.Consume(source, consumer =>
                {
                    consumer.Handler<SqsReceiveFlociTests.Handler>();
                    consumer.Options.ConfigureReceive = request => request.WaitTimeSeconds = 1;
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = dead
                    });
                });
            });
        });
        using var host = builder.Build();

        try
        {
            await host.StartAsync(token);
            var transport = host.Services.GetServices<ITransport>().Single(item => item.Name == "sqs");
            await transport.SendAsync(new(source, Encoding.UTF8.GetBytes("{\"Value\":2}"),
                new KeyValuePair<string, WireString>[] { new("ce_id", new(Guid.NewGuid().ToString("N"))), new("ce_type", new("sqs.receive;v=1")), new("content-type", new("application/json")) }), token);
            var url = (await client.GetQueueUrlAsync(source, token)).QueueUrl;
            var attributes = await client.GetQueueAttributesAsync(new GetQueueAttributesRequest(url, ["ApproximateNumberOfMessages"]), token);
            await Assert.That(attributes.ApproximateNumberOfMessages).IsEqualTo(1);
            await Assert.That(control.Healthy.Task.IsCompleted).IsFalse();

            await host.Services.GetRequiredKeyedService<IConsumerControl>("sqs").StartAsync(token);
            await control.Healthy.Task.WaitAsync(token);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    private static ServiceProvider Provider(SqsReceiveTests.ReceiveClient client, bool autoStart = true,
        int concurrency = 1, Action<ReceiveMessageRequest>? configureReceive = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddRelayerAmazonSqsHealthProviders("sqs");
        services.AddSingleton(new SqsReceiveFlociTests.Control());
        services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AmazonSqs("sqs", sqs =>
            {
                sqs.TopologyMode = TopologyMode.None;
                sqs.Options.Configure(options =>
                {
                    options.SqsClient = client;
                    options.AutoStartConsumers = autoStart;
                    options.Queues.Add(new("orders"));
                    options.Queues.Add(new("dead"));
                });
                sqs.Consume("orders", consumer =>
                {
                    consumer.Handler<SqsReceiveFlociTests.Handler>();
                    consumer.Concurrency(concurrency);
                    consumer.Options.ConfigureReceive = configureReceive;
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = "dead"
                    });
                });
            });
        });
        return services.BuildServiceProvider();
    }
}
