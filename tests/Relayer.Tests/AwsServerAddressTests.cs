using System.Collections.Concurrent;
using System.Diagnostics;
using Amazon;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Relayer.AmazonSqs;
using Relayer.Transports;
using Endpoint = Amazon.Runtime.Endpoints.Endpoint;

namespace Relayer.Tests;

public class AwsServerAddressTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Send_telemetry_names_the_endpoint_the_client_resolves(bool sns)
    {
        using var sqsClient = new SqsTestClient();
        using var snsClient = new SnsTestClient();
        using var signals = new Signals();
        await using ITransport transport = sns
            ? new SnsSendTransport("sns", snsClient, false, SnsSendTests.Options(snsClient), signals.Tracing)
            : new SqsSendTransport("sqs", sqsClient, false, SqsSendTests.Options(sqsClient), signals.Tracing);
        await transport.StartAsync(default);
        var message = new OutgoingMessage("orders", "{}"u8.ToArray());
        await transport.SendAsync(message, default);
        await transport.SendBatchAsync(new[] { message }, default);

        await signals.AssertServer("localhost", 4566, "send");
    }

    [Test]
    public async Task Sqs_process_and_settle_telemetry_names_the_endpoint_the_client_resolves()
    {
        using var client = new SqsReceiveTests.ReceiveClient();
        var control = new SqsReceiveFlociTests.Control();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(control);
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AmazonSqs("sqs", sqs =>
            {
                sqs.TopologyMode = TopologyMode.None;
                sqs.Options.Configure(options =>
                {
                    options.SqsClient = client;
                    options.Queues.Add(new("orders"));
                    options.Queues.Add(new("dead"));
                });
                sqs.Consume("orders", consumer =>
                {
                    consumer.Handler<SqsReceiveFlociTests.Handler>();
                    consumer.Failures(new()
                    {
                        RetryDelays = [],
                        RedeliveryDelays = [],
                        DeadLetterEndpoint = "dead"
                    });
                });
            });
        });
        using var host = builder.Build();
        using var signals = new Signals(host.Services);
        await host.StartAsync();

        // The malformed body is dead-lettered, so one delivery covers process, send and delete.
        client.Deliveries.Writer.TryWrite(new Message
        {
            MessageId = "1",
            ReceiptHandle = "receipt",
            Body = "not json",
            Attributes = new() { ["ApproximateReceiveCount"] = "1" },
            MessageAttributes = new()
            {
                ["ce_id"] = Text("1"),
                ["ce_type"] = Text("sqs.receive;v=1"),
                ["content-type"] = Text("application/json")
            }
        });
        await client.NextPoll.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await host.StopAsync();

        await signals.AssertServer("localhost", 80, "process", "send", "delete");

        static MessageAttributeValue Text(string value)
        {
            return new()
            {
                DataType = "String",
                StringValue = value
            };
        }
    }

    [Test]
    public async Task Regional_endpoints_use_the_port_of_the_configured_protocol()
    {
        var credentials = new AnonymousAWSCredentials();
        using var https = new AmazonSQSClient(credentials, new AmazonSQSConfig { RegionEndpoint = RegionEndpoint.EUWest1 });
        using var http = new AmazonSQSClient(credentials, new AmazonSQSConfig { RegionEndpoint = RegionEndpoint.EUWest1, UseHttp = true });
        using var topic = new AmazonSimpleNotificationServiceClient(credentials,
            new AmazonSimpleNotificationServiceConfig { RegionEndpoint = RegionEndpoint.USEast1 });

        await Assert.That(Resolve(https)).IsEqualTo(new AwsServerEndpoint("sqs.eu-west-1.amazonaws.com", 443));
        await Assert.That(Resolve(http)).IsEqualTo(new AwsServerEndpoint("sqs.eu-west-1.amazonaws.com", 80));
        await Assert.That(AwsServerEndpoint.Resolve(topic, topic.DetermineServiceOperationEndpoint, new Amazon.SimpleNotificationService.Model.PublishRequest()))
            .IsEqualTo(new AwsServerEndpoint("sns.us-east-1.amazonaws.com", 443));
    }

    [Test]
    public async Task Unknown_endpoints_are_omitted_without_failing()
    {
        using var client = new SqsTestClient();
        var request = new SendMessageRequest();

        await Assert.That(AwsServerEndpoint.Resolve(client, static _ => null, request)).IsEqualTo(default(AwsServerEndpoint));
        await Assert.That(AwsServerEndpoint.Resolve(client, static _ => new Endpoint("not a url"), request)).IsEqualTo(default(AwsServerEndpoint));
        await Assert.That(AwsServerEndpoint.Resolve(client, static _ => throw new NotImplementedException(), request)).IsEqualTo(default(AwsServerEndpoint));
    }

    private static AwsServerEndpoint Resolve(IAmazonSQS client)
    {
        return AwsServerEndpoint.Resolve(client, client.DetermineServiceOperationEndpoint, new SendMessageRequest());
    }

    private sealed class Signals : IDisposable
    {
        private readonly RelayerInstrumentation _instrumentation;
        private readonly bool _owned;
        private readonly ConcurrentQueue<Activity> _spans = new();
        private readonly ActivityListener _listener;
        private readonly TelemetryTests.Capture _metrics;

        internal MessageTracing Tracing
        {
            get;
        }

        internal Signals(IServiceProvider? provider = null)
        {
            _owned = provider is null;
            _instrumentation = provider?.GetRequiredService<RelayerInstrumentation>() ?? new();
            Tracing = provider?.GetRequiredService<MessageTracing>() ??
                new(Options.Create(new TracingOptions()), [], instrumentation: _instrumentation);
            _metrics = new(_instrumentation);
            _listener = new()
            {
                ShouldListenTo = source => ReferenceEquals(source, Tracing.Source),
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = _spans.Enqueue
            };
            ActivitySource.AddActivityListener(_listener);
        }

        internal async Task AssertServer(string address, int port, params string[] operations)
        {
            var spans = _spans.ToArray();
            var points = _metrics.Values.ToArray();

            foreach (var operation in operations)
            {
                await Assert.That(spans.Any(span => Equals(span.GetTagItem("messaging.operation.name"), operation))).IsTrue();
                await Assert.That(points.Any(point => Equals(point.Tags["messaging.operation.name"], operation))).IsTrue();
            }

            foreach (var span in spans)
            {
                await Assert.That(span.GetTagItem("server.address")).IsEqualTo(address);
                await Assert.That(span.GetTagItem("server.port")).IsEqualTo(port);
            }

            foreach (var point in points)
            {
                await Assert.That(point.Tags["server.address"]).IsEqualTo(address);
                await Assert.That(point.Tags["server.port"]).IsEqualTo(port);
            }
        }

        public void Dispose()
        {
            _listener.Dispose();
            _metrics.Dispose();

            if (_owned)
            {
                Tracing.Dispose();
                _instrumentation.Dispose();
            }
        }
    }
}
