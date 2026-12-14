using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Relayer.AmazonSqs;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Tests;

public sealed class AwsTelemetryTests
{
    private const ActivitySamplingResult Recorded = ActivitySamplingResult.AllDataAndRecorded;
    private const string Sent = "messaging.client.sent.messages";
    private const string Duration = "messaging.client.operation.duration";
    private const string Operation = "messaging.operation.name";

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Aws_calls_and_messages_have_independent_owners(bool nativeMetrics, bool metrics)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(4));
        var token = deadline.Token;
        var broker = new SqsBroker(await SharedBrokers.Floci.Value.WaitAsync(token));

        foreach (var traces in new[] { false, true })
        {
            foreach (var sampling in new ActivitySamplingResult?[] { null, ActivitySamplingResult.None, Recorded })
            {
                await Publish(broker.Url, new(traces, nativeMetrics), sampling, metrics, token);
                await Failures(broker.Url, new(traces, nativeMetrics), sampling, metrics, token);
                await Poison(broker, new(traces, nativeMetrics), sampling, metrics, token);
                await Queue(broker, new(traces, nativeMetrics), sampling, metrics, token,
                    TransportConformanceCase.TracePropagation, "delete");
                await Queue(broker, new(traces, nativeMetrics), sampling, metrics, token,
                    TransportConformanceCase.Retry, "change_visibility", "delete");
                await Queue(broker, new(traces, nativeMetrics), sampling, metrics, token,
                    TransportConformanceCase.CreationContextCopies, "delete", "delete", "delete");
            }
        }
    }

    private static async Task Queue(SqsBroker broker, AwsTelemetryCapture aws, ActivitySamplingResult? sampling,
        bool metrics, CancellationToken token, TransportConformanceCase scenario, params string[] settlements)
    {
        string? destination = null;
        var suite = new TransportConformanceSuite<SqsDelivery, SqsMessageBinding>(async (tracing, cancellation) =>
        {
            IsolateSampling(tracing, sampling);
            var fixture = await SqsConformanceFixture.CreateAsync(broker, tracing, false, cancellation, telemetry: aws);
            destination = fixture.Destination;
            return fixture;
        });
        var result = await suite.RunTelemetryAsync(scenario, sampling, metrics, token);
        await Assert.That(result.Result.Skipped).IsFalse();
        var batch = scenario == TransportConformanceCase.CreationContextCopies;
        var spans = result.Spans;
        var deliveries = settlements.Length;
        var recorded = sampling == Recorded;
        await Assert.That(spans.Count).IsEqualTo(recorded ? 1 + 2 * deliveries : 0);
        var send = spans.SingleOrDefault(span => Equals(span.GetTagItem(Operation), "send"));
        await aws.Check("SQS", "SendMessage", batch ? 0 : 1, send);
        await aws.Check("SQS", "SendMessageBatch", batch ? 1 : 0, send);
        await aws.Check("SQS", "DeleteMessage", settlements.Count(name => name == "delete"));
        await aws.Check("SQS", "ChangeMessageVisibility", deliveries - settlements.Count(name => name == "delete"));
        await aws.Check("SQS", "DeleteMessageBatch", 0);
        await aws.CheckReceives(deliveries);

        if (recorded)
        {
            var queue = destination!;
            var processes = spans.Where(span => span.Kind == ActivityKind.Consumer).ToArray();
            await Assert.That(processes.Length).IsEqualTo(deliveries);

            foreach (var span in spans)
            {
                await Assert.That(span.GetTagItem("messaging.system")).IsEqualTo("aws_sqs");
                await Assert.That(span.GetTagItem("messaging.destination.name")).IsEqualTo(queue);
                await Assert.That(span.OperationName).IsEqualTo($"{span.GetTagItem(Operation)} {queue}");
                await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Unset);
            }

            var deletes = spans.Where(span => Equals(span.GetTagItem("messaging.operation.type"), "settle")).ToArray();
            await Assert.That(deletes.Select(span => (string)span.GetTagItem(Operation)!).Order().ToArray())
                .IsEquivalentTo(settlements.Order().ToArray());

            foreach (var process in processes)
            {
                await Assert.That(deletes.Count(span => span.ParentSpanId == process.SpanId && span.TraceId == process.TraceId)).IsEqualTo(1);
            }

            if (batch)
            {
                await Assert.That(send!.Kind).IsEqualTo(ActivityKind.Client);
                await Assert.That(send.GetTagItem("messaging.batch.message_count")).IsEqualTo(3);
                var contexts = processes.Select(process => process.Links.Single().Context).Select(c => (c.TraceId, c.SpanId)).ToHashSet();
                await Assert.That(contexts.Count).IsEqualTo(3);
                await Assert.That(send.Links.Count()).IsEqualTo(3);
                await Assert.That(contexts.SetEquals(send.Links.Select(link => (link.Context.TraceId, link.Context.SpanId)))).IsTrue();
            }
        }

        var points = result.Measurements;
        await Assert.That(points.Count).IsEqualTo(metrics ? 2 + 3 * deliveries : 0);

        if (metrics)
        {
            foreach (var point in points)
            {
                await Assert.That(point.Tags["messaging.destination.name"]).IsEqualTo(destination);
            }

            await CheckPoints(points, Sent, "send", 1, batch ? 3 : 1);
            await CheckPoints(points, Duration, "send", 1);
            await CheckPoints(points, "messaging.client.consumed.messages", "process", deliveries, 1);
            await CheckPoints(points, "messaging.process.duration", "process", deliveries);

            foreach (var group in settlements.GroupBy(name => name))
            {
                await CheckPoints(points, Duration, group.Key, group.Count());
            }
        }
    }

    private static async Task CheckPoints(IReadOnlyList<ConformanceMeasurement> points, string name, string operation, int count, int? delta = null)
    {
        var matches = points.Where(point => point.Instrument.Name == name && Equals(point.Tags[Operation], operation)).ToArray();
        await Assert.That(matches.Length).IsEqualTo(count);

        foreach (var point in matches)
        {
            await Assert.That(point.Tags["messaging.system"]).IsEqualTo("aws_sqs");
            await Assert.That(point.Tags.ContainsKey("error.type")).IsFalse();

            if (delta.HasValue)
            {
                await Assert.That(point.Instrument is Counter<long>).IsTrue();
                await Assert.That(point.Instrument.Unit).IsEqualTo("{message}");
                await Assert.That(point.Value).IsEqualTo(delta.Value);
            }
            else
            {
                await Assert.That(point.Instrument is Histogram<double>).IsTrue();
                await Assert.That(point.Instrument.Unit).IsEqualTo("s");
                await Assert.That(point.Value).IsGreaterThanOrEqualTo(0);
            }
        }
    }

    private static void IsolateSampling(MessageTracing tracing, ActivitySamplingResult? sampling)
    {
        // TUnit's HTML reporter can override a dropped sample. Detach only this fixture's source.
        if (sampling != Recorded && tracing.Source.CreateActivity("probe", ActivityKind.Internal) is { } probe)
        {
            probe.Dispose();
            tracing.Source.Dispose();
        }
    }

    private sealed class Signals : IDisposable
    {
        private readonly ActivityListener _listener;
        private readonly TelemetryTests.Capture? _metrics;
        internal readonly ConcurrentQueue<Activity> Spans = new();

        internal TelemetryTests.Measurement[] Points => _metrics?.Values.ToArray() ?? [];

        internal Signals(MessageTracing tracing, RelayerInstrumentation instruments, ActivitySamplingResult? sampling, bool metrics)
        {
            _listener = new()
            {
                ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => sampling.GetValueOrDefault(),
                ActivityStopped = Spans.Enqueue
            };

            if (sampling.HasValue)
            {
                ActivitySource.AddActivityListener(_listener);
            }

            IsolateSampling(tracing, sampling);
            _metrics = metrics ? new(instruments) : null;
        }

        public void Dispose()
        {
            _listener.Dispose();
            _metrics?.Dispose();
        }
    }

    private static async Task Publish(string url, AwsTelemetryCapture aws, ActivitySamplingResult? sampling, bool metrics, CancellationToken token)
    {
        using var client = new AmazonSimpleNotificationServiceClient(new BasicAWSCredentials("test", "test"),
            new AmazonSimpleNotificationServiceConfig
            {
                ServiceURL = url,
                AuthenticationRegion = "us-east-1",
                TelemetryProvider = aws,
                MaxErrorRetry = 0
            });
        var name = TestContext.Current!.Isolation.GetIsolatedName("sns-" + Guid.NewGuid().ToString("N")[..8]);
        var topic = await client.CreateTopicAsync(name, token);

        try
        {
            using var instruments = new RelayerInstrumentation();
            using var tracing = new MessageTracing(Options.Create(new TracingOptions()), [], instrumentation: instruments);
            using var signals = new Signals(tracing, instruments, sampling, metrics);
            var options = new AmazonSnsTransportOptions { SnsClient = client };
            options.Topics.Add(new(name));
            await using var transport = new SnsSendTransport("sns", client, false, options, tracing);
            await transport.StartAsync(token);
            using var parent = new Activity("publish").SetIdFormat(ActivityIdFormat.W3C).Start();
            var message = new OutgoingMessage(name, "{}"u8.ToArray());
            await transport.SendAsync(message, token);
            await transport.SendBatchAsync(Enumerable.Repeat(message, 11).ToArray(), token);

            var spans = signals.Spans.ToArray();
            await Assert.That(spans.Length).IsEqualTo(sampling == Recorded ? 13 : 0);
            var sends = spans.Where(span => span.OperationName == $"send {name}").ToArray();
            await Assert.That(sends.Length).IsEqualTo(sampling == Recorded ? 2 : 0);
            await aws.Check("SNS", "Publish", 1, sends.FirstOrDefault() ?? parent);
            await aws.Check("SNS", "PublishBatch", 2, sends.LastOrDefault() ?? parent);

            foreach (var span in spans)
            {
                await Assert.That(span.GetTagItem("messaging.system")).IsEqualTo("aws.sns");
                await Assert.That(span.GetTagItem("messaging.destination.name")).IsEqualTo(name);
                await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Unset);
                await Assert.That(span.ParentSpanId).IsEqualTo(parent.SpanId);
            }

            if (sampling == Recorded)
            {
                await Assert.That(sends[1].GetTagItem("messaging.batch.message_count")).IsEqualTo(11);
                var creates = spans.Where(span => span.OperationName == $"create {name}").Select(span => span.SpanId).ToHashSet();
                await Assert.That(creates.Count).IsEqualTo(11);
                await Assert.That(creates.SetEquals(sends[1].Links.Select(link => link.Context.SpanId))).IsTrue();
            }

            var points = signals.Points;
            await Assert.That(points.Length).IsEqualTo(metrics ? 6 : 0);

            if (metrics)
            {
                await Assert.That(points.Where(p => p.Name == Sent).Select(p => p.Number).ToArray()).IsEquivalentTo([1d, 10d, 1d]);
                await Assert.That(points.Count(p => p.Name == Duration && p.Number >= 0)).IsEqualTo(3);

                foreach (var point in points)
                {
                    await Assert.That(point.Tags["messaging.system"]).IsEqualTo("aws.sns");
                    await Assert.That(point.Tags["messaging.destination.name"]).IsEqualTo(name);
                    await Assert.That(point.Tags[Operation]).IsEqualTo("send");
                    await Assert.That(point.Tags.ContainsKey("error.type")).IsFalse();
                }
            }
        }
        finally
        {
            await client.DeleteTopicAsync(topic.TopicArn, CancellationToken.None);
        }
    }

    private static async Task Failures(string endpoint, AwsTelemetryCapture aws, ActivitySamplingResult? sampling, bool metrics, CancellationToken token)
    {
        using var client = new PartialClient(new AmazonSQSConfig
        {
            ServiceURL = endpoint,
            AuthenticationRegion = "us-east-1",
            TelemetryProvider = aws,
            MaxErrorRetry = 1,
            HttpClientFactory = new RetryOnce()
        });
        var name = TestContext.Current!.Isolation.GetIsolatedName("failure-" + Guid.NewGuid().ToString("N")[..8]);
        using var instruments = new RelayerInstrumentation();
        using var tracing = new MessageTracing(Options.Create(new TracingOptions { CreateSpansForBatches = false }), [], instrumentation: instruments);
        using var signals = new Signals(tracing, instruments, sampling, metrics);
        var options = new AmazonSqsTransportOptions { SqsClient = client };
        options.Queues.Add(new(name));
        await using var transport = new SqsSendTransport("sqs", client, false, options, tracing);
        var url = (await client.CreateQueueAsync(name, token)).QueueUrl;
        var message = new OutgoingMessage(name, "{}"u8.ToArray());

        try
        {
            await transport.StartAsync(token);
            await transport.SendAsync(message, token);
            var failure = await Assert.That(async () => await transport.SendBatchAsync(new[] { message, message }, token))
                .Throws<AmazonSqsBatchException>();
            await Assert.That(failure!.Response.Successful.Count).IsEqualTo(1);
            await Assert.That(failure.Response.Failed.Count).IsEqualTo(1);
        }
        finally
        {
            await client.DeleteQueueAsync(url, CancellationToken.None);
        }

        await Assert.That(async () => await transport.SendAsync(message, token)).Throws<AmazonSQSException>();
        await aws.Check("SQS", "SendMessage", 2, errors: 1, retries: 1);
        await aws.Check("SQS", "SendMessageBatch", 1);
        var spans = signals.Spans.ToArray();
        await Assert.That(spans.Length).IsEqualTo(sampling == Recorded ? 3 : 0);

        if (sampling == Recorded)
        {
            await Assert.That(spans[0].Status).IsEqualTo(ActivityStatusCode.Unset);
            await Assert.That(spans[1].GetTagItem("messaging.batch.message_count")).IsEqualTo(2);

            foreach (var failed in spans.Skip(1))
            {
                await Assert.That(failed.Status).IsEqualTo(ActivityStatusCode.Error);
                await Assert.That(failed.GetTagItem("error.type")).IsEqualTo("_OTHER");
            }
        }

        var points = signals.Points;
        await Assert.That(points.Length).IsEqualTo(metrics ? 6 : 0);

        if (metrics)
        {
            await Assert.That(points.Where(p => p.Name == Sent).Select(p => p.Number).ToArray()).IsEquivalentTo([1d, 2d, 1d]);
            await Assert.That(points.Count(p => p.Name == Duration && !p.Tags.ContainsKey("error.type"))).IsEqualTo(1);
            await Assert.That(points.Count(p => p.Name == Duration && Equals(p.Tags.GetValueOrDefault("error.type"), "_OTHER"))).IsEqualTo(2);
        }
    }

    // Floci accepts both valid entries. Forward one and model a rejection for the withheld entry.
    private sealed class PartialClient(AmazonSQSConfig config) : AmazonSQSClient(new BasicAWSCredentials("test", "test"), config)
    {
        public override async Task<SendMessageBatchResponse> SendMessageBatchAsync(SendMessageBatchRequest request, CancellationToken cancellationToken = default)
        {
            var response = await base.SendMessageBatchAsync(new()
            {
                QueueUrl = request.QueueUrl,
                Entries = [request.Entries[0]]
            }, cancellationToken);
            response.Failed = [new() { Id = request.Entries[1].Id, Code = "InvalidMessageContents", SenderFault = true }];
            return response;
        }
    }

    private sealed class RetryOnce : Amazon.Runtime.HttpClientFactory
    {
        private int _attempts;

        public override bool UseSDKHttpClientCaching(IClientConfig clientConfig)
        {
            return false;
        }

        public override HttpClient CreateHttpClient(IClientConfig clientConfig)
        {
            return new(new Handler(this));
        }

        private sealed class Handler(RetryOnce owner) : DelegatingHandler(new HttpClientHandler())
        {
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                if (request.Headers.TryGetValues("X-Amz-Target", out var targets) &&
                    targets.Single().EndsWith(".SendMessage", StringComparison.Ordinal) &&
                    Interlocked.Increment(ref owner._attempts) == 1)
                {
                    return Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.ServiceUnavailable)
                    {
                        RequestMessage = request,
                        Content = new StringContent("{}")
                    });
                }

                return base.SendAsync(request, cancellationToken);
            }
        }
    }

    private static async Task Poison(SqsBroker broker, AwsTelemetryCapture aws, ActivitySamplingResult? sampling, bool metrics, CancellationToken token)
    {
        const string Parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        using var client = broker.Client(telemetry: aws);
        var source = TestContext.Current!.Isolation.GetIsolatedName("poison-" + Guid.NewGuid().ToString("N")[..8]);
        var dead = source + "-dead";
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(new SqsReceiveFlociTests.Control());
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AmazonSqs("telemetry", sqs =>
            {
                sqs.Options.Configure(options =>
                {
                    options.SqsClient = client;
                    options.Queues.Add(new(source));
                    options.Queues.Add(new(dead));
                });
                sqs.Consume(source, consumer =>
                {
                    consumer.Handler<SqsReceiveFlociTests.Handler>();
                    consumer.Options.ConfigureReceive = request =>
                    {
                        request.WaitTimeSeconds = 1;
                        request.MaxNumberOfMessages = 2;
                    };
                    consumer.Concurrency(1);
                    consumer.Failures(new()
                    {
                        RetryDelays = [],
                        RedeliveryDelays = [],
                        DeadLetterEndpoint = dead
                    });
                });
            });
        });
        using var host = builder.Build();
        using var signals = new Signals(host.Services.GetRequiredService<MessageTracing>(),
            host.Services.GetRequiredService<RelayerInstrumentation>(), sampling, metrics);
        using var setup = broker.Client();
        var url = (await setup.CreateQueueAsync(source, token)).QueueUrl;
        var deadUrl = (await setup.CreateQueueAsync(dead, token)).QueueUrl;

        try
        {
            // Both deliveries must be available before the first long poll.
            await setup.SendMessageBatchAsync(new()
            {
                QueueUrl = url,
                Entries = [Entry("a"), Entry("b")]
            }, token);
            await host.StartAsync(token);

            for (var i = 0; i < 2; i++)
            {
                var response = await setup.ReceiveMessageAsync(new ReceiveMessageRequest
                {
                    QueueUrl = deadUrl,
                    WaitTimeSeconds = 10,
                    MaxNumberOfMessages = 1,
                    MessageAttributeNames = ["All"]
                }, token);
                var copy = response.Messages.Single();
                await Assert.That(copy.MessageAttributes[FailureHeaders.History].StringValue).Contains("poison");
                await Assert.That(copy.MessageAttributes["traceparent"].StringValue).IsEqualTo(Parent);
                await Assert.That(copy.MessageAttributes["tracestate"].StringValue).IsEqualTo("vendor=aws");
            }

            await host.StopAsync(token);
            await aws.Check("SQS", "SendMessage", 2);
            await aws.Check("SQS", "DeleteMessageBatch", 1);
            await aws.Check("SQS", "DeleteMessage", 0);
            var spans = signals.Spans.ToArray();
            await Assert.That(spans.Length).IsEqualTo(sampling == Recorded ? 6 : 0);

            if (sampling == Recorded)
            {
                await Assert.That(spans.Count(s => s.OperationName == $"delete {source}")).IsEqualTo(2);
                await Assert.That(spans.Count(s => s.OperationName == $"process {source}" && s.Status == ActivityStatusCode.Error)).IsEqualTo(2);
                await Assert.That(spans.Count(s => s.OperationName == $"send {dead}" && s.Status == ActivityStatusCode.Unset)).IsEqualTo(2);
            }

            var points = signals.Points;
            await Assert.That(points.Where(p => p.Name == "relayer.dead_lettered").Sum(p => p.Number)).IsEqualTo(metrics ? 2 : 0);
            await Assert.That(points.Count(p => p.Name == Duration && Equals(p.Tags[Operation], "delete"))).IsEqualTo(metrics ? 1 : 0);
            await Assert.That(points.Count(p => p.Name == Duration && Equals(p.Tags[Operation], "send"))).IsEqualTo(metrics ? 2 : 0);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
            await setup.DeleteQueueAsync(url, CancellationToken.None);
            await setup.DeleteQueueAsync(deadUrl, CancellationToken.None);
        }

        static MessageAttributeValue Text(string value)
        {
            return new()
            {
                DataType = "String",
                StringValue = value
            };
        }

        static SendMessageBatchRequestEntry Entry(string id)
        {
            return new(id, "{\"Value\":1}")
            {
                MessageAttributes = new()
                {
                    ["ce_id"] = Text(id),
                    ["ce_type"] = Text("sqs.receive;v=1"),
                    ["content-type"] = Text("application/json"),
                    ["traceparent"] = Text(Parent),
                    ["tracestate"] = Text("vendor=aws")
                }
            };
        }
    }
}
