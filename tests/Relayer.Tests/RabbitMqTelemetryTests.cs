using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using RabbitMQ.Client;
using Relayer.RabbitMQ;
using Relayer.Testing;

namespace Relayer.Tests;

public class RabbitMqTelemetryTests
{
    private const ActivitySamplingResult Record = ActivitySamplingResult.AllDataAndRecorded;

    [Test]
    public async Task Connection_diagnostics_can_be_selected_without_messaging_spans()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        using var root = new Activity("connection probe").SetParentId(ActivityTraceId.CreateRandom(), ActivitySpanId.CreateRandom()).Start();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == RabbitMQActivitySource.ConnectionSourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                options.Parent.TraceId == root.TraceId ? Record : ActivitySamplingResult.None,
            ActivityStopped = span =>
            {
                if (span.TraceId == root.TraceId)
                {
                    spans.Enqueue(span);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        await using var connection = await broker.Factory().CreateConnectionAsync(token);
        var attempt = spans.Single(span => span.OperationName == "connection attempt");
        await Assert.That(attempt.ParentSpanId).IsEqualTo(root.SpanId);
        await Assert.That(attempt.Status).IsEqualTo(ActivityStatusCode.Unset);
        await Assert.That((bool)attempt.GetTagItem("messaging.rabbitmq.connection.is_reconnection")!).IsFalse();
        await Assert.That(spans.Any(span => span.OperationName == "tcp connection attempt" && span.ParentSpanId == attempt.SpanId)).IsTrue();
    }

    [Test]
    [Arguments(null, false)]
    [Arguments(null, true)]
    [Arguments(ActivitySamplingResult.None, false)]
    [Arguments(ActivitySamplingResult.None, true)]
    [Arguments(ActivitySamplingResult.AllDataAndRecorded, false)]
    [Arguments(ActivitySamplingResult.AllDataAndRecorded, true)]
    public async Task Publish_delivery_and_settlement_have_distinct_owners(ActivitySamplingResult? sampling, bool native)
    {
        // RabbitMQ.Client 7.3.0 exposes EventCounters but no messaging Meter. Fail on a new
        // instrument so an SDK upgrade cannot introduce unexamined measurements.
        var instruments = new ConcurrentQueue<string>();
        using var meters = new MeterListener
        {
            InstrumentPublished = (instrument, _) =>
            {
                if (instrument.Meter.Name.StartsWith("RabbitMQ.Client", StringComparison.Ordinal))
                {
                    instruments.Enqueue(instrument.Name);
                }
            },
        };

        foreach (var nativeMetrics in new[] { false, true })
        {
            if (nativeMetrics)
            {
                meters.Start();
            }

            foreach (var metrics in new[] { false, true })
            {
                await Check(TransportConformanceCase.TracePropagation, metrics);
                await Check(TransportConformanceCase.Retry, metrics);
            }
        }

        await Assert.That(instruments.Count).IsEqualTo(0);

        async Task Check(TransportConformanceCase scenario, bool metrics)
        {
            var queue = TestContext.Current!.Isolation.GetIsolatedName($"rabbit-{scenario}-{metrics}");
            var sdk = new ConcurrentQueue<Activity>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = source => native && source.Name is RabbitMQActivitySource.PublisherSourceName or RabbitMQActivitySource.SubscriberSourceName,
                Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                    options.Tags?.Any(tag => tag.Key == "messaging.destination.name" && Equals(tag.Value, queue)) == true
                        ? Record : ActivitySamplingResult.None,
                ActivityStopped = span =>
                {
                    if (Equals(span.GetTagItem("messaging.destination.name"), queue))
                    {
                        sdk.Enqueue(span);
                    }
                },
            };
            ActivitySource.AddActivityListener(listener);
            var suite = new TransportConformanceSuite<RabbitMqDelivery, RabbitMqMessageBinding>((tracing, token) =>
            {
                // The TUnit HTML reporter can override a dropped sample. Detach only this fixture's source.
                if (sampling != Record && tracing.Source.CreateActivity("probe", ActivityKind.Internal) is { } probe)
                {
                    probe.Dispose();
                    tracing.Source.Dispose();
                }

                return RabbitMqFixture.CreateAsync(tracing, token, false, queue);
            }, TimeSpan.FromMinutes(3));

            var capture = await suite.RunTelemetryAsync(scenario, sampling, metrics);
            await Assert.That(capture.Result.Skipped).IsFalse();
            var deliveries = scenario == TransportConformanceCase.Retry ? 2 : 1;
            await CheckMetrics(capture.Measurements, queue, deliveries, metrics);
            await Assert.That(sdk.Count).IsEqualTo(native ? 1 + deliveries : 0);
            await Assert.That(capture.Spans.Count).IsEqualTo(sampling == Record ? 1 + 2 * deliveries : 0);

            foreach (var span in sdk.Concat(capture.Spans))
            {
                await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Unset);
                await Assert.That(span.GetTagItem("messaging.system")).IsEqualTo("rabbitmq");
                var operation = (string)span.GetTagItem("messaging.operation.name")!;
                var destination = operation == "send" ? ":" + queue : queue;
                await Assert.That(span.GetTagItem("messaging.destination.name")).IsEqualTo(destination);
                await Assert.That(span.OperationName).IsEqualTo($"{operation} {destination}");
            }

            var publish = sdk.SingleOrDefault(span => span.Source.Name == RabbitMQActivitySource.PublisherSourceName);
            var received = sdk.Where(span => span.Source.Name == RabbitMQActivitySource.SubscriberSourceName).ToArray();

            if (native)
            {
                await Assert.That(publish!.Kind).IsEqualTo(ActivityKind.Producer);
                await Assert.That(publish.GetTagItem("messaging.operation.name")).IsEqualTo("publish");
                await Assert.That(received.Length).IsEqualTo(deliveries);

                foreach (var delivery in received)
                {
                    await Assert.That(delivery.Kind).IsEqualTo(ActivityKind.Consumer);
                    await Assert.That(delivery.GetTagItem("messaging.operation.name")).IsEqualTo("deliver");
                    await Assert.That(delivery.GetTagItem("messaging.rabbitmq.message.delivery_tag")).IsNotNull();
                    await Assert.That(delivery.Links.Count()).IsEqualTo(1);
                }
            }

            if (sampling != Record)
            {
                return;
            }

            var send = capture.Spans.Single(span => span.OperationName == $"send :{queue}");
            var creation = deliveries == 1 ? send.Context : send.Links.Single().Context;

            if (native)
            {
                await Assert.That(publish!.ParentSpanId).IsEqualTo(send.SpanId);
                await Assert.That(publish.TraceId).IsEqualTo(send.TraceId);
            }

            var processes = capture.Spans.Where(span => span.OperationName == $"process {queue}").ToArray();
            await Assert.That(processes.Length).IsEqualTo(deliveries);

            for (var i = 0; i < deliveries; i++)
            {
                var process = processes[i];
                await Assert.That(process.Links.Single().Context.SpanId).IsEqualTo(creation.SpanId);
                await Assert.That(process.Links.Single().Context.TraceId).IsEqualTo(creation.TraceId);
                var settlement = capture.Spans.Single(span => span.ParentSpanId == process.SpanId);
                var action = i == deliveries - 1 ? "ack" : "nack";
                await Assert.That(settlement.OperationName).IsEqualTo($"{action} {queue}");
                await Assert.That(settlement.TraceId).IsEqualTo(process.TraceId);
                await Assert.That(settlement.GetTagItem("messaging.rabbitmq.destination.routing_key")).IsEqualTo(queue);

                if (native)
                {
                    var delivery = received.Single(span => span.SpanId == process.ParentSpanId);
                    await Assert.That(delivery.Links.Single().Context.SpanId).IsEqualTo(creation.SpanId);
                    await Assert.That(delivery.GetTagItem("messaging.rabbitmq.message.delivery_tag"))
                        .IsEqualTo(settlement.GetTagItem("messaging.rabbitmq.message.delivery_tag"));
                }
            }
        }
    }

    private static async Task CheckMetrics(IReadOnlyList<ConformanceMeasurement> points, string queue, int deliveries, bool enabled)
    {
        await Assert.That(points.Count).IsEqualTo(enabled ? 2 + 2 * deliveries : 0);

        if (!enabled)
        {
            return;
        }

        await Check("messaging.client.sent.messages", true, false);
        await Check("messaging.client.operation.duration", true, true);
        await Check("messaging.client.consumed.messages", false, false);
        await Check("messaging.process.duration", false, true);

        async Task Check(string name, bool send, bool duration)
        {
            var matches = points.Where(point => point.Instrument.Name == name).ToArray();
            await Assert.That(matches.Length).IsEqualTo(send ? 1 : deliveries);

            foreach (var point in matches)
            {
                await Assert.That(point.Instrument.Meter.Name).IsEqualTo("Relayer");
                await Assert.That(point.Tags["messaging.system"]).IsEqualTo("rabbitmq");
                await Assert.That(point.Tags["messaging.destination.name"]).IsEqualTo(send ? ":" + queue : queue);
                await Assert.That(point.Tags["messaging.operation.name"]).IsEqualTo(send ? "send" : "process");
                await Assert.That(point.Tags.ContainsKey("error.type")).IsFalse();

                if (duration)
                {
                    await Assert.That(point.Instrument is Histogram<double>).IsTrue();
                    await Assert.That(point.Instrument.Unit).IsEqualTo("s");
                    await Assert.That(point.Value).IsGreaterThanOrEqualTo(0);
                }
                else
                {
                    await Assert.That(point.Instrument is Counter<long>).IsTrue();
                    await Assert.That(point.Instrument.Unit).IsEqualTo("{message}");
                    await Assert.That(point.Value).IsEqualTo(1);
                }
            }
        }
    }
}
