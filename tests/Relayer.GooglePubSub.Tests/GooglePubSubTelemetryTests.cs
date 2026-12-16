using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Google.Cloud.PubSub.V1;
using Grpc.Core.Interceptors;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.GooglePubSub.Tests;

public class GooglePubSubTelemetryTests
{
    private const ActivitySamplingResult Record = ActivitySamplingResult.AllDataAndRecorded;

    [Test]
    [Arguments(null, false)]
    [Arguments(null, true)]
    [Arguments(ActivitySamplingResult.None, false)]
    [Arguments(ActivitySamplingResult.None, true)]
    [Arguments(ActivitySamplingResult.AllDataAndRecorded, false)]
    [Arguments(ActivitySamplingResult.AllDataAndRecorded, true)]
    public async Task Streaming_pull_publish_and_callback_have_distinct_owners(ActivitySamplingResult? sampling, bool native)
    {
        // Neither pinned client exposes a messaging Meter. Flag new instruments for review on upgrade.
        var instruments = new ConcurrentQueue<string>();
        using var meters = new MeterListener
        {
            InstrumentPublished = (instrument, _) =>
            {
                if (instrument.Meter.Name.StartsWith("Google.Cloud.PubSub", StringComparison.Ordinal)
                    || instrument.Meter.Name == "Grpc.Net.Client")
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
                await Check(TransportConformanceCase.CreationContextCopies, metrics);
                await CheckPoisonAsync(sampling, native, metrics, nativeMetrics);
            }
        }

        await Assert.That(instruments.Count).IsEqualTo(0);

        async Task Check(TransportConformanceCase scenario, bool metrics)
        {
            using var calls = new PubSubRpcCapture(native);
            PubSubFixture fixture = null!;
            var suite = new TransportConformanceSuite<GooglePubSubDelivery, GooglePubSubBinding>(async (tracing, token) =>
            {
                DetachReporter(tracing, sampling);
                fixture = (PubSubFixture)await PubSubFixture.CreateAsync(tracing, token, diagnostics: calls);
                fixture.MaxOutstandingMessages = 1;
                return fixture;
            }, TimeSpan.FromMinutes(2));

            var result = await suite.RunTelemetryAsync(scenario, sampling, metrics);
            await Assert.That(result.Result.Skipped).IsFalse();
            var count = scenario == TransportConformanceCase.TracePropagation ? 1 : 3;
            fixture.AssertAcknowledgements(count);
            await calls.CheckAsync(count);
            await CheckMetrics(result.Measurements, fixture.Destination, count, calls.Publishes.Count, metrics);
            await Assert.That(result.Spans.Count).IsEqualTo(sampling == Record ? 1 + 2 * count : 0);

            if (sampling != Record)
            {
                return;
            }

            foreach (var span in result.Spans)
            {
                await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Unset);
                await Assert.That(span.GetTagItem("messaging.system")).IsEqualTo("gcp_pubsub");
                await Assert.That(span.GetTagItem("messaging.destination.name")).IsEqualTo(fixture.Destination);
                await Assert.That(span.OperationName).IsEqualTo($"{span.GetTagItem("messaging.operation.name")} {fixture.Destination}");
            }

            var send = result.Spans.Single(span => span.OperationName == $"send {fixture.Destination}");
            await Assert.That(send.Kind).IsEqualTo(count == 1 ? ActivityKind.Producer : ActivityKind.Client);
            await Assert.That(send.Links.Count()).IsEqualTo(count == 1 ? 0 : count);
            var parents = count == 1 ? new[] { send.Context } : send.Links.Select(link => link.Context).ToArray();
            var processes = result.Spans.Where(span => span.OperationName == $"process {fixture.Destination}").ToArray();
            await Assert.That(processes.Length).IsEqualTo(count);

            foreach (var parent in parents)
            {
                var process = processes.Single(span => span.Links.Single().Context.SpanId == parent.SpanId);
                await Assert.That(process.Links.Single().Context.TraceId).IsEqualTo(parent.TraceId);
                await Assert.That(process.Kind).IsEqualTo(ActivityKind.Consumer);
                var ack = result.Spans.Single(span => span.ParentSpanId == process.SpanId);
                await Assert.That(ack.TraceId).IsEqualTo(process.TraceId);
                await Assert.That(ack.OperationName).IsEqualTo($"ack {fixture.Destination}");
                await Assert.That(ack.GetTagItem("messaging.destination.subscription.name")).IsEqualTo(fixture.Subscription);
            }
        }
    }

    private static async Task CheckPoisonAsync(ActivitySamplingResult? sampling, bool native, bool metrics, bool nativeMetrics)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        await using var broker = await PubSubBroker.StartAsync(token);
        using var calls = new PubSubRpcCapture(native);
        var invoker = broker.Invoker.Intercept(calls);
        var name = TestContext.Current!.Isolation.GetIsolatedName($"poison-{metrics}-{nativeMetrics}");
        var topic = $"projects/relayer-test/topics/{name}";
        var subscription = $"projects/relayer-test/subscriptions/{name}";
        using var host = GooglePubSubTests.CreateOrderHost(
            new PublisherServiceApiClientImpl(new Publisher.PublisherClient(invoker), null, null),
            new SubscriberServiceApiClientImpl(new Subscriber.SubscriberClient(invoker), null, null),
            new(), topic, subscription, false, false);
        var tracing = host.Services.GetRequiredService<MessageTracing>();
        var instruments = host.Services.GetRequiredService<RelayerInstrumentation>();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => sampling.GetValueOrDefault(),
            ActivityStopped = spans.Enqueue,
        };

        if (sampling.HasValue)
        {
            ActivitySource.AddActivityListener(listener);
        }

        DetachReporter(tracing, sampling);
        var points = new ConcurrentQueue<ConformanceMeasurement>();
        using var meter = new MeterListener
        {
            InstrumentPublished = (instrument, sink) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, instruments))
                {
                    sink.EnableMeasurementEvents(instrument);
                }
            },
        };
        meter.SetMeasurementEventCallback<long>((instrument, value, tags, _) => points.Enqueue(new(instrument, value, new Dictionary<string, object?>(tags.ToArray()))));
        meter.SetMeasurementEventCallback<double>((instrument, value, tags, _) => points.Enqueue(new(instrument, value, new Dictionary<string, object?>(tags.ToArray()))));

        if (metrics)
        {
            meter.Start();
        }

        await host.StartAsync(token);
        using var ambient = new Activity("poison").SetIdFormat(ActivityIdFormat.W3C).Start();
        ambient.TraceStateString = "vendor=pubsub";

        using (var scope = host.Services.CreateScope())
        {
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            await sender.SendWithoutOutboxAsync(new PubSubOrder(-1), cancellationToken: token);
        }

        var copy = await GooglePubSubTests.ReadPoisonAsync(broker, subscription + "-dead", token);
        await host.StopAsync(token);
        await calls.CheckAsync(2);
        await Assert.That(spans.Count).IsEqualTo(sampling == Record ? 4 : 0);
        var creation = ambient;

        if (sampling == Record)
        {
            creation = spans.Single(span => span.OperationName == $"send {topic}");
            var process = spans.Single(span => span.OperationName == $"process {topic}");
            var redirect = spans.Single(span => span.OperationName == $"send {topic}-dead");
            var ack = spans.Single(span => span.OperationName == $"ack {topic}");
            await Assert.That(process.Status).IsEqualTo(ActivityStatusCode.Error);
            await Assert.That(process.Links.Single().Context.SpanId).IsEqualTo(creation.SpanId);
            await Assert.That(redirect.Links.Single().Context.SpanId).IsEqualTo(creation.SpanId);
            await Assert.That(redirect.ParentSpanId).IsEqualTo(process.SpanId);
            await Assert.That(ack.ParentSpanId).IsEqualTo(process.SpanId);
            await Assert.That(ack.Status).IsEqualTo(ActivityStatusCode.Unset);
        }

        // The supplied API clients do not expose their channel, so Relayer must not guess an endpoint.
        await Assert.That(spans.Any(span => span.GetTagItem("server.address") is not null || span.GetTagItem("server.port") is not null)).IsFalse();
        await Assert.That(points.Any(point => point.Tags.ContainsKey("server.address") || point.Tags.ContainsKey("server.port"))).IsFalse();

        await Assert.That(copy.Attributes["traceparent"]).IsEqualTo(creation.Id);
        await Assert.That(copy.Attributes["tracestate"]).IsEqualTo(ambient.TraceStateString);

        if (!metrics)
        {
            await Assert.That(points.Count).IsEqualTo(0);
            return;
        }

        foreach (var counter in new[] { "relayer.retries", "relayer.dead_lettered", "messaging.client.consumed.messages" })
        {
            var point = points.Single(item => item.Instrument.Name == counter);
            await Assert.That(point.Value).IsEqualTo(1);
            await Assert.That(point.Instrument.Unit).IsEqualTo(counter == "relayer.retries" ? "{retry}" : "{message}");
            await Assert.That(point.Tags["messaging.destination.name"]).IsEqualTo(topic);
            await Assert.That(point.Tags["messaging.destination.subscription.name"]).IsEqualTo(subscription);
        }

        var duration = points.Single(item => item.Instrument.Name == "messaging.process.duration");
        await Assert.That(duration.Tags["error.type"]).IsEqualTo("_OTHER");
        await Assert.That(points.Count(item => item.Instrument.Name == "messaging.client.operation.duration")).IsEqualTo(2);
        await Assert.That(points.Count(item => item.Instrument.Name == "messaging.client.sent.messages")).IsEqualTo(2);
    }

    private static void DetachReporter(MessageTracing tracing, ActivitySamplingResult? sampling)
    {
        // TUnit's HTML reporter can override a dropped sample. Detach only this fixture's source.
        if (sampling != Record && tracing.Source.CreateActivity("probe", ActivityKind.Internal) is { } probe)
        {
            probe.Dispose();
            tracing.Source.Dispose();
        }
    }

    private static async Task CheckMetrics(IReadOnlyList<ConformanceMeasurement> points, string topic,
        int count, int requests, bool enabled)
    {
        await Assert.That(points.Count).IsEqualTo(enabled ? 1 + requests + 2 * count : 0);

        if (!enabled)
        {
            return;
        }

        await Check("messaging.client.sent.messages", 1, true, false);
        await Check("messaging.client.operation.duration", requests, true, true);
        await Check("messaging.client.consumed.messages", count, false, false);
        await Check("messaging.process.duration", count, false, true);

        async Task Check(string name, int expected, bool send, bool duration)
        {
            var matches = points.Where(point => point.Instrument.Name == name).ToArray();
            await Assert.That(matches.Length).IsEqualTo(expected);

            foreach (var point in matches)
            {
                await Assert.That(point.Instrument.Meter.Name).IsEqualTo("Relayer");
                await Assert.That(point.Tags["messaging.system"]).IsEqualTo("gcp_pubsub");
                await Assert.That(point.Tags["messaging.destination.name"]).IsEqualTo(topic);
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
                    await Assert.That(point.Value).IsEqualTo(send ? count : 1);
                }
            }
        }
    }
}
