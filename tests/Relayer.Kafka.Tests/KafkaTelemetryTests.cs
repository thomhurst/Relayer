using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Dekaf.Errors;
using Dekaf.Protocol;
using Microsoft.Extensions.Options;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Kafka.Tests;

public class KafkaTelemetryTests
{
    private const ActivitySamplingResult Recorded = ActivitySamplingResult.AllDataAndRecorded;
    private const string Destination = "messaging.destination.name";
    private const string Sent = "messaging.client.sent.messages";
    private const string Consumed = "messaging.client.consumed.messages";
    private const string Duration = "messaging.client.operation.duration";

    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public required KafkaHeaderSnapshotBroker Broker
    {
        get; init;
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Send_and_delivery_have_distinct_owners(bool nativeMetrics, bool relayerMetrics)
    {
        await Broker.Started;

        foreach (var nativeTracing in new[] { false, true })
        {
            foreach (var sampling in new ActivitySamplingResult?[] { null, ActivitySamplingResult.None, Recorded })
            {
                await Check(TransportConformanceCase.TracePropagation, 1);
                await Check(TransportConformanceCase.CreationContextCopies, 3);

                async Task Check(TransportConformanceCase scenario, int count)
                {
                    var topic = TestContext.Current!.Isolation.GetIsolatedName($"k-{count}-{nativeTracing}-{sampling}");
                    using var native = new Capture(topic, nativeTracing, nativeMetrics);
                    var suite = new TransportConformanceSuite<KafkaDelivery, KafkaMessageBinding>(async (tracing, token) =>
                    {
                        // A parallel listener or the HTML reporter can override a dropped sample.
                        if (sampling != Recorded && tracing.Source.CreateActivity("probe", ActivityKind.Internal) is { } probe)
                        {
                            probe.Dispose();
                            tracing.Source.Dispose();
                        }

                        return await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, topic, token);
                    }, TimeSpan.FromMinutes(2));

                    var result = await suite.RunTelemetryAsync(scenario, sampling, relayerMetrics);
                    await Assert.That(result.Result.Skipped).IsFalse();
                    await CheckPoints(result.Measurements, topic, relayerMetrics, false, count);
                    await CheckPoints(native.Points, topic, nativeMetrics, true, count);
                    await CheckSpans(result.Spans, native.Spans.ToArray(), topic, sampling == Recorded, nativeTracing, count);
                }
            }
        }
    }

    private static async Task CheckPoints(IEnumerable<ConformanceMeasurement> points, string topic, bool enabled, bool native, int count)
    {
        var all = points.ToArray();

        if (!enabled)
        {
            await Assert.That(all).IsEmpty();
            return;
        }

        await Check(Sent, "send", native ? null : 1, count);
        await Check(Consumed, native ? "poll" : "process", native ? null : count, count);
        await Check(Duration, "send", native ? count : 1, null);

        if (!native)
        {
            await Check("messaging.process.duration", "process", count, null);
        }

        async Task Check(string name, string operation, int? observations, int? messages)
        {
            var matches = all.Where(p => p.Instrument.Name == name).ToArray();

            if (observations.HasValue)
            {
                await Assert.That(matches.Length).IsEqualTo(observations.Value);
            }

            if (messages.HasValue)
            {
                await Assert.That(matches.Sum(p => p.Value)).IsEqualTo((double)messages.Value);
            }

            foreach (var point in matches)
            {
                await Assert.That(messages.HasValue ? point.Instrument is Counter<long> : point.Instrument is Histogram<double>).IsTrue();
                await Assert.That(point.Instrument.Unit).IsEqualTo(messages.HasValue ? "{message}" : "s");
                await Assert.That(point.Value).IsGreaterThanOrEqualTo(0);
                await Assert.That(point.Tags[native ? "messaging.system.name" : "messaging.system"]).IsEqualTo("kafka");
                await Assert.That(point.Tags[Destination]).IsEqualTo(topic);
                await Assert.That(point.Tags["messaging.operation.name"]).IsEqualTo(operation);
                await Assert.That(point.Tags.ContainsKey("error.type")).IsFalse();
            }
        }
    }

    private static async Task CheckSpans(IReadOnlyList<Activity> spans, Activity[] sends, string topic, bool recorded, bool native, int count)
    {
        await Assert.That(sends.Length).IsEqualTo(native ? count : 0);

        foreach (var send in sends)
        {
            await Assert.That(send.Kind).IsEqualTo(ActivityKind.Producer);
            await Assert.That(send.GetTagItem("messaging.system.name")).IsEqualTo("kafka");
            await Assert.That(send.GetTagItem(Destination)).IsEqualTo(topic);
            await Assert.That(send.Status).IsEqualTo(ActivityStatusCode.Unset);
        }

        if (!recorded)
        {
            await Assert.That(spans).IsEmpty();
            return;
        }

        var producer = spans.Single(a => a.OperationName == $"send {topic}");
        var processes = spans.Where(a => a.OperationName == $"process {topic}").ToArray();
        var commits = spans.Where(a => a.OperationName == $"commit {topic}").ToArray();
        await Assert.That(spans.Count).IsEqualTo(1 + count + commits.Length);
        await Assert.That(processes.Length).IsEqualTo(count);
        await Assert.That(commits.Sum(a => (int)a.GetTagItem("messaging.batch.message_count")!)).IsEqualTo(count);
        await Assert.That(commits.All(a => processes.All(p => p.SpanId != a.ParentSpanId))).IsTrue();
        await Assert.That(spans.All(a => a.Status == ActivityStatusCode.Unset)).IsTrue();
        await Assert.That(sends.All(a => a.TraceId == producer.TraceId && a.ParentSpanId == producer.SpanId)).IsTrue();

        if (count > 1)
        {
            await Assert.That(producer.Kind).IsEqualTo(ActivityKind.Client);
            await Assert.That(producer.Links.Count()).IsEqualTo(count);
            await Assert.That(producer.GetTagItem("messaging.batch.message_count")).IsEqualTo(count);
            var links = producer.Links.Select(l => (l.Context.TraceId, l.Context.SpanId)).ToHashSet();
            await Assert.That(links.Count).IsEqualTo(count);
            await Assert.That(links.SetEquals(processes.Select(p => p.Links.Single().Context)
                .Select(c => (c.TraceId, c.SpanId)))).IsTrue();
        }
    }

    [Test]
    public async Task Broker_rejection_counts_as_an_attempt_but_not_a_delivery()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await Broker.Started.WaitAsync(token);
        var source = TestContext.Current!.Isolation.GetIsolatedName("reject");
        var topic = source + ".dead-letter";
        using var instruments = new RelayerInstrumentation();
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), [], instrumentation: instruments);
        using var native = new Capture(topic, true, true);
        using var application = new Capture(topic, true, true, instruments, tracing.Source);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, source, token,
            new Dictionary<string, string> { ["max.message.bytes"] = "1024" });
        await fixture.Transport.StartAsync(token);
        await fixture.Transport.SendAsync(new(topic, new byte[1]), token);
        var error = await Assert.ThrowsAsync<KafkaException>(async () =>
            await fixture.Transport.SendAsync(new(topic, new byte[8192]), token));
        await Assert.That(error!.ErrorCode).IsEqualTo(ErrorCode.MessageTooLarge);
        await Assert.That(application.Points.Where(p => p.Instrument.Name == Sent).Sum(p => p.Value)).IsEqualTo(2d);
        await Assert.That(native.Points.Where(p => p.Instrument.Name == Sent).Sum(p => p.Value)).IsEqualTo(1d);

        foreach (var capture in new[] { application, native })
        {
            var durations = capture.Points.Where(p => p.Instrument.Name == Duration).ToArray();
            await Assert.That(durations.Length).IsEqualTo(2);
            await Assert.That(durations[1].Tags.ContainsKey("error.type")).IsTrue();
            await Assert.That(capture.Spans.Count).IsEqualTo(2);
            await Assert.That(capture.Spans.Last().Status).IsEqualTo(ActivityStatusCode.Error);
        }
    }

    internal sealed class Capture : IDisposable
    {
        private readonly MeterListener _metrics = new();
        private readonly ActivityListener _listener;

        internal ConcurrentQueue<Activity> Spans
        {
            get;
        } = new();

        internal ConcurrentQueue<ConformanceMeasurement> Points
        {
            get;
        } = new();

        internal Capture(string topic, bool tracing, bool metrics, RelayerInstrumentation? owner = null, ActivitySource? source = null)
        {
            var name = $"send {topic}";
            _listener = new()
            {
                ShouldListenTo = s => source is null ? s.Name == "Dekaf" : ReferenceEquals(s, source),
                Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                    options.Name == name ? Recorded : ActivitySamplingResult.None,
                ActivityStopped = a =>
                {
                    if (a.OperationName == name)
                    {
                        Spans.Enqueue(a);
                    }
                }
            };

            if (tracing)
            {
                ActivitySource.AddActivityListener(_listener);
            }

            if (metrics)
            {
                _metrics.InstrumentPublished = (instrument, listener) =>
                {
                    if ((owner is null ? instrument.Meter.Name == "Dekaf" : ReferenceEquals(instrument.Meter.Scope, owner))
                        && instrument.Name is Sent or Consumed or Duration or "dekaf.consumer.lag"
                            or "relayer.retries" or "relayer.dead_lettered")
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                };
                _metrics.SetMeasurementEventCallback<long>((i, value, tags, _) => Record(i, value, tags));
                _metrics.SetMeasurementEventCallback<double>((i, value, tags, _) => Record(i, value, tags));
                _metrics.Start();
            }

            void Record(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
            {
                foreach (var tag in tags)
                {
                    if (tag.Key == Destination && Equals(tag.Value, topic))
                    {
                        Points.Enqueue(new(instrument, value, new Dictionary<string, object?>(tags.ToArray())));
                        return;
                    }
                }
            }
        }

        /// <summary>
        /// Collects the lag gauge until it reports zero, or returns the last value after 30 seconds.
        /// Dekaf updates the position behind the gauge when its consume loop moves past a fetched batch,
        /// which can happen after the handler for the last record has finished.
        /// </summary>
        internal async Task<ConformanceMeasurement> WaitForZeroLagAsync(CancellationToken cancellationToken)
        {
            var started = Stopwatch.GetTimestamp();
            var collected = 0;

            while (true)
            {
                _metrics.RecordObservableInstruments();
                // Single checks that each collection reports the partition exactly once.
                var lag = Points.Where(point => point.Instrument.Name == "dekaf.consumer.lag").Skip(collected++).Single();

                if (lag.Value == 0d || Stopwatch.GetElapsedTime(started) > TimeSpan.FromSeconds(30))
                {
                    return lag;
                }

                await Task.Delay(20, cancellationToken);
            }
        }

        public void Dispose()
        {
            _listener.Dispose();
            _metrics.Dispose();
        }
    }
}
