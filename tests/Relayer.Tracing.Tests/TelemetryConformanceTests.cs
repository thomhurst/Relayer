using System.Diagnostics;
using System.Diagnostics.Metrics;
using Relayer.InMemory;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Conformance.Tests;

public class TelemetryConformanceTests
{
    [Test]
    [Arguments(null, false)]
    [Arguments(null, true)]
    [Arguments(ActivitySamplingResult.None, false)]
    [Arguments(ActivitySamplingResult.None, true)]
    [Arguments(ActivitySamplingResult.AllDataAndRecorded, false)]
    [Arguments(ActivitySamplingResult.AllDataAndRecorded, true)]
    public async Task In_memory_signals_have_one_owner(ActivitySamplingResult? sampling, bool metrics)
    {
        var suite = new TransportConformanceSuite<InMemoryDelivery, InMemoryMessageBinding>((tracing, _) =>
            new(new InMemoryFixture(tracing, capabilities: new()
            {
                MaxBatchSize = 3,
                MaxRedeliveryDelay = TimeSpan.Zero,
                DeadLetter = true
            })));

        await Check(TransportConformanceCase.TracePropagation, 1, "complete");
        await Check(TransportConformanceCase.Retry, 1, "redeliver", "complete");
        await Check(TransportConformanceCase.DeadLetter, 2, "dead_letter", "complete");
        await Check(TransportConformanceCase.CreationContextCopies, 3, "complete", "complete", "complete");

        async Task Check(TransportConformanceCase scenario, int attempts, params string[] settlements)
        {
            var capture = await suite.RunTelemetryAsync(scenario, sampling, metrics);
            await Assert.That(capture.Result.Skipped).IsFalse();
            var deliveries = settlements.Length;
            var points = capture.Measurements;
            await Assert.That(points.Count).IsEqualTo(metrics ? attempts + deliveries * 2 : 0);

            if (metrics)
            {
                await CheckMetric(points, "messaging.client.sent.messages", attempts, "send");
                await CheckMetric(points, "messaging.client.consumed.messages", deliveries, "process");
                await CheckMetric(points, "messaging.process.duration", deliveries, "process");
            }

            var spans = capture.Spans;
            var recorded = sampling == ActivitySamplingResult.AllDataAndRecorded;
            var sends = scenario == TransportConformanceCase.DeadLetter ? 2 : 1;
            await Assert.That(spans.Count).IsEqualTo(recorded ? sends + deliveries * 2 : 0);

            if (!recorded)
            {
                return;
            }

            var processes = spans.Where(span => span.Kind == ActivityKind.Consumer).ToArray();
            await Assert.That(processes.Length).IsEqualTo(deliveries);
            var dispositions = spans.Where(span => Equals(span.GetTagItem("messaging.operation.type"), "settle")).ToArray();
            await Assert.That(dispositions.Select(span => span.OperationName).Order().ToArray())
                .IsEquivalentTo(settlements.Select(name => $"{name} conformance").Order().ToArray());

            foreach (var process in processes)
            {
                await Assert.That(process.OperationName).IsEqualTo("process conformance");
                await Assert.That(dispositions.Count(span => span.ParentSpanId == process.SpanId && span.TraceId == process.TraceId)).IsEqualTo(1);
            }

            foreach (var span in spans)
            {
                await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Unset);
                await Assert.That(span.GetTagItem("messaging.system")).IsEqualTo("relayer.inmemory");
                await Assert.That(span.GetTagItem("messaging.destination.name")).IsEqualTo("conformance");
                await Assert.That(span.OperationName).IsEqualTo($"{span.GetTagItem("messaging.operation.name")} conformance");
            }

            var producers = spans.Where(span => span.OperationName == "send conformance").ToArray();
            await Assert.That(producers.Length).IsEqualTo(sends);

            if (scenario == TransportConformanceCase.CreationContextCopies)
            {
                var batch = producers.Single();
                await Assert.That(batch.Kind).IsEqualTo(ActivityKind.Client);
                await Assert.That(batch.GetTagItem("messaging.batch.message_count")).IsEqualTo(3);
                var links = batch.Links.Select(link => (link.Context.TraceId, link.Context.SpanId)).ToArray();
                await Assert.That(links.Length).IsEqualTo(3);
                await Assert.That(links.Distinct().Count()).IsEqualTo(3);

                var creations = processes.Select(process => process.Links.Single().Context)
                    .Select(context => (context.TraceId, context.SpanId)).ToHashSet();
                await Assert.That(creations.SetEquals(links)).IsTrue();
            }
        }
    }

    private static async Task CheckMetric(IReadOnlyList<ConformanceMeasurement> points, string name, int count, string operation)
    {
        var matches = points.Where(point => point.Instrument.Name == name).ToArray();
        await Assert.That(matches.Length).IsEqualTo(count);

        foreach (var point in matches)
        {
            await Assert.That(point.Tags["messaging.system"]).IsEqualTo("relayer.inmemory");
            await Assert.That(point.Tags["messaging.destination.name"]).IsEqualTo("conformance");
            await Assert.That(point.Tags["messaging.operation.name"]).IsEqualTo(operation);
            await Assert.That(point.Tags.ContainsKey("error.type")).IsFalse();

            if (name == "messaging.process.duration")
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

    [Test]
    public async Task Small_batch_limit_returns_a_skip_before_sending()
    {
        var suite = new TransportConformanceSuite<InMemoryDelivery, InMemoryMessageBinding>((tracing, _) =>
            new(new InMemoryFixture(tracing, capabilities: new()
            {
                MaxBatchSize = 2
            })));
        var capture = await suite.RunTelemetryAsync(TransportConformanceCase.CreationContextCopies, null, true);
        await Assert.That(capture.Result.SkipReason).Contains("MaxBatchSize");
        await Assert.That(capture.Measurements.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Duplicate_send_fails_the_contract()
    {
        var suite = new TransportConformanceSuite<InMemoryDelivery, InMemoryMessageBinding>((tracing, _) =>
        {
            using var duplicate = tracing.Source.StartActivity("send conformance", ActivityKind.Producer);
            duplicate?.SetTag("messaging.operation.type", "send");
            return new(new InMemoryFixture(tracing));
        });

        var error = await Assert.That(async () =>
            await suite.RunTelemetryAsync(TransportConformanceCase.TracePropagation, ActivitySamplingResult.AllDataAndRecorded, true))
            .Throws<InvalidOperationException>();
        await Assert.That(error!.InnerException!.Message).Contains("Expected one send span, found 2");
    }
}
