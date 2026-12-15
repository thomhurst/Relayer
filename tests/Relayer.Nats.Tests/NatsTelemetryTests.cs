using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Nats.Tests;

public sealed class NatsTelemetryTests
{
    private const ActivitySamplingResult Recorded = ActivitySamplingResult.AllDataAndRecorded;
    private const string Destination = "messaging.destination.name";
    private const string Operation = "messaging.operation.name";
    private const string Subscription = "messaging.destination.subscription.name";

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task JetStream_and_Relayer_have_independent_signals(bool nativeMetrics, bool metrics)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(4));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);

        foreach (var nativeTracing in new[] { true, false })
        {
            foreach (var sampling in new ActivitySamplingResult?[] { Recorded, null, ActivitySamplingResult.None })
            {
                await Delivery(TransportConformanceCase.TracePropagation, nativeTracing, nativeMetrics, sampling, metrics, token);
                await Delivery(TransportConformanceCase.CreationContextCopies, nativeTracing, nativeMetrics, sampling, metrics, token);
                await Failures(broker, nativeTracing, nativeMetrics, sampling, metrics, token);
            }
        }
    }

    private static async Task Delivery(TransportConformanceCase scenario, bool nativeTracing, bool nativeMetrics,
        ActivitySamplingResult? sampling, bool metrics, CancellationToken token)
    {
        using var native = new NativeCapture(nativeTracing, nativeMetrics);
        string subject = string.Empty;
        string stream = string.Empty;
        var suite = new TransportConformanceSuite<NatsDelivery, NatsBinding>(async (tracing, cancellation) =>
        {
            Isolate(tracing, sampling);
            var fixture = await NatsFixture.CreateAsync(tracing, false, cancellation, nativeTracing: false);
            subject = fixture.Destination;
            native.Subject = subject;
            stream = fixture.ProcessDestinationName;
            return fixture;
        });
        var capture = await suite.RunTelemetryAsync(scenario, sampling, metrics, token);
        await Assert.That(capture.Result.Skipped).IsFalse();
        var count = scenario == TransportConformanceCase.TracePropagation ? 1 : 3;
        await CheckNative(native, nativeTracing, nativeMetrics, capture.Spans, subject, count);
        await CheckRelayer(capture.Spans, capture.Measurements, sampling == Recorded, metrics, stream, subject, count);
    }

    private static async Task Failures(NatsTopologyTests.Broker broker, bool nativeTracing, bool nativeMetrics,
        ActivitySamplingResult? sampling, bool metrics, CancellationToken token)
    {
        var isolation = TestContext.Current!.Isolation;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var stream = isolation.GetIsolatedName("failures_" + suffix);
        var subject = isolation.GetIsolatedName("retry_" + suffix);
        var dead = isolation.GetIsolatedName("dead_" + suffix);
        var control = new ExecutionControl();
        await using var admin = new NatsConnection(broker.Options());
        var js = new NatsJSContext(admin);
        await admin.PingAsync(token);
        using var native = new NativeCapture(nativeTracing, nativeMetrics);
        native.Subject = subject;
        native.Dead = dead;
        var host = NatsExecutionTests.CreateRetryHost(broker, stream, subject, dead, control);
        await using var lifetime = (IAsyncDisposable)host;
        var tracing = host.Services.GetRequiredService<MessageTracing>();
        var instruments = host.Services.GetRequiredService<RelayerInstrumentation>();
        var spans = new ConcurrentQueue<Activity>();
        var points = new ConcurrentQueue<ConformanceMeasurement>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => sampling.GetValueOrDefault(),
            ActivityStopped = spans.Enqueue
        };

        if (sampling.HasValue)
        {
            ActivitySource.AddActivityListener(listener);
        }

        Isolate(tracing, sampling);
        using var meter = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, instruments))
                {
                    owner.EnableMeasurementEvents(instrument);
                }
            }
        };
        meter.SetMeasurementEventCallback<long>((i, v, t, _) => points.Enqueue(new(i, v, new Dictionary<string, object?>(t.ToArray()))));
        meter.SetMeasurementEventCallback<double>((i, v, t, _) => points.Enqueue(new(i, v, new Dictionary<string, object?>(t.ToArray()))));

        if (metrics)
        {
            meter.Start();
        }

        await host.StartAsync(token);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("execution");
        var options = new SendOptions();
        options.Nats(headers => headers["Nats-Expected-Stream"] = "wrong");
        await Assert.ThrowsAsync<NatsJSApiException>(async () => await transport.SendAsync(new(subject, "reject"u8.ToArray(), options: options), token));
        var reader = await js.CreateConsumerAsync(stream, new("reader")
        {
            FilterSubject = dead
        }, token);
        const string Parent = "00-11111111111111111111111111111111-2222222222222222-01";
        KeyValuePair<string, WireString>[] headers = [
            new("traceparent", new(Parent)), new("tracestate", new("vendor=stored"))];
        await transport.SendAsync(new(subject, "bad"u8.ToArray(), headers), token);
        using var scope = host.Services.CreateScope();
        await scope.ServiceProvider.GetRequiredService<ISender>().SendWithoutOutboxAsync(new ExecutionMessage(42),
            options => options.Nats(headers => headers["custom"] = "native"), token);
        await control.Completed.Task.WaitAsync(token);
        var copy = await reader.NextAsync(NatsRawSerializer<byte[]>.Default, cancellationToken: token);
        await Assert.That(copy!.Headers!["traceparent"].ToString()).IsEqualTo(Parent);
        await Assert.That(copy.Headers["tracestate"].ToString()).IsEqualTo("vendor=stored");
        await copy.AckAsync(cancellationToken: token);
        await host.StopAsync(token);
        var worker = await js.GetConsumerAsync(stream, "worker", token);
        await Assert.That(worker.Info.NumAckPending).IsEqualTo(0L);
        await Assert.That(worker.Info.AckFloor.ConsumerSeq).IsEqualTo(2UL);
        await Assert.That(control.Attempts).IsEqualTo(2);
        await CheckNative(native, nativeTracing, nativeMetrics, spans.ToArray(), subject, 3, dead);
        await CheckRelayer(spans.ToArray(), points.ToArray(), sampling == Recorded, metrics, stream, subject, 2, dead);
        await Assert.That(spans.All(span => Equals(span.GetTagItem("messaging.client.id"), "billing-api"))).IsTrue();
        var server = new Uri(broker.Options().Url);
        await Assert.That(spans.All(span => Equals(span.GetTagItem("server.address"), server.Host) && Equals(span.GetTagItem("server.port"), server.Port))).IsTrue();
        await Assert.That(points.All(point => Equals(point.Tags["server.address"], server.Host) && Equals(point.Tags["server.port"], server.Port))).IsTrue();
    }

    private static void Isolate(MessageTracing tracing, ActivitySamplingResult? sampling)
    {
        // TUnit's HTML reporter can override a dropped sample. Detach only this fixture's source.
        if (sampling != Recorded && tracing.Source.CreateActivity("probe", ActivityKind.Internal) is { } probe)
        {
            probe.Dispose();
            tracing.Source.Dispose();
        }
    }

    private static async Task CheckNative(NativeCapture native, bool tracing, bool metrics, IReadOnlyList<Activity> relayer,
        string subject, int attempts, string? dead = null)
    {
        var spans = native.Spans.ToArray();
        var sends = attempts + (dead is null ? 0 : 1);
        var requests = spans.Where(span => Equals(span.GetTagItem("messaging.operation"), "request")).ToArray();
        await Assert.That(requests.Length).IsEqualTo(tracing ? sends : 0);
        await Assert.That(spans.Count(span => span.Kind == ActivityKind.Producer)).IsEqualTo(requests.Length * 2);
        await Assert.That(requests.Count(span => Equals(span.GetTagItem(Destination), subject))).IsEqualTo(tracing ? attempts : 0);

        // Each rejected request receives a protocol reply, but only accepted messages reach the durable.
        var receives = spans.Where(span => span.Kind == ActivityKind.Consumer).ToArray();
        var deliveries = dead is null ? attempts : attempts - 1;
        await Assert.That(receives.Count(span => Equals(span.GetTagItem(Destination), subject))).IsEqualTo(tracing ? deliveries : 0);
        await Assert.That(receives.Length).IsEqualTo(tracing ? sends - (dead is null ? 0 : 1) : 0);
        await Assert.That(spans.Length).IsEqualTo(requests.Length * 2 + receives.Length);

        foreach (var receive in receives)
        {
            await Assert.That(receive.OperationName).IsEqualTo($"{receive.GetTagItem(Destination)} receive");
            await Assert.That(receive.GetTagItem("messaging.operation")).IsEqualTo("receive");
        }

        foreach (var request in requests)
        {
            var destination = request.GetTagItem(Destination);
            await Assert.That(request.OperationName).IsEqualTo($"{destination} request");
            var publish = spans.Single(span => span.ParentSpanId == request.SpanId && span.TraceId == request.TraceId);
            await Assert.That(publish.OperationName).IsEqualTo($"{destination} publish");
            await Assert.That(publish.GetTagItem("messaging.operation")).IsEqualTo("publish");

            if (relayer.Count > 0)
            {
                var send = relayer.Single(span => span.SpanId == request.ParentSpanId && span.TraceId == request.TraceId);
                await Assert.That(send.OperationName).IsEqualTo($"send {destination}");
            }
        }

        foreach (var span in spans)
        {
            await Assert.That(span.GetTagItem("messaging.system")).IsEqualTo("nats");
            await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Unset);
        }

        var points = native.Points.ToArray();
        await Assert.That(native.Instruments.Count).IsEqualTo(metrics ? 4 : 0);
        await Assert.That(points.Length == 0).IsEqualTo(!metrics);

        foreach (var name in new[] { "nats.client.sent.bytes", "nats.client.received.bytes", "nats.client.active_subscriptions" })
        {
            await Assert.That(points.Any(point => point.Instrument.Name == name && point.Value > 0)).IsEqualTo(metrics);
        }

        foreach (var point in points)
        {
            await Assert.That(point.Tags["messaging.system"]).IsEqualTo("nats");
            await Assert.That(point.Tags["network.transport"]).IsEqualTo("tcp");

            var operation = point.Instrument.Name switch
            {
                "nats.client.sent.bytes" => "publish",
                "nats.client.received.bytes" => "receive",
                "nats.client.active_subscriptions" => "subscribe",
                _ => throw new InvalidOperationException($"Unexpected native metric {point.Instrument.Name}.")
            };
            await Assert.That(point.Tags["messaging.operation"]).IsEqualTo(operation);

            if (operation == "subscribe")
            {
                await Assert.That(point.Instrument is UpDownCounter<long>).IsTrue();
                await Assert.That(point.Instrument.Unit).IsEqualTo("{subscription}");
                await Assert.That(Math.Abs(point.Value)).IsEqualTo(1);
            }
            else
            {
                await Assert.That(point.Instrument is Counter<long>).IsTrue();
                await Assert.That(point.Instrument.Unit).IsEqualTo("By");
                await Assert.That(point.Value).IsGreaterThanOrEqualTo(0);
            }
        }
    }

    private static async Task CheckRelayer(IReadOnlyList<Activity> spans, IReadOnlyList<ConformanceMeasurement> points,
        bool recorded, bool metrics, string stream, string subject, int deliveries, string? dead = null)
    {
        var failures = dead is not null;
        var durable = failures ? "worker" : "orders";
        var attempts = failures ? 4 : deliveries;
        await Assert.That(points.Count).IsEqualTo(metrics ? attempts * 2 + deliveries * 2 + (failures ? 3 : 0) : 0);

        if (metrics)
        {
            await Metric("messaging.client.sent.messages", subject, failures ? 3 : deliveries, "{message}");
            await Metric("messaging.client.operation.duration", subject, failures ? 3 : deliveries, "s", failures);
            await Metric("messaging.client.consumed.messages", stream, deliveries, "{message}");
            await Metric("messaging.process.duration", stream, deliveries, "s", failures);

            if (dead is not null)
            {
                await Metric("messaging.client.sent.messages", dead, 1, "{message}");
                await Metric("messaging.client.operation.duration", dead, 1, "s");
                await Metric("relayer.retries", stream, 1, "{retry}");
                await Metric("relayer.dead_lettered", stream, 1, "{message}");
                await Metric("relayer.critical_time", stream, 1, "s");
            }
        }

        await Assert.That(spans.Count).IsEqualTo(recorded ? (failures ? 4 : 1) + deliveries * 2 : 0);

        if (!recorded)
        {
            return;
        }

        foreach (var span in spans)
        {
            var operation = span.GetTagItem(Operation);
            await Assert.That(span.OperationName).IsEqualTo($"{operation} {span.GetTagItem(Destination)}");
            await Assert.That(span.GetTagItem("messaging.system")).IsEqualTo("nats");
            await Assert.That(span.GetTagItem("messaging.operation.type")).IsEqualTo(operation is "ack" ? "settle" : operation);
            await Assert.That(span.GetTagItem("error.type")).IsEqualTo(span.Status == ActivityStatusCode.Error ? "_OTHER" : null);
        }

        var processes = spans.Where(span => span.OperationName == $"process {stream}").ToArray();
        await Assert.That(processes.Length).IsEqualTo(deliveries);

        foreach (var process in processes)
        {
            if (failures)
            {
                await Assert.That(process.GetTagItem(Subscription)).IsEqualTo(durable);
            }

            await Assert.That(process.Kind).IsEqualTo(ActivityKind.Consumer);
            var link = process.Links.Single().Context;
            await Assert.That(process.ParentSpanId).IsEqualTo(link.SpanId);
            await Assert.That(process.TraceId).IsEqualTo(link.TraceId);
            var ack = spans.Single(span => span.OperationName == $"ack {stream}" && span.ParentSpanId == process.SpanId);
            await Assert.That(ack.TraceId).IsEqualTo(process.TraceId);
            await Assert.That(ack.Kind).IsEqualTo(ActivityKind.Client);
            await Assert.That(ack.GetTagItem(Subscription)).IsEqualTo(durable);
            await Assert.That(ack.Status).IsEqualTo(ActivityStatusCode.Unset);
        }

        var sends = spans.Where(span => span.OperationName == $"send {subject}").ToArray();
        await Assert.That(sends.Length).IsEqualTo(failures ? 3 : 1);
        await Assert.That(spans.Count(span => span.Status == ActivityStatusCode.Error)).IsEqualTo(failures ? 2 : 0);

        if (dead is not null)
        {
            var poison = processes.Single(span => span.Status == ActivityStatusCode.Error);
            await Assert.That(poison.ParentSpanId.ToString()).IsEqualTo("2222222222222222");
            var copy = spans.Single(span => span.OperationName == $"send {dead}");
            await Assert.That(copy.Kind).IsEqualTo(ActivityKind.Client);
            await Assert.That(copy.TraceId).IsEqualTo(poison.TraceId);
            await Assert.That(copy.ParentSpanId).IsEqualTo(poison.SpanId);
            await Assert.That(copy.Links.Single().Context.SpanId).IsEqualTo(poison.ParentSpanId);
            await Assert.That(sends.Single(span => span.Status == ActivityStatusCode.Error).Kind).IsEqualTo(ActivityKind.Producer);
            var retry = sends.Single(span => span.Kind == ActivityKind.Producer && span.Status == ActivityStatusCode.Unset);
            await Assert.That(processes.Single(span => span != poison).ParentSpanId).IsEqualTo(retry.SpanId);
        }
        else if (deliveries == 3)
        {
            var batch = sends.Single();
            await Assert.That(batch.Kind).IsEqualTo(ActivityKind.Client);
            await Assert.That(batch.GetTagItem("messaging.batch.message_count")).IsEqualTo(3);
            var links = batch.Links.Select(link => (link.Context.TraceId, link.Context.SpanId)).ToArray();
            await Assert.That(links.Length).IsEqualTo(3);
            await Assert.That(links.Distinct().Count()).IsEqualTo(3);
            await Assert.That(links).IsEquivalentTo(processes.Select(span => (span.TraceId, span.ParentSpanId)).ToArray());
        }

        async Task Metric(string name, string destination, int count, string unit, bool oneFailure = false)
        {
            var matches = points.Where(p => p.Instrument.Name == name && Equals(p.Tags[Destination], destination)).ToArray();
            await Assert.That(matches.Length).IsEqualTo(count);
            await Assert.That(matches.Count(p => p.Tags.ContainsKey("error.type"))).IsEqualTo(oneFailure ? 1 : 0);

            foreach (var point in matches)
            {
                await Assert.That(point.Instrument.Unit).IsEqualTo(unit);
                await Assert.That(point.Tags["messaging.system"]).IsEqualTo("nats");
                await Assert.That(point.Tags[Operation]).IsEqualTo(destination == stream ? "process" : "send");

                if (destination == stream && failures)
                {
                    await Assert.That(point.Tags[Subscription]).IsEqualTo(durable);
                }

                if (point.Tags.TryGetValue("error.type", out var error))
                {
                    await Assert.That(error).IsEqualTo("_OTHER");
                }

                if (unit == "s")
                {
                    await Assert.That(point.Instrument is Histogram<double>).IsTrue();
                    await Assert.That(point.Value).IsGreaterThanOrEqualTo(0);
                }
                else
                {
                    await Assert.That(point.Instrument is Counter<long>).IsTrue();
                    await Assert.That(point.Value).IsEqualTo(1);
                }
            }
        }
    }

    private sealed class NativeCapture : IDisposable
    {
        // Native metrics lack subject tags. Only attribute callbacks that flow from this scenario.
        // The pull worker suppresses ExecutionContext, so match spans by subject instead.
        private readonly AsyncLocal<bool> _active = new();
        private readonly ActivityListener _listener;
        private readonly MeterListener _meter = new();
        internal readonly ConcurrentQueue<Activity> Spans = new();
        internal readonly ConcurrentQueue<ConformanceMeasurement> Points = new();

        internal readonly ConcurrentQueue<Instrument> Instruments = new();
        internal string? Subject;
        internal string? Dead;

        private bool Matches(object? value)
        {
            return value is string name && (name == Subject || name == Dead);
        }

        internal NativeCapture(bool tracing, bool metrics)
        {
            _active.Value = true;
            _listener = new()
            {
                ShouldListenTo = source => source.Name == NatsTelemetry.SourceName,
                Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                    options.Tags?.Any(tag => tag.Key == Destination && Matches(tag.Value)) == true ? Recorded : ActivitySamplingResult.None,
                ActivityStopped = span =>
                {
                    if (Matches(span.GetTagItem(Destination)))
                    {
                        Spans.Enqueue(span);
                    }
                }
            };

            if (tracing)
            {
                ActivitySource.AddActivityListener(_listener);
            }

            if (metrics)
            {
                _meter.InstrumentPublished = (instrument, listener) =>
                {
                    if (instrument.Meter.Name == NatsTelemetry.SourceName && instrument.Name is
                        "nats.client.sent.bytes" or "nats.client.received.bytes" or "nats.client.active_subscriptions" or "nats.client.reconnects")
                    {
                        Instruments.Enqueue(instrument);
                        listener.EnableMeasurementEvents(instrument);
                    }
                };
                _meter.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
                {
                    if (_active.Value)
                    {
                        Points.Enqueue(new(instrument, value, new Dictionary<string, object?>(tags.ToArray())));
                    }
                });
                _meter.Start();
            }
        }

        public void Dispose()
        {
            _active.Value = false;
            _listener.Dispose();
            _meter.Dispose();
        }
    }
}
