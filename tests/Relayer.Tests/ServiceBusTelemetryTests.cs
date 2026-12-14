using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Options;
using Relayer.AzureServiceBus;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Tests;

public class ServiceBusTelemetryTests
{
    private const ActivitySamplingResult Recorded = ActivitySamplingResult.AllDataAndRecorded;
    private const string Destination = "messaging.destination.name";

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Queue_diagnostics_have_distinct_owners(bool sdkMetrics, bool relayerMetrics)
    {
        await using var broker = await ServiceBusReceiveBroker.StartAsync();
        var stack = await SharedBrokers.ServiceBus.Value;
        var instruments = new ConcurrentQueue<string>();
        using var meters = new MeterListener
        {
            InstrumentPublished = (instrument, _) =>
            {
                // 7.21.0 has no Service Bus meter. Revisit the ownership table if that changes.
                if (instrument.Meter.Name.StartsWith("Azure.Messaging.ServiceBus", StringComparison.Ordinal))
                {
                    instruments.Enqueue(instrument.Name);
                }
            }
        };

        if (sdkMetrics)
        {
            meters.Start();
        }

        foreach (var sdk in new[] { false, true })
        {
            foreach (var sampling in new ActivitySamplingResult?[] { null, ActivitySamplingResult.None, Recorded })
            {
                await Check(TransportConformanceCase.TracePropagation, sdk, sampling, 1, "complete");
                await Check(TransportConformanceCase.Retry, sdk, sampling, 1, "abandon", "complete");
                await Check(TransportConformanceCase.DeadLetter, sdk, sampling, 2, "dead_letter", "complete");
                await Check(TransportConformanceCase.CreationContextCopies, sdk, sampling, 3, "complete", "complete", "complete");
            }
        }

        await Assert.That(instruments).IsEmpty();

        async Task Check(TransportConformanceCase scenario, bool sdk, ActivitySamplingResult? sampling,
            int messages, params string[] settlements)
        {
            var queue = TestContext.Current!.Isolation.GetIsolatedName($"sb-{scenario}-{sdk}-{sampling}");
            using var native = new NativeCapture(queue, sdk);
            var suite = new TransportConformanceSuite<ProcessMessageEventArgs, ServiceBusMessageBinding>(
                async (tracing, token) =>
                {
                    // As in AwsSendSamplingTests, detach only this fixture's source if the HTML
                    // reporter would override the disabled or dropped sampling decision.
                    if (sampling != Recorded && tracing.Source.CreateActivity("probe", ActivityKind.Internal) is { } probe)
                    {
                        probe.Dispose();
                        tracing.Source.Dispose();
                    }

                    await stack.CreateQueueAsync(queue, false, token);
                    return await ServiceBusConformanceFixture<ProcessMessageEventArgs>.CreateAsync(
                        broker, tracing, false, queue, token, listenToSdk: false);
                }, TimeSpan.FromMinutes(2));

            // Give the healthy follow-up after a dead letter a W3C context even without
            // the test runner's activity. Otherwise the SDK creates its own Message span.
            using var parent = new Activity("application").SetIdFormat(ActivityIdFormat.W3C).Start();
            var result = await suite.RunTelemetryAsync(scenario, sampling, relayerMetrics);
            await Assert.That(result.Result.Skipped).IsFalse();
            var sends = scenario == TransportConformanceCase.DeadLetter ? 2 : 1;
            await CheckMetrics(result.Measurements, queue, relayerMetrics, sends, messages, settlements.Length);
            await CheckSpans(result.Spans, native.Spans.ToArray(), queue, sampling == Recorded, sdk, sends, settlements);
        }
    }

    [Test]
    public async Task Partition_split_renewal_and_rejection_measure_native_requests()
    {
        var queue = TestContext.Current!.Isolation.GetIsolatedName("split");
        var missing = TestContext.Current!.Isolation.GetIsolatedName("missing");
        await using var broker = await ServiceBusReceiveBroker.StartAsync([queue]);
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var client = new ServiceBusClient(broker.ConnectionString, new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0 }
        });
        using var instrumentation = new RelayerInstrumentation();
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), [], instrumentation: instrumentation);
        using var durations = new SendDurationCapture(instrumentation);
        var deltas = new ConcurrentQueue<long>();
        using var metrics = new MeterListener();
        metrics.SetMeasurementEventCallback<long>((_, value, _, _) => deltas.Enqueue(value));
        metrics.EnableMeasurementEvents(instrumentation.Sent);
        metrics.Start();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => Recorded,
            ActivityStopped = spans.Enqueue
        };
        ActivitySource.AddActivityListener(listener);
        using var native = new NativeCapture(queue, true);
        using var rejected = new NativeCapture(missing, true);
        var options = new ServiceBusTransportOptions { Client = client };
        options.Queues.Add(new(queue));
        options.Queues.Add(new(missing));
        await using var transport = new ServiceBusSendTransport("split", client, false, options,
            [queue, missing], TopologyMode.None, tracing: tracing);
        var first = new SendOptions().ServiceBus(message => message.PartitionKey = "a");
        var second = new SendOptions().ServiceBus(message => message.PartitionKey = "b");
        var row = new OutgoingMessage(queue, new byte[] { 1 }, options: first);
        await transport.SendBatchAsync(new[] { row, row, new OutgoingMessage(queue, new byte[] { 2 }, options: second) }, token);

        var batch = spans.Single(a => a.OperationName == $"send {queue}");
        await Assert.That(batch.GetTagItem("messaging.batch.message_count")).IsEqualTo(3);
        await Assert.That(native.Spans.Count(a => a.OperationName == "ServiceBusSender.Send" && IsChild(a, batch))).IsEqualTo(2);
        await Assert.That(deltas.ToArray()).IsEquivalentTo(new long[] { 2, 1 });
        await Assert.That(durations.Values.Count).IsEqualTo(2);

        // Exercise a real renewal deterministically instead of waiting for the processor timer.
        await using var receiver = client.CreateReceiver(queue);
        var delivery = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(30), token)
            ?? throw new InvalidOperationException("Split batch did not arrive.");
        await receiver.RenewMessageLockAsync(delivery, token);
        await receiver.CompleteMessageAsync(delivery, token);
        var renewal = native.Spans.Single(a => a.OperationName == "ServiceBusReceiver.RenewMessageLock");
        await Assert.That(renewal.Status).IsEqualTo(ActivityStatusCode.Unset);
        await Assert.That(renewal.Kind).IsEqualTo(ActivityKind.Client);
        await Assert.That(spans.Any(a => a.OperationName.Contains("renew", StringComparison.OrdinalIgnoreCase))).IsFalse();

        var failure = await Assert.That(async () => await transport.SendAsync(new(missing, new byte[] { 3 }), token))
            .Throws<ServiceBusException>();
        await Assert.That(failure!.Reason).IsEqualTo(ServiceBusFailureReason.MessagingEntityNotFound);
        var failed = spans.Single(a => a.OperationName == $"send {missing}");
        var request = rejected.Spans.Single(a => a.OperationName == "ServiceBusSender.Send");
        await Assert.That(IsChild(request, failed)).IsTrue();
        await Assert.That(request.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(failed.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(deltas.ToArray()).IsEquivalentTo(new long[] { 2, 1, 1 });
        await Assert.That(durations.Values.Count).IsEqualTo(3);
        await Assert.That(durations.Values.Last().Tags["error.type"]).IsEqualTo("_OTHER");
    }

    private static async Task CheckMetrics(IReadOnlyList<ConformanceMeasurement> points, string queue, bool enabled,
        int sends, int messages, int deliveries)
    {
        await Assert.That(points.Count).IsEqualTo(enabled ? 2 * (sends + deliveries) : 0);

        if (!enabled)
        {
            return;
        }

        await Check("messaging.client.sent.messages", "send", sends, messages);
        await Check("messaging.client.operation.duration", "send", sends);
        await Check("messaging.client.consumed.messages", "process", deliveries, deliveries);
        await Check("messaging.process.duration", "process", deliveries);

        async Task Check(string name, string operation, int count, int? total = null)
        {
            var matches = points.Where(point => point.Instrument.Name == name).ToArray();
            await Assert.That(matches.Length).IsEqualTo(count);

            foreach (var point in matches)
            {
                await Assert.That(point.Tags["messaging.system"]).IsEqualTo("servicebus");
                await Assert.That(point.Tags[Destination]).IsEqualTo(queue);
                await Assert.That(point.Tags["messaging.operation.name"]).IsEqualTo(operation);
                await Assert.That(point.Tags.ContainsKey("error.type")).IsFalse();

                if (total.HasValue)
                {
                    await Assert.That(point.Instrument is Counter<long>).IsTrue();
                    await Assert.That(point.Instrument.Unit).IsEqualTo("{message}");
                    await Assert.That(point.Value).IsEqualTo((double)total.Value / count);
                }
                else
                {
                    await Assert.That(point.Instrument is Histogram<double>).IsTrue();
                    await Assert.That(point.Instrument.Unit).IsEqualTo("s");
                    await Assert.That(point.Value).IsGreaterThanOrEqualTo(0);
                }
            }
        }
    }

    private static async Task CheckSpans(IReadOnlyList<Activity> spans, Activity[] native, string queue,
        bool recorded, bool sdk, int sends, string[] settlements)
    {
        var deliveries = settlements.Length;
        await Assert.That(spans.Count).IsEqualTo(recorded ? sends + 2 * deliveries : 0);
        // A cancelled or empty poll has no delivery link. Count only receives that returned a message.
        var operations = native.Where(a => a.OperationName != "ServiceBusReceiver.Receive" || a.Links.Any()).ToArray();
        await Assert.That(operations.Length).IsEqualTo(sdk ? sends + 3 * deliveries : 0);

        foreach (var span in spans.Concat(operations))
        {
            await Assert.That(span.GetTagItem("messaging.system")).IsEqualTo("servicebus");
            await Assert.That(span.GetTagItem(Destination)).IsEqualTo(queue);
            await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Unset);
        }

        var processes = spans.Where(a => a.OperationName == $"process {queue}").ToArray();
        var producers = spans.Where(a => a.OperationName == $"send {queue}").ToArray();

        if (recorded)
        {
            await Assert.That(producers.Length).IsEqualTo(sends);
            await Assert.That(processes.Length).IsEqualTo(deliveries);

            foreach (var span in spans)
            {
                await Assert.That(span.OperationName).IsEqualTo($"{span.GetTagItem("messaging.operation.name")} {queue}");
            }

            foreach (var process in processes)
            {
                await Assert.That(process.GetTagItem("messaging.operation.type")).IsEqualTo("process");
                await Assert.That(spans.Count(a => IsChild(a, process))).IsEqualTo(1);
            }

            if (deliveries == 3)
            {
                var batch = producers.Single();
                await Assert.That(batch.Kind).IsEqualTo(ActivityKind.Client);
                await Assert.That(batch.GetTagItem("messaging.batch.message_count")).IsEqualTo(3);
                var links = batch.Links.Select(link => (link.Context.TraceId, link.Context.SpanId)).ToHashSet();
                await Assert.That(batch.Links.Count()).IsEqualTo(3);
                await Assert.That(links.Count).IsEqualTo(3);
                await Assert.That(links.SetEquals(processes.Select(a => a.Links.Single().Context)
                    .Select(c => (c.TraceId, c.SpanId)))).IsTrue();
            }
        }

        if (sdk)
        {
            await Assert.That(operations.Count(a => a.OperationName == "ServiceBusSender.Send")).IsEqualTo(sends);
            await Assert.That(operations.Count(a => a.OperationName == "ServiceBusReceiver.Receive")).IsEqualTo(deliveries);
            await Assert.That(operations.Count(a => a.OperationName == "ServiceBusProcessor.ProcessMessage")).IsEqualTo(deliveries);

            foreach (var operation in operations)
            {
                var expected = operation.OperationName switch
                {
                    "ServiceBusProcessor.ProcessMessage" => "process",
                    "ServiceBusReceiver.Receive" => "receive",
                    "ServiceBusSender.Send" => "publish",
                    _ => "settle"
                };
                await Assert.That(operation.GetTagItem("messaging.operation")).IsEqualTo(expected);
                await Assert.That(operation.Kind).IsEqualTo(expected == "process" ? ActivityKind.Consumer : ActivityKind.Client);
            }

            foreach (var send in operations.Where(a => a.OperationName == "ServiceBusSender.Send"))
            {
                if (recorded)
                {
                    await Assert.That(producers.Count(a => IsChild(send, a))).IsEqualTo(1);
                }
            }
        }

        foreach (var name in settlements.Distinct())
        {
            var count = settlements.Count(value => value == name);
            var sdkName = name switch
            {
                "abandon" => "ServiceBusReceiver.Abandon",
                "dead_letter" => "ServiceBusReceiver.DeadLetter",
                _ => "ServiceBusReceiver.Complete"
            };
            var dispositions = spans.Where(a => a.OperationName == $"{name} {queue}").ToArray();
            var calls = operations.Where(a => a.OperationName == sdkName).ToArray();
            await Assert.That(calls.Length).IsEqualTo(sdk ? count : 0);
            await Assert.That(dispositions.Length).IsEqualTo(recorded ? count : 0);

            foreach (var disposition in dispositions)
            {
                await Assert.That(disposition.GetTagItem("messaging.operation.type")).IsEqualTo("settle");
                await Assert.That(disposition.GetTagItem("messaging.servicebus.disposition_status")).IsEqualTo(name);
                var handler = processes.Single(a => IsChild(disposition, a));
                await Assert.That(handler.Kind).IsEqualTo(ActivityKind.Consumer);

                if (sdk)
                {
                    var callback = operations.Single(a => IsChild(handler, a));
                    await Assert.That(callback.OperationName).IsEqualTo("ServiceBusProcessor.ProcessMessage");
                    var creation = handler.Links.Single().Context;
                    await Assert.That(callback.Links.Single().Context.SpanId).IsEqualTo(creation.SpanId);
                    await Assert.That(callback.Links.Single().Context.TraceId).IsEqualTo(creation.TraceId);
                    await Assert.That(calls.Count(a => IsChild(a, disposition))).IsEqualTo(1);
                }
            }
        }
    }

    private static bool IsChild(Activity child, Activity parent)
    {
        return child.ParentSpanId == parent.SpanId && child.TraceId == parent.TraceId;
    }

    private sealed class NativeCapture : IDisposable
    {
        private readonly ActivityListener _listener;

        internal ConcurrentQueue<Activity> Spans
        {
            get;
        } = new();

        internal NativeCapture(string queue, bool enabled)
        {
            _listener = new()
            {
                ShouldListenTo = source => source.Name.StartsWith("Azure.Messaging.ServiceBus", StringComparison.Ordinal),
                Sample = static (ref ActivityCreationOptions<ActivityContext> _) => Recorded,
                ActivityStopped = activity =>
                {
                    if (Equals(activity.GetTagItem(Destination), queue))
                    {
                        Spans.Enqueue(activity);
                    }
                }
            };

            if (enabled)
            {
                ActivitySource.AddActivityListener(_listener);
            }
        }

        public void Dispose()
        {
            _listener.Dispose();
        }
    }
}
