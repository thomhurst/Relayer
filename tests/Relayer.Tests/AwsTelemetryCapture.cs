using System.Collections.Concurrent;
using System.Diagnostics;
using Amazon.Runtime.Telemetry;
using Amazon.Runtime.Telemetry.Metrics;
using Amazon.Runtime.Telemetry.Tracing;

namespace Relayer.Tests;

// Per client. Leave each disabled provider at the SDK's own no-op implementation.
internal sealed class AwsTelemetryCapture : DefaultTelemetryProvider
{
    private readonly ConcurrentQueue<Call> _calls = new();
    private readonly ConcurrentQueue<Point> _points = new();
    private readonly bool _traces;
    private readonly bool _metrics;

    internal AwsTelemetryCapture(bool traces, bool metrics)
    {
        _traces = traces;
        _metrics = metrics;

        if (traces)
        {
            RegisterTracerProvider(new Traces(this));
        }

        if (metrics)
        {
            RegisterMeterProvider(new Meters(this));
        }
    }

    internal async Task CheckReceives(int deliveries)
    {
        // One message per receive in the conformance fixture. Empty and cancelled polls vary.
        var calls = _calls.Where(call => call.Method == "ReceiveMessage").ToArray();
        var durations = _points.Count(point => point.Name == "client.call.duration" &&
            Equals(point.Attributes.Get("rpc.method"), "ReceiveMessage"));
        await Assert.That(calls.Count(call => !call.Error && call.Ended)).IsGreaterThanOrEqualTo(_traces ? deliveries : 0);
        await Assert.That(durations).IsGreaterThanOrEqualTo(_metrics ? deliveries : 0);

        if (_traces && _metrics)
        {
            await Assert.That(durations).IsEqualTo(calls.Length);
        }
    }

    internal async Task Check(string service, string method, int count, Activity? parent = null, int errors = 0, int retries = 0)
    {
        var calls = _calls.Where(call => call.Method == method).ToArray();
        await Assert.That(calls.Length).IsEqualTo(_traces ? count : 0);
        await Assert.That(calls.Count(call => call.Error)).IsEqualTo(_traces ? errors : 0);

        foreach (var call in calls)
        {
            await Assert.That(call.Ended).IsTrue();
            await Assert.That(call.Name).IsEqualTo($"{service}.{method}");
            await Assert.That(call.Attributes.Get("rpc.system")).IsEqualTo("aws-api");
            await Assert.That(call.Attributes.Get("rpc.service")).IsEqualTo(service);

            if (parent is not null)
            {
                await Assert.That(ReferenceEquals(call.Parent, parent)).IsTrue();
            }
        }

        var points = _points.Where(point => Equals(point.Attributes.Get("rpc.method"), method)).ToArray();
        await CheckPoints("client.call.duration", "s", count);
        await CheckPoints("client.call.attempt_duration", "s", count + retries);
        await CheckPoints("client.call.attempts", "{attempt}", retries);
        await CheckPoints("client.call.errors", "{error}", errors);

        async Task CheckPoints(string name, string unit, int expected)
        {
            var matches = points.Where(point => point.Name == name).ToArray();
            await Assert.That(matches.Length).IsEqualTo(_metrics ? expected : 0);

            foreach (var point in matches)
            {
                await Assert.That(point.Unit).IsEqualTo(unit);
                await Assert.That(point.Attributes.Get("rpc.service")).IsEqualTo(service);
                await Assert.That(point.Attributes.Get("rpc.system")).IsEqualTo("aws-api");

                if (unit == "s")
                {
                    await Assert.That(point.Value).IsGreaterThanOrEqualTo(0);
                }
                else
                {
                    await Assert.That(point.Value).IsEqualTo(1);
                }
            }
        }
    }

    private sealed class Traces(AwsTelemetryCapture owner) : TracerProvider
    {
        public override Tracer GetTracer(string scope)
        {
            return new ClientTracer(owner);
        }
    }

    private sealed class ClientTracer(AwsTelemetryCapture owner) : Tracer
    {
        public override TraceSpan CreateSpan(string name, Attributes initialAttributes, SpanKind spanKind, SpanContext parentContext)
        {
            var call = new Call(name, initialAttributes);

            if (spanKind == SpanKind.CLIENT)
            {
                owner._calls.Enqueue(call);
            }

            return call;
        }
    }

    private sealed class Call : TraceSpan
    {
        internal readonly Activity? Parent = Activity.Current;
        internal readonly Attributes Attributes;
        internal bool Error;
        internal bool Ended;

        internal string Method => (string)Attributes.Get("rpc.method");

        internal Call(string name, Attributes attributes)
        {
            Name = name;
            Attributes = attributes;
        }

        public override void RecordException(Exception exception, Attributes attributes)
        {
            Error = true;
        }

        public override void SetAttribute(string key, object value)
        {
            Attributes.Set(key, value);
        }

        public override void SetStatus(SpanStatus status)
        {
        }

        public override void EmitEvent(string name, Attributes attributes)
        {
        }

        public override void End()
        {
            Ended = true;
        }

        protected override void Dispose(bool disposing)
        {
            End();
            base.Dispose(disposing);
        }
    }

    private sealed record Point(string Name, string Unit, double Value, Attributes Attributes);

    private sealed class Meters(AwsTelemetryCapture owner) : MeterProvider
    {
        public override Meter GetMeter(string scope, Attributes attributes)
        {
            return new ClientMeter(owner);
        }
    }

    private sealed class ClientMeter(AwsTelemetryCapture owner) : Meter
    {
        public override Histogram<T> CreateHistogram<T>(string name, string units, string description)
        {
            return new Duration<T>(owner, name, units);
        }

        public override MonotonicCounter<T> CreateMonotonicCounter<T>(string name, string units, string description)
        {
            return new Counter<T>(owner, name, units);
        }

        public override UpDownCounter<T> CreateUpDownCounter<T>(string name, string units, string description)
        {
            throw new NotSupportedException();
        }
    }

    private sealed class Duration<T>(AwsTelemetryCapture owner, string name, string unit) : Histogram<T> where T : struct
    {
        public override void Record(T value, Attributes attributes)
        {
            owner._points.Enqueue(new(name, unit, Convert.ToDouble(value), attributes));
        }
    }

    private sealed class Counter<T>(AwsTelemetryCapture owner, string name, string unit) : MonotonicCounter<T> where T : struct
    {
        public override void Add(T value, Attributes attributes)
        {
            owner._points.Enqueue(new(name, unit, Convert.ToDouble(value), attributes));
        }
    }
}
