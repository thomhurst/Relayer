using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Relayer.Transports;

namespace Relayer.Testing;

/// <summary>A counter delta or histogram observation captured before aggregation.</summary>
public sealed record ConformanceMeasurement(Instrument Instrument, double Value, IReadOnlyDictionary<string, object?> Tags);

/// <summary>Relayer observations for one fixture, including the scenario's capability result.</summary>
public sealed record ConformanceTelemetryResult(TransportConformanceResult Result, IReadOnlyList<Activity> Spans,
    IReadOnlyList<ConformanceMeasurement> Measurements);

internal sealed class ConformanceTelemetry : IActivityEnricher, IDisposable
{
    private readonly MeterListener _listener = new();
    private readonly ConcurrentQueue<ConformanceMeasurement> _measurements = new();
    private int _enrichments;

    internal RelayerInstrumentation Instruments
    {
        get;
    } = new();

    internal ActivitySamplingResult? Sampling
    {
        get;
    }

    internal bool Recorded => Sampling == ActivitySamplingResult.AllDataAndRecorded;

    internal ConformanceTelemetry(ActivitySamplingResult? sampling)
    {
        Sampling = sampling;
    }

    internal void Start(bool metrics)
    {
        if (!metrics)
        {
            if (Instruments.Sent.Enabled || Instruments.Consumed.Enabled || Instruments.ProcessDuration.Enabled || Instruments.OperationDuration.Enabled)
            {
                throw new InvalidOperationException("An external meter listener enabled messaging metrics during a disabled run.");
            }

            return;
        }

        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (ReferenceEquals(instrument.Meter.Scope, Instruments))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Record(instrument, value, tags));
        _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Record(instrument, value, tags));
        _listener.Start();
    }

    private void Record(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        _measurements.Enqueue(new(instrument, value, new Dictionary<string, object?>(tags.ToArray())));
    }

    public void Enrich(Activity activity)
    {
        Interlocked.Increment(ref _enrichments);
    }

    internal ConformanceTelemetryResult Finish(TransportConformanceResult result, ConcurrentQueue<Activity> spans)
    {
        if (!Recorded && (!spans.IsEmpty || _enrichments != 0))
        {
            throw new InvalidOperationException("Unrecorded activities must skip enrichment and span capture.");
        }

        return new(result, spans.ToArray(), _measurements.ToArray());
    }

    public void Dispose()
    {
        _listener.Dispose();
        Instruments.Dispose();
    }
}
