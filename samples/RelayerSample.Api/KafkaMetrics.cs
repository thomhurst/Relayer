using OpenTelemetry.Metrics;

namespace RelayerSample;

internal static class KafkaMetrics
{
    internal static void AddPartitionLag(MeterProviderBuilder metrics)
    {
        // Even the native error counter enables per-record timing on successful sends.
        metrics.AddMeter("Dekaf").AddView(static instrument =>
            instrument.Meter.Name == "Dekaf" && instrument.Name != "dekaf.consumer.lag"
                ? MetricStreamConfiguration.Drop
                : null);
    }
}
