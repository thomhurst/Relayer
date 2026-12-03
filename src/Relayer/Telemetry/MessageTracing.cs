using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Relayer.Pipeline;

namespace Relayer.Transports;

/// <summary>Owns the application's Relayer activity source. Compose operations once per endpoint at startup.</summary>
public sealed class MessageTracing : IDisposable
{
    private readonly IActivityEnricher[] _enrichers;

    /// <summary>The immutable policy used by operations and batch send composition.</summary>
    public TracingOptions Options
    {
        get;
    }

    internal ILogger Logger
    {
        get;
    }

    internal ILogger SendLogger
    {
        get;
    }

    internal RelayerInstrumentation? Instrumentation
    {
        get;
    }

    /// <summary>Creates an isolated source owner; DI disposes it with its service provider.</summary>
    public MessageTracing(IOptions<TracingOptions> options, IEnumerable<IActivityEnricher> enrichers, ILoggerFactory? loggerFactory = null, RelayerInstrumentation? instrumentation = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(enrichers);
        Options = options.Value;
        Instrumentation = instrumentation;
        _enrichers = enrichers.ToArray();
        Logger = loggerFactory?.CreateLogger<ConsumePipeline>() ?? NullLogger<ConsumePipeline>.Instance;
        SendLogger = loggerFactory?.CreateLogger<SendTracing>() ?? NullLogger<SendTracing>.Instance;
        Source = new(new ActivitySourceOptions(RelayerTelemetry.ActivitySourceName)
        {
            TelemetrySchemaUrl = RelayerTelemetry.SchemaUrl,
        });
    }

    /// <summary>The source to enable with AddSource("Relayer").</summary>
    public ActivitySource Source
    {
        get;
    }

    internal void Enrich(Activity activity)
    {
        if (!activity.Recorded)
        {
            return;
        }

        foreach (var enricher in _enrichers)
        {
            try
            {
                enricher.Enrich(activity);
            }
            catch (Exception)
            {
                // An extension must not interrupt delivery or leave an undisposed Activity.Current.
            }
        }
    }

    /// <summary>Disposes this owner's activity source.</summary>
    public void Dispose()
    {
        Source.Dispose();
    }
}
