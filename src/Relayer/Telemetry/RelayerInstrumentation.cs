using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Relayer.Outbox;
using Relayer.Pipeline;

namespace Relayer.Transports;

/// <summary>Owns the application's Relayer meter.</summary>
/// <remarks>Use the registered singleton across endpoints. Dispose any instance you create and own.</remarks>
public sealed class RelayerInstrumentation : IDisposable
{
    private readonly Meter _meter;
    private readonly ILogger _logger;

    internal Histogram<double> OperationDuration
    {
        get;
    }

    internal Histogram<double> ProcessDuration
    {
        get;
    }

    internal Counter<long> Sent
    {
        get;
    }

    internal Counter<long> Consumed
    {
        get;
    }

    internal Counter<long> ServiceBusReceiverErrors
    {
        get;
    }

    internal Histogram<double> CriticalTime
    {
        get;
    }

    internal Counter<long> Retries
    {
        get;
    }

    internal Counter<long> DeadLettered
    {
        get;
    }

    internal UpDownCounter<long> OutboxPending
    {
        get;
    }

    internal Histogram<double> DispatchLag
    {
        get;
    }

    internal Counter<long> OutboxPoison
    {
        get;
    }

    internal Counter<long> Duplicates
    {
        get;
    }

    internal Gauge<long> ConsumerLag
    {
        get;
    }

    internal Gauge<int> CircuitState
    {
        get;
    }
    private readonly ObservableGauge<long> _outboxDead;
    private readonly ObservableGauge<long> _outboxParked;
    private readonly Lock _depthLock = new();
    private OutboxDepth[] _depths = [];
    private ConditionalWeakTable<object, OutboxCommitObservation>? _observedCommits;

    // Test harness only: committed outbox rows are outstanding work until dispatch settles them.
    private IRelayerObserver? _observer;

    internal IRelayerObserver? Observer
    {
        get
        {
            return _observer;
        }
        set
        {
            _observer = value;
        }
    }

    internal bool TryAttachObserver(IRelayerObserver observer)
    {
        return Interlocked.CompareExchange(ref _observer, observer, null) is null;
    }

    internal void DetachObserver(IRelayerObserver observer)
    {
        Interlocked.CompareExchange(ref _observer, null, observer);
    }

    /// <summary>Creates instrumentation with an optional application logger factory.</summary>
    public RelayerInstrumentation(ILoggerFactory? loggerFactory = null)
    {
        _logger = loggerFactory?.CreateLogger<ConsumePipeline>() ?? NullLogger<ConsumePipeline>.Instance;
        _meter = new Meter(new MeterOptions(RelayerTelemetry.MeterName)
        {
            TelemetrySchemaUrl = RelayerTelemetry.SchemaUrl,
            Scope = this,
        });
        // https://github.com/open-telemetry/semantic-conventions/blob/v1.44.0/docs/messaging/messaging-metrics.md
        var advice = new InstrumentAdvice<double>
        {
            HistogramBucketBoundaries = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10],
        };
        OperationDuration = _meter.CreateHistogram<double>("messaging.client.operation.duration", "s", advice: advice);
        ProcessDuration = _meter.CreateHistogram<double>("messaging.process.duration", "s", advice: advice);
        Sent = _meter.CreateCounter<long>("messaging.client.sent.messages", "{message}");
        Consumed = _meter.CreateCounter<long>("messaging.client.consumed.messages", "{message}");
        ServiceBusReceiverErrors = _meter.CreateCounter<long>("relayer.servicebus.receiver.errors", "{error}",
            "Native Service Bus receive and session acquisition failures before message delivery.");
        CriticalTime = _meter.CreateHistogram<double>("relayer.critical_time", "s");
        Retries = _meter.CreateCounter<long>("relayer.retries", "{retry}");
        DeadLettered = _meter.CreateCounter<long>("relayer.dead_lettered", "{message}");
        OutboxPending = _meter.CreateUpDownCounter<long>("relayer.outbox.pending", "{message}");
        DispatchLag = _meter.CreateHistogram<double>("relayer.outbox.dispatch_lag", "s");
        OutboxPoison = _meter.CreateCounter<long>("relayer.outbox.dead_lettered", "{message}");
        Duplicates = _meter.CreateCounter<long>("relayer.inbox.duplicates", "{message}");
        ConsumerLag = _meter.CreateGauge<long>("relayer.consumer.lag", "{message}");
        CircuitState = _meter.CreateGauge<int>("relayer.circuit.state");
        _outboxDead = _meter.CreateObservableGauge("relayer.outbox.dead.depth", ObserveDead, "{message}",
            "Rows in the outbox dead table at the last maintenance refresh.");
        _outboxParked = _meter.CreateObservableGauge("relayer.outbox.parked.depth", ObserveParked, "{message}",
            "Parked ordered outbox rows at the last maintenance refresh.");
    }

    /// <summary>Precomputes one operation's tags. Reuse the returned recorder concurrently across deliveries.</summary>
    public EndpointTelemetry CreateEndpoint(EndpointTelemetryOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.System);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.OperationName);

        if (options.ServerPort is { } port)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(port);
        }

        if (options.ServerPort > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ServerPort must not exceed 65535.");
        }

        return new(this, options, _logger);
    }

    /// <summary>Counts a suppressed duplicate for a stable, application-declared consumer identity.</summary>
    public void RecordInboxDuplicate(string consumer)
    {
        RecordInboxDuplicates(consumer, 1);
    }

    internal void RecordInboxDuplicates(string consumer, long count)
    {
        Duplicates.Add(count, new KeyValuePair<string, object?>("relayer.consumer", consumer));
    }

    /// <summary>Records this instance's durable outbox row-count delta, across all stores and transports.</summary>
    public void AddOutboxPending(long delta)
    {
        OutboxPending.Add(delta);
    }

    internal OutboxCommitObservation? ObserveOutboxCommit(List<BufferedOutboxMessage> rows, int count)
    {
        return ObserveOutboxCommit(rows, count, static row => row.Id);
    }

    internal OutboxCommitObservation? ObserveOutboxCommit<T>(List<T> rows, int count, Func<T, Guid> getId)
    {
        if (Observer is not { } observer || count == 0)
        {
            return null;
        }

        var ids = new Guid[count];

        for (var i = 0; i < count; i++)
        {
            ids[i] = getId(rows[i]);
        }

        return new(observer, ids);
    }

    // EF Core resumes in a separate transaction callback. Keep its observation out of the scoped context state.
    internal void ObserveOutboxCommit(object owner, List<BufferedOutboxMessage> rows, int count)
    {
        if (Observer is null || count == 0)
        {
            return;
        }

        var commits = LazyInitializer.EnsureInitialized(ref _observedCommits);

        if (!commits.TryGetValue(owner, out _) && ObserveOutboxCommit(rows, count) is { } observation)
        {
            commits.Add(owner, observation);
        }
    }

    internal void FinishOutboxCommit(object owner, bool committed)
    {
        var commits = _observedCommits;

        if (commits is null || !commits.Remove(owner, out var observation))
        {
            return;
        }

        if (committed)
        {
            observation.Commit();
        }

        observation.Dispose();
    }

    internal void ObserveOutboxSettled(Guid rowId)
    {
        Observer?.OutboxSettled(rowId);
    }

    internal void ObserveOutboxSettlements(List<Guid> rows)
    {
        if (Observer is not { } observer)
        {
            return;
        }

        foreach (var row in rows)
        {
            observer.OutboxSettled(row);
        }
    }

    internal void ObserveOutboxSettlements(OutboxRecord[] rows, int start, int count)
    {
        if (Observer is not { } observer)
        {
            return;
        }

        foreach (var row in rows.AsSpan(start, count))
        {
            observer.OutboxSettled(row.Id);
        }
    }

    /// <summary>Records an outbox send attempt's start time minus its durable enqueue time, in seconds.</summary>
    public void RecordOutboxDispatchLag(TimeSpan elapsed)
    {
        DispatchLag.Record(elapsed.TotalSeconds);
    }

    /// <summary>Alerts that an outbox row exhausted its dispatch attempts.</summary>
    public void RecordOutboxPoison()
    {
        OutboxPoison.Add(1);
    }

    internal bool OutboxDepthEnabled => _outboxDead.Enabled || _outboxParked.Enabled;

    // Startup and shutdown only; collection reads a snapshot without locking.
    internal OutboxDepth TrackOutboxDepth(string system, string store)
    {
        var depth = new OutboxDepth(this, system, store);

        lock (_depthLock)
        {
            _depths = [.. _depths, depth];
        }

        return depth;
    }

    internal void Untrack(OutboxDepth depth)
    {
        lock (_depthLock)
        {
            _depths = Array.FindAll(_depths, other => other != depth);
        }
    }

    private IEnumerable<Measurement<long>> ObserveDead()
    {
        return Observe(dead: true);
    }

    private IEnumerable<Measurement<long>> ObserveParked()
    {
        return Observe(dead: false);
    }

    // A store reports nothing until its first refresh succeeds.
    private List<Measurement<long>> Observe(bool dead)
    {
        var depths = Volatile.Read(ref _depths);
        var measurements = new List<Measurement<long>>(depths.Length);

        foreach (var depth in depths)
        {
            var value = dead ? depth.Dead : depth.Parked;

            if (value >= 0)
            {
                measurements.Add(new(value, depth.Tags));
            }
        }

        return measurements;
    }

    // An ordered lane parks an exhausted row in place, so the pending row count is unchanged.
    internal void RecordOutboxParked()
    {
        OutboxPoison.Add(1);
    }

    // Purge deletes parked rows, which the harness already settled when they parked.
    internal void RecordOutboxParkedPurged(long count)
    {
        OutboxPending.Add(-count);
    }

    /// <summary>Stops publishing every instrument owned by this instance.</summary>
    public void Dispose()
    {
        _meter.Dispose();
    }
}
