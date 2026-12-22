namespace Relayer.Outbox.SqlServer;

/// <summary>Database identifiers for SQL Server durable outbox primitives.</summary>
public sealed class SqlServerOutboxOptions
{
    /// <summary>Preparation failures before dead-lettering. Failed sends follow the registered IFailureClassifier and do not use this limit, unless RetrySendFailure is set. Keep identical across dispatchers.</summary>
    public int MaxDispatchAttempts
    {
        get; init;
    } = 10;

    /// <summary>Optional override of the registered IFailureClassifier for failed sends. Null, the default, uses the classifier.
    /// When set, true retries the send with durable backoff and false counts it against MaxDispatchAttempts.
    /// Configure the same policy on every dispatcher for this store.</summary>
    public Func<Exception, bool>? RetrySendFailure
    {
        get; init;
    }

    /// <summary>Named commit-triggered direct dispatcher, or null to leave all rows for recovery workers.</summary>
    public string? DispatchStoreName
    {
        get; init;
    }

    /// <summary>Schema containing the outbox. Null selects dbo.</summary>
    public string? Schema
    {
        get; init;
    }

    /// <summary>Stable ordering lane count. Keep identical across writers and ordered dispatch workers.</summary>
    public int Lanes
    {
        get; init;
    } = 32;

    /// <summary>Retain sent IDs, destinations and completion times. Disabled by default; enable on every dispatcher and maintenance worker for this store.</summary>
    public bool RetainSentMessages
    {
        get; init;
    }

    /// <summary>Prefix for table and index names.</summary>
    public string TablePrefix
    {
        get; init;
    } = "relayer_";
}
