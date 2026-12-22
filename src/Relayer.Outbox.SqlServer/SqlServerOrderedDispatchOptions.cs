namespace Relayer.Outbox.SqlServer;

/// <summary>Immutable settings for one explicitly named ordered SQL Server dispatcher.</summary>
public sealed class SqlServerOrderedDispatchOptions
{
    /// <summary>Database schema. Null selects dbo.</summary>
    public string? Schema
    {
        get; init;
    }

    /// <summary>Table prefix, identical to the transactional writer's prefix.</summary>
    public string TablePrefix
    {
        get; init;
    } = "relayer_";

    /// <summary>Lane count, identical on every writer and dispatcher. Drain before changing it.</summary>
    public int Lanes
    {
        get; init;
    } = 32;

    /// <summary>Membership and lane lease duration. Must be between one second and one hour.</summary>
    public TimeSpan LeaseDuration
    {
        get; init;
    } = TimeSpan.FromSeconds(30);

    /// <summary>Delay between scans. At least 1 ms and less than one third of the lease duration.</summary>
    public TimeSpan PollInterval
    {
        get; init;
    } = TimeSpan.FromSeconds(1);

    /// <summary>Preparation failures before the original row is parked. Failed sends follow the registered IFailureClassifier and do not use this limit, unless RetrySendFailure is set. Must match other dispatchers for this store.</summary>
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

    /// <summary>Retain sent IDs, destinations and completion times. Must match every other dispatcher and maintenance worker for this store.</summary>
    public bool RetainSentMessages
    {
        get; init;
    }

    /// <summary>Maximum sequential sends in one bounded lane transaction.</summary>
    public int BatchSize
    {
        get; init;
    } = 100;

    internal SqlServerOutboxOptions Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxDispatchAttempts);
        ArgumentNullException.ThrowIfNull(TablePrefix);

        if (Lanes is < 1 or > 65536)
        {
            throw new ArgumentOutOfRangeException(nameof(Lanes));
        }

        if (BatchSize is < 1 or > 10000)
        {
            throw new ArgumentOutOfRangeException(nameof(BatchSize));
        }

        if (LeaseDuration < TimeSpan.FromSeconds(1) || LeaseDuration > TimeSpan.FromHours(1))
        {
            throw new ArgumentOutOfRangeException(nameof(LeaseDuration));
        }

        if (PollInterval < TimeSpan.FromMilliseconds(1) || PollInterval >= LeaseDuration / 3)
        {
            throw new ArgumentOutOfRangeException(nameof(PollInterval), "PollInterval must be at least 1 ms and less than LeaseDuration / 3.");
        }

        var store = new SqlServerOutboxOptions { Schema = Schema, TablePrefix = TablePrefix, Lanes = Lanes, RetainSentMessages = RetainSentMessages };
        _ = SqlServerOutboxSchema.CreateScript(store);
        return store;
    }
}
