namespace Relayer.Outbox.MySql;

/// <summary>Immutable settings for leased MySQL recovery and retention workers.</summary>
public sealed class MySqlMaintenanceOptions
{
    /// <summary>Table prefix, identical to every writer and dispatcher.</summary>
    public string TablePrefix
    {
        get; init;
    } = "relayer_";

    /// <summary>Preparation failures before dead-lettering. Failed sends follow the registered IFailureClassifier and do not use this limit. Must match other dispatchers for this store.</summary>
    public int MaxDispatchAttempts
    {
        get; init;
    } = 10;

    /// <summary>Retain sent IDs, destinations and completion times, and delete them after SentRetention. Must match every dispatcher for this store.</summary>
    public bool RetainSentMessages
    {
        get; init;
    }

    /// <summary>Maximum rows scanned per recovery pass or deleted per retention statement.</summary>
    public int BatchSize
    {
        get; init;
    } = 100;

    /// <summary>Maximum delete batches per enabled table in one cleanup turn (1–100). Full turns resume after the next recovery sweep.</summary>
    public int CleanupBatchLimit
    {
        get; init;
    } = 10;

    /// <summary>Minimum row age before recovery can dispatch it.</summary>
    public TimeSpan RecoveryDelay
    {
        get; init;
    } = TimeSpan.FromSeconds(30);

    /// <summary>Delay between bounded recovery passes.</summary>
    public TimeSpan SweepInterval
    {
        get; init;
    } = TimeSpan.FromSeconds(5);

    /// <summary>Leadership lease duration. Native session admission prevents overlapping connected passes.</summary>
    public TimeSpan LeaseDuration
    {
        get; init;
    } = TimeSpan.FromSeconds(30);

    /// <summary>Row claim duration, greater than zero and at most 1,000,000 days. Choose longer than native send and database latency.</summary>
    public TimeSpan ClaimDuration
    {
        get; init;
    } = TimeSpan.FromSeconds(30);

    /// <summary>Delay between bounded retention passes.</summary>
    public TimeSpan CleanupInterval
    {
        get; init;
    } = TimeSpan.FromMinutes(1);

    /// <summary>Retention from failed_at for dead rows. Null retains them indefinitely.</summary>
    public TimeSpan? DeadRetention
    {
        get; init;
    } = TimeSpan.FromDays(30);

    /// <summary>Retention from processed_at for inbox deduplication. Null retains it indefinitely.</summary>
    public TimeSpan? InboxRetention
    {
        get; init;
    } = TimeSpan.FromDays(7);

    /// <summary>Sent metadata retention from sent_at. Must be positive; cleanup requires RetainSentMessages.</summary>
    public TimeSpan SentRetention
    {
        get; init;
    } = TimeSpan.FromDays(7);

    internal MySqlOutboxOptions Validate()
    {
        if (CleanupBatchLimit is < 1 or > 100)
        {
            throw new ArgumentOutOfRangeException(nameof(CleanupBatchLimit));
        }

        if (BatchSize is < 1 or > 10000)
        {
            throw new ArgumentOutOfRangeException(nameof(BatchSize));
        }

        if (RecoveryDelay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(RecoveryDelay));
        }

        if (LeaseDuration < TimeSpan.FromSeconds(1) || LeaseDuration > TimeSpan.FromHours(1))
        {
            throw new ArgumentOutOfRangeException(nameof(LeaseDuration));
        }

        ValidateDelay(SweepInterval, nameof(SweepInterval));
        OutboxClaimDuration.Validate(ClaimDuration, nameof(ClaimDuration));
        ValidateDelay(CleanupInterval, nameof(CleanupInterval));
        ValidateDuration(SentRetention, nameof(SentRetention));

        if (DeadRetention is { } dead)
        {
            ValidateDuration(dead, nameof(DeadRetention));
        }

        if (InboxRetention is { } inbox)
        {
            ValidateDuration(inbox, nameof(InboxRetention));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxDispatchAttempts);
        ArgumentNullException.ThrowIfNull(TablePrefix);
        var store = new MySqlOutboxOptions { TablePrefix = TablePrefix, MaxDispatchAttempts = MaxDispatchAttempts, RetainSentMessages = RetainSentMessages };
        _ = MySqlOutboxSchema.CreateScript(store);
        return store;
    }

    private static void ValidateDelay(TimeSpan value, string name)
    {
        ValidateDuration(value, name);

        if (value.TotalMilliseconds > uint.MaxValue - 1)
        {
            throw new ArgumentOutOfRangeException(name);
        }
    }

    private static void ValidateDuration(TimeSpan value, string name)
    {
        if (value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(name);
        }
    }
}
