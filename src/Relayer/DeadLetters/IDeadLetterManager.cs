namespace Relayer;

/// <summary>Inspects and maintains the configured dead-letter sources of one named transport.</summary>
public interface IDeadLetterManager
{
    /// <summary>Lists configured sources, without querying broker-wide entities or message counts.</summary>
    IReadOnlyList<DeadLetterSource> List();

    /// <summary>Peeks a bounded, non-destructive page. Cursors are opaque and scoped to the source.</summary>
    ValueTask<DeadLetterPage> PeekAsync(string source, int maxMessages = 20, string? cursor = null,
        CancellationToken cancellationToken = default);

    /// <summary>Scans at most maxMessages deliveries, sending matches before native settlement or durable redrive progress.
    /// Redrive is at-least-once. Filter exceptions and send failures leave the original available. Log transports retain originals until native retention or purge.</summary>
    ValueTask<int> RedriveAsync(string source, Func<DeadLetterMessage, bool>? filter = null,
        int maxMessages = 20, CancellationToken cancellationToken = default);

    /// <summary>Redrives like <see cref="RedriveAsync"/>, but scans the messages after a cursor instead of the first ones.
    /// To reach a message on a later page, pass the cursor that <see cref="PeekAsync"/> was called with to read that page.</summary>
    /// <param name="source">The configured source identifier.</param>
    /// <param name="cursor">A <see cref="DeadLetterPage.NextCursor"/> of the same source. The scan starts after the page that returned it.</param>
    /// <param name="filter">Selects messages to redrive. Omit it to redrive every scanned message.</param>
    /// <param name="maxMessages">The number of messages to scan, including those that the filter does not select.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The number of redriven messages.</returns>
    /// <exception cref="ArgumentException">The cursor is invalid, or the source cannot redrive from a cursor. The database outboxes and NATS JetStream support it; the other message brokers do not.</exception>
    ValueTask<int> RedriveFromAsync(string source, string cursor, Func<DeadLetterMessage, bool>? filter = null,
        int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        return ValueTask.FromException<int>(new ArgumentException($"Dead-letter source '{source}' cannot redrive from a cursor. Omit the cursor; every redrive of this source starts at its first available messages.", nameof(cursor)));
    }

    /// <summary>Permanently removes a bounded batch using native settlement or partition-prefix deletion. Log transports cannot delete arbitrary individual records.</summary>
    ValueTask<int> PurgeAsync(string source, int maxMessages = 20, CancellationToken cancellationToken = default);
}

/// <summary>A configured source identifier and its native redrive destination.</summary>
public sealed record DeadLetterSource(string Id, string Destination);

/// <summary>A management snapshot. Native objects are available through Features; settlement through these objects is unsupported.</summary>
public sealed class DeadLetterMessage
{
    /// <summary>Native message identifier, if present.</summary>
    public string? MessageId
    {
        get; init;
    }

    /// <summary>Whether the snapshot exposes body bytes. A zero-byte payload can still have a byte body.</summary>
    public bool HasByteBody
    {
        get; init;
    } = true;

    /// <summary>Owned body storage, valid after the management call returns. Empty when <see cref="HasByteBody"/> is false.</summary>
    public ReadOnlyMemory<byte> Body
    {
        get; init;
    }

    /// <summary>Transport-native message properties and metadata.</summary>
    public MessageFeatures Features
    {
        get;
    } = new();
}

/// <summary>A bounded peek result. A continuation can return an empty page when the source has changed.</summary>
public sealed record DeadLetterPage(IReadOnlyList<DeadLetterMessage> Messages, string? NextCursor);
