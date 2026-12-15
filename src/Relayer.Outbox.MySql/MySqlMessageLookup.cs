using System.Data;
using System.Text;
using MySqlConnector;

namespace Relayer.Outbox.MySql;

/// <summary>A durable inbox receipt, scoped to a consumer.</summary>
public sealed record MySqlInboxReceipt(string Consumer, DateTimeOffset ProcessedAt);

/// <summary>Read-only durable metadata. Not present includes messages that were already sent.</summary>
public sealed record MySqlMessageLocation(
    Guid MessageId, string State, string? Destination, DateTimeOffset? DeliverAt,
    Guid? ClaimToken, DateTimeOffset? ClaimExpiresAt, int Attempts, string? LastError,
    DateTimeOffset? FailedAt, int? Lane, string? LaneOwner, DateTimeOffset? LaneExpiresAt,
    long? EarlierRows, IReadOnlyList<MySqlInboxReceipt> InboxReceipts);

/// <summary>Looks up message metadata in a consistent, read-only MySQL snapshot. Never reads message bodies.</summary>
/// <remarks>The application owns the data source and authorization for its selected database.</remarks>
public sealed class MySqlMessageLookup
{
    private readonly MySqlDataSource _source;
    private readonly string _sql;

    /// <summary>Selects an application-owned data source and table prefix.</summary>
    public MySqlMessageLookup(MySqlDataSource source, MySqlOutboxOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(source);
        _source = source;
        options ??= new();
        var table = MySqlOutboxSchema.Table(options);
        var leases = MySqlOutboxSchema.LeaseTable(options);
        _sql = $"""
            SELECT CASE WHEN o.status = 'parked' OR EXISTS (SELECT 1 FROM {table} AS p
                            WHERE p.lane = o.lane AND p.status = 'parked' AND p.seq < o.seq
                            AND BINARY p.ordering_key = BINARY o.ordering_key) THEN 'parked'
                        WHEN o.claim_expires_at > UTC_TIMESTAMP(6) THEN 'claimed'
                        WHEN o.deliver_at > UTC_TIMESTAMP(6) THEN 'scheduled' ELSE 'pending' END,
                   o.destination, o.deliver_at, o.claim_token, o.claim_expires_at, o.attempts, o.last_error,
                   NULL, o.lane, l.owner, l.expires_at,
                   (SELECT COUNT(*) FROM {table} AS earlier WHERE earlier.lane = o.lane AND earlier.seq < o.seq)
            FROM {table} AS o LEFT JOIN {leases} AS l ON l.name = CONCAT('lane:', o.lane)
            WHERE o.id = @id
            UNION ALL
            SELECT 'dead', d.destination, d.deliver_at, NULL, NULL, d.attempts, d.last_error,
                   d.failed_at, d.lane, l.owner, l.expires_at, NULL
            FROM {MySqlOutboxSchema.DeadTable(options)} AS d LEFT JOIN {leases} AS l ON l.name = CONCAT('lane:', d.lane)
            WHERE d.id = @id AND NOT EXISTS (SELECT 1 FROM {table} WHERE id = @id);
            SELECT consumer, processed_at FROM {MySqlOutboxSchema.InboxTable(options)} WHERE message_id = @id ORDER BY consumer;
            """;
    }

    /// <summary>Returns current durable state and all recorded consumer receipts without changing any row.</summary>
    public async ValueTask<MySqlMessageLocation> FindAsync(Guid messageId, CancellationToken cancellationToken = default)
    {
        if (messageId == Guid.Empty)
        {
            throw new ArgumentException("Message ID must not be empty.", nameof(messageId));
        }

        MySqlOutboxStore.CheckOperation(cancellationToken);
        await using var connection = await _source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.Snapshot, isReadOnly: true, cancellationToken).ConfigureAwait(false);
        await using var command = new MySqlCommand(_sql, connection, transaction);
        command.Parameters.Add("id", MySqlDbType.Binary).Value = messageId.ToByteArray(bigEndian: true);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var receipts = new List<MySqlInboxReceipt>();
        var result = new MySqlMessageLocation(messageId, "not present", null, null, null, null, 0, null, null, null, null, null, null, receipts);

        // The dead query excludes live rows, including parked rows with a dead copy.
        if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            result = new(messageId, reader.GetString(0), reader.GetString(1), ReadTime(reader, 2), ReadToken(reader, 3),
                ReadTime(reader, 4), reader.GetInt32(5), reader.IsDBNull(6) ? null : reader.GetString(6),
                ReadTime(reader, 7), reader.IsDBNull(8) ? null : reader.GetInt32(8),
                reader.IsDBNull(9) ? null : reader.GetString(9), ReadTime(reader, 10),
                reader.IsDBNull(11) ? null : reader.GetInt64(11), receipts);
        }

        await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            receipts.Add(new(Encoding.UTF8.GetString(reader.GetFieldValue<byte[]>(0)), MySqlOutboxStore.Utc(reader.GetDateTime(1))));
        }

        return result;
    }

    private static DateTimeOffset? ReadTime(MySqlDataReader reader, int ordinal)
    {
        return reader.IsDBNull(ordinal) ? null : MySqlOutboxStore.Utc(reader.GetDateTime(ordinal));
    }

    private static Guid? ReadToken(MySqlDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            return null;
        }

        // GetBytes ignores the application's GuidFormat, which can map BINARY(16) to Guid.
        var token = new byte[16];
        reader.GetBytes(ordinal, 0, token, 0, token.Length);
        return new(token, bigEndian: true);
    }
}
