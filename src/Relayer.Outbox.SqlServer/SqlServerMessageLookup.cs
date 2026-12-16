using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using Microsoft.Data.SqlClient;

namespace Relayer.Outbox.SqlServer;

/// <summary>A durable inbox receipt, scoped to a consumer.</summary>
public sealed record SqlServerInboxReceipt(string Consumer, DateTimeOffset ProcessedAt);

/// <summary>Read-only durable metadata. Not present includes sends without retained history.</summary>
public sealed record SqlServerMessageLocation(
    Guid MessageId, string State, string? Destination, DateTimeOffset? DeliverAt,
    Guid? ClaimToken, DateTimeOffset? ClaimExpiresAt, int Attempts, string? LastError,
    DateTimeOffset? FailedAt, int? Lane, string? LaneOwner, DateTimeOffset? LaneExpiresAt,
    long? EarlierRows, IReadOnlyList<SqlServerInboxReceipt> InboxReceipts)
{
    /// <summary>Time durable completion was recorded after a successful native send, when retained.</summary>
    public DateTimeOffset? SentAt
    {
        get; init;
    }
}

/// <summary>Looks up message metadata in SQL Server. Never changes rows or reads message bodies.</summary>
/// <remarks>
/// Reads one snapshot when the database allows snapshot isolation. Otherwise it takes brief shared locks, and
/// waits while an ordered worker is sending the requested message. If SQL Server cancels it to end a deadlock with a
/// worker, it runs again, up to four attempts in total.
/// The application owns authorization for the selected database and schema.
/// </remarks>
public sealed class SqlServerMessageLookup
{
    private const int Deadlock = 1205;
    private readonly string _connectionString;
    private readonly string _sql;
    private readonly SqlServerOutboxOptions _options;

    // The lookup changes no rows, so it can run again without a delay: the next attempt waits for the worker's locks.
    private readonly SqlRetryLogicBaseProvider _deadlockRetry = SqlConfigurableRetryFactory.CreateFixedRetryProvider(new()
    {
        NumberOfTries = 4,
        TransientErrors = [Deadlock]
    });

    /// <summary>Selects a native connection string and schema/prefix. Set RetainSentMessages to include sent history; the history table must be deployed.</summary>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public SqlServerMessageLookup(string connectionString, SqlServerOutboxOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _ = new SqlConnectionStringBuilder(connectionString);
        _connectionString = connectionString;
        _options = options ??= new();
        var table = SqlServerOutboxSchema.Table(options);
        var dead = SqlServerOutboxSchema.DeadTable(options);
        var leases = SqlServerOutboxSchema.OrderedLeaseTable(options);
        var inbox = SqlServerOutboxSchema.InboxTable(options);

        // Without snapshots, a move could hide the message between the two reads. HOLDLOCK therefore keeps an absent ID
        // out of the dead table while the outbox is read again. A range lock also covers the next ID. It is on the dead
        // table because a worker can lock the next outbox row for a whole send.
        // A worker locks the outbox before the dead table, so the two can deadlock. The low priority makes SQL Server
        // cancel the lookup, which runs again, and not the worker.
        // An ordered worker locks its lease for that time too, so lane details read uncommitted rows instead of waiting.
        // READPAST skips the uncommitted receipts of running handlers.
        const string Uncommitted = " WITH (READUNCOMMITTED)";
        _sql = $"""
            SET XACT_ABORT ON;
            SET DEADLOCK_PRIORITY LOW;
            DECLARE @found int;
            IF EXISTS (SELECT 1 FROM sys.databases WHERE database_id = DB_ID() AND snapshot_isolation_state = 1)
            BEGIN
                SET TRANSACTION ISOLATION LEVEL SNAPSHOT;
                BEGIN TRANSACTION;
                {Live("", "")}
                SET @found = @@ROWCOUNT;
                IF @found = 0
                BEGIN
                    {Dead("", "")}
                    SET @found = @@ROWCOUNT;
                END;
                {Sent("")}
                {Receipts("")}
                COMMIT;
            END
            ELSE
            BEGIN
                SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
                {Live(" WITH (READCOMMITTEDLOCK)", Uncommitted)}
                SET @found = @@ROWCOUNT;
                IF @found = 0
                BEGIN
                    BEGIN TRANSACTION;
                    {Dead(" WITH (HOLDLOCK, ROWLOCK)", Uncommitted)}
                    SET @found = @@ROWCOUNT;
                    IF @found = 0
                    BEGIN
                        {Live(" WITH (READCOMMITTEDLOCK)", Uncommitted)}
                        SET @found = @@ROWCOUNT;
                    END;
                    COMMIT;
                END;
                {Sent(" WITH (READCOMMITTEDLOCK)")}
                {Receipts(" WITH (READPAST, ROWLOCK, READCOMMITTEDLOCK)")}
            END;
            """;

        string Live(string row, string laneDetails)
        {
            return $"""
                SELECT CASE WHEN o.status = 'parked' OR EXISTS (SELECT 1 FROM {table} AS p{laneDetails}
                                WHERE p.lane = o.lane AND p.status = 'parked' AND p.seq < o.seq
                                AND p.ordering_key COLLATE Latin1_General_100_BIN2 = o.ordering_key COLLATE Latin1_General_100_BIN2
                                AND DATALENGTH(p.ordering_key) = DATALENGTH(o.ordering_key)) THEN 'parked'
                            WHEN o.claim_expires_at > SYSUTCDATETIME() THEN 'claimed'
                            WHEN o.deliver_at > SYSUTCDATETIME() THEN 'scheduled' ELSE 'pending' END,
                       o.destination, o.deliver_at, o.claim_token, o.claim_expires_at, o.attempts, o.last_error,
                       CAST(NULL AS datetimeoffset(7)), o.lane, l.owner, l.expires_at,
                       (SELECT COUNT_BIG(*) FROM {table} AS earlier{laneDetails} WHERE earlier.lane = o.lane AND earlier.seq < o.seq)
                FROM {table} AS o{row}
                LEFT JOIN {leases} AS l{laneDetails} ON l.name = 'lane:' + CONVERT(varchar(11), o.lane)
                WHERE o.id = @id;
                """;
        }

        string Dead(string row, string laneDetails)
        {
            return $"""
                SELECT 'dead', d.destination, d.deliver_at, CAST(NULL AS binary(16)), CAST(NULL AS datetimeoffset(7)),
                       d.attempts, d.last_error, d.failed_at, d.lane, l.owner, l.expires_at, CAST(NULL AS bigint)
                FROM {dead} AS d{row}
                LEFT JOIN {leases} AS l{laneDetails} ON l.name = 'lane:' + CONVERT(varchar(11), d.lane)
                WHERE d.id = @id;
                """;
        }

        // A completion moves the row here in one statement, so a message that was gone from the outbox is visible by now.
        string Sent(string committed)
        {
            return options.RetainSentMessages ? $"""
                IF @found = 0
                    SELECT TOP (1) 'sent', s.destination, CAST(NULL AS datetimeoffset(7)), CAST(NULL AS binary(16)), CAST(NULL AS datetimeoffset(7)),
                           0, CAST(NULL AS nvarchar(max)), CAST(NULL AS datetimeoffset(7)), CAST(NULL AS int), CAST(NULL AS varchar(100)),
                           CAST(NULL AS datetimeoffset(7)), CAST(NULL AS bigint), s.sent_at
                    FROM {SqlServerOutboxSchema.SentTable(options)} AS s{committed}
                    WHERE s.id = @id ORDER BY s.sent_at DESC;
                """ : "";
        }

        string Receipts(string committed)
        {
            return $"SELECT consumer, processed_at FROM {inbox}{committed} WHERE message_id = @message ORDER BY consumer;";
        }
    }

    /// <summary>Returns current durable state and all recorded consumer receipts without changing any row.</summary>
    public async ValueTask<SqlServerMessageLocation> FindAsync(Guid messageId, CancellationToken cancellationToken = default)
    {
        if (messageId == Guid.Empty)
        {
            throw new ArgumentException("Message ID must not be empty.", nameof(messageId));
        }

        SqlServerOutboxStore.CheckOperation(cancellationToken);

        try
        {
            // SqlCommand.RetryLogicProvider does not cover errors raised while results are read, so retry the whole read.
            return await _deadlockRetry.ExecuteAsync(this, () => ReadAsync(messageId, cancellationToken), cancellationToken).ConfigureAwait(false);
        }
        catch (AggregateException exhausted) when (exhausted.InnerExceptions[^1] is SqlException deadlock)
        {
            // SqlClient wraps the errors of all attempts. Callers handle SqlException.
            ExceptionDispatchInfo.Throw(deadlock);
            throw;
        }
    }

    private async Task<SqlServerMessageLocation> ReadAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        if (_options.RetainSentMessages)
        {
            await SqlServerSentHistory.ValidateTableAsync(connection, _options, cancellationToken).ConfigureAwait(false);
        }

        await using var command = new SqlCommand(_sql, connection);
        command.Parameters.Add("@id", SqlDbType.Binary, 16).Value = messageId.ToByteArray(bigEndian: true);
        command.Parameters.Add("@message", SqlDbType.UniqueIdentifier).Value = messageId;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var receipts = new List<SqlServerInboxReceipt>();
        var result = new SqlServerMessageLocation(messageId, "not present", null, null, null, null, 0, null, null, null, null, null, null, receipts);

        // One to four location results come first, and at most one has a row. The two-column receipts come last.
        while (reader.FieldCount > 2)
        {
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                result = new(messageId, reader.GetString(0), reader.GetString(1), Read<DateTimeOffset>(reader, 2),
                    reader.IsDBNull(3) ? null : new Guid(reader.GetFieldValue<byte[]>(3), bigEndian: true),
                    Read<DateTimeOffset>(reader, 4), reader.GetInt32(5), reader.IsDBNull(6) ? null : reader.GetString(6),
                    Read<DateTimeOffset>(reader, 7), Read<int>(reader, 8), reader.IsDBNull(9) ? null : reader.GetString(9),
                    Read<DateTimeOffset>(reader, 10), Read<long>(reader, 11), receipts)
                {
                    // Only the sent-history result has this column.
                    SentAt = reader.FieldCount > 12 ? Read<DateTimeOffset>(reader, 12) : null
                };
            }

            await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
        }

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            receipts.Add(new(reader.GetString(0), reader.GetDateTimeOffset(1)));
        }

        // SqlClient reports an error raised late in the batch only when the remaining results are read.
        await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
        return result;
    }

    private static T? Read<T>(SqlDataReader reader, int ordinal) where T : struct
    {
        return reader.IsDBNull(ordinal) ? null : reader.GetFieldValue<T>(ordinal);
    }
}
