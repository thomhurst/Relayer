namespace Relayer.Outbox.SqlServer;

/// <summary>Explicit initial schema deployment for SQL Server outbox primitives.</summary>
public static class SqlServerOutboxSchema
{
    /// <summary>Returns SQL that creates the schema and restores missing indexes on current tables.</summary>
    /// <remarks>Existing columns and index definitions are left as deployed. An insert sequence that has no cache gets one.</remarks>
    public static string CreateScript(SqlServerOutboxOptions? options = null)
    {
        options ??= new();
        var schema = options.Schema ?? "dbo";
        var quotedSchema = QuoteIdentifier(schema);
        var table = Table(options);
        var inbox = InboxTable(options);
        var dead = DeadTable(options);
        var leases = LeaseTable(options);
        var sent = SentTable(options);
        var sentIdIndex = options.TablePrefix + "outbox_sent_id_idx";
        var sentAtIndex = options.TablePrefix + "outbox_sent_at_idx";
        var deadIndex = QuoteIdentifier(options.TablePrefix + "dead_retention_idx");
        var inboxIndex = QuoteIdentifier(options.TablePrefix + "inbox_expiry_idx");
        var sequence = Sequence(options);
        var outboxDdl = $"""
                CREATE TABLE {table} (
                    id binary(16) NOT NULL PRIMARY KEY CHECK (id <> 0x00000000000000000000000000000000),
                    seq bigint NOT NULL,
                    lane int NULL CHECK (lane >= 0),
                    ordering_key nvarchar(max) NULL,
                    transport nvarchar(max) NOT NULL,
                    destination nvarchar(max) NOT NULL,
                    message_type nvarchar(max) NOT NULL,
                    headers varbinary(max) NOT NULL,
                    body varbinary(max) NOT NULL,
                    created_at datetimeoffset(7) NOT NULL,
                    deliver_at datetimeoffset(7) NULL,
                    attempts int NOT NULL DEFAULT 0 CHECK (attempts >= 0),
                    last_error nvarchar(max) NULL,
                    tenant_id nvarchar(max) NULL,
                    status varchar(7) COLLATE Latin1_General_100_BIN2 NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'parked')),
                    claim_token binary(16) NULL CHECK (claim_token <> 0x00000000000000000000000000000000),
                    claim_expires_at datetimeoffset(7) NULL,
                    CHECK ((claim_token IS NULL AND claim_expires_at IS NULL)
                        OR (claim_token IS NOT NULL AND claim_expires_at IS NOT NULL))
                );
                ALTER TABLE {table} ADD DEFAULT (NEXT VALUE FOR {sequence}) FOR seq;
            """;
        // Dynamic DDL is needed for CREATE SCHEMA. Escape both identifier and SQL literal contexts.
        return $"""
            IF SCHEMA_ID(N'{Literal(schema)}') IS NULL
                EXEC(N'CREATE SCHEMA {Literal(quotedSchema)}');
            {CreateSequenceScript(sequence)}
            {CreateLeaseScript(options)}
            IF OBJECT_ID(N'{Literal(inbox)}', N'U') IS NULL
                CREATE TABLE {inbox} (
                    consumer nvarchar(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    message_id uniqueidentifier NOT NULL,
                    processed_at datetimeoffset(7) NOT NULL DEFAULT SYSUTCDATETIME(),
                    PRIMARY KEY (consumer, message_id)
                );
            IF OBJECT_ID(N'{Literal(table)}', N'U') IS NULL
                EXEC(N'{Literal(outboxDdl)}');
            IF COL_LENGTH(N'{Literal(table)}', N'seq') IS NOT NULL
                EXEC(N'{Literal(CreateOutboxIndexesScript(table, options.TablePrefix))}');
            IF OBJECT_ID(N'{Literal(dead)}', N'U') IS NULL
                CREATE TABLE {dead} (
                    id binary(16) NOT NULL PRIMARY KEY, lane int NULL, ordering_key nvarchar(max) NULL,
                    transport nvarchar(max) NOT NULL, destination nvarchar(max) NOT NULL,
                    message_type nvarchar(max) NOT NULL, headers varbinary(max) NOT NULL, body varbinary(max) NOT NULL,
                    created_at datetimeoffset(7) NOT NULL, deliver_at datetimeoffset(7) NULL,
                    attempts int NOT NULL, last_error nvarchar(max) NULL, tenant_id nvarchar(max) NULL,
                    failed_at datetimeoffset(7) NOT NULL
                );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID(N'{Literal(dead)}') AND name=N'{Literal(options.TablePrefix + "dead_retention_idx")}')
                CREATE INDEX {deadIndex} ON {dead} (failed_at, id);
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID(N'{Literal(inbox)}') AND name=N'{Literal(options.TablePrefix + "inbox_expiry_idx")}')
                CREATE INDEX {inboxIndex} ON {inbox} (processed_at, consumer, message_id);
            -- DELETE ... OUTPUT INTO writes this table: it cannot have triggers, foreign keys or check constraints.
            -- An application can reuse a message ID, and a unique key would then fail the completion of a sent message.
            IF OBJECT_ID(N'{Literal(sent)}', N'U') IS NULL
                CREATE TABLE {sent} (
                    id binary(16) NOT NULL, destination nvarchar(max) NOT NULL, sent_at datetimeoffset(7) NOT NULL
                );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID(N'{Literal(sent)}') AND name=N'{Literal(sentIdIndex)}')
                CREATE CLUSTERED INDEX {QuoteIdentifier(sentIdIndex)} ON {sent} (id);
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID(N'{Literal(sent)}') AND name=N'{Literal(sentAtIndex)}')
                CREATE INDEX {QuoteIdentifier(sentAtIndex)} ON {sent} (sent_at);
            IF OBJECT_ID(N'{Literal(leases)}', N'U') IS NULL
                CREATE TABLE {leases} (
                    name varchar(16) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
                    owner uniqueidentifier NOT NULL, expires_at datetimeoffset(7) NOT NULL
                );
            """;
    }

    internal static string DeadTable(SqlServerOutboxOptions options)
    {
        return QuoteIdentifier(options.Schema ?? "dbo") + "." + QuoteIdentifier(options.TablePrefix + "outbox_dead");
    }

    internal static string SentTable(SqlServerOutboxOptions options)
    {
        return QuoteIdentifier(options.Schema ?? "dbo") + "." + QuoteIdentifier(options.TablePrefix + "outbox_sent");
    }

    /// <summary>Explicit upgrade for pre-sequence tables. Stop writers/workers and execute in one application-owned transaction.</summary>
    /// <remarks>Preserves historical UUID order; historical insertion order cannot be recovered. Do not reset the sequence.</remarks>
    public static string UpgradeOrderedDispatchScript(SqlServerOutboxOptions? options = null)
    {
        options ??= new();
        var table = Table(options);
        var sequence = Sequence(options);
        return $"""
            IF @@TRANCOUNT = 0 THROW 51000, 'Run the ordered outbox upgrade in an explicit transaction with all writers and workers stopped.', 1;
            IF COL_LENGTH(N'{Literal(table)}', N'seq') IS NOT NULL THROW 51000, 'The outbox already has an insert sequence.', 1;
            {CreateSequenceScript(sequence)}
            ALTER TABLE {table} ADD seq bigint NULL;
            """ + $"""

            EXEC(N'UPDATE pending SET seq = numbered.position FROM {Literal(table)} AS pending JOIN (SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS position FROM {Literal(table)}) AS numbered ON pending.id = numbered.id;');
            DECLARE @next bigint;
            EXEC sys.sp_executesql N'SELECT @next = COALESCE(MAX(seq), 0) + 1 FROM {Literal(table)}', N'@next bigint OUTPUT', @next OUTPUT;
            DECLARE @restart nvarchar(max) = N'ALTER SEQUENCE {Literal(sequence)} RESTART WITH ' + CONVERT(nvarchar(20), @next);
            EXEC sys.sp_executesql @restart;
            EXEC(N'ALTER TABLE {Literal(table)} ALTER COLUMN seq bigint NOT NULL; ALTER TABLE {Literal(table)} ADD DEFAULT (NEXT VALUE FOR {Literal(sequence)}) FOR seq;');
            EXEC(N'CREATE UNIQUE INDEX {Literal(QuoteIdentifier(options.TablePrefix + "outbox_seq_idx"))} ON {Literal(table)} (seq); CREATE INDEX {Literal(QuoteIdentifier(options.TablePrefix + "outbox_lane_seq_idx"))} ON {Literal(table)} (lane, seq) INCLUDE (deliver_at, claim_expires_at) WHERE status = ''pending'';');
            EXEC(N'CREATE INDEX {Literal(QuoteIdentifier(options.TablePrefix + "outbox_parked_idx"))} ON {Literal(table)} (lane, seq) INCLUDE (ordering_key) WHERE status = ''parked'';');
            {CreateLeaseScript(options)}
            """;
    }

    private static string CreateOutboxIndexesScript(string table, string prefix)
    {
        var pending = prefix + "outbox_pending_idx";
        var sequence = prefix + "outbox_seq_idx";
        var laneSequence = prefix + "outbox_lane_seq_idx";
        var parked = prefix + "outbox_parked_idx";

        // The nested batch applies the filtered-index settings without changing the caller's session.
        return $"""
            SET ANSI_NULLS ON;
            SET ANSI_PADDING ON;
            SET ANSI_WARNINGS ON;
            SET ARITHABORT ON;
            SET CONCAT_NULL_YIELDS_NULL ON;
            SET NUMERIC_ROUNDABORT OFF;
            SET QUOTED_IDENTIFIER ON;

            DECLARE @outboxObjectId int = OBJECT_ID(N'{Literal(table)}', N'U');
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = @outboxObjectId AND name = N'{Literal(pending)}')
                CREATE INDEX {QuoteIdentifier(pending)} ON {table} (lane, id)
                    INCLUDE (deliver_at, claim_expires_at, created_at) WHERE status = 'pending';
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = @outboxObjectId AND name = N'{Literal(sequence)}')
                CREATE UNIQUE INDEX {QuoteIdentifier(sequence)} ON {table} (seq);
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = @outboxObjectId AND name = N'{Literal(laneSequence)}')
                CREATE INDEX {QuoteIdentifier(laneSequence)} ON {table} (lane, seq)
                    INCLUDE (deliver_at, claim_expires_at) WHERE status = 'pending';
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = @outboxObjectId AND name = N'{Literal(parked)}')
                CREATE INDEX {QuoteIdentifier(parked)} ON {table} (lane, seq) INCLUDE (ordering_key) WHERE status = 'parked';
            """;
    }

    // Without a cache, SQL Server flushes its log for every generated value. The cache belongs to the server, not to a
    // session, so values stay in allocation order. A crash skips the unused cached values and never reuses them.
    private static string CreateSequenceScript(string sequence)
    {
        return $"""
            IF OBJECT_ID(N'{Literal(sequence)}', N'SO') IS NULL
                CREATE SEQUENCE {sequence} AS bigint START WITH 1 INCREMENT BY 1 CACHE 1000;
            ELSE IF EXISTS (SELECT 1 FROM sys.sequences WHERE object_id = OBJECT_ID(N'{Literal(sequence)}', N'SO') AND is_cached = 0)
                ALTER SEQUENCE {sequence} CACHE 1000;
            """;
    }

    private static string CreateLeaseScript(SqlServerOutboxOptions options)
    {
        var leases = OrderedLeaseTable(options);
        return $"""
            IF OBJECT_ID(N'{Literal(leases)}', N'U') IS NULL
                CREATE TABLE {leases} (
                    name varchar(100) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
                    owner varchar(100) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    expires_at datetimeoffset(7) NOT NULL
                );
            """;
    }

    internal static string Sequence(SqlServerOutboxOptions options)
    {
        return QuoteIdentifier(options.Schema ?? "dbo") + "." + QuoteIdentifier(options.TablePrefix + "outbox_sequence");
    }

    internal static string OrderedLeaseTable(SqlServerOutboxOptions options)
    {
        return QuoteIdentifier(options.Schema ?? "dbo") + "." + QuoteIdentifier(options.TablePrefix + "ordered_leases");
    }

    internal static string LeaseTable(SqlServerOutboxOptions options)
    {
        return QuoteIdentifier(options.Schema ?? "dbo") + "." + QuoteIdentifier(options.TablePrefix + "leases");
    }

    internal static string InboxTable(SqlServerOutboxOptions options)
    {
        return QuoteIdentifier(options.Schema ?? "dbo") + "." + QuoteIdentifier(options.TablePrefix + "inbox");
    }

    internal static string Table(SqlServerOutboxOptions options)
    {
        ArgumentNullException.ThrowIfNull(options.TablePrefix);
        return QuoteIdentifier(options.Schema ?? "dbo") + "." + QuoteIdentifier(options.TablePrefix + "outbox");
    }

    internal static void ValidateIdentifiers(string? schema, string tablePrefix)
    {
        ValidateIdentifier(schema ?? "dbo", 0);
        ArgumentNullException.ThrowIfNull(tablePrefix);
        // Longest suffix in the schema, measured in ASCII bytes or UTF-16 code units.
        ValidateIdentifier(tablePrefix, "outbox_lane_seq_idx".Length);
    }

    private static void ValidateIdentifier(string identifier, int suffixLength)
    {
        if ((identifier.Length == 0 && suffixLength == 0) || identifier.Contains('\0') || identifier.Length > 128 - suffixLength)
        {
            throw new ArgumentException("SQL Server identifiers must be nonempty, contain no NUL, and fit in 128 UTF-16 code units.", nameof(identifier));
        }
    }

    internal static string QuoteIdentifier(string identifier)
    {
        ValidateIdentifier(identifier, 0);
        return "[" + identifier.Replace("]", "]]", StringComparison.Ordinal) + "]";
    }

    private static string Literal(string value)
    {
        return value.Replace("'", "''", StringComparison.Ordinal);
    }
}
