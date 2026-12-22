namespace Relayer.Outbox.SqlServer;

internal static class SqlServerDispatchSql
{
    // Only a row that this statement deletes is recorded, so a worker that lost its claim records nothing.
    internal static string Complete(SqlServerOutboxOptions options, string fenced, string now)
    {
        var output = options.RetainSentMessages
            ? $" OUTPUT deleted.id, deleted.destination, {now} INTO {SqlServerOutboxSchema.SentTable(options)} (id, destination, sent_at)" : "";
        return $"DELETE FROM {SqlServerOutboxSchema.Table(options)}{output} WHERE {fenced}";
    }

    // The broker did not accept a discarded message, so sent history must not record it.
    internal static string Discard(string table, string fenced)
    {
        return $"DELETE FROM {table} WHERE {fenced}; SELECT CAST(@@ROWCOUNT AS bit)";
    }

    // Native clients own retries within a send. Persist the next eligible time after they fail,
    // using the existing claim fence and due-time barrier rather than an in-process retry loop.
    // Guard POWER itself: SQL may evaluate it before selecting the outer CASE branch.
    internal static string Retry(string table, string fenced, string now)
    {
        return $"""
        UPDATE {table} SET attempts = CASE WHEN attempts < 30 THEN attempts + 1 ELSE 30 END,
            last_error = @error,
            deliver_at = DATEADD(second, CASE WHEN attempts >= 9 THEN 300 ELSE POWER(2, CASE WHEN attempts >= 9 THEN 0 ELSE attempts END) END, {now}),
            claim_token = NULL, claim_expires_at = NULL
        WHERE {fenced};
        SELECT CAST(@@ROWCOUNT AS bit);
        """;
    }

    // Records a failed attempt. At @maxAttempts, copies the row to dead storage in the same transaction, then
    // removes an unordered row or parks an ordered row at its original sequence.
    internal static string Failure(string table, string dead, string fenced)
    {
        return $"""
        SET XACT_ABORT ON;
        DECLARE @own bit = CASE WHEN @@TRANCOUNT = 0 THEN 1 ELSE 0 END;
        IF @own = 1 BEGIN TRANSACTION;
        DECLARE @changed int, @removed int = 0;
        DECLARE @snapshot TABLE (
            id binary(16) NOT NULL, lane int NULL, ordering_key nvarchar(max) NULL,
            transport nvarchar(max) NOT NULL, destination nvarchar(max) NOT NULL,
            message_type nvarchar(max) NOT NULL, headers varbinary(max) NOT NULL, body varbinary(max) NOT NULL,
            created_at datetimeoffset(7) NOT NULL, deliver_at datetimeoffset(7) NULL,
            attempts int NOT NULL, last_error nvarchar(max) NULL, tenant_id nvarchar(max) NULL,
            failed_at datetimeoffset(7) NOT NULL
        );
        UPDATE {table} SET attempts = attempts + 1, last_error = @error,
            status = CASE WHEN lane IS NOT NULL THEN 'parked' ELSE status END,
            claim_token = NULL, claim_expires_at = NULL
        OUTPUT inserted.id, inserted.lane, inserted.ordering_key, inserted.transport, inserted.destination,
            inserted.message_type, inserted.headers, inserted.body, inserted.created_at, inserted.deliver_at,
            inserted.attempts, inserted.last_error, inserted.tenant_id, SYSUTCDATETIME()
        INTO @snapshot (id, lane, ordering_key, transport, destination, message_type, headers, body,
            created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
        WHERE {fenced} AND attempts + 1 >= @maxAttempts;
        SET @changed = @@ROWCOUNT;
        IF @changed = 1
        BEGIN
            -- A repaired row can still have a dead snapshot under the same ID.
            MERGE {dead} WITH (HOLDLOCK) AS dead
            USING @snapshot AS snapshot ON dead.id = snapshot.id
            WHEN MATCHED THEN UPDATE SET lane = snapshot.lane, ordering_key = snapshot.ordering_key,
                transport = snapshot.transport, destination = snapshot.destination, message_type = snapshot.message_type,
                headers = snapshot.headers, body = snapshot.body, created_at = snapshot.created_at,
                deliver_at = snapshot.deliver_at, attempts = snapshot.attempts, last_error = snapshot.last_error,
                tenant_id = snapshot.tenant_id, failed_at = snapshot.failed_at
            WHEN NOT MATCHED THEN
                INSERT (id, lane, ordering_key, transport, destination, message_type, headers, body,
                    created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
                VALUES (snapshot.id, snapshot.lane, snapshot.ordering_key, snapshot.transport, snapshot.destination,
                    snapshot.message_type, snapshot.headers, snapshot.body, snapshot.created_at, snapshot.deliver_at,
                    snapshot.attempts, snapshot.last_error, snapshot.tenant_id, snapshot.failed_at);

            DELETE FROM {table} WHERE id = @id AND lane IS NULL;
            SET @removed = @@ROWCOUNT;
        END
        ELSE
        BEGIN
            UPDATE {table} SET attempts = attempts + 1, last_error = @error,
                claim_token = NULL, claim_expires_at = NULL WHERE {fenced};
            SET @changed = @@ROWCOUNT;
        END;
        IF @own = 1 COMMIT;
        SELECT CAST(@changed AS bit);
        """;
    }
}
