namespace Relayer.Outbox.MySql;

internal static class MySqlDeadSql
{
    // Run in the transaction that exhausts the row. REPLACE refreshes the copy left by a repaired row that fails again.
    internal static string Copy(string table, string dead, string exhausted)
    {
        return $"""
            REPLACE INTO {dead} (id,lane,ordering_key,transport,destination,message_type,headers,body,created_at,deliver_at,attempts,last_error,tenant_id,failed_at)
            SELECT id,lane,ordering_key,transport,destination,message_type,headers,body,created_at,deliver_at,attempts,last_error,tenant_id,UTC_TIMESTAMP(6)
            FROM {table} WHERE id=@id AND {exhausted}
            """;
    }
}
