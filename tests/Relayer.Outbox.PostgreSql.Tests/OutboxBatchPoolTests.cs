namespace Relayer.Outbox.PostgreSql.Tests;

public class OutboxBatchPoolTests
{
    [Test]
    public async Task Insert_sql_is_reused_until_the_store_names_change()
    {
        var pool = new PostgreSqlOutboxBatchPool();
        var first = pool.GetInsertSql("first", "a_");

        await Assert.That(pool.GetInsertSql("first", "a_")).IsSameReferenceAs(first);
        await Assert.That(first).Contains("INSERT INTO \"first\".\"a_outbox\"");
        await Assert.That(pool.GetInsertSql("second", "a_")).Contains("INSERT INTO \"second\".\"a_outbox\"");
        await Assert.That(pool.GetInsertSql("second", "b_")).Contains("INSERT INTO \"second\".\"b_outbox\"");
        await Assert.That(pool.GetInsertSql(null, "b_")).Contains("INSERT INTO \"public\".\"b_outbox\"");
    }

    [Test]
    public async Task Concurrent_renters_never_share_a_batch()
    {
        var pool = new PostgreSqlOutboxBatchPool();
        var first = pool.Rent();
        var second = pool.Rent();
        await Assert.That(second).IsNotSameReferenceAs(first);

        pool.Return(first);
        await Assert.That(pool.Rent()).IsSameReferenceAs(first);
        await Assert.That(pool.Rent()).IsNotSameReferenceAs(first);
    }
}
