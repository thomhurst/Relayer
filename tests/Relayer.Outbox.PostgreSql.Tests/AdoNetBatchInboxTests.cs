namespace Relayer.Outbox.PostgreSql.Tests;

[InheritsTests]
public class AdoNetBatchInboxTests : BatchInboxContractTests
{
    protected override async Task<BatchInboxFixture> CreateFixtureAsync()
    {
        return await PostgreSqlBatchInboxFixture.StartAsync();
    }

    protected override BatchInboxFixture CreateUnusedFixture()
    {
        return new PostgreSqlBatchInboxFixture("Host=unused", server: null);
    }
}
