using Microsoft.Extensions.DependencyInjection;

namespace Relayer.Outbox.SqlServer.Tests;

public sealed class SqlServerOutboxSchemaTests
{
    [Test]
    public async Task Read_tasks_are_shared_within_a_provider_and_bounded_to_native_chunks()
    {
        using var provider = new ServiceCollection().AddRelayerSqlServerOutbox().BuildServiceProvider();
        using var scope = provider.CreateScope();
        var reads = provider.GetRequiredService<SqlServerOutboxBatch.CompletedReads>();
        var other = scope.ServiceProvider.GetRequiredService<SqlServerOutboxBatch.CompletedReads>();
        await Assert.That(ReferenceEquals(reads.Get(4096), other.Get(4096))).IsTrue();
        await Assert.That(await reads.Get(4097)).IsEqualTo(4097);
        await Assert.That(ReferenceEquals(reads.Get(4097), other.Get(4097))).IsFalse();
    }

    [Test]
    public async Task Validation_includes_the_longest_generated_index_name()
    {
        var limit = new SqlServerOutboxOptions { TablePrefix = new string('x', 109) };
        SqlServerOutbox.ValidateOptions(limit);
        await Assert.That(() => SqlServerOutbox.ValidateOptions(new() { TablePrefix = new string('x', 110) })).Throws<ArgumentException>();
    }

    [Test]
    public async Task Invalid_identifiers_fail_before_database_access()
    {
        foreach (var schema in new[] { "", "bad\0name", new string('x', 129) })
        {
            await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(SqlServerOutboxSchema.CreateScript(new() { Schema = schema })));
        }

        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(SqlServerOutboxSchema.CreateScript(new() { TablePrefix = new string('x', 128) })));
        await Assert.ThrowsAsync<ArgumentNullException>(() => Task.FromResult(SqlServerOutboxSchema.CreateScript(new() { TablePrefix = null! })));
    }

    [Test]
    public async Task Registration_rejects_invalid_native_configuration_and_names()
    {
        var services = new ServiceCollection();
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(services.AddRelayerSqlServerOutboxStore("orders", "NotANativeKeyword=value")));
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(services.AddRelayerSqlServerOutboxStore(" ", "Server=localhost")));
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(services.AddRelayerSqlServerOutboxStore("orders", "Server=localhost", new() { Schema = "" })));
    }
}
