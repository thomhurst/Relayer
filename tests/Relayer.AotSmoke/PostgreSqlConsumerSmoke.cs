using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Relayer.Outbox.PostgreSql;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer;

internal static class PostgreSqlConsumerSmoke
{
    /// <summary>Always composes the consumer. A deployed database also runs a delivery and its duplicate.</summary>
    internal static async Task RunAsync(NpgsqlDataSource source, bool databaseAvailable)
    {
        var services = new ServiceCollection().AddLogging().AddRelayerPostgreSqlOutbox(new PostgreSqlOutboxOptions());
        services.AddRelayer(static _ =>
        {
        });
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<IMessageSerializer>(),
            static (_, error, _) => ValueTask.FromException(error)).PostgreSql(source, "postgres-smoke", inbox: true);
        Console.WriteLine("PostgreSQL consumer composition passed under Native AOT.");

        if (!databaseAvailable)
        {
            return;
        }

        var consumer = new PostgreSqlConsumer(source, "postgres-smoke", true, System.Data.IsolationLevel.Unspecified,
            provider.GetRequiredService<RelayerInstrumentation>());
        var messageId = Guid.CreateVersion7().ToString("D");
        var calls = 0;

        for (var delivery = 0; delivery < 2; delivery++)
        {
            await using var scope = provider.CreateAsyncScope();
            await consumer.InvokeAsync(new Context(scope.ServiceProvider, messageId), async context =>
            {
                calls++;
                var transaction = context.Services.GetRequiredService<PostgreSqlOutbox>().CurrentTransaction!;
                await using var command = transaction.Connection!.CreateCommand();
                command.CommandText = "SELECT 1";
                await command.ExecuteScalarAsync();
            });
        }

        if (calls != 1)
        {
            throw new InvalidOperationException("The PostgreSQL consumer inbox failed under Native AOT.");
        }

        Console.WriteLine("Real PostgreSQL consumer delivery and duplicate passed under Native AOT.");
    }

    private sealed class Context(IServiceProvider services, string messageId) : MessageContext
    {
        public override string MessageId => messageId;

        public override MessageType MessageType => new("smoke", 1);

        public override MessageHeaders Headers => MessageHeaders.Empty;

        public override int Attempt => 1;

        public override IServiceProvider Services => services;

        public override MessageFeatures Features
        {
            get;
        } = new();

        public override CancellationToken CancellationToken => default;
    }
}
