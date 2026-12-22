using System.Buffers;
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
        services.AddSingleton<CountHandler>();
        services.AddRelayer(static relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AddTransport<object, object>("postgres-batch", static transport =>
                    transport.Consume("counts", static consumer => consumer.Handler<CountHandler>().Batch(4, TimeSpan.Zero)));
        });
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        Builder().PostgreSql(source, "postgres-smoke", inbox: true);
        var batch = Builder().PostgreSql(source, "postgres-batch-smoke", inbox: true).BuildBatch(
            provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<Count, CountHandler>(),
            provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0]);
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
        await RunBatchAsync(provider, batch);

        ConsumePipelineBuilder Builder()
        {
            return new(provider.GetRequiredService<IServiceScopeFactory>(),
                provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<IMessageSerializer>(),
                static (_, error, _) => ValueTask.FromException(error));
        }
    }

    private static async Task RunBatchAsync(IServiceProvider provider, ConsumePipeline batch)
    {
        var body = new ArrayBufferWriter<byte>();
        provider.GetRequiredService<IMessageSerializer>().Serialize(new Count(7), body);
        var first = Message();
        var second = Message();
        var third = Message();

        // The second batch repeats one message of the first and has one new message twice.
        foreach (var messages in new[] { new[] { first, second }, [second, third, third] })
        {
            var contexts = Array.ConvertAll(messages, message => batch.RentContext(message));
            await batch.ProcessBatchAsync(contexts);

            foreach (var context in contexts)
            {
                context.Dispose();
            }
        }

        if (provider.GetRequiredService<CountHandler>().Total != 21)
        {
            throw new InvalidOperationException("The PostgreSQL batch consumer inbox failed under Native AOT.");
        }

        Console.WriteLine("Real PostgreSQL batch delivery and duplicates passed under Native AOT.");

        ConsumeMessage Message()
        {
            return new()
            {
                MessageId = Guid.CreateVersion7().ToString("D"),
                MessageType = new("smoke.count", 1),
                Body = new(body.WrittenMemory)
            };
        }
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
