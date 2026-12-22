using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.InMemory;

namespace Relayer.Tests;

public class ConsumerDeclarationTests
{
    [Test]
    [Arguments("raw batch", "Raw mapping requires a single-message handler")]
    [Arguments("tombstone batch", "cannot handle tombstones in batches")]
    [Arguments("batch accepts another type", "but its batch handler handles")]
    [Arguments("batch accepts its own name", "Accept each incoming identity once")]
    [Arguments("raw type without a handler", "Add a handler for raw message")]
    public async Task Hosted_startup_rejects_an_unsupported_consumer_declaration(string mistake, string message)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.InMemory("local", local => local.Consume("parcels", consumer =>
            {
                switch (mistake)
                {
                    case "raw batch":
                        consumer.Handler<ParcelBatchHandler>().Batch(5, TimeSpan.FromSeconds(1)).Raw<ParcelSent>();
                        break;
                    case "tombstone batch":
                        consumer.Handler<ParcelTombstoneBatchHandler>().Batch(5, TimeSpan.FromSeconds(1));
                        break;
                    case "batch accepts another type":
                        consumer.Handler<ParcelBatchHandler>().Batch(5, TimeSpan.FromSeconds(1)).Accepts<ParcelLost>("parcel.missing");
                        break;
                    case "batch accepts its own name":
                        consumer.Handler<ParcelBatchHandler>().Batch(5, TimeSpan.FromSeconds(1)).Accepts<ParcelSent>("parcel.sent");
                        break;
                    case "raw type without a handler":
                        consumer.Handler<ParcelHandler>().Raw<ParcelLost>();
                        break;
                    default:
                        throw new ArgumentOutOfRangeException(nameof(mistake), mistake, null);
                }
            }));
        });
        using IHost host = builder.Build();

        await Assert.That(() => host.StartAsync()).ThrowsExactly<InvalidOperationException>().WithMessageContaining(message);
    }

    [Message("parcel.sent")]
    public sealed record ParcelSent(string Id);

    [Message("parcel.lost")]
    public sealed record ParcelLost(string Id);

    public sealed class ParcelHandler : IHandler<ParcelSent>
    {
        public ValueTask HandleAsync(ParcelSent message, MessageContext context, CancellationToken cancellationToken)
        {
            return default;
        }
    }

    public sealed class ParcelBatchHandler : IBatchHandler<ParcelSent>
    {
        public ValueTask<BatchResult> HandleAsync(Batch<ParcelSent> batch, CancellationToken cancellationToken)
        {
            return new(BatchResult.Success);
        }
    }

    public sealed class ParcelTombstoneBatchHandler : IBatchHandler<Tombstone<ParcelSent>>
    {
        public ValueTask<BatchResult> HandleAsync(Batch<Tombstone<ParcelSent>> batch, CancellationToken cancellationToken)
        {
            return new(BatchResult.Success);
        }
    }
}
