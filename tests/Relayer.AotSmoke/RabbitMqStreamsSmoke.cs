using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.AMQP;
using Relayer;
using Relayer.RabbitMQ.Streams;
using Relayer.Transports;

internal static class RabbitMqStreamsSmoke
{
    internal static async Task RunAsync()
    {
        var services = new ServiceCollection();
        services.AddRelayer(builder => builder.RabbitMQStreams("streams-smoke", streams =>
        {
            streams.Options.Configure(options =>
            {
                options.Configuration = new StreamSystemConfig { ClientProvidedName = "relayer-aot" };
                options.Streams.Add(new("orders")
                {
                    Configuration = new("orders")
                });
                options.SuperStreams.Add(new("events")
                {
                    Configuration = new PartitionsSuperStreamSpec("events"),
                });
            });
            streams.Send<RabbitMqStreamsSmokeMessage>("orders");
            streams.Consume("orders", consumer =>
            {
                consumer.Options.Reference = "smoke";
                consumer.Handler<RabbitMqStreamsSmokeHandler>();
            });
        }));
        await using var provider = services.BuildServiceProvider();
        var transport = provider.GetRequiredService<ITransport>();

        if ((await transport.ApplyTopologyAsync(TopologyMode.None, default)).Differences.Count != 0)
        {
            throw new InvalidOperationException("RabbitMQ Streams no-connect registration failed under Native AOT.");
        }

        var message = new Message(new byte[] { 1, 2, 3 })
        {
            ApplicationProperties = new ApplicationProperties { ["cloudEvents:type"] = "aot.smoke;v=1" },
        };

        if (message.Write(new byte[message.Size]) != message.Size)
        {
            throw new InvalidOperationException("Native stream message serialization failed under Native AOT.");
        }

        var delivery = new RabbitMqStreamDelivery("orders", null!, default, message);

        if (RabbitMqStreamBinding.GetBody(delivery).Length != 3 ||
            !RabbitMqStreamBinding.TryGetHeader(delivery, "cloudEvents:type", out var type) || type.ToString() != "aot.smoke;v=1")
        {
            throw new InvalidOperationException("RabbitMQ Streams receive binding failed under Native AOT.");
        }

        try
        {
            await transport.SendAsync(new("orders", new byte[] { 1 }), default);
            throw new InvalidOperationException("A RabbitMQ Streams send succeeded before the transport started.");
        }
        catch (InvalidOperationException error) when (error.Message.Contains("Start the RabbitMQ Streams transport", StringComparison.Ordinal))
        {
        }

        // Consumers need these codecs to read compressed batches. The client creates them by reflection.
        foreach (var compression in new[] { CompressionType.None, CompressionType.Gzip })
        {
            if (StreamCompressionCodecs.GetCompressionCodec(compression).CompressionType != compression)
            {
                throw new InvalidOperationException($"The native {compression} codec failed under Native AOT.");
            }
        }

        Console.WriteLine("RabbitMQ Streams registration, send and receive binding, and native message serialization passed under Native AOT.");
    }
}

[Message("streams.aot-smoke")]
internal sealed record RabbitMqStreamsSmokeMessage;

internal sealed class RabbitMqStreamsSmokeHandler : IHandler<RabbitMqStreamsSmokeMessage>
{
    public ValueTask HandleAsync(RabbitMqStreamsSmokeMessage message, Relayer.MessageContext context, CancellationToken cancellationToken)
    {
        return ValueTask.CompletedTask;
    }
}
