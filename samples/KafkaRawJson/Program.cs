using System.Diagnostics;
using System.Text.Json.Serialization;
using Dekaf;
using Dekaf.Consumer;
using Dekaf.Producer;
using Dekaf.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer;
using Relayer.Kafka;
using Relayer.Transports;

var topic = Environment.GetEnvironmentVariable("KAFKA_RAW_TOPIC") ?? "legacy-orders";
var bootstrap = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP") ?? "localhost:9092";

if (args is ["produce"])
{
    await using var producer = new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(bootstrap).Build();
    await producer.InitializeAsync();
    using var activity = new Activity("checkout").SetIdFormat(ActivityIdFormat.W3C).Start();

    foreach (var kind in new[] { "placed", "placed-v2" })
    {
        await producer.ProduceAsync(new()
        {
            Topic = topic,
            Value = kind == "placed" ? "{\"orderId\":\"123\"}"u8.ToArray() : "{\"orderId\":\"123\",\"currency\":\"GBP\"}"u8.ToArray(),
            Headers = new Headers().Add("kind", kind).Add("correlation", "checkout-42").Add("traceparent", activity.Id!),
        });
    }

    return;
}

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.UseJsonSerializer(OrdersJson.Default);
    relayer.Kafka("events", kafka =>
    {
        kafka.Options.Configure(options =>
        {
            options.BootstrapServers.Add(bootstrap);
            options.ConfigureConsumer = native => native.WithAutoOffsetReset(AutoOffsetReset.Earliest);
        });
        kafka.Consume(topic, consumer =>
        {
            consumer.Options.Group = Environment.GetEnvironmentVariable("KAFKA_RAW_GROUP") ?? "billing-shadow";
            consumer.Raw<Placed>("kind", "placed");
            consumer.Raw<PlacedV2>("kind", "placed-v2");
            consumer.Handler<Billing>();
        });
    });
});
await builder.Build().RunAsync();

[Message("orders.placed")]
public sealed record Placed(string OrderId);

[Message("orders.placed", Version = 2)]
public sealed record PlacedV2(string OrderId, string Currency);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(Placed))]
[JsonSerializable(typeof(PlacedV2))]
internal partial class OrdersJson : JsonSerializerContext;

public sealed class Billing : IHandler<Placed>, IHandler<PlacedV2>
{
    public ValueTask HandleAsync(Placed message, MessageContext context, CancellationToken cancellationToken)
    {
        return Observe(message.OrderId, context);
    }

    public ValueTask HandleAsync(PlacedV2 message, MessageContext context, CancellationToken cancellationToken)
    {
        return Observe($"{message.OrderId} {message.Currency}", context);
    }

    private static ValueTask Observe(string order, MessageContext context)
    {
        var record = context.Kafka().ConsumeResult;
        context.Headers.TryGetValue("correlation", out var correlation);
        context.Headers.TryGetValue("traceparent", out var parent);
        Console.WriteLine($"{context.MessageType} {order} {correlation} {parent} at {record.Partition}/{record.Offset}");
        return default;
    }
}
