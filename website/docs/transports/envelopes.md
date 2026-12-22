---
title: Envelopes and headers
description: "The CloudEvents envelope Relayer writes, and how transports map header reads and writes to native messages."
---

The core owns the CloudEvents envelope. A transport maps individual header reads and writes to its native message; it does not copy the incoming header collection into a dictionary. Kafka, Service Bus sending and Google Pub/Sub use these primitives in their native adapters.

Configure the envelope once per route. Capture metadata once per logical message, then preserve it across retries, outbox dispatches, scheduled copies and dead-letter copies:

```csharp
using Relayer.Transports;
var names = new HeaderNames(); // ce_ binding, for example Kafka
var envelope = new MessageEnvelope(
    new MessageType("billing.charge-card", 2), "/billing", names);

// Per logical message; pass the creation span's context explicitly.
var metadata = MessageEnvelopeMetadata.Create(creationContext);
envelope.Write<NativeOutgoing, NativeHeaderWriter>(nativeMessage, metadata);
```

`MessageEnvelopeMetadata.Create` generates a UUIDv7 with `Guid.CreateVersion7()` and captures UTC time. The writer emits `ce_id`, `ce_type` (`billing.charge-card;v=2`), `ce_source`, `ce_time` (UTC round-trip format) and `ce_specversion` (`1.0`). `traceparent` and optional `tracestate` carry the supplied creation context, even when an unrelated dispatch activity is current. Without a valid creation context, the writer removes stale trace headers instead of propagating another message's context. With a context but no trace state, it removes stale `tracestate`.

Use `new HeaderNames("cloudEvents:")` for the AMQP attribute prefix and `new HeaderNames("ce-")` for [Google Pub/Sub](google-pubsub.md). Transports use the names for their protocol binding and implement the native property types where required. The Kafka and AMQP binary mappings are defined by the [Kafka binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md) and [AMQP binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md). Relayer carries W3C creation context in the unprefixed native `traceparent`/`tracestate` headers described in design §8.2.

A transport's reader is a struct implementing `IMessageHeaderReader<TIncoming>` with a static `TryGetHeader` method. Return `new WireString(nativeString)` or `new WireString(nativeUtf8Memory)` without decoding. Its writer implements `IMessageHeaderWriter<TOutgoing>` with static `SetHeader` and `RemoveHeader` methods. Set replaces an existing header; it must consume or copy the supplied character span before returning. UTF-8 transports encode directly into native storage. String-based clients create their required native strings at this boundary. Core formatting uses stack storage and creates no intermediate strings.

```csharp
using Relayer.Transports;
var headers = new MessageHeaders<NativeIncoming, NativeHeaderReader>(incoming, names);
var wireType = headers.GetMessageType();
if (headers.TryGetValue("tenant", out var tenant))
{
    // Access native text/memory, or decode only when needed.
    var text = tenant.ToString();
}
```

Constructing a `MessageHeaders` view reads nothing and allocates nothing. Each lookup reads only the requested native header. `WireString.Text` and `WireString.Utf8` expose the original storage; `TryFormat` copies or decodes into caller-owned character storage. `ToString()` returns the original UTF-16 string, or decodes UTF-8 on demand. Do not retain the view or its memory beyond the native message's lifetime. A binding that reuses receive buffers must keep those buffers alive while handlers use them.

## Existing JSON producers

For a topic containing only `{"orderId":"123"}`, declare the contract once and select it explicitly on that consumer. In a project with Relayer.Kafka and the Relayer generator, put these declarations after the top-level registration code.

```csharp
[Message("orders.placed")]
public sealed record Placed(string OrderId);

public sealed class Billing : IHandler<Placed>
{
    public ValueTask HandleAsync(Placed message, MessageContext context, CancellationToken token)
    {
        Console.WriteLine(message.OrderId);
        return default;
    }
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(Placed))]
internal partial class OrdersJson : JsonSerializerContext;
```

Register the consumer on a generic host. Create `legacy-orders` and `legacy-orders.dead-letter` first. No type or ID header is required for this handler.

```csharp
using System.Text.Json.Serialization;
using Dekaf.Consumer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer;
using Relayer.Kafka;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddRelayer(r =>
{
    r.AddMessageTypesFromThisAssembly();
    r.UseJsonSerializer(OrdersJson.Default);
    r.Kafka("events", kafka =>
    {
        kafka.Options.Configure(o =>
        {
            o.BootstrapServers.Add("localhost:9092");
            o.ConfigureConsumer = native => native.WithAutoOffsetReset(AutoOffsetReset.Earliest);
        });
        kafka.Consume("legacy-orders", consumer =>
        {
            consumer.Options.Group = "billing-shadow";
            consumer.Raw<Placed>();
            consumer.Handler<Billing>();
        });
    });
});
await builder.Build().RunAsync();
```

For a mixed topic replace the fixed mapping with one entry per exact value of the same header. The [runnable native producer and consumer](https://github.com/thomhurst/Relayer/tree/main/samples/KafkaRawJson) adds `PlacedV2` with `[Message("orders.placed", Version = 2)]`, registers its JSON metadata and implements both handler interfaces on Billing. The sample uses topic `legacy-orders` and group `billing-shadow` by default. To run it in isolation, set `KAFKA_RAW_TOPIC` for both processes and `KAFKA_RAW_GROUP` for the consumer. Create the topic and its `.dead-letter` topic first.

```csharp
consumer.Raw<Placed>("kind", "placed");
consumer.Raw<PlacedV2>("kind", "placed-v2");
consumer.Handler<Billing>();
```

The chosen contract supplies the stable name and version. Relayer uses the existing serializer and generated dispatch. Kafka reads the first matching header. A missing or unknown value never falls back to `ce_type`. It enters the permanent failure policy, as does malformed JSON. Kafka waits for the dead-letter copy before advancing past the failed record. Consumers without `Raw` still require the usual type and ID headers.

Raw mode preserves the native headers. Read a custom correlation value with `context.Headers.TryGetValue("correlation", out var correlation)`. Inspect the original record with `context.Kafka().ConsumeResult` inside the handler. Leave W3C `traceparent` and `tracestate` intact for [Kafka tracing](kafka.md). A custom correlation header remains application data.

Relayer never generates an incoming ID. Reading `context.MessageId` without one throws `MessageEnvelopeException`. An inbox requires the binding's ID header (`ce_id` on Kafka) and the store's ID format. Missing IDs fail before the handler runs. For ID-less records, leave the inbox off and make effects idempotent using a stable business event key. A correlation ID can cover several events.

Both mappings apply to single-message consumers on Kafka, RabbitMQ, Azure Service Bus, Amazon SQS, NATS JetStream, Google Pub/Sub, in-memory and PostgreSQL local queues. Header mapping uses the binding's readable native values, such as SQS string message attributes or Service Bus application properties. Payloads must still match the configured serializer and transport framing. Batch handlers do not support raw mappings.

### Move one group at a time

Run the sample's read-only shadow group beside the existing consumer. Compare orders, offsets and failures without repeating business effects. Stop and drain the old billing consumer, then switch the replacement to its original group ID to resume committed offsets. Check the group's offsets before enabling writes. The sample's earliest reset replays retained data when no offset exists. Leave other groups and producers unchanged. To roll back, drain the replacement before restarting the old consumer on that group.

## Send without an envelope

To send to a consumer that does not expect CloudEvents headers, set `SendRouteOptions.EnvelopeMode` to `MessageEnvelopeMode.Raw` on the route:

```csharp
using Relayer;

kafka.Send<OrderPlaced>("legacy-orders", route => route.SendOptions = new SendRouteOptions
{
    EnvelopeMode = MessageEnvelopeMode.Raw
});

// Add any headers the consumer needs on each send:
await sender.SendAsync(new OrderPlaced("123"),
    options => options.Headers["kind"] = "placed", cancellationToken);
```

The body is serialized as usual. Relayer writes no CloudEvents headers, so the message carries no Relayer ID, type, source or time. A raw route still sends:

- `content-type`, from the serializer. The transport maps it to its native property where it has one. Tombstones have no content type.
- Every header in `SendOptions.Headers`. Unlike a CloudEvents route, a raw route also accepts names such as `ce_type` and `traceparent` here.
- `relayer.tenant_id`, when the scope has a [tenant](../guides/multi-tenancy.md).

Relayer does not add `traceparent` or `tracestate` to a direct send outside a handler, or to a message sent through the outbox. To continue a trace, set `traceparent`, and `tracestate` if you have one, in `SendOptions.Headers`; Relayer sends them unchanged and links its send span to that context. There is one exception: when a [handler buffers a direct send](../guides/sending.md#what-has-completed-when-i-await-a-send) and tracing is active, the later flush adds trace headers if the message has no `traceparent`.

[Request and reply](../guides/request-response.md) routes require CloudEvents, because the headers carry the reply address and correlation ID. Startup rejects a raw request route, and a raw reply route declared by the requester. In a separate responder, `ReplyAsync` throws. [Service Bus route callbacks](service-bus.md#sessions-scheduling-and-native-callbacks) and [PostgreSQL local queues](postgresql-local.md) also reject raw routes at startup.

A Relayer consumer needs a [raw mapping](#existing-json-producers) to read these messages.

## Low-level raw binding

For a legacy producer, raw mode leaves the native payload and headers untouched. Map the stable wire type explicitly, for example from a topic:

```csharp
var wireType = headers.GetMessageType(
    MessageEnvelopeMode.Raw, new WireString(typeMappedFromTopic));
```

Raw type resolution does not inspect `ce_type`, even when that header exists. A missing mapping throws an actionable error. In a transport adapter, a `MessageEnvelope` constructed with `MessageEnvelopeMode.Raw` writes nothing: `Write` leaves every header unchanged, including trace headers. Applications [configure the send route](#send-without-an-envelope) instead. Payload serialization remains separate from envelope handling.
