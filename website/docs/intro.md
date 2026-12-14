---
title: What is Relayer?
description: "Relayer wraps the native .NET client for your message broker and adds resiliency, outbox/inbox, telemetry, serialization, topology and testing around it."
slug: /intro
---

Start with one .NET consumer. Keep your producer, broker and HTTP endpoints. The handler can call the same application service or send a command through your existing mediator. Keep your database schema and transaction code until you need durable messaging.

Relayer uses the native client for I/O, ordering and settlement. It adds [failure handling](guides/failure-handling.md), [tracing](guides/telemetry.md) and source-generated dispatch. Check [transport support](transports/index.md) for your broker.

:::caution[Before 1.0]

[NuGet packages](https://www.nuget.org/packages/Relayer) can still change. The [proposed 1.0 compatibility checklist](contributing/releases.md#proposed-10-compatibility-checklist) excludes **preview** features such as sagas, PostgreSQL durable local transport, change capture and tenant catalog dispatch. The [roadmap](roadmap.md) describes `main`, which can be ahead of NuGet.

:::

## Try one Kafka consumer

Suppose an order service already writes JSON with CloudEvents headers to Kafka. Add a read-only audit consumer in a separate group. It gets its own offsets, so it can replay retained orders without taking partitions from billing. Keep side effects disabled during comparison.

**Plain JSON without CloudEvents?** On `main`, [map existing JSON producers](transports/envelopes.md#existing-json-producers) with `consumer.Raw<OrderPlaced>()` or a type header. That option is unavailable in 0.3.1. Check the ID requirements before enabling an inbox.

The following two programs use .NET 10 with implicit usings and Apache Kafka 4.1.0 on `localhost:9092`. Create `orders` and `orders.dead-letter` first. Use a test topic with no other message types.

### Native producer

In a console app with [Dekaf 1.31.0](https://www.nuget.org/packages/Dekaf/1.31.0), send one order. Reuse the same event ID if you retry this publication.

```csharp
using Dekaf;
using Dekaf.Serialization;

await using var producer = await new ProducerBuilder<byte[], byte[]>()
    .WithBootstrapServers("localhost:9092").BuildAsync();
var headers = new Headers()
    .Add("ce_id", Guid.NewGuid().ToString())
    .Add("ce_type", "orders.placed;v=1")
    .Add("ce_source", "/orders")
    .Add("ce_specversion", "1.0")
    .Add("ce_time", DateTime.UtcNow.ToString("O"));
await producer.ForTopic("orders").ProduceAsync(
    "c-42"u8.ToArray(), """{"OrderId":"A-1001"}"""u8.ToArray(), headers, CancellationToken.None);
```

### Relayer consumer

In a separate worker with the .NET generic host, reference [Relayer 0.3.1](https://www.nuget.org/packages/Relayer/0.3.1) and [Relayer.Kafka 0.3.1](https://www.nuget.org/packages/Relayer.Kafka/0.3.1). Replace the worker's `Program.cs` with this code.

```csharp
using Dekaf.Consumer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer;
using Relayer.Kafka;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.Kafka("events", kafka =>
    {
        kafka.Options.Configure(options =>
        {
            options.BootstrapServers.Add("localhost:9092");
            options.ConfigureConsumer = native => native.WithAutoOffsetReset(AutoOffsetReset.Earliest);
        });
        kafka.Consume("orders", consumer =>
        {
            consumer.Options.Group = "orders-audit";
            consumer.Failures(new FailureOptions
            {
                RetryDelays = [TimeSpan.FromMilliseconds(100)],
                DeadLetterEndpoint = "orders.dead-letter"
            });
            consumer.Handler<AuditOrder>();
        });
    });
});
await builder.Build().RunAsync();

[Message("orders.placed", Version = 1)]
public sealed record OrderPlaced(string OrderId);

public sealed class AuditOrder : IHandler<OrderPlaced>
{
    public ValueTask HandleAsync(OrderPlaced message, MessageContext context, CancellationToken token)
    {
        var record = context.Kafka().ConsumeResult;
        Console.WriteLine($"{message.OrderId} at {record.Partition}/{record.Offset}");
        return ValueTask.CompletedTask;
    }
}
```

Look for `A-1001` and its partition and offset. Dekaf's `Earliest` applies when the group has no valid committed offset. Read the native record only during the handler. Relayer retries a retryable failure once after 100 ms. If retries run out, the [Kafka consumer](transports/kafka.md) waits for a durable dead-letter copy before marking the record processed.

Subscribe your OpenTelemetry tracer to the `Relayer` activity source. This producer sends no trace context, so expect a new trace. To connect the two sides, propagate W3C `traceparent` and optional `tracestate` in the [native headers](transports/envelopes.md).

## When to add durability

Direct `ISender` calls inside a handler are buffered until the attempt succeeds and discarded on failure. A crash can still separate a database commit from a send. When both must survive together, enlist an [outbox](guides/outbox.md) in the same transaction. For duplicate deliveries, commit an inbox receipt with the business change. Give external HTTP calls an idempotency key. See [what survives retries, outages and crashes](guides/reliability.md).

## Which tool fits?

| If you need… | Consider |
| --- | --- |
| Direct control of polling and commits, with your own failure policy | The [native SDK](https://github.com/thomhurst/Dekaf) |
| Shared retries and tracing around a broker consumer while keeping your application framework | Relayer |
| HTTP endpoints and message handlers in one framework | [Wolverine](https://wolverinefx.net/guide/http/) |
| A command processor with decorator pipelines for local and distributed work | [Brighter](https://brightercommand.gitbook.io/paramore-brighter-documentation) |
| Saga state machines for long-running workflows | [MassTransit](https://masstransit.massient.com/concepts/saga-state-machines) · [Migration guide](migration/masstransit.md) |
| A service bus with handler-based dispatch and subscriptions | [Rebus](https://github.com/rebus-org/Rebus/wiki) · [Migration guide](migration/rebus.md) |
| Transactional publication with named topics and subscriptions | [CAP](https://cap.dotnetcore.xyz/user-guide/en/cap/transactions/) · [Migration guide](migration/cap.md) |

## Principles

1. **Wrap, don't replace.** Each transport uses the native client for its broker. Relayer never emulates a feature the broker already has.
2. **No lowest common denominator.** Portable concerns such as retries, the outbox and tracing work the same everywhere. Transport-specific features are typed extensions, such as `context.Kafka()`, rather than a generic option.
3. **Explicit over magic.** No assembly scanning and no runtime code generation. Every handler, route and piece of topology is declared in code, or generated by a source generator you can read.
4. **Correct by default.** At-least-once delivery, poison messages dead-lettered instead of crashing or stalling a consumer, and settlement only after the work is durable.
5. **Native AOT and trimming from day one.** No reflection on the hot path.
6. **Performance targets.** We aim for at most 5% throughput overhead on receive and direct send with default JSON and no outbox, and zero steady-state allocations in Relayer’s pipeline. See [benchmark scope](transports/kafka.md#performance-validation) for measured cases and limitations.
7. **Observable by default.** OpenTelemetry messaging conventions, built into the core.
8. **Few dependencies.** The core depends only on `Microsoft.Extensions.*` abstractions and the BCL.

## Where to go next

- [Getting started](getting-started.md) walks through a message, a handler and a route.
- [Core model](concepts/core-model.md) explains transports, endpoints, routes, consumers and the message context.
- [Writing a transport](transports/authoring.md) is for people building a transport package.
- The [design document](https://github.com/thomhurst/Relayer/blob/main/docs/design.md) and [decision record](https://github.com/thomhurst/Relayer/blob/main/docs/decisions.md) explain how Relayer works and why.
