---
title: Configuration
description: "Declare transports, routes and consumers, bind native options, and understand what Relayer validates at startup."
---

`AddRelayer` is the single entry point. Inside it you register message types and handlers, then declare each transport with its routes and consumers. Transport packages wrap `AddTransport` in typed extensions such as [`Kafka`](../transports/kafka.md) or [`ServiceBus`](../transports/service-bus.md) and supply their native option types. The generic core surface below also supports transport authors and adapters whose named integration has not shipped yet.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Transports;

var services = new ServiceCollection();

services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", broker =>
    {
        broker.Options.Bind(configuration.GetSection("Events"))
            .Validate(o => !string.IsNullOrWhiteSpace(o.Server), "Server is required.");

        broker.Send<OrderPlaced>("orders.placed", route => route.OrderingKey(m => m.OrderId));
        broker.Consume("orders.placed", consumer =>
        {
            consumer.Options.Group = "billing";
            consumer.Handler<OrderPlacedHandler>().Concurrency(8);
        });
    });
    relayer.TopologyMode = TopologyMode.Validate;
});

// Example option types; a transport package supplies its actual native option types.
public sealed class BrokerOptions { public string Server { get; set; } = ""; }
public sealed class RouteOptions { }
public sealed class ConsumerOptions { public string Group { get; set; } = ""; }
```

`Send<T>` declares a destination. Publishing versus sending is native routing (a topic or exchange fans out, a queue does not), not a separate API. An ordering selector derives the native partition key, session ID or message group ID. `string` and `IUtf8SpanFormattable` values such as `Guid` stay typed, so a scalar key is formatted without boxing.

`broker.SendDefaults` supplies portable `SendRouteOptions` for routes declared afterward. A route's explicit `route.SendOptions` replaces those defaults. Transport packages use this to supply their native CloudEvents header binding; Service Bus defaults to `cloudEvents:`, while generic core routes retain `ce_`. Assign defaults before declaring routes, and preserve the binding when replacing the full options object. Defaults are captured at registration and cannot be changed through a retained builder afterward.

Transport names are case-sensitive and unique across all transport kinds. Several transports can use the same option type with independent named configuration; read them through `IOptionsMonitor<BrokerOptions>.Get("events")`. Call `AddRelayer` once per service collection. A second call throws, including a call made inside the configuration callback on the same collection.

## Concurrency and batching

`Concurrency` defaults to 1. Set it on a single-message consumer to allow concurrent handler calls within the transport's supported limits.

To pass several deliveries to one handler call, use a [batch handler](handlers.md#batch-handlers) and set `Batch(maxSize, maxWait)`. [Kafka consumers](../transports/kafka.md#batch-handlers) support it with a wait of `TimeSpan.Zero`. [Amazon SQS consumers](../transports/amazon-sqs.md#batch-handlers) support it on standard queues, with a size from 2 to 10 and a wait of `TimeSpan.Zero`. [NATS JetStream consumers](../transports/nats.md#batch-handlers) support it with a wait of `TimeSpan.Zero` or at least one second. [RabbitMQ queue consumers](../transports/rabbitmq.md#batch-handlers) support it with any wait that is not negative and need a `PrefetchCount` of at least the batch size times `Concurrency`. [Google Pub/Sub consumers](../transports/google-pubsub.md#batch-handlers) support it with any wait that is not negative and need a `MaxOutstandingElementCount` equal to the batch size times `Concurrency`. [Azure Service Bus consumers](../transports/service-bus.md#batch-handlers) without sessions support it with a wait shorter than the native lock renewal and need a `MaxConcurrentCalls` equal to the batch size times `Concurrency`. [In-memory consumers](../transports/in-memory.md#batch-handlers) support it with any wait that is not negative. The other built-in consumers require `BatchSize=1`: their broker client can fetch several deliveries in one receive operation, but each delivery goes to a single-message handler. Custom transports can compose batch dispatch with a receive executor. See the [adapter authoring example](../transports/consume-pipeline.md#batch-consumers) for the wiring and receive limits.

## Startup and reload

The core validator is inserted before transport hosted services and checks all transport names, destinations, stable message registrations, duplicate routes, handler presence, positive concurrency and batch size, a batch wait that is not negative, topology enum values, and each transport's named Options validators. Malformed bound values and Options validation failures are included in the same error list. Adapter construction errors from Options validation are included in the same list. If the validator already found declaration or options errors, it also includes argument and invalid-operation errors from adapter construction so the original diagnostics remain visible.

For runtime adapters, it also checks endpoint capability declarations: delays must be null or non-negative, the native batch count must be at least one, a declared message byte limit must be positive, and the consumption model must be defined. Null message limits remain unknown rather than unlimited. Null capability records and endpoint resolution failures (`ArgumentException`, `InvalidOperationException`, or `NotSupportedException`) become startup errors with transport and endpoint context. Unrelated exceptions propagate. An ordering key requires `OrderedByKey` on that route's destination; there is no ordering fallback. Errors identify the route and recommend an ordered endpoint or removal of the key.

Feature-specific validation ships with its executable feature: redelivery and dead-letter policy integration, scheduling and transaction integration with the outbox, and native/client-side batch execution. Merely declaring a batch size or registering capability values does not install a fallback executor. See [design §2.3](../concepts/capabilities.md) for native mechanisms and documented core fallbacks. Capability validation performs no per-message work and does not send messages or call `ITransport.StartAsync`.

The validator captures the topology mode and declaration lists at registration. Builder methods cannot mutate declarations after their callback ends. Native option objects and the normal Options registration pipeline retain their native mutability semantics; do not mutate them concurrently with a running adapter.

Binding supports configuration reload through `IOptionsMonitor<TOptions>`. This updates options, not routing or topology declarations. A transport decides which native settings it can safely apply live; changing a connection or entity declaration does not implicitly restart a native client. Use the named `Get` method rather than `CurrentValue`, which addresses the unnamed instance.

If named transport options fail validation during startup, correct and reload the configuration, then call `StartAsync` again on the same host. Each new attempt validates the current named transport options before applying topology, even if the previous attempt passed configuration validation and failed at topology. Successfully initialized adapters keep their existing native settings.

For Native AOT, enable `<EnableConfigurationBindingGenerator>true</EnableConfigurationBindingGenerator>`. Call `Bind` with a concrete transport options type that has writable properties. For init-only `TracingOptions`, see [tracing registration](telemetry.md#tracing-registration-and-primitives). The generic core never performs reflection-based binding. Topology provisioning and feature-specific execution remain separate from declaration validation.
