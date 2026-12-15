---
title: Writing a transport
description: "The contract a transport package implements: typed registration, runtime adapters, capabilities and the native send seam."
---

A transport package wraps one native client. It owns the client, the receive loop, the mapping to native messages and settlement. The core owns everything that is the same on every broker: serialization, the CloudEvents envelope, routing, the failure pipeline and its fallbacks, the outbox, the inbox and telemetry.

A transport author writes five small pieces: a [message binding and receive loop](receive.md), the native send methods described below, [capabilities](../concepts/capabilities.md), [topology](../guides/topology.md#transport-adapters), and typed builder extensions.

## Application API and authoring namespaces

Application code normally imports `Relayer` and its chosen transport package. Pipeline composition and transport implementation require explicit additional imports:

```csharp
using Relayer;
using Relayer.Pipeline;
using Relayer.Transports;
```

The table lists the core's public types by namespace and shows generic parameters where they distinguish types with the same name. Implementations remain in the same core package; there are no forwarding aliases in the root namespace.

| Namespace | Audience and public types |
| --- | --- |
| `Relayer` | Application contracts, fluent configuration, middleware, failure policy, requests, tenancy and telemetry configuration: `AsyncApiOptions`, `Batch`, `BatchItem`, `BatchResult`, `ConsumeBuilderExtensions`, `ConsumeDelegate`, `ConsumerBuilder`, `ConsumerCircuitOptions`, `DeadLetterMessage`, `DeadLetterPage`, `DeadLetterSource`, `FailureAction`, `FailureClassifierBuilder`, `FailureHeaders`, `FailureOptions`, `GenerateMessageJsonTypeAttribute`, `GenerateMessageTypesAttribute`, `HandlerRegistrationExtensions`, `IActivityEnricher`, `IBatchHandler`, `IConsumeMiddleware`, `IConsumeTransactionMiddleware`, `IConsumerBuilder`, `IDeadLetterManager`, `IFailureClassifier`, `IHandler`, `IHandlerMarker`, `IRelayerBuilder`, `IRequestClient`, `ISendMiddleware`, `ISender`, `ISettlementFeature`, `ITopology`, `ITransportConsumerBuilder`, `IUpcaster`, `JsonSerializerBuilderExtensions`, `MessageAttribute`, `MessageContext`, `MessageDeserializationException`, `MessageEnvelopeException`, `MessageEnvelopeMode`, `MessageFeatures`, `MessageHeaders`, `MessageIdentitiesRegisteredAtStartupAttribute`, `MessageType`, `OutboxTenantBinding`, `RegistersMessageIdentityAttribute`, `RelayerServiceCollectionExtensions`, `RelayerTelemetry`, `ReplyExtensions`, `RequestBuilder`, `RequestOptions`, `RouteBuilder`, `SendBuilderExtensions`, `SendContext`, `SendDelegate`, `SendOptions`, `SendRouteOptions`, `SendTransactionRequirement`, `TenantContext`, `TenantServiceCollectionExtensions`, `Tombstone`, `TopologyMode`, `TopologyReport`, `TracingBuilderExtensions`, `TracingOptions`, `TransportBuilder`, `TransportSerializerExtensions`, `UnknownMessageTypeException`, `WireString`. |
| `Relayer.Pipeline` | Generated registration and receive/failure composition: `BatchHandlerDescriptor`, `BatchReceiveDelegate`, `BatchReceiveExecutor`, `ConsumeFailureDelegate`, `ConsumeMessage`, `ConsumePipeline`, `ConsumePipelineBuilder`, `ConsumerInfrastructureExtensions`, `ConsumerPipelineExtensions`, `DefaultFailureClassifier`, `DefaultMessageContext`, `FailurePipeline`, `HandlerDescriptor`, `HandlerRegistry`, `IConsumerInfrastructure`, `MessageTypeRegistry`, `ReceivePipeline`, `TombstoneHandlerDescriptor`, `UpcasterRegistry`. |
| `Relayer.Transports` | Native bindings, envelope I/O, scheduling, adapter telemetry, configuration definitions and persistence integration: `ConsumerDefinition`, `ConsumptionModel`, `DeadLetterInfo`, `Disposition`, `DispositionKind`, `EndpointTelemetry`, `EndpointTelemetryOptions`, `FailureMessageCopyDelegate`, `HeaderNames`, `IConsumerDefinition`, `IFailureScheduler`, `IMessageBinding`, `IMessageHeaderReader`, `IMessageHeaderWriter`, `IOutboxEnlistment`, `IOutboxStore`, `IRelayerInfrastructure`, `IRouteDefinition`, `ITransport`, `IBatchSendFailure`, `ITransportCapabilityInitializer`, `ITransportSendTracing`, `MessageCreationContext`, `MessageEnvelope`, `MessageEnvelopeMetadata`, `MessageHeaders<TIncoming, TReader>`, `MessageOperationTracing`, `MessageTraceData`, `MessageTracing`, `MessagingEndpoint`, `MessagingOperation`, `NativeMessage`, `NativeSendOptionsExtensions`, `OutboxClaim`, `OutboxHeaders`, `OutboxReadRequest`, `OutboxRecord`, `OutgoingMessage`, `RelayerConfiguration`, `RelayerInfrastructureExtensions`, `RelayerInstrumentation`, `RouteDefinition`, `SendTracing`, `TransportCapabilities`, `TransportDefinition`, `TransportServiceProviderExtensions`. |

Serialization SPI remains in `Relayer.Serialization`, and in-memory transport types remain in `Relayer.InMemory`. Other packages keep their existing focused namespaces.

Generated code accesses message/handler/upcaster registries through `builder.Infrastructure()` from `Relayer.Transports` and registers handler descriptors through `ConsumerInfrastructureExtensions.AddHandler` from `Relayer.Pipeline`. Custom builders implement `IRelayerInfrastructure` or `IConsumerInfrastructure` alongside their application-facing interface to support these extensions. The adapter-only `AddTransport` extension delegates to `IRelayerInfrastructure.AddTransport`; applications normally call their transport package's typed extension. Registries freeze at the end of `AddRelayer`, as before. Applications normally use the generated `AddMessageTypesFromThisAssembly()` and `Handler<THandler>()` methods.

`SendOptions.ConfigureNative<TNative>` and `SendOptions.TransformNative<TRecord>` are application-facing. Adapters import `Relayer.Transports` to call `options.ApplyNative(native)` and persistence integrations call `options.HasNativeConfigurators()`; neither is an application-facing instance member. Prefer `OutgoingMessage.ApplyNative` and `ValidateForOutbox` when working with an outgoing message. Consumer pipeline composition and serializer resolution use `Relayer.Pipeline.ConsumerPipelineExtensions.ConfigureConsumer` and `Relayer.Transports.TransportServiceProviderExtensions.GetMessageSerializer`.

## Naming and borrowed native access

Use the transport's application name followed by the concept: `KafkaTransportOptions`,
`ServiceBusTransportOptions`, `AmazonSqsTransportOptions` and `RabbitMqTransportOptions`.
Consumer settings use `ConsumerOptions`; an `IMessageBinding<T>` implementation uses
`MessageBinding` (`ServiceBusMessageBinding`, for example). `RabbitMqBinding` represents a
native exchange-to-queue topology binding, so its name describes a different concept.
Keep native product spelling on fluent extensions (`RabbitMQ`) and normal .NET casing on types (`RabbitMq`).

`relayer.Kafka(...)`, `relayer.ServiceBus(...)`, `relayer.AmazonSqs(...)` and
`relayer.RabbitMQ(...)` declare a transport. `UseJsonSerializer` selects a serializer on a
builder; `services.AddRelayerTenancy` and `services.AddRelayerHarness` register services.
These verbs describe different operations and are not aliases for transport registration.

Kafka, Service Bus, SQS and RabbitMQ `context.<Transport>()` accessors return borrowed readonly struct views. The view
exposes native objects unchanged; it never transfers their ownership. Keep the view,
messages, body memory, callbacks and native clients within the processing lifetime. A
struct copy does not extend that lifetime. Receiver storage such as `SqsDelivery` is an
authoring detail; application handlers use `SqsMessageContext`, which has no disposal API.

```csharp
var kafkaRecord = context.Kafka().ConsumeResult;
var serviceBusMessage = context.ServiceBus().Message;
var sqsMessage = context.AmazonSqs().Message;
var rabbitDelivery = context.RabbitMQ().Message;
```

Each line belongs in a handler for that transport. Wrong-transport access fails instead
of returning an empty substitute. Native settlement remains transport-specific: Service
Bus exposes callback operations through its view; other transports retain their existing
native settlement contracts. Prefer portable settlement when the pipeline must perform
durable work before acknowledging.

For native per-send customization, expose `SendOptions.<Transport>(Action<TNative>)`
only when the adapter actually applies that native type:

```csharp
var kafka = new SendOptions().Kafka(headers => headers.Add("source", "billing"));
var serviceBus = new SendOptions().ServiceBus(message => message.Subject = "invoice");
var sqs = new SendOptions().AmazonSqs(request => request.DelaySeconds = 5);
var rabbit = new SendOptions().RabbitMQ(properties => properties.Priority = 3);
```

These callbacks run before a direct send and cannot be persisted in an outbox.
For Kafka, `Kafka(...)` customizes native headers. `KafkaRecord(...)` transforms Dekaf's
immutable producer record to set a partition or timestamp. The record and its memory
are borrowed until the send completes. See [native per-send records and headers](kafka.md#native-per-send-records-and-headers).

Transport `Options` is a named `OptionsBuilder<T>` for client-level configuration.
Consumer `Options` is the declaration's own mutable options instance, captured at startup.
It can still bind from configuration with `configuration.GetSection("OrdersConsumer").Bind(consumer.Options)`
when the application's configuration binder is enabled; this does not add reload to an
already composed consumer. Do not replace native client configuration types with portable copies.

`BackgroundService` versus `IHostedService` is an implementation choice driven by the
native client's polling or callback lifecycle, not an application contract. Likewise,
dead-letter management and circuit pause/resume are advertised only by adapters that
implement them with native facilities. Do not synthesize missing broker features to
make a capability table look uniform.

A batch exception can implement `IBatchSendFailure` when the native client reports individual
successes. `IsConfirmed(index)` uses zero-based indexes into the original `SendBatchAsync` input,
including earlier completed destination groups and native chunks. Return true only for native
confirmed successes; false includes both rejected and uncertain outcomes. Outbox dispatch completes
confirmed rows without resending them and isolates the other rows with bounded native single sends.
Do not infer delivery from aggregate exceptions or cancellation.

## Registration

`RelayerInfrastructureExtensions.AddTransport<TTransportOptions, TConsumerOptions>` is the core seam for a transport package's typed registration extension. It declares routes and consumers; it does not substitute for a native client or start a broker receive loop. The application-side call site is in [Configuration](../guides/configuration.md), with executable coverage in `BuilderTests`.

For example, the declaration seam and runtime adapter registration can be composed as follows:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Transports;

services.AddSingleton<ITransport>(myTransport); // Name == "events"
services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.AddTransport<BrokerOptions, NativeConsumerOptions>("events", broker =>
        broker.Send<OrderPlaced>("orders", route =>
            route.OrderingKey(static message => message.CustomerId)));
});
```

Here the option types and `myTransport` belong to the transport package. Application guides
use the package's typed registration extension instead.

Pass native option types through unchanged. `TransportBuilder.Options` is an ordinary named `OptionsBuilder<TTransportOptions>`: use `Configure`, `Bind`, and `Validate` rather than inventing another configuration model. Every transport has a unique, case-sensitive name, shared by its named options. Register native client factories and hosted services in the same `IServiceCollection` exposed by `IRelayerBuilder.Services`.

Register each runtime adapter as an `ITransport` singleton with `Name` equal to its transport declaration's name. Before receive services start, the core calls `GetCapabilities(endpoint)` once for each distinct declared source or destination on that adapter. Resolve endpoint-specific values from native options or already available topology metadata; capability discovery must not start consumers. Duplicate adapter names fail startup. When any runtime adapter is registered, every transport declaration must have a matching adapter. With no runtime adapters, declaration-only applications can still validate and inspect configuration without a broker.

Use typed extensions on `ConsumerBuilder<YourConsumerOptions>` for native features such as consumer groups or sessions. Its `Options` exposes the exact option instance. Routes use `RouteBuilder<TMessage>` with portable `SendOptions` and ordering keys; there is no empty transport-specific route option object. Add transport-specific route extensions only when a concrete setting requires them. Do not add Kafka settings to another transport's consumer builder. Do not expose both `Produce<T>` and `Send<T>` for the same route: the core uses `Send<T>` for destinations of every native kind.

At startup, resolve `RelayerConfiguration`. Each transport definition contains its routes and consumers in declaration order. Cast a route or consumer to its known closed generic definition once during composition. `RouteDefinition<TMessage>.GetOrderingKeySelector<TKey>()` returns the original typed delegate; `null` means no ordering key. An incompatible key type fails explicitly. The direct send path invokes the typed selector without reflection, boxing, or a new wrapper delegate. Core send composition formats scalar keys into pooled UTF-8 storage and passes a borrowed `WireString` to the adapter; string selectors retain their original text. Native adapters map the representation to their partition key, session ID, or message group ID. Portable route settings such as timeout and envelope binding are configured through `RouteBuilder.SendOptions`; see [Sending messages](../guides/sending.md).

`IConsumerDefinition.Handlers` contains explicit handler types for generated dispatch. `Handler<THandler>` requires `IHandlerMarker`, inherited by `IHandler<T>` and `IBatchHandler<T>`. It registers the handler scoped unless the application already registered it. Do not discover message contracts by reflection. Receive-pipeline composition uses generated descriptors, and checks handler/consumer compatibility there.

Native adapters must honor the concurrency and batching declarations using native behavior and the core scheduler where applicable, and validate their native limits before starting. These declarations do not emulate a native batching or ordering feature.

## Sending

`ITransport.SendAsync(OutgoingMessage, CancellationToken)` and `SendBatchAsync(ReadOnlyMemory<OutgoingMessage>, CancellationToken)` are the common native send seam. Routing chooses the named transport before invoking these methods. The same shape serves direct sends, outbox dispatch, scheduled copies, and dead-letter copies. Transport adapters preserve native delivery, ordering, and batching semantics; batch completion does not promise atomic delivery.

`OutgoingMessage.Headers` is borrowed memory containing named `WireString` values. Each name is already mapped to the selected transport's binary-mode binding. An adapter maps those values to its native header/property representation without rebuilding the envelope or changing the original creation context.

```csharp
using Relayer.Transports;
// Body and headers are already serialized/resolved by the core.
var outgoing = new OutgoingMessage(
    destination: "orders.placed",
    body: body,
    headers: headers,
    orderingKey: new WireString(customerId),
    deliverAt: scheduledTime,
    options: sendOptions);
await transport.SendAsync(outgoing, cancellationToken);
```

The body, header entries, header value buffers, batch array, and native options must remain alive and unchanged until the send completes, including faulted or cancelled completion. A transport must finish using that memory before completion; it cannot return early while a native operation still uses the buffers. The caller can then return pooled storage. An outbox takes owned copies of the body and headers before enlistment completes and persists them before transaction commit; dispatch reconstructs the same send shape from the persisted fields. The transport name belongs to routing/outbox storage rather than the message passed to an already selected transport.

`options` carries only the native callbacks at this seam. The caller has already resolved `SendOptions.Headers`, `OrderingKey`, and `DeliverAt` into the other arguments. Options are borrowed, so callers must not mutate them during a send.

For a mutable native message, map the body, headers, ordering key, and schedule, then call `outgoing.ApplyNative(native)` immediately before sending. `ApplyNative<TNative>` uses the transport's declared native outgoing type. Callbacks accepting that type or a base type run in registration order. An incompatible callback throws an actionable error instead of being dropped. Callbacks are stored directly, without wrapping closures, reflection, or dynamic invocation.

If your adapter supports both mutable headers and immutable records, check `outgoing.HasNativeTransforms` before applying callbacks. In this example, the adapter's `CreateRecord` helper builds a record that references the same mutable headers passed to `ApplyNative`.

```csharp
if (outgoing.HasNativeTransforms)
{
    var record = CreateRecord(outgoing, nativeHeaders);
    var transformed = outgoing.ApplyNative(nativeHeaders, record);
    await client.SendAsync(transformed, cancellationToken);
}
else
{
    outgoing.ApplyNative(nativeHeaders);
    await client.SendAsync(CreateRecord(outgoing, nativeHeaders), cancellationToken);
}
```

The two-argument overload runs `ConfigureNative` callbacks and `TransformNative` transforms once in registration order. Each transform receives the record returned by the previous transform. Send the final return value. Do not also call the single-argument overload. It rejects transforms and can repeat earlier header mutations.

Before persisting or enlisting a message, outbox integrations call `outgoing.ValidateForOutbox()`. A send containing native callbacks fails because delegates cannot be persisted; portable headers, ordering, and scheduling remain available. The scoped sender performs this validation before calling `IOutboxEnlistment`.

### Send tracing

Implement `ITransportSendTracing` alongside `ITransport`. Construct one `SendTracing` per declared endpoint at startup, using the provider's `MessageTracing`, the adapter's `MessagingEndpoint`, and cached delegates to its native single and batch implementations:

```csharp
using Relayer.Transports;
var sendTracing = new SendTracing(
    tracing,
    new MessagingEndpoint
    {
        System = "kafka",
        Destination = topic,
        ServerAddress = brokerHost,
        ServerPort = brokerPort,
        ClientId = clientId,
    },
    SendNativeAsync,
    SendBatchNativeAsync,
    logger,
    headerNames);
```

`GetSendTracing(destination)` returns that endpoint's instance. The scoped pipeline uses it to capture the producer context before serialization. Implement `ITransport.SendAsync` by forwarding to `sendTracing.SendAsync`; implement homogeneous native batches through `sendTracing.SendBatchAsync`. The native delegates must call the client directly, rather than re-entering these tracing entry points. The seam suppresses duplicate spans for sends already traced by the scoped pipeline, and preserves existing header values byte for byte. Native instrumentation and native configuration callbacks must not overwrite the resulting creation context.

The seam borrows prepared headers and batch memory until the native delegate completes. It preserves body, ordering, scheduling, native callbacks, input order and partial-failure behavior. Supply the native system identifier and destination format from the semantic conventions, rather than the arbitrary registration name. Endpoint metadata and span names are computed at startup. Deferred handler sends use a create span before their envelope is copied into the attempt buffer, then a linked send span when the buffer flushes.

Each endpoint retains send preparation and continuation storage for at most 1,024 overlapping single or batch sends. Sends above that limit use temporary storage, which is dropped on completion. Prepared headers and batch memory stay exclusive until the native delegate completes, including failure or cancellation. The continuation slot stays reserved until the caller consumes its returned `ValueTask`, so await each send exactly once. Native completion on a different thread does not discard warmed continuation storage. Initial concurrency growth and larger batches can allocate; repeated bursts at the warmed concurrency and batch size, within that limit, reuse that storage without per-message locks. Each slot retains its largest preparation arrays and header buffers for the endpoint lifetime, so a temporary concurrency or batch-size spike can increase retained memory. `System.Diagnostics` activity allocations remain separate. Run `SendTracingConcurrencyBenchmarks` for complete burst costs with dropped and recorded spans, and `SendTracingCompletionBenchmarks` for cross-thread native completion with a synchronous outer caller. `SendTracingPoolTests` also verifies asynchronously awaited callers.

`InMemoryTransport` implements this seam. DI registration supplies `MessageTracing` automatically. For a standalone instance, pass `tracing:` to its constructor. Its homogeneous batches use one batch span; mixed-destination batches retain native input order and use one single-message span per message. The Kafka, Service Bus, SQS/SNS and RabbitMQ adapters also implement this seam. New adapters must provide this integration.

Run the reusable [transport conformance suite](conformance.md) against the real broker or emulator before shipping an adapter.

## Assign telemetry ownership

Before adding instrumentation or upgrading a client, check its pinned source and update the [signal ownership tables](../guides/telemetry.md#signal-ownership). Record the native subscription, units, attributes, start and end points, and gaps. Prefer the native signal when it answers the same question, including on failure. Keep one recorder per boundary. Select it at composition time, check instrument enablement before timing or building tags, and check listeners before creating activities. Preserve sampling inputs and W3C headers even when recording is off.

Validate each row with Relayer alone, the client alone, both and neither, varying traces and metrics independently. Count activities, counter deltas and histogram observations before export. Check operation names, status, dimensions, parentage and links for success, failure, retries, dead-letter copies, split batches and amortized settlement. Exercise dropped samples and disabled listeners. Verify no optional work on the disabled path. Run the [shared telemetry checks](conformance.md#check-telemetry-ownership) with fixture-specific native listeners.

## Asynchronous capability evidence

An adapter that needs broker I/O before it can declare endpoint capabilities implements `ITransportCapabilityInitializer.InitializeCapabilitiesAsync(TopologyMode, CancellationToken)`. Hosted startup awaits that evidence before caching `GetCapabilities` results, validating route scheduling requirements or composing send routes, including when hosted services start concurrently. Honor cancellation and allow a later start of the same host to retry capability initialization after cancellation. Report failures before receive execution starts.

`None` and `Validate` must remain read-only. Do not publish probes or create temporary entities to discover capabilities in those modes. When AMQP cannot inspect a feature read-only, keep conservative capabilities and select an existing core fallback. For example, RabbitMQ only advertises a delayed exchange after an explicit native declaration succeeds in `Provision`. Resolving `ISender` early leaves capability discovery to startup. An explicit send before startup can use a separate route snapshot based on the capabilities the adapter currently reports. Hosted validation reads initialized capabilities and publishes a new route snapshot to all senders.

Use `MessagingEndpoint.Attributes` for precomputed convention-defined native endpoint attributes that samplers need when a span starts, such as RabbitMQ's routing key. Attribute names and meanings still follow the messaging semantic conventions; Relayer additions use the `relayer.` prefix.

Resolve capabilities through the registered `ITransport.GetCapabilities(endpoint)` implementation. There are no public static transport capability declarations; runtime endpoint configuration and broker evidence are authoritative.
