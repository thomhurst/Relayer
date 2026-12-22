---
title: Tracing, metrics and logging
description: Send, outbox, delivery and settlement spans, messaging metrics, and generated failure logs.
---

`AddRelayer` registers a single DI-owned `RelayerInstrumentation`. Its meter is named `Relayer`; subscribe with your OpenTelemetry provider's `AddMeter(RelayerTelemetry.MeterName)`. `RelayerTelemetry.SchemaUrl` pins the semantic conventions version. No OpenTelemetry SDK dependency is needed in the library.

Transport authors compose endpoint telemetry at startup, alongside generated dispatch. For example, after registering and freezing handlers:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
var process = instrumentation.CreateEndpoint(new EndpointTelemetryOptions
{
    System = "servicebus",
    Destination = "orders",
    Subscription = "billing",
    ServerAddress = "example.servicebus.windows.net",
});

var consumer = new ConsumePipelineBuilder(
        provider.GetRequiredService<IServiceScopeFactory>(),
        provider.GetRequiredService<MessageTypeRegistry>(),
        provider.GetRequiredService<IMessageSerializer>(),
        HandleFailureDurablyAsync)
    .Handler(orderHandlerDescriptor)
    .Telemetry(process)
    .Settle(SettleNativeMessageAsync)
    .Build();
```

The settlement callback reads the transport's native feature and its disposition. It runs only after durable processing, failure handling and async scope disposal succeed. It must honor `SettledByHandler`, use the broker's native semantics, and record its native operation with a separate endpoint recorder (`OperationName = "complete"`, `"ack"`, `"commit"`, etc.). `context.Services` is unavailable after scope disposal. A settlement error propagates to the receive loop without re-entering failure handling. If settlement runs outside this callback, its duration cannot be included in the process metric. Amortized commits stay outside per-message processing, as design §8.2 requires.

Both consumer constructors support telemetry and settlement. With an executable `FailurePipeline`, the native feature receives the resolved failure disposition before the settlement callback runs. Immediate retries share one delivery count and duration, including all attempt scopes, send flushes, durable failure work and settlement. A successful retry clears earlier failures from the duration's `error.type` only after its scope disposal and buffered send flush succeed. Each failed attempt is still logged. `relayer.retries` counts each immediate retry when its processing attempt starts. Broker redeliveries count as new deliveries. A later settlement error marks the duration as failed.

The consumer records one `messaging.client.consumed.messages` measurement per delivery and a `messaging.process.duration` measurement after settlement. Unrecovered processing failures, including ones durably dead-lettered or otherwise handled by the failure pipeline, mark the duration with `error.type = "_OTHER"`. Actual exception objects are retained in logs. This bounded fallback avoids runtime type lookups and message-derived metric dimensions. Delivery-token cancellation still counts as a delivery and records duration, but does not add `error.type`. If handling already failed and no retry recovered before cancellation, the duration retains that earlier failure. Cancellation before receive adaptation starts is not a delivery. A message that an open [circuit breaker](failure-handling.md#consumer-circuit-breaking) returns without processing adds nothing to these metrics or to `relayer.critical_time`.

Hosted in-memory consumers emit the same single-message process metrics, including `relayer.critical_time` for a valid CloudEvents timestamp. Their metrics carry the declared endpoint and consumer group when configured.

`relayer.dead_lettered` counts a successful native dead-letter settlement or an acknowledged copy to a dead-letter endpoint. A copy counts even if the later settlement of the original delivery fails. When a pipeline returns a native disposition for its caller to execute, that caller owns the measurement. Kafka exactly-once consumers count acknowledged dead-letter copies when Dekaf confirms the consumer transaction committed. An aborted or unknown transaction outcome discards its pending count.

Other execution components use the same recorder methods: `RecordSent` counts messages attempted at the broker, including failed attempts, but never an outbox enqueue. `RecordDuration` selects the process histogram only for `OperationName = "process"`; other operations use the client-operation histogram. Durations and dispatch lag use seconds. Outbox dispatch, retry, inbox, circuit and transport implementations call the corresponding recorder only when the actual action occurs. Circuit values are 0 closed, 1 open and 2 half-open.

Each recorder retains precomputed `TagList` values, including its failure tags. Tags include only declared system, operation, destination, group, subscription and broker address/port. Do not create recorders per message or use dynamic destination names, message IDs or keys. Both convention histograms publish the [pinned conventions' recommended bucket advice](https://github.com/open-telemetry/semantic-conventions/blob/v1.44.0/docs/messaging/messaging-metrics.md).

Azure Service Bus increments `relayer.servicebus.receiver.errors` once per SDK error callback during receive or session acquisition, even when no message reaches a handler. Group by `server.address` (namespace) and `messaging.destination.name` (native queue or subscription path) to find the affected receiver. The `relayer.servicebus.error_source` tag distinguishes `Receive` from `AcceptSession`. Handler and settlement failures are excluded from this counter.

The consumer reads the transport binding's CloudEvents time header only when `relayer.critical_time` has a listener. A measurement requires an RFC 3339 date and time with seconds and an explicit UTC designator or numeric offset, such as `2000-01-01T00:00:00Z` or `2000-01-01T05:30:00.125+05:30`. Invalid or missing timestamps produce no critical-time measurement. With logging, metrics and tracing disabled, optional headers remain unread and telemetry adds no per-delivery allocations.

Generated error logs use category `Relayer.Pipeline.ConsumePipeline` and event ID 1. An error of the [failure classifier](failure-handling.md#classification) itself uses event ID 3, next to the entry for the handler's error. When Error logging is enabled for that category, each generated failure log opens a scope carrying `MessageId`, the stable wire `MessageType`, and `CorrelationId` from the optional CloudEvents `correlationid` extension (`ce_correlationid` or `cloudEvents:correlationid`, resolved through `HeaderNames.CorrelationId`). Failures in handling, failure handling, disposal and settlement receive this scope. It surrounds only the generated log call; application and failure-handler logs retain the application's ambient scopes. Successful deliveries open no Relayer logging scope, because `LoggerFactory` allocates when pushing an external scope. Cancellation with the delivery token canceled propagates without an Error log, while unrelated cancellation failures are logged normally. Failures log the exception and the ambient activity's `TraceId` and `SpanId`; no activity is created by this metrics/logging integration. Raw malformed envelope fields remain loggable without bypassing the failure classifier. Producers opt into correlation by writing the extension through their native header writer using `names.CorrelationId`; the envelope writer does not invent a correlation ID. Native adapters expose that header through their lazy binding, including messages from non-Relayer producers. For example, after writing the envelope:

```csharp
NativeHeaderWriter.SetHeader(nativeMessage, names.CorrelationId, correlationId);
```

Scope identities are captured in a read-only snapshot only when a generated failure log is emitted. Successful deliveries do not format identities or read optional correlation headers merely because Error logging is enabled. Typed deliveries reuse the precomputed wire type string; native malformed fields remain available without envelope parsing. A provider can retain the scope snapshot for asynchronous export after the context is cleared or reused. Snapshot, scope-push and enumeration allocations occur only on the failure path. Exceptions from logging providers are contained so they cannot replace the delivery error or bypass durable failure handling.

## Batch metrics

A consumer with a [batch handler](handlers.md#batch-handlers) records the same instruments, with the same tags, as a single-message consumer. The counters still count messages, so throughput and retry charts keep their meaning when you move a consumer to batches. The duration describes a whole batch.

| Metric | Recorded | Value |
|---|---|---|
| `messaging.client.consumed.messages` | Once per batch, when processing starts | The number of messages in the batch |
| `messaging.process.duration` | Once per batch, when its `process` span ends | Seconds for the whole batch, including retries and settlement. It has `error.type` when a message stays failed or the batch fails |
| `relayer.retries` | Once per immediate retry | The number of messages that are retried |
| `relayer.dead_lettered` | Once per dead-lettered message | 1 |

Batch consumers do not record `relayer.critical_time`, because it needs a header read for every message. A batch that an open circuit breaker returns without processing has no `process` span and adds nothing to these metrics.

## Signal ownership

Count each operation once. For example, one handler delivery can involve two attempts, three outgoing records in one request and one acknowledgement. The delivery counter increases by one, retries by one, sent messages by three and the send histogram gets one observation. A client retry inside that request adds no Relayer send. A broker redelivery starts another delivery.

Choose subscriptions independently for traces and metrics. In OpenTelemetry use `AddSource(RelayerTelemetry.ActivitySourceName)` for traces and `AddMeter(RelayerTelemetry.MeterName)` for metrics. In [Aspire](aspire.md), `AddRelayerInstrumentation()` registers both on the existing providers. Use one registration path.

| Subscription | What to expect |
|---|---|
| Relayer alone | Application operations below, subject to sampling for spans. No native pull spans or broker lag. |
| Native alone | SDK operations and diagnostics enabled by that client. No Relayer handler, retry or outbox observations. |
| Both | Start with Relayer and select distinct native diagnostics below. Subscribing to every source and meter can activate overlapping work. Never sum across scopes by instrument name alone. |
| Neither | No observations from these subscriptions. Logging, settlement and propagation still work. |

Sampling a span out does not turn off metrics. Preserve existing `traceparent` and `tracestate` through dispatch, retries and copies. With no recorded send span, propagate available ambient W3C context when the message lacks a parent. Independent listeners, including automatic instrumentation, can request more data or inject headers. Relayer cannot switch those listeners off.

### Application operations

Relayer owns these boundaries across adapters where implemented. Use the `Relayer` source for spans and meter for instruments. Compare system, destination, operation, group or subscription and error dimensions as well as units.

| Signal | Observation boundary |
|---|---|
| `create`, `send` | Preserve one creation context per message. Outbox enqueue creates it. Dispatch links to it. A logical batch send can link multiple contexts and span several calls. |
| `messaging.client.sent.messages` | Count messages attempted at native send, including failed calls. Enqueueing an outbox row contributes zero. |
| `messaging.client.operation.duration` | Seconds per timed native operation through success or failure, including SDK retries. Count separate calls after splitting. |
| `process`, `messaging.client.consumed.messages`, `messaging.process.duration` | Single-message pipeline counts one delivery and measures seconds through immediate retries and inline settlement. Batch processing uses one linked span and records the [batch metrics](#batch-metrics). |
| `settle` | One span per instrumented disposition or shared commit. Skip automatic settlement after manual success. Keep amortized work outside individual process durations. A span alone does not imply a duration metric. |
| `relayer.*` | Application retries, durable dead-letter outcomes, critical time, inbox, circuit and outbox state belong to the component performing the work. SDK retries and queue depth cannot measure these. |

### Native diagnostics by transport

The links pin the client source used for this audit. Each row supplements the application table. Prefer native instrumentation for an equivalent operation. Leave overlapping sources off when they cannot preserve the application boundary or creation links. Use client filters or meter views before export and keep unrelated diagnostics enabled.

| Transport and client | Native owner and subscription | Relayer boundary and gaps |
|---|---|---|
| In-memory | No external client. | Relayer counts local enqueue attempts and hosted deliveries. No broker call timer or pull span. |
| PostgreSQL local work, Npgsql [10.0.4](https://github.com/npgsql/npgsql/blob/a445c040bf90b22e8921c4a079549c6ce154c9e3/src/Npgsql/MetricsReporter.cs) and [11.0.0](https://github.com/npgsql/npgsql/blob/4d174200ed48e3e3ab16419dbf84dd655da59de6/src/Npgsql/MetricsReporter.cs) | `Npgsql` source and meter own SQL commands, `db.client.operation.duration` and pool metrics. | Count local work at insertion and process the claimed row. Several SQL commands can serve one completion. No separate broker send timer. |
| Kafka, [Dekaf 1.36.1](https://github.com/thomhurst/Dekaf/blob/698f5b40fb15eb4a371f1260952b0e6d27d336a6/src/Dekaf/Diagnostics/DekafMetrics.cs) | `Dekaf` meter owns partition lag and broker diagnostics. Its sent counter counts delivered and broker-rejected records by topic, once per record. Its consumed counter observes client receipt. | Use Relayer for attempts, application delivery, send timing and observed offset commits. Native producer spans and operation timings can overlap. Use the [lag-only view](#kafka-consumer-lag) to avoid counting sends twice. |
| Service Bus, [Azure.Messaging.ServiceBus 7.21.0](https://github.com/Azure/azure-sdk-for-net/blob/4e4c19469fe598b9f28a73d065514106985e7560/sdk/servicebus/Azure.Messaging.ServiceBus/src/Diagnostics/DiagnosticProperty.cs) | Azure SDK diagnostics under `Azure.Messaging.ServiceBus` own receive and lock renewal. Use `Azure-Messaging-ServiceBus` EventSource for client events. | SDK send, processor callback and settlement scopes can overlap. Keep Relayer's split sends, handler and disposition spans for application correlation. `relayer.servicebus.receiver.errors` counts processor error callbacks. |
| SQS and SNS, [AWS SDK 4.1.0.6](https://github.com/aws/aws-sdk-net/blob/b68d18c6a28d422b27a143b49727c91a4de7d29a/sdk/src/Core/Amazon.Runtime/Telemetry/TelemetryConstants.cs) | Configure the SDK `TelemetryProvider` for API calls and attempts (`client.call.duration`, `client.call.attempt_duration`, seconds). Default provider does no recording. | Relayer counts entries and times each send or publish request. An SQS batch delete can settle multiple deliveries. SNS has no receiver. API success alone cannot establish entry success. |
| RabbitMQ, [RabbitMQ.Client 7.3.0](https://github.com/rabbitmq/rabbitmq-dotnet-client/blob/04db999754ef756a370a63633dee2a75bd44d882/projects/RabbitMQ.Client/Impl/RabbitMQActivitySource.cs) | Select `RabbitMQ.Client.Connection` for connection attempts. `RabbitMQ.Client.Publisher` and `RabbitMQ.Client.Subscriber` trace publish and delivery separately. | Leave those last two off for application traces. Relayer times each publish through confirmation or failure and traces handler and ack/nack. Delivery alone does not imply settlement. |
| RabbitMQ Streams, [1.13.0](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/01591273c743597b8d0562baaf0e939db1e04df9/RabbitMQ.Stream.Client/Metrics/StreamMetrics.cs) | `RabbitMQ.Stream.Client` meter owns connections, chunks, bytes and native publish/confirm counters. | Only connection and topology implemented. No Relayer message execution yet ([#316](https://github.com/thomhurst/Relayer/issues/316)). |
| JetStream, [NATS.Net 3.4.1](https://github.com/nats-io/nats.net/blob/7eba2cdaea468923a70d9f81d1e5cb055a0fb4de/src/NATS.Client.Core/Internal/Telemetry.cs) | Use `NATS.Net` meter for reconnects, bytes and active subscriptions. Core publish and non-status subscription traffic include protocol work. | Keep native source off for application traces. With the view below adapted to `NATS.Net`, replace `sent` with `published` and exclude native consumed and duration series too. Relayer measures JetStream publish through acknowledgement and processing by stream and durable subscription. |
| Google Pub/Sub, [Google.Cloud.PubSub.V1 3.40.0](https://github.com/googleapis/google-cloud-dotnet/blob/6c9efffe2ccb6b8a2671a59e39f6dbaa0907c29e/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/PublisherClientImpl.cs) | Use gRPC diagnostics for RPCs and streaming pull. One stream can carry many deliveries. | Relayer times formed publish requests, which can combine callers. Ack/nack expresses the callback decision. RPC timing cannot measure individual handlers or prove per-message acknowledgement. |

These are subscription recommendations based on source inspection. [Cross-client conformance tests](https://github.com/thomhurst/Relayer/issues/2122) track runtime verification of counts, sampling and disabled paths.

## Kafka consumer lag

For a hosted Kafka consumer, add this view to the provider collecting Relayer metrics. It keeps only partition lag from Dekaf. Leave the Dekaf activity source off for this setup.

```csharp
using OpenTelemetry.Metrics;

builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics
        .AddMeter("Dekaf")
        .AddView(static instrument =>
            instrument.Meter.Name == "Dekaf" && instrument.Name != "dekaf.consumer.lag"
                ? MetricStreamConfiguration.Drop
                : null));
```

The view applies to every Dekaf client on this provider, including direct producers. Add other native instruments selectively. With Dekaf 1.36.1, enabling either `messaging.client.operation.duration` or `dekaf.producer.send.errors` starts the per-record send timer even for successful sends. Either sent counter (messages or bytes) enables batch tag preparation. A separate listener can still enable this work or create native producer spans. Exporter filters run too late to avoid it.

For one acknowledged send and one broker rejection (`MessageTooLarge`), Relayer and Dekaf each count two messages and time both calls. Dekaf counts a record once when it completes, so its retries add nothing, and it leaves out records that fail before reaching the broker. For three records sent through one `ProduceAllAsync`, Relayer records one duration and Dekaf records three. Group by meter when comparing these boundaries. On receive, Dekaf counts records at poll time and Relayer counts deliveries into processing. An immediate handler retry adds no delivery.

At collection time Dekaf reports lag in messages for each partition with a known end offset. It measures the distance from the consumed position to the high watermark, or to the last stable offset under `read_committed`. The measurement carries `messaging.consumer.group.name`, `messaging.destination.name` (topic) and `messaging.destination.partition.id`.

The separate `relayer.consumer.lag` gauge on the `Relayer` meter receives a sample only when an adapter calls `EndpointTelemetry.RecordConsumerLag`. The built-in Kafka transport uses Dekaf's gauge directly.

## Tracing registration and primitives

`AddRelayer` automatically registers one `MessageTracing` source owner per service provider. Subscribe with your OpenTelemetry provider's `AddSource(RelayerTelemetry.ActivitySourceName)`. Repeated registration shares the source within that provider; separate providers own separate sources named `Relayer`:

```csharp
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Relayer;

services.AddRelayer(relayer => { /* Declare transports and handlers here. */ });
var tracing = configuration.GetSection("Relayer:Tracing");
services.AddSingleton(Options.Create(new TracingOptions
{
    CreationContextAsParent = tracing.GetValue("CreationContextAsParent", true),
    CreateSpansForBatches = tracing.GetValue("CreateSpansForBatches", true),
    IncludeBodySize = tracing.GetValue("IncludeBodySize", false)
}));
services.AddSingleton<IActivityEnricher, ApplicationEnricher>();
```

`ApplicationEnricher` is your implementation of `IActivityEnricher`. The configuration binding generator can read individual values with `GetValue`. Assign them when constructing `TracingOptions` so its init-only properties receive the configured values. This registration reads the section once and uses the defaults shown above for missing keys. The source is named `Relayer` and carries schema URL `https://opentelemetry.io/schemas/1.44.0`. Tracing and metrics share the single `RelayerTelemetry.SemanticConventionsVersion` pin. The source follows [semantic conventions 1.44.0](https://github.com/open-telemetry/semantic-conventions/blob/v1.44.0/docs/messaging/messaging-spans.md).

Changes to the shared conventions pin require a release note and a mapping review.

For the built-in integrations, see [send tracing](sending.md#send-tracing), [delivery and settlement tracing](#delivery-and-settlement-tracing), and [outbox tracing and metrics](#outbox-tracing-and-metrics). The primitives below support custom transport composition.

Adapters compose operations once at startup, using native metadata rather than the configured transport instance name:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer.Transports;

var tracing = provider.GetRequiredService<MessageTracing>();
var endpoint = new MessagingEndpoint
{
    System = "kafka",
    Destination = "orders",
    ConsumerGroup = "billing",
    ServerAddress = "broker",
    ServerPort = 9092,
};
var process = new MessageOperationTracing(tracing, endpoint, MessagingOperation.Process);
var commit = new MessageOperationTracing(tracing, endpoint, MessagingOperation.Settle, "commit");
```

`Start(in MessageTraceData)` returns an `Activity` to dispose after the operation finishes, or null when no span is created. It validates batch metadata independently of listeners, then returns null before tag or link work when no listener is attached. Batch counts must be positive, and `Create` never accepts batch metadata, even for an existing creation context. Single processing links to `MessageTraceData.CreationContext`; absent an ambient activity, that context is also the parent unless disabled. An ambient activity always takes precedence. Set `BatchCount` for batch operations and supply one `ActivityLink` per message in `Links`. Batch processing uses links only and never chooses a message as parent. Batch spans omit single-message attributes, even when a batch contains one message.

Prefer the existing [send tracing seam](../transports/authoring.md#send-tracing) for custom adapters. For primitive batch sending, check `tracing.Options.CreateSpansForBatches`. When true, start and dispose a `Create` operation per message that has no creation context, then start a batch `Send` operation with links to those contexts. When false, skip the create operations; a send without existing creation contexts or links is a producer, and its context becomes the creation context for every new message. A send with an existing creation context or links is a client span. Settle operations are client spans with the native operation name; start them while processing is current so settlement remains inside the process duration.

Use `MessageCreationContext.Read<TMessage, TReader>(message, names)` with the adapter's header binding to read remote W3C context. A `traceparent` missing a required hyphen yields no creation context for parenting or linking. UTF-8 values are decoded on demand. `WriteIfAbsent<TMessage, TBinding>(message, names, context)` writes only when traceparent is absent, preserving external, resend, and dead-letter headers byte for byte, even when invalid. The binding implements both `IMessageHeaderReader<TMessage>` and `IMessageHeaderWriter<TMessage>`. Preserve the chosen context through retries and use it when writing the envelope. The native client's instrumentation must also preserve it. When no listener subscribes to Relayer or its sampler drops the span, direct serialized sends still propagate the current W3C activity to messages without a `traceparent`. This applies to single sends and batches. When Relayer adds trace context to a serialized send, it preserves the order and values of repeated application headers on transports such as Kafka.

Scheduled redelivery and dead-letter copies carry the original creation context. If the original had no `traceparent`, Relayer leaves it absent on the copy. The copy still emits a `send` client span when sampled.

Call `MessageOperationTracing.Fail(activity, errorType)` on failure. Pass a native error code, a cached exception type name, or `_OTHER` (also used for missing or whitespace error types); this avoids reflection on the message path. Log the exception with its trace IDs in the owning pipeline; the helper emits no exception event. Enrichers run only for recorded spans, must support concurrency, and should not throw. Enricher exceptions are ignored so diagnostics do not interrupt delivery. They can add native per-message attributes or rename spans. Supply partition IDs in `MessageTraceData` so samplers see them at span start.

`TracingBenchmarks` measures these primitives with no listener, dropped spans and recorded spans; `CreationContextBenchmarks` measures header decoding separately. These do not measure native broker overhead or establish the throughput budget against a real broker. `SendTracingBenchmarks` and `ConsumeTracingBenchmarks` cover pipeline integration. Tracing tests run in a dedicated executable because TUnit's HTML reporter attaches a listener to every activity source, which would change sampling and invalidate no-listener measurements.

### Client ID

Relayer spans carry `messaging.client.id` when the native client exposes an ID, so you can tell
which connection or client instance performed an operation. Set the ID through the native client:

| Transport | Source of `messaging.client.id` |
|---|---|
| RabbitMQ | `ConnectionFactory.ClientProvidedName`. Omitted when unset. |
| Azure Service Bus | `ServiceBusClient.Identifier`. Set `ServiceBusClientOptions.Identifier` to choose it; the SDK generates a unique value otherwise. |
| NATS JetStream | `NatsOpts.Name`, the connection name. The client defaults to `NATS .NET Client`. |
| Kafka | Process and commit spans carry the consumer's `WithClientId` value, or Dekaf's default `dekaf-consumer`. Create and send spans carry the producer's `WithClientId` value, or Dekaf's default `dekaf-producer`. |
| Amazon SQS and SNS, Google Pub/Sub | Omitted. These clients expose no ID. |
| In-memory, PostgreSQL local work | Omitted. No external messaging client. |

Relayer reads the ID once at startup. It is not a metric dimension.

### Broker address

Relayer spans and metrics carry `server.address` and `server.port` when the native client
exposes its endpoint, so you can separate two brokers or regions that use the same queue, topic
or subject name:

| Transport | Source of `server.address` and `server.port` |
|---|---|
| RabbitMQ | The `ConnectionFactory` host and port. |
| Azure Service Bus | `ServiceBusClient.FullyQualifiedNamespace`. No port. |
| Amazon SQS and SNS | The endpoint the AWS client resolves from its region or `ServiceURL`, for example `sqs.eu-west-1.amazonaws.com` and `443`. |
| NATS JetStream | `NatsOpts.Url` when it names one server. This is the configured endpoint: after a failover, the client can be connected to another server in the same cluster. Omitted when the URL lists several servers. |
| Google Pub/Sub | Omitted. The API clients you supply do not expose their endpoint. |
| Kafka | Omitted. The client picks the broker for each record. |
| In-memory, PostgreSQL local work | Omitted. No external message broker. |

Relayer reads the address once at startup.

## Delivery and settlement tracing

The [provider-owned tracing source](#tracing-registration-and-primitives) supplies delivery and settlement spans; setting `CreationContextAsParent = false` disables creation-context parenting, and `IncludeBodySize = true` records serialized body sizes.

Compose tracing once per consumer, alongside the metrics recorder:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer.Pipeline;
using Relayer.Transports;

var tracing = provider.GetRequiredService<MessageTracing>();
var endpoint = new MessagingEndpoint
{
    System = "servicebus",
    Destination = "orders",
    Subscription = "billing",
    ServerAddress = "example.servicebus.windows.net",
};
// Wrap each actual native call separately, using its operation name.
var complete = new MessageOperationTracing(tracing, endpoint,
        MessagingOperation.Settle, "complete")
    .WrapSettlement(CompleteNativeMessageAsync);

var consumer = new ConsumePipelineBuilder(scopeFactory, messageTypes,
        serializer, HandleFailureDurablyAsync)
    .Handler(orderHandlerDescriptor)
    .Telemetry(process)
    .Tracing(tracing, endpoint)
    .Settle(context => context.Features.GetRequired<NativeMessage<BrokerDelivery>>().Disposition.Kind switch
    {
        DispositionKind.Complete => complete(context),
        DispositionKind.SettledByHandler => ValueTask.CompletedTask,
        _ => throw new NotSupportedException("Compose wrappers for native redelivery and dead-letter operations."),
    })
    .Build();
```

`BrokerDelivery` and `CompleteNativeMessageAsync` stand for the adapter's native delivery type and completion callback. This example handles completion only; an adapter must compose and select wrappers for every native settlement disposition it supports before starting consumers.

Standalone `new MessageTracing(...)` callers pass an `ILoggerFactory` to enable generated tracing failure logs when no metrics recorder supplies a logger. Omitting it uses a null logger.

The `process orders` consumer span covers middleware, deserialization, handlers, immediate retries, async scope disposal, buffered send flushing, durable failure handling and the settlement callback. A successful immediate retry clears earlier failures; an unrecovered error sets status `Error` and `error.type = "_OTHER"`. Delivery-token cancellation alone does not mark failure. Exceptions are logged with trace and span IDs, without exception span events. Tracing also enables the same generated failure logs when no metrics recorder is attached, using the source owner's optional `ILoggerFactory`.

Each delivery links to the immutable W3C creation context in its native headers. With no ambient activity, that context is also the parent by default. An ambient activity always wins. Invalid or absent context produces no creation link. Native redelivery starts a new process span; immediate retries remain in the same span. Relayer creates no `receive` spans.

`WrapSettlement` caches a delegate that surrounds exactly one native settlement call, with a client span named `complete orders`, `ack orders`, `dead_letter orders`, or the adapter's other native operation. Use that delegate both in the core settlement callback and in typed manual-settlement extensions. Manual settlement must update the native disposition to `SettledByHandler` only after success; the core callback must skip that disposition. The wrapper preserves native semantics and does not update dispositions itself. A failed native call logs its exception under the settlement span, even if a handler catches it. Propagation through the pipeline does not duplicate that log. Amortized Kafka commits stay outside individual process spans; start the settle primitive with `BatchCount`, without per-message links.

`MessagingEndpoint` precomputes names and constant sampling attributes. Native `IMessageBinding<TIncoming>` implementations can supply a cached partition string with `GetPartitionId`; samplers receive it and creation links at span start. `EnrichActivity` adds transport-specific attributes such as Kafka key, offset and tombstone or Service Bus delivery count, only when all activity data is requested. Message ID, CloudEvents wire type/source and correlation ID are also read only in that state. Body size is opt-in. Registered `IActivityEnricher` services run after these attributes, only for recorded spans.

With no listener, the integration does not read tracing headers, partition IDs or native attributes and adds no allocations over the same receive/DI work. A listener that drops spans still reads creation context and partition for sampling but skips recorded-only metadata. Run `ConsumeTracingBenchmarks` to compare identical native adaptation and DI scopes with tracing disabled, dropped, or recorded; Microsoft DI's own scope allocations remain visible in both cases. These local measurements do not establish the throughput budget against a real broker.

For single-message consumers, `ReceivePipeline.ProcessBatchAsync` invokes each delivery separately and creates one process span per delivery. A consumer composed with `BuildBatch` instead creates one process span per batch, using the same `.Tracing(tracing, endpoint)` configuration. The batch span has one creation link per message, `messaging.batch.message_count`, and only ambient parenting, even for a one-message batch. It omits per-message and partition attributes. Immediate retries stay inside that span, and a fully recovered batch clears earlier error status. A cancellation while failed items remain retains failure status.

`BuildBatch` also supports `.Settle(callback)`: after all durable batch work and scope disposal succeed, it invokes the callback for each context inside the batch process span. Failure dispositions are already applied to native features. Use the same native wrappers and honor `SettledByHandler`; successful manual settlement takes precedence over an earlier failure disposition in the returned decisions. A settlement error propagates without retrying batch handling. `.Telemetry(process)` on a batch consumer records the [batch metrics](#batch-metrics). The existing `BuildBatch(..., activitySource)` entry point remains available for custom source composition; do not combine it with `.Tracing`, which supplies the shared source and complete endpoint metadata.

Hosted in-memory consumers configure delivery tracing automatically. Their native `Complete`, `Redeliver` and `DeadLetter` methods emit settlement spans, including manual calls. Core completion runs after durable processing and scope disposal, and skips a successfully settled delivery. For standalone `InMemoryTransport` instances, pass `tracing:` to the constructor and configure `.Tracing` on the composed consumer. In-memory native methods already trace settlement; do not additionally wrap them with `WrapSettlement`.

Native adapters that log settlement errors themselves implement `IMessageBinding.TryConsumeLoggedSettlementError` to consume a delivery-local marker for the exact exception already logged. This prevents a second pipeline failure log while preserving native logs for errors a handler catches. Clear markers before native state is reused. The in-memory adapter implements this hook; it retains a marker only when a native log was actually emitted.

See [Health checks](health-checks.md#explicit-adapters) for readiness integration with optional native connectivity and receiver-liveness adapters for Kafka, Service Bus, SQS, RabbitMQ and Google Pub/Sub. Register each adapter explicitly alongside `AddRelayerHealthChecks`, using the exact transport name declared in `AddRelayer`.

## Outbox tracing and metrics

With `AddRelayer`, sends through the PostgreSQL, MySQL or SQL Server outbox create a
`create {destination}` producer span inside the caller's trace, before serialization and
enlistment. The span's W3C creation context is stored with the row's headers. Enqueue
failures mark this span with status `Error` and `error.type = "_OTHER"`.

Direct dispatch, leased unordered recovery and ordered lane dispatch emit
`send {destination}` client spans through the configured native adapter. A native batch
has one send span with a link to every message's creation context. Single sends link to
that message's creation context. Dispatch never creates a new creation context, including
for legacy rows with missing or invalid trace headers. Existing headers are preserved.
The consumer's process span links to the enqueue span; it does not link to the dispatcher.
With no ambient consumer span, the creation context is also its parent by default.

`messaging.client.sent.messages` counts native send attempts, including dispatch retries,
and never counts enqueue. Adapters count immediately before invoking a native send API,
after validation, native customization and message or batch preparation. A cancelled
call rejected before that boundary, a preparation failure, and an unattempted batch
tail contribute zero. Amazon SQS, Amazon SNS, Kafka, RabbitMQ and Service Bus check for
cancellation after preparation and before recording send attempts or native send duration.
Each SQS or SNS batch request and each Service Bus size/session/partition split counts only
its own messages, including a failed request. RabbitMQ counts each publish individually.
A same-topic Kafka batch with no tombstones and no `KafkaRecord` transforms counts the messages supplied to each
native `ProduceAllAsync` call. A batch that contains a tombstone or a transform, or that
spans more than one topic, counts each invoked `ProduceAsync` separately, one message
each. Retries inside the native client do not add Relayer attempts.
It uses the adapter's precomputed native system and destination
dimensions. Built-in Kafka, Service Bus and in-memory adapters use this shared send instrumentation.
Standalone `MessageTracing` callers can supply `instrumentation:` to enable the same
send metrics without dependency injection. Custom adapters use `ITransportSendTracing`
and `SendTracing` for the same creation and dispatch behavior. `SendTracing.SendAsync`
and `SendBatchAsync` compose spans without counting sends. Custom adapters call
`SendTracing.RecordNativeSend(count)` at each native send boundary, using the count
actually passed to that call. Do not also call `EndpointTelemetry.RecordSent` for
the same messages.

Amazon SQS, Amazon SNS, Kafka, RabbitMQ, Service Bus, NATS JetStream and Pub/Sub also record
`messaging.client.operation.duration` in seconds for each native send call, from
invocation through acknowledgement or failure.
This includes native retries and works without an activity listener. A same-topic Kafka
batch with no tombstones and no `KafkaRecord` transforms records one duration for
`ProduceAllAsync`. A Kafka batch containing a tombstone or a transform uses individual
native sends and records each completion, so a single `SendOptions.KafkaRecord(...)`
callback changes the whole batch to one duration per message. Mixed destinations are
measured at their native send boundaries. SQS and SNS record one duration per native
request, including each batch split. RabbitMQ measures each native publish through
confirmation or failure, including every publish within a batch. Service Bus records each
`SendMessageAsync` or `SendMessagesAsync` call, including each batch split by size, session or partition.
Pub/Sub records each publish call the native topic publisher makes after forming a
request. One Relayer batch can produce several requests, and overlapping individual
sends can share a request. Publishes through `IGooglePubSubClients.PublisherFor(topic)`
also use this timing. Calls made directly on the caller-owned `PublisherApi` bypass it.
The logical batch span can cover several native calls, so its duration can differ.

Durations carry `messaging.system`, `messaging.operation.name = "send"` and
`messaging.destination.name`, plus the [broker address](#broker-address) on transports that
supply it. Failed calls, including cancellation returned by the native
client, add `error.type = "_OTHER"`; successful calls omit it. Empty batches, validation
or preparation failures before a native call, and outbox enqueue emit no send duration.
Outbox dispatch uses the same native timing, without a second measurement in the pipeline.

Custom adapters call `SendTracing.StartNativeSend()` immediately before each native send
and call the returned timer's `Complete(failed)` once in `finally`, after native completion.
Set `failed` to `true` initially and clear it only when the native await succeeds. The timer
uses precomputed endpoint tags and reads the clock only when the duration instrument has
a listener. `IsEnabled` lets concurrent adapters avoid a completion wrapper when no
measurement is needed. The timer does not create another meter or span.

The PostgreSQL, MySQL and SQL Server transaction integrations and dispatch workers also record:

- `relayer.outbox.pending`: an up-down counter of durable row-count changes observed by
  this instance. A successful commit adds its rows; a successful fenced dispatch deletion
  subtracts its rows, and so does an unordered poison transition that moves a row to dead
  storage. Rollback, retried sends, competing claims and failed completion do not subtract
  rows. A row parked on an ordered lane stays in the table and is not subtracted. Ordered
  deletions, and PostgreSQL and SQL Server recovery deletions, count only after their
  transaction commits. MySQL recovery counts each row as its fenced deletion completes.
  A PostgreSQL, SQL Server or MySQL dead-letter redrive adds back the unordered rows it restores, and a purge
  subtracts the parked ordered rows it deletes.
- `relayer.outbox.dispatch_lag`: seconds from the row's enqueue timestamp to the start
  of each native dispatch attempt. Recovery uses the original durable timestamp. Failed
  native attempts also record lag.

- `relayer.outbox.dead_lettered`: an alert counter incremented after a poison
  transition commits. Durable dead storage is authoritative if a crash loses the metric.

These store-wide metrics aggregate across stores and transports, without endpoint
or message dimensions. The pending counter is a delta, not a database snapshot: it can
be negative on an instance that recovers rows written elsewhere or before startup.
Use the [outbox backlog health check](health-checks.md) or durable store count to query
current eligible backlog. Neither enqueue nor claim reads emit a sent measurement.

### Outbox depth gauges

The PostgreSQL, SQL Server and MySQL maintenance workers publish two observable gauges,
so an alert can stay raised while dead letters wait for redrive or purge:

- `relayer.outbox.dead.depth`: rows in the store's dead table.
- `relayer.outbox.parked.depth`: parked ordered rows, each holding back its ordering key.

Each maintenance worker counts both tables once per `CleanupInterval` (one minute by default),
even when the outbox is idle and `SweepInterval` is longer. The worker counts rows only while a
listener observes either gauge. Metric collection reads the cached counts and
never queries the database. A store reports nothing until its first count succeeds; a failed
count is logged and keeps the previous value. The gauges carry `db.system.name` (`postgresql`,
`microsoft.sql_server` or `mysql`) and `relayer.outbox.store`, the name passed to
`AddRelayer*Maintenance`. The counts are store-wide, so every instance running maintenance for
the same store reports the same value: aggregate them across instances with max or last value,
not sum.
