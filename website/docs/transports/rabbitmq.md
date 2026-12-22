---
title: RabbitMQ
description: "Native RabbitMQ consumers, confirmed publishing, optional health and explicit topology validation."
---

import ReceiveResults from '../benchmarks/_rabbitmq-receive.md';
import SendResults from '../benchmarks/_confirmed-send.md';

`Relayer.RabbitMQ` wraps RabbitMQ.Client 7. Named connection lifecycle and exchange, queue and queue-binding declarations are implemented. Confirmed outgoing sends, binary CloudEvents headers, send telemetry and verified delayed-exchange scheduling are implemented. Native consumers, durable failure handling, acknowledgement telemetry and optional connectivity/liveness adapters are implemented. The real-broker conformance suite covers restart, requeue, tracing, broker recovery, outage sends and graceful drain; absent native capabilities are explicitly skipped.

## Provision native topology

```csharp
using RabbitMQ.Client;
using Relayer;
using Relayer.RabbitMQ;

services.AddRelayer(relayer => relayer.RabbitMQ("orders", rabbit =>
{
    rabbit.TopologyMode = TopologyMode.Provision; // Explicit development/bootstrap operation.
    rabbit.Options.Configure(options =>
    {
        options.ConnectionFactory = new ConnectionFactory
        {
            HostName = "localhost",
            UserName = "application",
            Password = "application",
        };
        options.Exchanges.Add(new("orders") { Type = ExchangeType.Topic });
        options.Exchanges.Add(new("orders.dead"));
        options.Queues.Add(new("orders")
        {
            Arguments = new Dictionary<string, object?>
            {
                ["x-dead-letter-exchange"] = "orders.dead",
                ["x-dead-letter-routing-key"] = "failed",
            },
        });
        options.Queues.Add(new("orders.dead"));
        options.Bindings.Add(new("orders", "orders", "placed.*"));
        options.Bindings.Add(new("orders.dead", "orders.dead", "failed"));
    });
}));
```

Run the application host to apply topology during startup. Relayer declares exchanges first, queues second and bindings last. RabbitMQ checks declaration equivalence: an existing entity with incompatible properties produces an actionable startup difference. Relayer never deletes or changes existing entities. Provisioning can create some entities before another declaration fails; it is not transactional.

Unspecified exchange properties provision a durable, non-auto-delete direct exchange. Unspecified queue properties provision a durable, non-exclusive, non-auto-delete queue. Specify native arguments directly, including DLX and queue-type arguments. RabbitMQ owns routing and dead-lettering. Native DLX settlement cannot retain Relayer error metadata; the default policy uses a confirmed dead-letter copy before acknowledging the source.

If RabbitMQ.Client cannot encode an argument value, the startup report identifies the affected exchange, queue, or binding and includes the client's error. Relayer keeps any differences it already found and continues with the remaining declarations. For example, set `x-message-ttl` to an integer number of milliseconds such as `5000`.

Queues need explicit names. Server-generated queue names and binding the default exchange are not supported by these declarations. Routing keys may be empty. Exchange and queue names occupy separate namespaces.

## Validate existing entities

The default [topology mode](../guides/topology.md) is `Validate`. RabbitMQ.Client's passive AMQP declarations can verify **existence**, but cannot read exchange type, durability, exclusivity, auto-delete, arguments or bindings. For existence-only validation, declare just names:

```csharp
services.AddRelayer(relayer => relayer.RabbitMQ("orders", rabbit =>
{
    rabbit.Options.Configure(options =>
    {
        options.ConnectionFactory = nativeConnectionFactory;
        options.Exchanges.Add(new("orders"));
        options.Queues.Add(new("orders"));
    });
}));
```

Null declaration properties mean no property expectation in `Validate`; they select the defaults above in `Provision`. Explicit properties or arguments in `Validate` produce unresolved startup differences even when the entity exists. Every binding declaration also produces an unresolved difference: AMQP has no read-only binding inspection operation. Use infrastructure tooling to verify those settings and bindings, or explicitly run `Provision` with configure permissions for native equivalence checks and binding declarations. Provisioning uses RabbitMQ's own equivalence rules, including any broker-defined exceptions.

Validation does not publish probe messages, consume messages, bind queues or create missing entities. Missing entities close their individual native channels; checks continue on other channels so one missing entity does not hide another. `None` skips topology operations; hosted startup still opens the native connection.

Queue names can use up to 255 UTF-8 bytes. In `Validate` and `Provision`, the startup report names any oversized queue declaration and shows its byte count. Relayer skips that declaration and continues checking the remaining topology.

A passive declaration can renew an unused classic queue's expiration timer (`x-expires`). When RabbitMQ reads the queue's statistics for the declaration response, it renews the queue's lease. Use `None` if startup must leave queue expiration timers untouched and you manage topology outside Relayer. [RabbitMQ's passive declaration handler](https://github.com/rabbitmq/rabbitmq-server/blob/v4.1.4/deps/rabbit/src/rabbit_amqqueue_process.erl#L1425-L1428)

## Connection ownership and native configuration

Each named registration owns one connection, created lazily during topology application or hosted startup. Resolving options, the adapter or `ITopology` does not connect. Host shutdown closes the connection. Other connections remain independent. Each topology operation disposes its channel; RabbitMQ.Client retains its own connection-level topology recovery records.

`ConnectionFactory` is passed through unchanged. Configure TLS, endpoints, heartbeats, native automatic recovery, topology recovery and `ICredentialsProvider` on that factory. Relayer does not implement another credential-refresh or recovery loop. Configure options before startup; live connection reconfiguration is not implemented.

Consumers use their native queue name as the source. The consumer source and failure destination are registered internally for confirmed failure copies. Declare or provision those queues explicitly.

## Confirmed sends

Declare a route to a queue by name, or use `exchange:routing-key` to publish through an exchange. The first colon separates the exchange from the routing key; use an empty exchange (`:queue`) for the default exchange. An exchange name in this notation cannot contain a colon. Empty routing keys are supported.

For one message type on a named RabbitMQ transport, declare each exchange and routing key pair once. For example, `orders` and `:orders` both address the same default-exchange destination. Startup rejects a configuration that declares both, as does resolving a sender without a host.

```csharp
services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.RabbitMQ("orders", rabbit =>
    {
        rabbit.Options.Configure(options => options.ConnectionFactory = nativeConnectionFactory);
        rabbit.Send<OrderPlaced>("orders:placed.eu");
    });
});

await sender.SendAsync(new OrderPlaced(orderId), options => options.RabbitMQ(properties =>
{
    properties.Priority = 3;
    properties.AppId = "billing";
}));
```

Register the message with a stable `[Message]` identity and a source-generated JSON serializer as in the [sending guide](../guides/sending.md). Topology declarations remain independent: sending does not implicitly create queues or bindings.

A single send leases one native channel exclusively and holds it until RabbitMQ.Client completes confirmation tracking. `PublisherCount` defaults to 16. A concurrent sender waits for an available channel with its cancellation token. Relayer does not share a publishing channel between concurrent sends. A batch leases one channel, admits its publishes in input order without waiting for each confirmation, then awaits every admitted native operation before releasing the channel or the caller’s borrowed storage. Each batch slot directly retains its completion operation, so batch items do not scan the shared completion pool. Each in-flight message has separate mutable properties because native flow control can pause before serialization. Each channel retains up to 256 slots and 256 awaiters. Larger batches use temporary overflow slots and a temporary awaiter array. Repeated oversized batches allocate this storage again. Slots share tracing state per destination. Batches can contain different declared destinations and immediate or native delayed messages. They can partially succeed and are not atomic: a return, nack, preparation failure or cancellation fails the batch after its admitted operations drain; cancellation does not retract messages already sent. Each native publish has its own send span and operation duration. Concurrent callers have RabbitMQ's native ordering semantics, with no ordering-by-key guarantee.

Immediate publishes use `mandatory: true` and persistent basic properties. RabbitMQ.Client propagates nacks, unroutable `basic.return` responses, protocol errors and connection failures. Confirmation is the broker's durability boundary, not proof of consumer processing. Queue/exchange durability and queue type still determine the native durability guarantees. Cancellation or a connection failure can leave delivery uncertain; Relayer does not retry a publish automatically. Native automatic recovery remains owned by RabbitMQ.Client. Relayer replaces a channel closed by a protocol error before the next send. If a late publish closes the connection with AMQP 504 during channel replacement, Relayer waits for native automatic recovery when enabled, then retries channel creation once. The wait honors cancellation and is bounded by the sum of `NetworkRecoveryInterval` and `ContinuationTimeout`. The original batch still fails and Relayer never replays its messages.

Set native channel settings through `PublisherChannelOptions` (`CreateChannelOptions`), passed unchanged. Both confirmation flags must be enabled; startup rejects disabling either. `SendOptions.RabbitMQ` exposes borrowed native `BasicProperties`. Do not retain that pooled object after the callback/send. The portable headers, serializer content type, delivery time and persistent delivery mode take precedence over conflicting native callbacks. Other native properties pass through.

CloudEvents attributes use AMQP `cloudEvents:` headers. The serializer's `content-type` becomes native `BasicProperties.ContentType`. When a direct send or batch item has no creation context, Relayer propagates the current W3C activity even without a Relayer trace listener. Existing creation `traceparent` and `tracestate` are preserved even when the native publisher instrumentation is enabled. RabbitMQ.Client 7.3.0 writes borrowed UTF-8 header slices directly into AMQP field tables. Relayer reuses a box per slice position and releases the borrowed memory when publishing finishes. Exchange names and routing keys are encoded once per endpoint. Native content types still require strings. Each publisher and retained batch slot caches up to 256 decoded content types in FIFO order. A miss allocates a string and a UTF-8 key array under D52. The limit bounds entry count, not bytes.

Send metrics remain available when message tracing is absent. The sent-message counter records each native publish attempt, including failed publishes, regardless of tracing; validation and preparation failures do not count. Only listeners enabled when a publish starts can trigger timing. Single-send duration starts immediately before native publishing, after channel acquisition and any recovery. It includes confirmation. Batch item durations start when each item is admitted after channel recovery and include its confirmation wait. Send completion sources retain at most 256 idle operations, including when continuations complete on another thread; overflow operations become collectible after their returned `ValueTask` is consumed.

Host shutdown cancels consumers and drains their durable work while publishing channels remain available. RabbitMQ starts draining its publishers after all hosted services finish their stop phase, so an outbox worker can publish during its own stop regardless of registration order. A cancellation during shutdown closes the connection to release native operations. If the stop deadline expires during connection setup, the interrupted startup cannot reopen publishing. Always start the application host before sending.

## Native delays and the outbox fallback

Native delays require the delayed-message plugin **and a successfully verified delayed exchange**. Configure an alternate delayed exchange for each ordinary exchange that needs scheduling. An empty key selects routes through the default exchange:

```csharp
rabbit.TopologyMode = TopologyMode.Provision;
rabbit.Options.Configure(options =>
{
    options.DelayedExchanges.Add("", new("orders.delayed")
    {
        Type = "x-delayed-message",
        Arguments = new Dictionary<string, object?> { ["x-delayed-type"] = "direct" },
    });
});
rabbit.Send<OrderPlaced>("orders");
```

Bind `orders.delayed` to `orders` with routing key `orders` through infrastructure tooling or native APIs before scheduling. Delayed exchange declarations pass their native durability, auto-delete and argument settings through unchanged. They do not create bindings or change the immediate destination. Do not also declare an optional delayed exchange in `Exchanges`: regular topology declarations are required and a missing plugin makes those declarations fail.

During hosted startup, explicit `Provision` verifies the alternate exchange with native `ExchangeDeclareAsync`. Only the broker's specific unknown-exchange-type response selects fallback. Permission failures, incompatible declarations and other errors fail startup. A successful declaration enables delays less than `2^32` milliseconds, rounded up to the next millisecond; immediate sends continue using the ordinary exchange. Relayer computes the remaining delay after acquiring a publisher, replacing any closed channel and running the native properties callback. If `DeliverAt` has passed by then, Relayer publishes immediately through the ordinary exchange with mandatory routing and removes any `x-delay` header.

AMQP has no read-only API to inspect installed plugins or exchange types. `None` and `Validate` therefore do not probe, create or advertise delayed exchanges, even when a plugin is installed. These modes use conservative capabilities and the existing [outbox scheduling](../guides/sending.md) fallback. When the plugin is absent in `Provision`, the alternate exchange is not created and scheduling also uses that fallback. The core requires an active outbox transaction and a due-row dispatch worker; direct future sends fail clearly when no verified native delay is available. Dispatch of a due outbox row publishes immediately through the ordinary destination.

The plugin stores delayed messages using its own native durability and routing guarantees. It cannot report eventual routability at enqueue time: delayed publishes use native confirms with `mandatory: false`. A confirm does not guarantee that a binding will exist when the delay expires, or replication of the plugin's local message store. Choose the outbox fallback when those native plugin guarantees do not meet the application's requirements.

## Send telemetry

Enable source `Relayer` and meter `Relayer`. Send destinations use `{exchange}:{routing key}`, including `:orders` for a default-exchange queue. Routing key, system, destination and configured server address/port are available to samplers when spans start. Set `ConnectionFactory.ClientProvidedName` to add [`messaging.client.id`](../guides/telemetry.md#client-id) to send, process and settle spans. Single sends preserve message creation links and use the common CloudEvents attributes. Sends record attempt counts and client operation duration, including native confirmation time; failures carry the bounded `_OTHER` error type.

RabbitMQ.Client owns transport-level publisher instrumentation. Enable `RabbitMQ.Client.Publisher` for those additional child spans; Relayer neither replaces it nor changes `RabbitMQActivitySource`'s process-wide configuration. `RabbitMQ.Client.Subscriber` supplies native delivery spans. Relayer adds durable process and actual ack/nack operations through the shared `Relayer` source without changing native tracing configuration.


## Receive and settle

```csharp
services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.RabbitMQ("orders", rabbit =>
    {
        rabbit.Options.Configure(options =>
        {
            options.ConnectionFactory = nativeConnectionFactory;
            options.Queues.Add(new("orders"));
            options.Queues.Add(new("orders.dead-letter"));
        });
        rabbit.Consume("orders", consumer =>
        {
            consumer.Concurrency(4);
            consumer.Options.ChannelOptions = new CreateChannelOptions(
                publisherConfirmationsEnabled: false,
                publisherConfirmationTrackingEnabled: false,
                consumerDispatchConcurrency: 4);
            consumer.Options.PrefetchCount = 32;
            consumer.Handler<OrderPlacedHandler>();
        });
    });
});
```

An `IHandler<TMessage>` receives one message at a time. To process several messages in one call, use a
[batch handler](#batch-handlers). `ChannelOptions` passes through unchanged; for single-message handlers, its native
`ConsumerDispatchConcurrency` must match `Concurrency`, and startup rejects a mismatch. Defaults are one callback and a
prefetch count of one. RabbitMQ.Client owns dispatch concurrency, prefetch backpressure, automatic connection
and topology recovery, and native cancellation. `Exclusive` and `Arguments` pass to `BasicConsumeAsync`.
Queue routing stays native.

`RabbitMqMessageBinding` borrows the body and reads headers lazily. `context.RabbitMQ()` exposes the original
`BasicDeliverEventArgs` through `Message` and its native `IChannel` through `Channel`. Retain neither after
the callback. Direct native settlement must set
`context.Features.GetRequired<NativeMessage<RabbitMqDelivery>>().Disposition = Disposition.SettledByHandler`
after success to prevent a second settlement. Prefer the common settlement API when native access is unnecessary.

Relayer acknowledges after handling, scoped disposal and durable failure handling finish. Default poison
handling sends to `source + ".dead-letter"`, waits for its publisher confirm, then acknowledges the original.
Set `DeadLetterEndpoint` in `consumer.Failures(new FailureOptions { DeadLetterEndpoint = "orders.errors" })` to use another declared destination.
For a consumer on `orders`, startup rejects both `orders` and `:orders` because the default exchange routes
both forms back to that queue. When using a named exchange, keep its dead-letter route clear of the source queue.
Copies retain CloudEvents,
creation context, native headers and native correlation/reply destinations, and add common error metadata. A failed or unroutable copy is logged and leaves the
source unacknowledged for a one-second backoff, then uses native `basic.nack` with `requeue: true`. The host
continues running. A delivery already settled successfully by native handler code is never settled again if later processing throws. Optional consumer health remains unhealthy while any delivery is in failure backoff, and reports the last failure until subsequent processing succeeds. Successful processing clears the prior failure even when the requeue callback is still finishing; health remains unhealthy until all failure backoffs have ended. Provision
a durable failure queue or exchange/binding before starting consumers.

Use `Failure.RetryDelays` for in-process backoff. Native nack can requeue immediately or use the configured DLX
with `requeue: false`; it cannot rewrite headers or retain Relayer error metadata. The `DeadLetter` capability
therefore stays false and configured durable `RedeliveryDelays` fail startup. Explicit immediate requeue retains
native semantics, including potentially repeated deliveries without an attempt count. The native `Redelivered`
flag is exposed unchanged and is never treated as a delivery counter. Native delayed sends do not add delayed nack.

Graceful stop starts native cancellation on every consumer in the named transport. Each consumer waits for
native cancel-ok and active callbacks before closing its settlement channel. The host's stop deadline cancels
processing. Unexpected callback failure reaches the hosted service and leaves uncertain
work unacknowledged. A connection outage that prevents acknowledgement leaves the delivery for native
redelivery without terminating the host when both `ConnectionFactory.AutomaticRecoveryEnabled` and
`ConnectionFactory.TopologyRecoveryEnabled` are true. RabbitMQ.Client restores subscriptions as part of
topology recovery. With either setting disabled, an unexpected connection shutdown faults the receiver
and reaches the hosted service even when no handler is active. Enable both settings for consumers that
must resume after an outage. Other unrecoverable native callback errors still fault the receiver. Failed poison copies on an open consumer channel use the backoff and requeue policy above.
Normal host shutdown does not fault completion. When cancellation forces the consumer channel to close before a delivery can be acknowledged, RabbitMQ requeues the unacknowledged delivery. Cancellation of that callback or an acknowledgement interrupted by the channel’s normal close does not fault consumer completion. Automatic recovery remains owned by RabbitMQ.Client.

The broker can also close only a consumer's channel, for example when application code acknowledges a message twice. RabbitMQ.Client does not reopen that channel while the connection stays open. The consumer fails at once and the failure reaches the hosted service, even when the consumer is idle, runs a handler or is paused by its circuit breaker. The exception names the queue, and its inner exception has the broker's reason.

When one consumer fails to start, for example because its queue does not exist, Relayer stops the consumers already started and throws the startup error. If any of them cannot stop, Relayer logs one `StartupRollbackFailed` error that names the transport and contains the error of every consumer that could not stop.

Process and settle destinations are the consumed queue, with names `process {queue}`, `ack {queue}` and
`nack {queue}`. Each consumer composes these operations once at startup; distinct exchanges or routing keys
create no tracing cache entries. Samplers receive the queue destination, system, operation and configured
server address/port at span creation. The delivered routing key is added only when the span requests data,
along with the delivery tag; it is not a sampler input. This replaces the previous
`{exchange}:{routing key}:{queue}` destination and routing-key sampler attributes, keeping span names bounded
for wildcard bindings such as `order.#`. Send telemetry retains its exchange/routing-key destination.
Relayer composes each consumer's handler and failure pipeline at startup. If any pipeline fails to compose,
Relayer discards the partial set. A successful retry of host startup on the same host starts one subscription
per configured consumer.

A suspended consumer callback must return `Task`. D52 treats that task as native-client boundary cost, measured
against the equivalent raw callback. The upstream [8.0 consumer API proposal](https://github.com/rabbitmq/rabbitmq-dotnet-client/issues/964) discusses a `ValueTask` boundary. `RabbitMqReceiveBenchmarks` compares native JSON receive/ack with the
registered pipeline using `MemoryDiagnoser`. Both fixed and high-cardinality routing keys use equivalent native JSON/ack work. Warm pipeline, body binding and optional health
tracking add no per-message objects of their own.

### Batch handlers

Use a [batch handler](../guides/handlers.md#batch-handlers) to process several messages in one call, for example to write them to a database together:

```csharp
rabbit.Consume("audit", consumer =>
{
    consumer.Batch(50, TimeSpan.FromMilliseconds(200)); // Up to 50 messages, at most 200 ms after the first.
    consumer.Options.PrefetchCount = 100;
    consumer.Handler<AuditHandler>();
});
```

RabbitMQ delivers one message at a time, so Relayer collects each batch in queue order. The wait starts with the first message of a batch. When it ends, the handler receives the messages that have arrived. With `TimeSpan.Zero`, the handler receives the messages that are ready.

**Set `PrefetchCount` to at least the batch size times `Concurrency`.** The broker sends no more unacknowledged messages than that, so batches could never fill with a smaller value, and startup rejects it. A higher value lets the next batch arrive while the current one runs. Zero means no limit: the broker then sends the whole queue into the application's memory.

`Concurrency` sets how many batches run at once. Leave `ConsumerDispatchConcurrency` at its default of 1, because native callbacks only collect the messages.

Failures are handled per message. Items marked with `item.Fail(error)`, unreadable bodies and unknown message types are retried or copied to the dead-letter destination, and the other messages succeed. After every message has an outcome, Relayer acknowledges each one separately. If a dead-letter copy cannot be written, the messages that are not yet acknowledged return to the queue after one second, including those that the handler had already processed. Handlers must therefore tolerate repeats.

When the connection drops, the broker delivers unacknowledged messages again after recovery. Relayer drops messages from the lost connection that no handler has received, so the next batch can be smaller than usual. A running batch finishes, and its messages are delivered again.

When the host stops, running batches finish within the stop deadline. Messages that no handler has received return to the queue at once.

RabbitMQ closes the channel when a message stays unacknowledged longer than the broker's [delivery acknowledgement timeout](https://www.rabbitmq.com/docs/consumers#acknowledgement-timeout), which is 30 minutes by default. That fails the consumer, and its unacknowledged messages return to the queue. Keep the wait plus the handling time well below it.

A batch consumer can use a [circuit breaker](#consumer-failure-circuit), which counts each message of a batch.

Startup rejects combinations that batches do not support:

- a `PrefetchCount` that is too small, or a `ConsumerDispatchConcurrency` other than 1
- consumer and global middleware, including database inboxes and transactions. The one exception is the ADO.NET and Dapper boundary for [PostgreSQL](../reference/postgres-outbox.md#batch-handlers), [SQL Server](../reference/sqlserver-store.md#batch-handlers) and [MySQL](../reference/mysql-store.md#batch-handlers), and the [EF Core boundary](../reference/ef-core-inbox.md#batch-handlers) for the same databases
- tenant propagation
- raw message mappings
- other handlers on the same consumer

Each body is copied into pooled memory, because the native client reuses its own buffer when the callback returns. It is valid until the handler returns. Each batch has one `process` span, which contains one `ack` span for each message. The [batch metrics](../guides/telemetry.md#batch-metrics) count its messages and record one processing duration.

### Consumer failure circuit

Set `consumer.Options.CircuitBreaker` to `ConsumerCircuitOptions` to pause a consumer when most of its messages fail, for example because a database is down. The native consumer is cancelled, so messages stay in the queue instead of going to the dead-letter destination, and one message tests recovery after the break. See [consumer circuit breaking](../guides/failure-handling.md#rabbitmq) for configuration, recovery and the quorum queue delivery limit.

### Start consumers later

Consumers subscribe with the host by default. Set `AutoStartConsumers = false` to bring the host up first and start them yourself through the transport's keyed `IConsumerControl`:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer.Transports;

rabbit.Options.Configure(options => options.AutoStartConsumers = false);

// After the host starts.
var consumers = app.Services.GetRequiredKeyedService<IConsumerControl>("orders");
await consumers.StartAsync(cancellationToken);
```

The host still applies topology, validates and composes every consumer, and opens the connection and publisher channels at startup, so sending works while the consumers are stopped and messages wait on their queues. `StartAsync` issues the native `basic.consume` and fails until the host signals `ApplicationStarted` and after the host stops. `StopAsync` sends `basic.cancel` and drains in-flight callbacks like host shutdown, so the same control pauses and resumes consumption; both calls do nothing when the consumers are already in that state. Host shutdown stops consumers that the control started, even when its token has expired. If startup is cancelled while rolling back a partially started group, Relayer closes the affected consumer channels. RabbitMQ requeues any unacknowledged deliveries, and acknowledgements interrupted by that channel close do not fault the host. While stopped, consumer [health](#health) reports them as unavailable.

## Inspect and redrive dead letters

Each named RabbitMQ transport registers a keyed `IDeadLetterManager`. Use it to list the dead-letter queues of the configured consumers, look at their messages, send messages back for another try, or delete them.

```csharp
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using Relayer;

// After the host starts.
var manager = host.Services.GetRequiredKeyedService<IDeadLetterManager>("orders");
var sources = manager.List();
var page = await manager.PeekAsync("orders.dead-letter", maxMessages: 20, cancellationToken: token);

var redriven = await manager.RedriveAsync("orders.dead-letter",
    message => message.MessageId == selectedMessageId,
    maxMessages: 20, cancellationToken: token);
var removed = await manager.PurgeAsync("orders.dead-letter", maxMessages: 20, cancellationToken: token);
```

The source ID is the name of the dead-letter queue. Each call uses its own channels on the transport's connection, so start the host first. The limit is 1 to 100 messages, and 20 by default. Every call starts at the head of the queue.

`MessageId` is the native `message-id` property when the sender set it, and otherwise the CloudEvents ID of the Relayer message. `Features.GetRequired<BasicGetResult>()` exposes the native properties and headers, including the [failure headers](../guides/failure-handling.md). Do not settle messages through native objects.

To serve these operations over HTTP, pass the transport name to [`MapRelayerDeadLetters`](service-bus.md#optional-http-management).

### Which queues are listed

`List` returns a queue only when Relayer knows its name:

| `DeadLetterEndpoint` | Listed queue |
| --- | --- |
| Not set | `<source>.dead-letter` |
| `orders.errors` or `:orders.errors` | `orders.errors` |
| `errors:orders` (exchange and routing key) | The queue of each entry in `options.Bindings` with exactly that exchange and routing key |

An exchange without such an entry is not listed. AMQP cannot read bindings from the broker, and `Validate` reports every declared binding as unresolved. Outside `Provision` and `None`, use the `:queue-name` form instead.

Two consumers with different source queues cannot share a dead-letter queue, because Relayer cannot tell where to redrive a message. Resolving the manager then fails.

### Peek takes and returns messages

AMQP 0-9-1 cannot read a queue without taking the messages. Peek holds the messages unacknowledged and then returns them with `basic.nack`. This has visible effects:

- Other consumers cannot receive the messages during the peek.
- The messages are marked `Redelivered`.
- There is no position to continue from. `NextCursor` is always null, and a cursor that you pass in is rejected. To see more messages, raise `maxMessages`.

:::warning Quorum queues can delete peeked messages

Before RabbitMQ 4.3, every peek counts toward a quorum queue's `x-delivery-limit`. The limit is 20 by default in RabbitMQ 4. A message over the limit is deleted, or dead-lettered if the queue has a dead-letter exchange. A filtered redrive counts in the same way for the messages that it does not select.

RabbitMQ 4.3 and later do not count these returns. They still count a message when the connection fails during the call.

Turn the limit off for quorum dead-letter queues:

```csharp
options.Queues.Add(new("orders.dead-letter")
{
    Arguments = new Dictionary<string, object?>
    {
        ["x-queue-type"] = "quorum",
        ["x-delivery-limit"] = -1,
    },
});
```

Classic queues have no delivery limit.

:::

### Redrive and purge

Redrive takes one batch of at most `maxMessages` messages and passes each one to the filter once. It publishes each selected message to the consumer's source queue and waits for the broker's confirm. Only then does it acknowledge the dead copy. Messages that the filter does not select return to the queue. A filter cannot reach messages behind the first 100, so redrive or purge the earlier ones first.

The copy keeps the body, the native properties, the headers and the creation trace context, with these exceptions:

- `CC` and `BCC` headers are removed. They would route the message to other queues too.
- `x-delivery-count` and `x-acquired-count` are removed. They describe the dead-letter queue.

A failed or unroutable publish, an exception in the filter, or a cancellation ends the call with that exception. The current message and the remaining messages stay in the dead-letter queue. Messages that were already redriven are not rolled back. RabbitMQ rejects a message whose `user-id` property names another user, so such a message cannot be redriven by this connection.

Redrive is at-least-once. If the connection fails after a confirm and before the acknowledgement, the message is in both queues. Keep handlers idempotent. Fix the cause of the failure first: a message that fails again goes back to the dead-letter queue.

Purge permanently deletes at most `maxMessages` messages from the head of the queue. To empty a whole queue, use RabbitMQ's own `queue.purge`, for example through the management UI.

If the connection closes during a call, the call fails. The broker returns every message that it had not settled.

## Health

Reference `Relayer.RabbitMQ.HealthChecks` alongside `Relayer.HealthChecks` and register before host startup:

```csharp
using Relayer.HealthChecks;

services.AddRelayerRabbitMqHealthProviders("orders"); // Exact transport name.
services.AddRelayerHealthChecks();
```

Connectivity reads the existing native connection's `IsOpen` state. It never connects independently or publishes,
consumes, settles or declares probe messages. Closed/recovering connections report unhealthy, and so does a
connection with a started consumer whose channel is closed. Liveness is
unavailable before startup, during native recovery and after shutdown; idle receivers explicitly report healthy.
Active receivers report the oldest callback's activation time across concurrent workers, so newer completions
cannot hide a stalled older callback. A consumer paused by its [circuit breaker](#consumer-failure-circuit) reports as idle. `ConsumerStallTimeout` determines when that snapshot becomes unhealthy.
Health tracking is enabled only by this optional registration. The same registration works in test hosts
that call `AddRelayerHarness()`.


## Performance validation

`RabbitMqSendBenchmarks` compares native confirmed publishing with Relayer on the same broker. `Single` measures the pre-serialized transport boundary. `Batch` compares 100 or 10,000 pre-serialized messages on one channel, admitting the native publishes before awaiting all confirmations in both paths; results are per batch (divide time and allocations by `BatchSize` for per-message values). `DefaultJson` compares `ISender.SendAsync` with raw publishing: both serialize the same model using the registered default JSON serializer and generate fresh CloudEvents metadata. Both use persistent messages, mandatory publishing and tracked publisher confirmations. A shared consumer drains both paths during measurement.

Set `RELAYER_RABBITMQ_URI` to a test broker, then run:

```shell
dotnet run -c Release --project benchmarks/Relayer.Benchmarks -- --filter '*RabbitMqSendBenchmarks*' --anyCategories DefaultJson
```

`MemoryDiagnoser` includes native-client and serializer allocations. Local results are diagnostic; adding this comparison does not establish the 5% throughput budget.

### Send pool retention

RabbitMQ retains at most 256 idle send completion objects per transport. Concurrent sends above
the bound remain supported and allocate temporary overflow state on each burst. Native completion
still controls the lifetime of borrowed message memory. Completion state is cleared and released
only after the caller consumes the returned `ValueTask`.
The bound limits object count, not bytes: retained state can keep storage sized for its largest batch.
There is no retention option.

`TransportPoolRetentionBenchmarks` measures warmed pool reuse at concurrency 1 and 256 and repeated
512-operation bursts with `MemoryDiagnoser`. Measurements isolate pooling from broker I/O and do not
establish whole-path throughput parity.

### Batch handler overhead

`RabbitMqBatchReceiveBenchmarks` compares a [batch handler](#batch-handlers) with the same batching written directly on RabbitMQ.Client. Both copy each body, open one scope for each batch, deserialize every message and acknowledge each one separately. Set `RELAYER_RABBITMQ_URI` to a disposable broker and run it with `--filter "*RabbitMqBatchReceiveBenchmarks*"`.

## Compare receive throughput

### Latest receive results

<ReceiveResults />

### Receive method

Open [RabbitMQ receive comparison](https://github.com/thomhurst/Relayer/actions/workflows/rabbitmq-receive.yml) and download `rabbitmq-receive-<sha>` from a successful run while signed in. Compare receivers from the **same run**. This measures how quickly one consumer drains a backlog with one delivery in flight. It cannot predict throughput with higher prefetch or concurrent handlers.

| Receiver | Manual acknowledgement after processing |
| --- | --- |
| RabbitMQ.Client 7.3.0 | Async consumer callback, System.Text.Json and single-delivery `BasicAckAsync` |
| Relayer at the recorded commit | Typed handler and native RabbitMQ settlement |
| [MassTransit.RabbitMQ 8.5.13](https://github.com/MassTransit/MassTransit/blob/74a143bdf21c491de30066ee6645a8c6f6097925/src/Transports/MassTransit.RabbitMqTransport/RabbitMqTransport/RabbitMqReceiveLockContext.cs) | Raw JSON endpoint with one handler |
| [Rebus.RabbitMq 11.0.0](https://github.com/rebus-org/Rebus.RabbitMq/blob/7e8933d9d242b9d972502f2796ef1303c4b0bc46/Rebus.RabbitMq/RabbitMq/RabbitMqTransport.cs#L559) with Rebus 8.10.0 | One TPL worker, one delivery attempt |
| [WolverineFx.RabbitMQ 7.1.1](https://github.com/jasperfx/wolverine/blob/a5e99670a431b0f9bab07895ef745da6140d888f/src/Transports/RabbitMQ/Wolverine.RabbitMQ/Internal/RabbitMqListener.cs#L104) | Inline handler with runtime compilation |
| [Brighter RMQ Async 10.8.2](https://github.com/BrighterCommand/Brighter/blob/d79d5cd70fe830d061f382ad5c416056c055d304/src/Paramore.Brighter.MessagingGateway.RMQ.Async/RmqMessageConsumer.cs#L177-L188) | Gateway only. The fixture deserializes the body, records completion and calls `AcknowledgeAsync`. It excludes command dispatch. |
| CAP | Outside this workload. No database transaction or outbox participates. |

Each process seeds a fresh durable classic queue with 1,101 persistent JSON messages and waits for mandatory publisher confirms before starting the receiver. Every row uses the same System.Text.Json payloads (`{"Value":1}` through `{"Value":1101}`), CloudEvents and Rebus headers, prefetch 1, concurrency 1, individual acknowledgements and no application retries. Use healthy runs only. Connection recovery policies differ. Brighter polls with a 25 ms receive timeout. Its [5 ms polling delay](https://github.com/BrighterCommand/Brighter/blob/d79d5cd70fe830d061f382ad5c416056c055d304/src/Paramore.Brighter.MessagingGateway.RMQ.Async/PullConsumer.cs#L110-L137) and OS timer resolution can dominate the interval.

The first handler time includes receiver setup through the first completion, excluding process launch and seeding. After 101 warmup deliveries, the next 1,000 intervals measure time between consecutive handler completions. Each includes settlement of the previous delivery and dispatch of the next. The last acknowledgement falls outside timing. The run rejects missing, repeated or out-of-order IDs and checks for an empty queue with no consumers after shutdown.

`samples.csv` reports messages per second, p50/p95/p99 intervals in microseconds, process allocations per receive, CPU seconds per million, ending working set and first handler time. CPU timer granularity can yield zero on short samples. `ranges.csv` shows the minimum, median and maximum of three fresh processes per receiver. Rounds follow table order, reverse order, then start at Rebus and wrap around. These are diagnostic measurements. The 5% overhead budget remains a target.

**Native AOT** remains untested for every receiver. This .NET 10 JIT harness uses dynamic compilation for Wolverine.

### Reproduce the receive comparison

Run from the repository root with Docker, PowerShell 7 and the SDK selected by `global.json`. Wait for the disposable broker to start before running the script.

```powershell
docker run --rm -d --name receive-test --cpus 2 --memory 1g -p 127.0.0.1:5672:5672 rabbitmq@sha256:b736d649308e1b3e1a116c3f36986b605ee3d03e88f10166be2900083d2e63f2
$env:RELAYER_RABBITMQ_URI = 'amqp://guest:guest@127.0.0.1:5672'
pwsh scripts/Compare-RabbitMqReceive.ps1 -OutputDirectory ../receive-results
docker stop receive-test
```

The hosted job uses Ubuntu 24.04 and RabbitMQ 4.1.4 with default broker settings. Runner hardware varies. Match the commit, CPU, memory, runtime, broker configuration and packages in `host.txt`, `broker.txt` and `packages.txt` before comparing runs.

## Compare confirmed direct sends

### Latest send results

<SendResults />

### Send method

Open [Confirmed RabbitMQ sends](https://github.com/thomhurst/Relayer/actions/workflows/confirmed-send.yml), select a successful run on the revision you want, and download the `confirmed-send-<sha>` artifact while signed in. Compare rows from the **same run**. The 5% throughput budget is a target. This experiment measures one synchronous sequence of publisher confirms and cannot establish a general ranking.

| Sender | Confirmed direct send | Receive in the send run | Transactional outbox |
| --- | --- | --- | --- |
| RabbitMQ.Client 7.3.0 | Native baseline | Unmeasured | No native database outbox |
| Relayer at the recorded commit | Measured against that baseline | Unmeasured | Unmeasured |
| [MassTransit.RabbitMQ 8.5.13](https://github.com/MassTransit/MassTransit/blob/74a143bdf21c491de30066ee6645a8c6f6097925/src/Transports/MassTransit.RabbitMqTransport/RabbitMqTransport/RabbitMqChannelContext.cs#L43-L78) | Queue endpoint with raw JSON, mandatory routing and awaited confirms | Unmeasured | Unmeasured |
| [Rebus.RabbitMq 11.0.0](https://github.com/rebus-org/Rebus.RabbitMq/blob/7e8933d9d242b9d972502f2796ef1303c4b0bc46/Rebus.RabbitMq/RabbitMq/RabbitMqTransport.cs#L890-L950) with Rebus 8.10.0 | One-way client with publisher confirms and mandatory delivery | Unmeasured | Unmeasured |
| [WolverineFx.RabbitMQ 7.1.1](https://github.com/jasperfx/wolverine/blob/a5e99670a431b0f9bab07895ef745da6140d888f/src/Transports/RabbitMQ/Wolverine.RabbitMQ/Internal/RabbitMqSender.cs#L104-L115) | Excluded. Enabling tracked confirms alone leaves ordinary inline queue sends non-mandatory. Mandatory routing applies to serverless outbox sends and requeue copies. | Unmeasured | Unmeasured |
| [Brighter RMQ Async 10.8.2](https://github.com/BrighterCommand/Brighter/blob/d79d5cd70fe830d061f382ad5c416056c055d304/src/Paramore.Brighter.MessagingGateway.RMQ.Async/RmqMessageProducer.cs#L202-L211) | Excluded. The producer uses the [publisher's default](https://github.com/BrighterCommand/Brighter/blob/d79d5cd70fe830d061f382ad5c416056c055d304/src/Paramore.Brighter.MessagingGateway.RMQ.Async/RmqMessagePublisher.cs#L94-L111) of `mandatory: false`. RabbitMQ can confirm an unroutable message. | Unmeasured | Unmeasured |
| CAP | Outside this direct-send comparison | Outside this comparison | Unmeasured |

**Native AOT** is untested here. All four senders use the .NET 10 JIT. Missing measurements say nothing about library support.

### Reproduce the run

From the repository root at the artifact commit, use PowerShell 7, Docker, the SDK in `global.json` and the .NET 10 runtime recorded in `samples.csv`. Use a free local port.

```powershell
$image = 'rabbitmq@sha256:b736d649308e1b3e1a116c3f36986b605ee3d03e88f10166be2900083d2e63f2'
$broker = docker run --rm -d --cpus 2 --memory 1g -p 127.0.0.1:5672:5672 $image
if ($LASTEXITCODE) { throw 'RabbitMQ failed to start.' }
try {
    $deadline = (Get-Date).AddMinutes(1)
    do {
        Start-Sleep -Seconds 2
        docker exec $broker rabbitmq-diagnostics -q check_running 2>$null
    } while ($LASTEXITCODE -and (Get-Date) -lt $deadline)
    if ($LASTEXITCODE) { throw 'RabbitMQ did not become ready.' }
    $env:RELAYER_RABBITMQ_URI = 'amqp://guest:guest@127.0.0.1:5672'
    pwsh scripts/Compare-RabbitMqSend.ps1 -OutputDirectory (Join-Path ([IO.Path]::GetTempPath()) 'confirmed-send')
} finally {
    docker stop $broker
}
```

The [workflow](https://github.com/thomhurst/Relayer/blob/main/.github/workflows/confirmed-send.yml) uses Ubuntu 24.04 and one RabbitMQ 4.1.4 container with default settings, two CPUs and 1 GiB RAM. Hosted CPU models and disk latency vary. Match `host.txt` and `broker.txt` for a hardware-controlled repeat. Each run starts twelve fresh processes in three rounds. The first follows table order, the second reverses it and the third runs Relayer, native, Rebus, then MassTransit.

Each sender uses RabbitMQ.Client 7.3.0 and System.Text.Json to publish order 42 for `customer-1` to a fresh durable classic queue. Each publish is persistent and mandatory. The sender awaits one tracked confirm before sending again. There is no batching, application retry or RabbitMQ.Client automatic recovery. MassTransit retains its transport retry policy for connection failures. Use healthy runs only.

The native and Relayer paths reuse the BenchmarkDotNet JSON methods, including Relayer CloudEvents envelope generation. Rebus uses its own headers and the same default exchange. MassTransit uses its own headers and binds a queue through a same-name fanout exchange. These routing, metadata and startup differences contribute to the measurements. After timing, the reader checks persistence, content type, exact JSON bytes and 1,101 distinct IDs (CloudEvents ID for native and Relayer, AMQP message ID for MassTransit and Rebus). Any mismatch invalidates the run.

### Read the artifact

- `protocol.md` preserves these settings and exclusions for the hosted run. `packages.txt` records resolved dependencies.
- `samples.csv` records sender setup through first confirmation in milliseconds, including shared serializer setup. Process launch, broker startup and verifier connection are excluded. After 100 additional warmups, 1,000 sends determine throughput and nearest-rank p50, p95 and p99 confirmation latency in microseconds.
- Allocation bytes per send, CPU seconds extrapolated to one million sends and final working set in bytes cover the client process, including native client and runtime activity. Short samples make CPU estimates noisy. These figures cannot isolate pipeline allocations.
- `ranges.csv` gives minimum, median and maximum across three samples per sender. Compare spread before interpreting differences. This closed-loop workload includes disk and network latency and excludes concurrent producers, consumer work and crash recovery.
