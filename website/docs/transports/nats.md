---
title: NATS JetStream
description: "Confirmed native JetStream sends, durable pull consumers and explicit topology."
---

`Relayer.Nats` wraps NATS.Net 3.4.1 with owned named connections, confirmed JetStream publications, durable pull consumers and confirmed acknowledgements. Enable JetStream on the server (`nats-server -js`). The [hosted Linux comparison](https://github.com/thomhurst/Relayer/actions/runs/42847435555) accepted in [#468](https://github.com/thomhurst/Relayer/pull/468) measured complete-path mean overhead of 1.05% for synchronously driven confirmed sends, 2.62% for naturally awaited sends and 1.49% for confirmed receive. Reported native/Relayer allocations were 2856/2856 B for both send comparisons and 5510/5509 B for receive. Those means support the 5% budget on that runner; allocation pins and sampled stacks supplement the comparison without proving the absence of every occasional allocation. No performance exception was accepted. Earlier measurements and the pending attribution status are superseded by that run. An unexplained historical Native AOT initial-connect failure remains documented in [#313](https://github.com/thomhurst/Relayer/issues/313#issuecomment-6765026417); later successful executions do not establish its cause.

## Register sends and a durable consumer

```csharp
using Microsoft.Extensions.Options;
using NATS.Client.Core;
using NATS.Client.JetStream.Models;
using Relayer;
using Relayer.Nats;

services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.Nats("events", nats =>
    {
        nats.TopologyMode = TopologyMode.Provision;
        nats.Options.Configure(options =>
        {
            options.ConnectionOptions = new NatsOpts { Url = "nats://localhost:4222" };
            options.Streams.Add(new("orders")
            {
                Configuration = new StreamConfig("orders", ["orders.placed", "orders.dead"]),
            });
            options.Consumers.Add(new("orders", "billing")
            {
                Configuration = new ConsumerConfig("billing") { FilterSubject = "orders.placed" },
            });
        });
        nats.Send<OrderPlaced>("orders.placed");
        nats.Consume("billing", consumer =>
        {
            consumer.Options.Stream = "orders";
            consumer.Failures(new()
            {
                RetryDelays = new[] { TimeSpan.FromSeconds(1) },
                DeadLetterEndpoint = "orders.dead",
            });
            consumer.Handler<BillingHandler>();
        });
    });
});
```

Register source-generated JSON serialization as described in [serialization](../guides/messages.md). Send routes use concrete publish subjects; consumers select a declared durable consumer and its stream. A topology consumer declaration alone does not start a receiver.

`ConnectionOptions` passes `NatsOpts` unchanged, including authentication, TLS, logger factory, header case sensitivity and native recovery. Optional `JetStreamOptions` passes `NatsJSOpts` unchanged, including domains, API prefixes and timeouts. `PublishOptions` passes native `NatsJSPubOpts` unchanged to every publication on that named transport, including its retry policy. DI resolution does not connect. Relayer closes only its own named connection.

NATS.Net 3.4.0 always uses TLS for `tls://` and `wss://` URLs. In the default `TlsMode.Auto`, either scheme requires TLS for all servers in the pool. Use `TlsMode.Prefer` if a mixed pool intentionally includes plaintext URLs. For TLS upgrades after INFO against servers older than 2.12, list all cluster servers explicitly to keep failover available during initial discovery. See the [NATS.Net 3.4.0 release notes](https://github.com/nats-io/nats.net/releases/tag/v3.4.0) for the full set of changes.

Relayer builds every receive pipeline before registering the named transport's workers. If pipeline configuration throws, retrying startup on the same host rebuilds the pipelines from the declarations. If native startup fails, for example because a durable consumer is missing, retrying after correcting the error reuses the fully configured workers. When native startup fails, Relayer stops the consumers that did start, closes the connection and throws the startup error. If a consumer cannot stop or the connection cannot close, it logs those errors as `StartupRollbackFailed`.

## Delivery and failure boundaries

Sends await native JetStream publication acknowledgements. Borrowed payload/header storage remains owned by the caller until completion. `SendBatchAsync` starts individual confirmed publications in input order. For one subject, it pipelines up to 64 publications at a time. Mixed subjects send sequentially. A batch is not atomic. After a failure or cancellation, Relayer waits for all started publications before returning. Later messages in the same window may succeed even if an earlier send fails. Allow for duplicates on retry.

When tracing is enabled, a batch for one subject emits a logical send span with the batch count and links to each message's creation context. A batch across subjects emits per-message send spans. See [send tracing](../guides/sending.md#send-tracing).

Receivers require durable pull consumers with explicit per-message acknowledgement, full payloads and unlimited `MaxDeliver`. Unsupported modes fail before consumption: auto/no acknowledgement can settle before durable work, and finite `MaxDeliver` can strand a poison message before its durable failure copy succeeds. Native flow control, delivery attempts, reconnect and acknowledgement timing remain NATS behavior. Configure `AckWait` for the processing duration, or call native `AckProgressAsync` through the delivery feature for long work; Relayer adds no renewal loop.

`consumer.Options.Settings` passes native `NatsJSConsumeOpts` unchanged. `DrainOnCancel = true` is required and enabled by default. `Concurrency(n)` starts `n` native pull enumerations against the durable consumer, each processing one delivery at a time. To handle several messages in one call, use a [batch handler](#batch-handlers). Native buffer limits apply per enumeration. Shutdown requests pull cancellation for every durable consumer before waiting for workers to drain. JetStream drains through its native protocol. When the stop deadline expires, Relayer cancels the token of every running handler and `StopAsync` reports the cancellation. Disposing the transport afterwards waits for those handlers to end and does not report it again. Incomplete work remains available for native redelivery.

Hosted NATS keeps its connection open until all hosted services finish `StopAsync`, including for send-only registrations. Handlers in other hosted consumers can flush buffered JetStream sends within the shutdown deadline, even when services stop concurrently.
If shutdown starts with an expired token, NATS can still begin shutdown when no other transport lifecycle operation is running. It requests pull cancellation and closes the connection in `StoppedAsync` when all consumers have drained, including for send-only registrations.

Starting an already running transport returns without probing the connection; native reconnect remains responsible for an outage. If a bounded stop is canceled while native drain is still running, the next start waits for that shutdown to finish before opening a fresh connection and restarting the durable pull consumers. Cancellation of the new start still propagates. Relayer logs a non-cancellation confirmed ACK failure and marks the settlement and process spans as failed. The process duration records `error.type = "_OTHER"`. Native NATS acknowledgement telemetry also records the error. Consumption continues, and native `AckWait` controls redelivery if the server did not receive the ACK. Relayer does not retry ACKs or undo durable work. Handlers must be idempotent: if the server did not receive an ACK, redelivery can execute the handler again after its side effects are already durable. An exception escaping message processing, failure-copy publication or settlement is logged and leaves the delivery unacknowledged. Consumption continues; native `AckWait` controls redelivery without a Relayer retry loop. An unavailable dead-letter destination therefore produces repeated errors until it is restored; monitor these errors and pending acknowledgements. Processing cancellation still aborts the worker, and faults from the native pull enumerator fault the hosted consumer and cancel sibling pull enumerations.

Poison messages use the existing core failure pipeline: in-process `RetryDelays`, then a copy to the required `DeadLetterEndpoint` subject, confirmed before ACK of the original. Ensure that subject is captured by a JetStream stream. Copy/ACK failure can duplicate the copy at the at-least-once boundary. Original bodies, CloudEvents identity and creation context survive, including malformed envelopes. Copies omit the original native `Nats-Msg-Id` so stream-wide deduplication cannot suppress a dead-letter copy to another subject in the same stream.

At startup, Relayer asks JetStream which streams capture the dead-letter subject. If the consumer's own stream captures it, Relayer reads that stream's input subject transform and checks the stored subject against the durable consumer's filters, including wildcards and multiple filters. Startup fails if the consumer can receive the dead-letter copy. Narrow the consumer filter or choose a different dead-letter subject. An unfiltered consumer needs a dead-letter subject outside its stream.

Relayer checks literal transform destinations. If the transform applies to the dead-letter subject and uses a destination template, such as a wildcard substitution or a mapping function, startup fails because Relayer cannot validate the stored subject. Choose a dead-letter subject outside the transform or configure a literal destination that the consumer excludes.

This check requires permission to request `$JS.API.STREAM.NAMES` when a dead-letter subject is configured and `$JS.API.STREAM.INFO.<stream>` when the consumer's own stream captures it. With a custom JetStream API prefix, grant the equivalent permissions under that prefix.

JetStream NAK cannot persist changed failure headers. Portable `RedeliveryDelays` and portable manual retry therefore fail explicitly; use in-process retries and durable dead-letter copies. Native NAK remains accessible through `context.Nats().Message`. Relayer does not advertise native dead-lettering with error metadata, portable keyed ordering, native transactions, scheduled sends or tombstones. Use the durable outbox for scheduling. Subject/stream order remains native, without a portable per-key guarantee.

### Batch handlers

Use a [batch handler](../guides/handlers.md#batch-handlers) to process several messages in one call, for example to write them to a database together:

```csharp
nats.Consume("audit", consumer =>
{
    consumer.Options.Stream = "events";
    consumer.Batch(100, TimeSpan.FromSeconds(2)); // Up to 100 messages, after at most 2 seconds.
    consumer.Failures(new() { DeadLetterEndpoint = "events.dead" });
    consumer.Handler<AuditHandler>();
});
```

A batch holds the messages of one native fetch, and `Concurrency` sets how many batches run at once. `Batch` sets the native `MaxMsgs` and `Expires`:

- **A wait of at least one second** runs the handler when the batch is full or the wait ends, whichever is first. The wait starts when Relayer asks for the batch, not when its first message arrives. The NATS client does not support shorter waits.
- **`TimeSpan.Zero`** runs the handler with the messages that are ready. When none is ready, the server holds one request until the next message arrives, so an idle consumer does not poll.

**`AckWait` on the durable consumer must cover the wait and the whole batch:** the handler call, its in-process retries and their delays, dead-letter copies and the acknowledgements. Relayer does not extend it. If it expires first, NATS delivers the messages again. Startup fails if the wait alone is not shorter than `AckWait`.

Failures are handled per message. Items marked with `item.Fail(error)`, unreadable bodies and unknown message types are retried or copied to the dead-letter subject, and the other messages succeed. After every message has an outcome, Relayer confirms each one with its own acknowledgement. It sends the acknowledgements of a batch together and then waits for all of them. If one acknowledgement fails, only that message returns after `AckWait`. If a dead-letter copy cannot be written, or the host's stop deadline passes, the messages that are not yet acknowledged return. Handlers must therefore tolerate repeats of messages that had already succeeded.

When the host stops, the consumer stops fetching and finishes the batch that it has received. If a batch is still filling, Relayer gives it up to one second to finish and then handles what arrived. A message that the server sends at the moment when an idle consumer stops can return after `AckWait`.

A batch consumer can use a [circuit breaker](#consumer-failure-circuit), which counts each message of a batch.

Startup rejects combinations that batches do not support:

- a wait between zero and one second
- `MaxMsgs`, `MaxBytes`, `Expires`, `ThresholdMsgs` or `ThresholdBytes` in `Settings` that conflict with `Batch`. `Expires` is allowed with a wait of `TimeSpan.Zero`, where it limits how long one idle request stays open (30 seconds by default, at least one second).
- an `IdleHeartbeat` in `Settings` above half of the batch wait, or of `Expires` with a wait of `TimeSpan.Zero`
- a size above the durable consumer's `MaxBatch` or `MaxAckPending`, or a wait above its `MaxExpires`. With a wait of `TimeSpan.Zero`, the idle request must fit: set `Expires` in `Settings` to at most `MaxExpires` when that limit is below 30 seconds.
- a durable consumer with the pinned-client priority policy
- consumer and global middleware, including database inboxes and transactions. The one exception is the ADO.NET and Dapper boundary for [PostgreSQL](../reference/postgres-outbox.md#batch-handlers), [SQL Server](../reference/sqlserver-store.md#batch-handlers) and [MySQL](../reference/mysql-store.md#batch-handlers), and the [EF Core boundary](../reference/ef-core-inbox.md#batch-handlers) for the same databases
- tenant propagation
- raw message mappings
- other handlers on the same consumer

If the server stops answering for the consumer, for example because the consumer was deleted, Relayer retries with a growing delay. After `Settings.MaxConsecutive503Errors` attempts (default 10) the consumer fails, as a single-message consumer does.

Each batch has one `process` span, which contains one `ack` span for each message. The [batch metrics](../guides/telemetry.md#batch-metrics) count its messages and record one processing duration. The [liveness check](#health) measures the time of a whole batch.

### Consumer failure circuit

Set `consumer.Options.CircuitBreaker` to `ConsumerCircuitOptions` to pause a consumer when most of its messages fail, for example because a database is down. The consumer stops pulling, so messages stay in the stream instead of going to the dead-letter subject, and one message tests recovery after the break. Relayer returns unfinished messages with a confirmed native NAK. See [consumer circuit breaking](../guides/failure-handling.md#nats-jetstream) for configuration and recovery.

## Inspect and redrive dead letters

Each named NATS transport registers a keyed `IDeadLetterManager`. Use it to list the dead-letter subjects of the configured consumers, look at their messages, send messages back for another try, or delete them.

```csharp
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.Core;
using NATS.Client.JetStream.Models;
using Relayer;

// After the host starts.
var manager = host.Services.GetRequiredKeyedService<IDeadLetterManager>("events");
var sources = manager.List();
var page = await manager.PeekAsync("orders.dead", maxMessages: 20, cancellationToken: token);
var stored = page.Messages[0].Features.GetRequired<StoredMessage>();
var headers = page.Messages[0].Features.GetRequired<NatsHeaders>();

var redriven = await manager.RedriveAsync("orders.dead",
    message => message.MessageId == selectedMessageId,
    maxMessages: 20, cancellationToken: token);
var removed = await manager.PurgeAsync("orders.dead", maxMessages: 20, cancellationToken: token);
```

The source ID is the `DeadLetterEndpoint` subject. Consumers can share one, and several can share a stream. `Destination` names the streams of the consumers, because each message returns to its own subject. Calls use the transport's connection, so start the host first. The limit is 1 to 100 messages, and 20 by default.

`MessageId` is the message's sequence in the dead-letter stream. `StoredMessage` holds the stored subject, sequence and time. `NatsHeaders` holds the headers, including the CloudEvents attributes and the [failure headers](../guides/failure-handling.md).

Peek changes nothing in the stream. Pass `NextCursor` to read the next page; it is null at the end.

`RedriveAsync` and `PurgeAsync` start at the oldest message of the subject and examine at most `maxMessages` messages. To redrive a message on a later page, pass the cursor that you used to read that page to `RedriveFromAsync`:

```csharp
var firstPage = await manager.PeekAsync("orders.dead", maxMessages: 100, cancellationToken: token);

if (firstPage.NextCursor is { } cursor)
{
    var secondPage = await manager.PeekAsync("orders.dead", 100, cursor, token);
    var selectedId = secondPage.Messages[0].MessageId;

    // Starts where the second page starts. The messages of the first page stay unchanged.
    await manager.RedriveFromAsync("orders.dead", cursor,
        message => message.MessageId == selectedId, maxMessages: 100, token);
}
```

Do not pass `secondPage.NextCursor`: it starts after that page. A cursor of another subject, or one that is not valid, throws `ArgumentException`. Purge has no cursor and no filter, so inspect the oldest messages before you call it.

To serve these operations over HTTP, pass the transport name to [`MapRelayerDeadLetters`](service-bus.md#optional-http-management).

### Where a redriven message goes

Relayer records the subject on which the consumer received a message in the `relayer.failure.subject` header of the dead-letter copy. Redrive publishes to that subject. Anyone who can publish to the dead-letter subject can set this header, so redrive accepts only a subject that a consumer of this dead-letter subject can receive. The consumer's stream must capture the subject, and the consumer's filter must match it as the stream stores it. Otherwise the call fails and the message stays in place. A wildcard does not include subjects that start with `$`, such as the JetStream API.

A mirror, or a stream with sources, does not list the subjects of its origin. To redrive messages of a consumer on such a stream, give the consumer a filter that does not start with a wildcard, such as `orders.>`. The call fails if a subject transform of the mirror, the source or the stream that captures the subject can rewrite it. It also fails if the stream that captures the subject does not feed the consumer's stream, for example because the subject has moved to another stream. The message stays in place.

Relayer cannot read the configuration of an origin in another account or JetStream domain. It sends the origin's name with the message, and JetStream accepts the message only if a stream with that name captures the subject. If several such origins are possible, the call fails.

Redrive reads the configuration of the consumers and their streams, so the connection needs permission for the JetStream stream and consumer info requests.

Copies from earlier Relayer versions do not have this header. Redrive then uses the consumer's filter if it is one literal subject, such as `orders.placed`. With a wildcard, several filters or no filter, the call fails and the message stays in place. The same applies if a stream transform rewrites the dead-letter subject. Use the filter argument to leave these messages out.

:::warning Every consumer of the subject receives the message

JetStream cannot publish to one consumer. A redriven message goes to every consumer whose filter matches the subject, including those that handled it before. Keep all of those handlers idempotent.

:::

If the consumer's own stream has a subject transform, the consumer receives the rewritten subject, and redrive publishes to that one. Publishing applies the transform again. The call fails and the message stays in place when the stream does not capture that subject, when the consumer's filter does not match the result, or when the transform's destination is a template such as `orders.processed.>`. Leave such messages out with the filter argument, and publish them again yourself to a subject that the stream captures.

### Redrive and purge

Redrive passes each message to the filter once. It publishes each selected message, waits for the JetStream acknowledgement, and only then deletes the dead-letter copy. The new message keeps the body, the headers and the creation trace context. Relayer removes the same native publish controls as for [dead-letter copies](#native-access-and-tracing), such as `Nats-Msg-Id` and `Nats-TTL`. It then sets `Nats-Expected-Stream` to the stream that must accept the message.

A failed publish, an exception in the filter, or a cancellation ends the call with that exception. The current message and the remaining messages stay in place. Messages that were already redriven are not rolled back. Fix the cause of the failure first: a message that fails again goes back to the dead-letter subject.

Redrive is at-least-once. If JetStream accepts the message but does not confirm the deletion, the error names the message, and another redrive can send it again.

Purge permanently deletes at most `maxMessages` of the oldest messages of the subject. It does not touch other subjects in the stream.

A stream with `DenyDelete` rejects redrive, and a stream with `DenyPurge` rejects purge. A `Sealed` stream rejects both. Relayer checks this before it changes anything and names the setting.

A dead-letter subject that a stream transform rewrites works when the destination is literal. With a template destination, such as `archive.>`, Relayer cannot tell which messages belong to the subject, and the call fails.

The call also fails if the transform can store another subject of the stream under the same stored subject. For example, a transform from `dead.*` to `archive.dead` merges `dead.orders` and `dead.billing`, so purging one would delete the messages of the other. Nothing is read or changed. Store each dead-letter subject under its own subject.

The same applies if the stream has `Sources` and one of them can add messages under the stored subject. A source without a filter or subject transform can add any subject. Limit each source to subjects other than the dead-letter subject, for example with `FilterSubject = "orders.>"`, or store dead letters in a stream without sources.

### Permissions

The connection needs permission to publish to these subjects, or to the equivalent ones under a custom JetStream API prefix:

| Subject | Used by |
| --- | --- |
| `$JS.API.STREAM.NAMES` | Every operation |
| `$JS.API.STREAM.INFO.<dead-letter stream>` | Every operation |
| `$JS.API.STREAM.MSG.GET.<dead-letter stream>` | Every operation |
| `$JS.API.STREAM.MSG.DELETE.<dead-letter stream>` | Redrive |
| `$JS.API.STREAM.PURGE.<dead-letter stream>` | Purge |
| `$JS.API.STREAM.INFO.<consumer's stream>` | Redrive |
| `$JS.API.CONSUMER.INFO.<stream>.<consumer>` | Redrive |
| `$JS.API.STREAM.INFO.<origin stream>` | Redrive for a consumer on a mirror or a stream with sources. Includes the streams between the consumer's stream and the origin |
| The original subjects | Redrive |

Grant the delete permission before you redrive. Without it, each redrive publishes the message again and the dead-letter copy stays.

## Health

Reference `Relayer.Nats.HealthChecks` alongside `Relayer.HealthChecks` and register before host startup:

```csharp
using Relayer.HealthChecks;
using Relayer.Nats;

services.AddRelayerNatsHealthProviders("events"); // Exact transport name.
services.AddRelayerHealthChecks();
```

The connectivity check reads `INatsConnection.ConnectionState` from the transport's existing connection. It opens no connection and sends no message. Only `Open` is healthy, so the transport is unhealthy before startup, while the server is unreachable and after shutdown. It becomes healthy again after the native client reconnects.

When the server closes the connection, the native client notices at once. When the network drops without closing it, the client notices only after its pings go unanswered. That takes up to `PingInterval` × (`MaxPingOut` + 1), about six minutes with the native defaults. Set a shorter `PingInterval` in `ConnectionOptions` to find these failures sooner.

The liveness check reports each consumer as follows:

| Consumer | Result |
| --- | --- |
| Every pull loop waits for a message | Healthy (idle) |
| A handler is running | Healthy until the oldest running message reaches `ConsumerStallTimeout`, then unhealthy. Newer messages that complete do not hide it. |
| Paused by its [circuit breaker](#consumer-failure-circuit) | Healthy (idle). The `relayer.circuit.state` metric reports the pause. |
| Connection not open, host not started, or consumer stopped | Unhealthy |
| Native receive failed, for example because the durable consumer was deleted during a pull | Unhealthy, with the native exception |

Time in `RetryDelays` counts as running time, so set `ConsumerStallTimeout` above the longest expected handler time including its retries. The checks do not query the JetStream API. Use [topology validation](#topology-modes) to check that streams and durable consumers exist.

## Native access and tracing

```csharp
var delivery = context.Nats();
var nativeMessage = delivery.Message;
var nativeConsumer = delivery.Consumer;

await sender.SendWithoutOutboxAsync(order,
    options => options.Nats(headers => headers["application-header"] = "value"), ct);
```

The original native message exposes its connection. Delivery objects are borrowed until processing returns. Send callbacks receive reusable native `NatsHeaders` immediately before publication; do not retain them. CloudEvents attributes use `ce-` headers. Dead-letter copies preserve native header value lists and omit the original stream-wide deduplication ID (`Nats-Msg-Id`), native publication preconditions (`Nats-Expected-*`) and destructive rollup commands (`Nats-Rollup`), including values injected by transport-wide publication options. Copies also omit `Nats-TTL`, so the dead-letter stream applies its own retention policy and can accept the copy with per-message TTL disabled. Relayer strips JetStream schedule and purge headers (`Nats-Schedule`, `Nats-Schedule-*` and `Nats-Scheduler`) so the copy is an ordinary publication, even when the destination stream has scheduling disabled. Ordinary sends retain their configured native options and headers. Relayer telemetry uses `messaging.system = nats`, the publish subject for sends, and the native stream/durable subscription for processing and settlement. Its public native context-aware serializer hook preserves stored `traceparent`/`tracestate` even with NATS instrumentation enabled, so dispatch and failure copies keep their creation context.

## Topology modes

`None` makes no topology requests. `Validate` reads stream/consumer information only. Name-only declarations check existence. With `Configuration`, validation compares native generated JSON settings, normalizes JetStream scalar defaults and unordered subject sets, and ignores server-owned `_nats.*` metadata. For a stream without a mirror or sources, omitting subjects is equivalent to declaring the stream name as its only subject. A mirror or sourced stream with no subjects keeps its empty subject set. For a stream without a mirror or sources, an omitted duplicate window accepts any stored value that JetStream could have chosen as its default. This covers the two-minute default and shorter windows set by the server limit or stream maximum age. Set `DuplicateWindow` explicitly to require an exact match. Validation treats an omitted persistence mode as `StreamConfigPersistMode.Default`. An `Async` declaration requires a stream configured with `Async`. Differences identify the entity, setting and expected/actual values. Validation never publishes probes or changes settings.

When a consumer's `Configuration` leaves `MaxAckPending` or `InactiveThreshold` at zero, `Validate` uses the live stream's consumer limits for those settings, including on externally managed streams. Explicit consumer values must match the broker. To validate inherited settings, grant permission to request `$JS.API.STREAM.INFO.<stream>` or the equivalent subject under a custom JetStream API prefix.

For a pull consumer, an omitted `MaxBatch` accepts a positive limit JetStream could have set. When the consumer uses acknowledgments and neither the consumer nor the stream supplies `MaxAckPending`, the server or account can lower the default of 1000. Validation accepts that effective value. An omitted `PinnedTTL` defaults to two minutes for the pinned-client priority policy. Set these values explicitly to require an exact match.

`Provision` calls native create-only APIs with the supplied `StreamConfig`/`ConsumerConfig`. The server checks existing entities for equivalence. Relayer never updates, deletes or purges entities; reconcile conflicts externally. Names and optional `DurableName` must match the declaration.

If a standalone JetStream server rejects a stream configured with more than one replica, `Provision` reports the named stream and the broker's reason, then continues with later declarations. To resolve a missing stream or consumer in `Validate`, create it externally or use `Provision` with native `Configuration`. For stream limits that JetStream stores as unlimited, such as a negative `MaxMsgs`, `Validate` compares the effective value of `-1`.

## Performance and validation

[D52](https://github.com/thomhurst/Relayer/blob/main/docs/decisions.md#d52-allocations-a-native-api-requires-count-as-native-client-cost) classifies strings required by `NatsHeaders` for changing CloudEvents attributes as native-client cost. The native receive API also boxes JetStream deliveries and materializes raw payload memory. Relayer retains at most 64 reusable send operations per subject, each owning its native header dictionary and publication continuation. Completion state returns to that endpoint after the caller consumes the send, including when initiation and completion run on different threads. Overflow allocates additional operations and header dictionaries; retention stays bounded. Settlement state uses the runtime async pool. These mechanisms do not establish whole-path allocation parity or waive the performance budget.

`NatsSendBenchmarks` compares native publication and the full Relayer JSON/CloudEvents send path with matching native header conversions (`NATS_URL` selects the real server). `NatsReceiveBenchmarks` compares already-delivered JSON dispatch with the core receive path. `NatsWireReceiveBenchmarks` additionally compares real native pull, JSON dispatch and confirmed ACK paths, preparing publications outside each measured iteration. `NatsBatchHandlerBenchmarks` compares a [batch handler](#batch-handlers) with a raw client that fetches, deserializes, handles and confirms the same batch, also with overlapping acknowledgements. All use `MemoryDiagnoser`; local results are diagnostic. Allocation tests pin header conversion against equivalent native string conversion. [nats.net#1285](https://github.com/nats-io/nats.net/issues/1285) requests byte-backed headers as an optimization, not an execution prerequisite.

Real-server tests cover topology, read-only configuration checks, recovery, hosted failure copies and every applicable reusable conformance case; unsupported capabilities skip explicitly. Outage recovery failures report the outstanding message values. The NATS fixture captures native connection logs and snapshots worker completion, connection state and consumer pending/acknowledgement counts after scenario shutdown. Set `NATS_URL` when running the Native AOT smoke to exercise real JSON send/receive and confirmed settlement.
