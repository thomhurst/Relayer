---
title: Google Cloud Pub/Sub
description: Native Pub/Sub publishing, streaming pull, acknowledgement and topology with explicit capability limits.
---

`Relayer.GooglePubSub` wraps `Google.Cloud.PubSub.V1` 3.x. Native publishing, streaming pull, ordering, lease extension, flow control, recovery and acknowledgement remain owned by Google's client. Relayer composes its generated dispatch, serialization, failure handling and tracing around those operations. Install it with `dotnet add package Relayer.GooglePubSub`.

## Register topics and subscriptions

Supply prepared `PublisherServiceApiClient` and `SubscriberServiceApiClient` instances. They and their channels remain caller-owned. For a regular JIT application, Google's native builders can prepare them with application default credentials:

```csharp
using Google.Cloud.PubSub.V1;
using Relayer;
using Relayer.GooglePubSub;

var publisher = await new PublisherServiceApiClientBuilder().BuildAsync();
var subscriber = await new SubscriberServiceApiClientBuilder().BuildAsync();
var topic = TopicName.FromProjectTopic("my-project", "orders");
var deadLetter = TopicName.FromProjectTopic("my-project", "orders-dead");
var subscription = SubscriptionName.FromProjectSubscription("my-project", "billing");

services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.GooglePubSub("events", pubsub =>
    {
        pubsub.TopologyMode = TopologyMode.Provision;
        pubsub.Options.Configure(options =>
        {
            options.Publisher = publisher;
            options.Subscriber = subscriber;
            options.PublisherSettings = new() { EnableMessageOrdering = true };
            options.Topics.Add(topic);
            options.Topics.Add(deadLetter);
            options.Subscriptions.Add(new Subscription
            {
                SubscriptionName = subscription,
                TopicAsTopicName = topic,
                AckDeadlineSeconds = 60,
            });
        });
        pubsub.Send<OrderPlaced>(topic.ToString());
        pubsub.Consume(subscription.ToString(), consumer =>
        {
            consumer.Failures(new()
            {
                DeadLetterEndpoint = deadLetter.ToString(),
                RetryDelays = new[] { TimeSpan.FromSeconds(1) },
            });
            consumer.Handler<OrderPlacedHandler>();
        });
    });
});
```

Use fully qualified native endpoint names. Each `Subscriptions` entry needs a `Name` in the format `projects/{project}/subscriptions/{subscription}`. Startup errors for invalid names identify the transport and entry. Topics must be declared in `Topics`; consumers refer to entries in `Subscriptions`. These are ordinary named Options registrations. Use the generated handler and JSON registration described in [messages](../guides/messages.md).

`PublisherClient.Settings` and `SubscriberClient.Settings` pass through as native settings. Relayer snapshots settings when composing the transport. It creates native `PublisherClientImpl` instances per topic and `SubscriberClientImpl` instances per running consumer, using your prepared API clients. A [circuit breaker](#consumer-failure-circuit) replaces a consumer's subscriber after each break. Stopping a named transport requests native shutdown on all its subscriptions before waiting for handlers and native acknowledgements to drain. A clean stop allows the transport to restart with fresh streaming subscribers over the same API clients. A fatal subscriber task fails the hosted background service. Recreate the application host after a fatal subscriber failure or a cancelled native shutdown.

Running handlers have until the host stop deadline to finish, even when `MaxTotalAckExtension` is shorter. Pub/Sub can deliver a message again when its handler runs longer than `MaxTotalAckExtension`. If the host stop deadline expires during a drain, Relayer stops waiting and the native subscriber cancels handler processing and acknowledgement. Handler cleanup can continue after the stop call returns. Host disposal waits for that subscriber shutdown to finish, so keep caller-owned API clients and channels alive through host disposal.

Relayer builds every receive pipeline before registering the named transport's workers. If pipeline configuration throws, retrying startup on the same host rebuilds the pipelines from the declarations. If native startup fails after composition, the retry reuses the fully configured workers.

If a subscriber cannot start, Relayer shuts down the subscriptions already started by that attempt before returning the startup error. If shutdown also fails, the exception includes both errors.

For concurrency greater than one, declare the same limit in both places:

```csharp
consumer.Concurrency(8);
consumer.Options.Settings = new SubscriberClient.Settings
{
    FlowControlSettings = new Google.Api.Gax.FlowControlSettings(8, 16_000_000),
};
```

The default maximum outstanding element count is one. Native flow control supplies backpressure and the concurrency bound; Relayer does not add a scheduler. A mismatch fails startup. An `IHandler<TMessage>` receives one message at a time. To process several messages in one call, use a [batch handler](#batch-handlers), which needs a different limit.

Every transport with consumers must set `PublisherSettings.EnableMessageOrdering = true`. Poison-message copies preserve ordering keys received from external publishers, including on unordered subscriptions. Startup rejects disabled publisher ordering before processing can begin. Send-only transports can leave it disabled.

## Batch handlers

Use a [batch handler](../guides/handlers.md#batch-handlers) to process several messages in one call, for example to write them to a database together:

```csharp
pubsub.Consume(subscription.ToString(), consumer =>
{
    consumer.Batch(50, TimeSpan.FromMilliseconds(200)); // Up to 50 messages, at most 200 ms after the first.
    consumer.Options.Settings = new SubscriberClient.Settings
    {
        FlowControlSettings = new Google.Api.Gax.FlowControlSettings(50, null),
    };
    consumer.Failures(new() { DeadLetterEndpoint = deadLetter.ToString() });
    consumer.Handler<AuditHandler>();
});
```

The native client delivers one message at a time, so Relayer collects each batch. The wait starts with the first message of a batch. When it ends, the handler receives the messages that have arrived. With `TimeSpan.Zero`, the handler receives the messages that are ready.

**Set `MaxOutstandingElementCount` to the batch size times `Concurrency`.** `Concurrency` sets how many batches run at once. The native client holds no more messages than the limit, so batches could never fill with a smaller value. Startup rejects any other value. A `MaxOutstandingByteCount` limit can also end the supply before a batch is full. The batch then runs when the wait ends.

**Ordering keys make batches smaller.** On a subscription with `EnableMessageOrdering`, the native client holds the next message of a key until the previous one is acknowledged. A batch therefore contains at most one message for each key, and messages with the same key are handled in order. The messages that wait for their key also count toward `MaxOutstandingElementCount`. With few active keys, batches rarely fill, so keep the wait short or use `TimeSpan.Zero`.

Failures are handled per message. Items marked with `item.Fail(error)`, unreadable bodies and unknown message types are retried or copied to the dead-letter topic, and the other messages succeed. Relayer replies to Pub/Sub after every message has an outcome, with a separate acknowledgement for each one. If a dead-letter copy cannot be published, the messages that are not yet settled return to the subscription, including those that the handler had already processed. Handlers must therefore tolerate repeats.

The native client extends the acknowledgement deadlines while a batch fills and runs, up to `MaxTotalAckExtension`, which is 60 minutes by default. Keep the wait plus the handling time below it. Otherwise Pub/Sub delivers the messages again.

When the host stops, running batches finish within the stop deadline. Messages that no handler has received return to the subscription at once.

A batch consumer can use a [circuit breaker](#consumer-failure-circuit), which counts each message of a batch.

Startup rejects combinations that batches do not support:

- a `MaxOutstandingElementCount` other than the batch size times `Concurrency`
- consumer and global middleware, including database inboxes and transactions. The one exception is the ADO.NET and Dapper boundary for [PostgreSQL](../reference/postgres-outbox.md#batch-handlers), [SQL Server](../reference/sqlserver-store.md#batch-handlers) and [MySQL](../reference/mysql-store.md#batch-handlers), and the [EF Core boundary](../reference/ef-core-inbox.md#batch-handlers) for the same databases
- tenant propagation
- raw message mappings
- other handlers on the same consumer

Each batch has one `process` span, which contains one `ack` or `nack` span for each message. The [batch metrics](../guides/telemetry.md#batch-metrics) count its messages and record one processing duration.

## Request and response

Declare the request topic, the reply topic, and a dedicated reply subscription attached to the reply topic in the transport options above. Give each requesting process its own reply endpoint. Use fully qualified native names throughout.

On the requester, pass the subscription as the reply consumer source and set `ReplyDestination` to the topic that feeds it. Configure the reply consumer's dead-letter topic in `Replies`.

```csharp
pubsub.Request<GetPrice, Price>(requestTopic.ToString(), replySubscription.ToString(), request =>
{
    request.ReplyDestination = replyTopic.ToString();
    request.Replies(consumer => consumer.Failures(new()
    {
        DeadLetterEndpoint = deadLetter.ToString(),
    }));
});
```

On the responder, declare `pubsub.Send<Price>(replyTopic.ToString())` as the fixed CloudEvents route and call `context.ReplyAsync(response)` in the request handler. See the [request/response guide](../guides/request-response.md) for correlation and timeout behavior.

## Ordering and native access

For keyed ordering, set `PublisherSettings.EnableMessageOrdering = true` and set `Subscription.EnableMessageOrdering = true` on every declared subscription for the topic. Startup rejects a route with `.OrderingKey(...)` if publisher ordering is disabled or any declared subscription for that topic has ordering disabled. This check uses the subscription declarations for the named transport. For subscriptions managed outside those declarations, enable ordering on the broker to get ordered delivery.

Google's client retains responsibility for ordering keys in error, including `PublisherClient.ResumePublish`. Resolve `IGooglePubSubClients` with the transport name as its DI key, or use `context.GooglePubSub().Clients`, and call `PublisherFor(topic)` for those native operations. Do not dispose the returned publisher. Relayer does not claim exactly-once application effects, even when a native subscription enables exactly-once delivery.

Inside a handler, `context.GooglePubSub().Message` exposes the original `PubsubMessage` and `.Subscriber` exposes the native streaming client. Both are borrowed until processing ends. Configure outgoing messages with `new SendOptions().GooglePubSub(message => ...)`; portable ordering keys and headers normally need no callback.

CloudEvents attributes use the Pub/Sub binary binding's `ce-` prefix, for example `ce-id` and `ce-type`. `content-type`, `traceparent` and `tracestate` remain unprefixed. Data is the serialized body. Incoming data and attribute values are read lazily without copying. Failure copies preserve original creation context and envelope attributes.

## Settlement and limits

| Capability | Behavior |
|---|---|
| Delivery | At least once; Ack follows durable handler work and failure-copy completion |
| Native recovery | Google's streaming client reconnects and extends acknowledgement leases |
| Send batching | Native publisher batching; up to 1,000 messages per native request, with native byte limits |
| Receive batching | [Batch handlers](#batch-handlers), collected from native streaming callbacks |
| Message size | Native 10,000,000-byte limit; attributes and request overhead also consume native limits |
| Scheduled sends | Not available natively; use the durable outbox |
| Durable redelivery policy | Unavailable: Nack cannot persist changed failure attributes; `RedeliveryDelays` fails startup |
| Dead-lettering | Explicit durable copy to a declared topic, followed by Ack; configure `Failure.DeadLetterEndpoint` |
| Native `DeadLetterPolicy` | Can be passed through, but cannot supply Relayer's on-demand dead-letter operation with error metadata |
| Transactions, tombstones, pause/resume, generic replay | Not advertised |

In-process `RetryDelays` reuse the core failure pipeline. Exhausted retries and poison messages are published to the explicit dead-letter topic with error history before acknowledging the original. A failed copy leaves the original unacknowledged. The settlement span records the callback decision as `ack` or `nack` when Relayer sets the reply. The SDK sends the broker acknowledgement separately. Google's callback Nack remains available for native processing failures; it redelivers unchanged attributes and cannot implement Relayer's durable retry history. The binding uses the native `GetDeliveryAttempt()` extension: a broker delivery count is available when native dead-letter queues supply it, otherwise it is null.

Use a separate dead-letter topic for an unfiltered subscription. Relayer rejects the source topic as its dead-letter destination at startup because Pub/Sub would deliver every failure copy back to the same consumer. If a filtered subscription shares its source and dead-letter topic, configure its native filter to exclude every dead-letter copy. Relayer checks only whether a filter is declared.

Pub/Sub [attribute values are limited to 1,024 UTF-8 bytes](https://docs.cloud.google.com/pubsub/quotas#resource_limits). Larger Relayer error histories are framed losslessly into `relayer.failure.history.part.0`, `.part.1`, and subsequent attributes, with their count in `relayer.failure.history.parts`. The binding reconstructs the logical `relayer.failure.history` header only when requested. Replacing history removes old parts; the body, CloudEvents and creation context stay unchanged. Reserve attribute capacity for failure copies: the service permits 100 attributes in total, 256-byte keys and 1,024-byte values. If the full history and original attributes cannot fit, publishing fails explicitly and the original stays unacknowledged; history is never silently truncated. Native dead-letter policy can provide an additional broker-managed safety net for messages that cannot be copied within service limits. These limits are enforced on failure copies even where the emulator accepts oversized attributes.

`PublisherClient.PublishAsync` has no cancellation parameter. Cancellation before admission prevents publishing. Once admitted, Relayer waits for native completion before returning cancellation, so a serializer buffer cannot be reused while the publisher still borrows it. Cancellation can therefore outlive the portable send timeout; delivery may have occurred. Configure native API deadlines and retries on your prepared client. Batch failure may leave some messages delivered; every admitted publish is drained before borrowed storage is released.

Relayer emits `gcp_pubsub` process/send spans and an `ack` settlement span when committing the callback reply to the native client. This span does not promise that an acknowledgement RPC has reached the broker. Native acknowledgement batching and exactly-once acknowledgement responses retain their native semantics.

## Consumer failure circuit

Set `consumer.Options.CircuitBreaker` to `ConsumerCircuitOptions` to pause a consumer when most of its messages fail, for example because a database is down. The native subscriber stops, so messages stay in the subscription instead of going to the dead-letter topic, and one message tests recovery after the break. Each returned message uses one delivery attempt of a native `DeadLetterPolicy`, so Pub/Sub can still forward a message during a long outage. See [consumer circuit breaking](../guides/failure-handling.md#google-pubsub) for configuration and recovery.

## Inspect and redrive dead letters

Each named Pub/Sub transport registers a keyed `IDeadLetterManager`. Use it to list the dead-letter subscriptions of the configured consumers, look at their messages, send messages back for another try, or delete them.

Pub/Sub can read a topic only through a subscription, and a subscription receives only the messages that are published after it exists. Declare one subscription on the dead-letter topic before the first failure:

```csharp
options.Subscriptions.Add(new Subscription
{
    SubscriptionName = SubscriptionName.FromProjectSubscription("my-project", "orders-dead"),
    TopicAsTopicName = deadLetter,
    AckDeadlineSeconds = 60,
    ExpirationPolicy = new ExpirationPolicy(), // Keep the subscription when nobody uses it for 31 days.
});
```

Then resolve the manager with the transport name:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer;

var deadLetters = "projects/my-project/subscriptions/orders-dead";
var manager = host.Services.GetRequiredKeyedService<IDeadLetterManager>("events");
var sources = manager.List();
var page = await manager.PeekAsync(deadLetters, maxMessages: 20, cancellationToken: token);

var redriven = await manager.RedriveAsync(deadLetters,
    message => message.MessageId == selectedMessageId,
    maxMessages: 20, cancellationToken: token);
var removed = await manager.PurgeAsync(deadLetters, maxMessages: 20, cancellationToken: token);
```

The source ID is the full name of the dead-letter subscription. The limit is 1 to 100 messages, and 20 by default. `MessageId` is the ID that Pub/Sub gave to the dead copy. `Features.GetRequired<PubsubMessage>()` exposes the native message, with the CloudEvents attributes of the original message and the [failure headers](../guides/failure-handling.md).

To serve these operations over HTTP, pass the transport name to [`MapRelayerDeadLetters`](service-bus.md#optional-http-management).

### Requirements

`List` omits a dead-letter topic that has no declared subscription. Resolving the manager fails when Relayer cannot manage a dead-letter topic correctly:

- Several declared subscriptions are on the same dead-letter topic. Each one holds its own copy of every message.
- The dead-letter subscription sets `EnableMessageOrdering`. When Pub/Sub delivers a message again, it also delivers [every later message with the same ordering key again, even acknowledged ones](https://docs.cloud.google.com/pubsub/docs/ordering). A redriven message would then stay in the subscription. Redrive keeps ordering keys without this setting.
- Consumers of different source topics share the dead-letter topic, so Relayer cannot tell where to redrive a message.
- A consumer uses its source topic as its dead-letter topic.

Also leave these two settings unset on the dead-letter subscription:

- `RetryPolicy`: Pub/Sub delays every returned message by the backoff, so a peek hides the messages for that time.
- `DeadLetterPolicy`: every peek counts as a delivery attempt, and Pub/Sub forwards the message after `MaxDeliveryAttempts`.

The credentials of your API clients need these IAM permissions:

| Permission | On | Used by |
| --- | --- | --- |
| `pubsub.subscriptions.consume` | Dead-letter subscription | Peek, redrive and purge |
| `pubsub.topics.publish` | Source topic | Redrive |

The predefined roles `roles/pubsub.subscriber` and `roles/pubsub.publisher` contain them.

### Peek hides and returns messages

Peek pulls the messages, and sets their acknowledgement deadline to zero before it returns, also after an error or a cancellation. This has visible effects:

- Other subscribers cannot receive the messages during the peek. If the process stops or Pub/Sub cannot be reached, the messages return within 60 seconds. If the answer to a pull is lost, its messages return after the subscription's own acknowledgement deadline.
- There is no position to continue from. `NextCursor` is always null, and a cursor that you pass in is rejected. To see more messages, raise `maxMessages`.
- One pull can return fewer messages than are stored. Relayer pulls until it has `maxMessages` messages, a pull finds none within three seconds, or 30 seconds have passed. A call that finds fewer messages than you ask for therefore takes about three seconds, and a cancellation takes effect after the current pull.

### Redrive and purge

Redrive pulls one batch of at most `maxMessages` messages and passes each one to the filter once. It publishes each selected message to the topic of the consumer's subscription. Only after Pub/Sub accepts the new message does it acknowledge the dead copy. The new message keeps the body, the attributes and the ordering key, except attributes that start with `goog`, which Pub/Sub rejects. Messages that the filter does not select become available again.

:::warning

Every subscription on the source topic receives a redriven message, not only the one whose consumer failed. Make the handlers of all these subscriptions idempotent.

:::

A failed publish, an exception in the filter, or a cancellation ends the call with that exception. The current message and the remaining messages stay in the dead-letter subscription. Messages that were already redriven are not rolled back. Relayer extends the hold while the filter runs, but a single filter call must finish within 60 seconds.

Redrive is at-least-once. If the acknowledgement fails after the publish, the message is in both places. Fix the cause of the failure first: a message that fails again goes back to the dead-letter topic.

Purge permanently acknowledges at most `maxMessages` messages. To empty a subscription, use the native `Seek` with a time in the future.

## Health

Reference `Relayer.GooglePubSub.HealthChecks` and register before host startup:

```csharp
using Relayer.GooglePubSub;
using Relayer.HealthChecks;

services.AddRelayerGooglePubSubHealthProviders("events"); // Exact transport name.
services.AddRelayerHealthChecks();
```

Connectivity calls the native `GetTopic` and `GetSubscription` for each declared topic and subscription. It sends and receives no messages. A missing resource, a denied permission or an unreachable service reports `Unhealthy` and names the resource. A transport with no declared topics also reports `Unhealthy`.

The credentials of your API clients need these IAM permissions, also when `TopologyMode` is `None`:

| Permission | On |
|---|---|
| `pubsub.topics.get` | Every topic in `Topics`, including dead-letter topics |
| `pubsub.subscriptions.get` | Every entry in `Subscriptions` |

The predefined role `roles/pubsub.viewer` contains both. `roles/pubsub.publisher` and `roles/pubsub.subscriber` contain neither.

The check uses the retry and timeout settings of your API clients. By default, a service that does not answer holds the check for one minute. If your readiness probe needs a faster answer, configure `GetTopicSettings` and `GetSubscriptionSettings` on the clients, or set a shorter `Timeout` on the `relayer.transport` health check registration.

Each consumer reports idle, or the time when its oldest running handler or batch started. `ConsumerStallTimeout` determines when that handler makes the consumer unhealthy. A newer message that completes cannot hide it. A consumer paused by its [circuit breaker](#consumer-failure-circuit) reports as idle. A consumer that has not started, is stopping or has stopped reports unavailable state, which is unhealthy. A subscriber that failed permanently reports its native error.

The native client reconnects by itself and does not expose its connection state, so a consumer stays idle during an outage. The connectivity check reports the outage. Handler tracking is on only with this package and adds no allocation per message.

## Topology

`None` makes no administration calls. `Validate` only reads topic/subscription state and reports missing entities or differences. `Provision` creates missing topics/subscriptions, tolerates concurrent creation and never rewrites or deletes existing entities.

Topic declarations check existence. Subscription declarations support pull delivery, topic, acknowledgement deadline, ordering, exactly-once delivery, filter, native dead-letter/retry policies, retention, expiration and labels. Native subscription messages are passed unchanged to creation. A pull declaration can omit `PushConfig` or explicitly set an empty `PushConfig`. Unsupported fields such as push and export delivery fail startup. Unspecified acknowledgement deadline, retention and expiration accept service defaults. Declared values are checked. The topology report identifies missing declared labels, including labels whose expected value is empty. Provision preserves extra labels on existing subscriptions.

When a retry or dead-letter policy is declared, `Validate` and `Provision` compare its effective settings. Pub/Sub defaults an omitted retry minimum to 10 seconds, an omitted retry maximum to 600 seconds, and zero or omitted dead-letter attempts to 5. Explicit backoffs, including zero seconds, and explicit nonzero delivery attempts still affect the comparison. Omitting either policy checks that the corresponding policy is absent.

A declared expiration policy of 31 days also matches a broker response that omits its expiration policy, which represents the Pub/Sub default. A present policy without a TTL means the subscription never expires.

## Native AOT and emulator validation

The adapter and generated JSON/handler path are Native AOT tested. Google's convenience builders still retain reflection and authentication dependencies that fail strict AOT publication ([upstream #13328](https://github.com/googleapis/google-cloud-dotnet/issues/13328)). Prepare native API clients through Google's public constructors over an application-owned managed gRPC channel instead. For the emulator:

```csharp
using Grpc.Net.Client;

using var channel = GrpcChannel.ForAddress("http://localhost:8085");
var publisher = new PublisherServiceApiClientImpl(
    new Publisher.PublisherClient(channel), null, null);
var subscriber = new SubscriberServiceApiClientImpl(
    new Subscriber.SubscriberClient(channel), null, null);
```

Keep the channel alive until Relayer stops and disposes its workers. Production channels require TLS and application-prepared credentials; validate the chosen authentication path separately under trimming/AOT. Relayer does not supply another authentication stack or suppress native warnings.

Google's subscriber intentionally treats some initial `StreamingPull` write failures as fatal, including a TCP reset while opening a replacement stream ([upstream explanation](https://github.com/googleapis/google-cloud-dotnet/issues/16088)). A previously established connection does not guarantee every later stream can reconnect. A faulted subscriber requires application host recreation; Relayer does not add a reconnect loop or hide the native failure. Keep the same durable topic and subscription when recreating the host.

The tests share an official Pub/Sub emulator per test session and isolate each scenario's topics and subscriptions. The conformance suite runs send/receive/settle, ordering, trace propagation, stored creation-context copies and recovery after Toxiproxy drops live TCP connections while the emulator preserves endpoint state. If a native initial-write TCP failure permanently faults the subscriber, the fixture explicitly disposes and recreates its DI application against the same topic and subscription; unrelated shutdown failures still fail the suite. A deterministic initial-write fault test exercises this application recreation path. Native delay, on-demand dead-letter and metadata-preserving durable retry cases return explicit capability skips. Separate emulator tests cover native Nack, unchanged creation attributes, handler drain, durable poison copies and the circuit breaker. The emulator ignores the outstanding-message limit, and it can redeliver one ordering key out of order when the client sends two returns at the same time. The circuit tests therefore check the limit that the consumer requests and send returns one at a time. IAM, authentication, regional ordering, exactly-once acknowledgement guarantees and production dead-letter-policy forwarding are not established by emulator tests.

`tests/Relayer.GooglePubSub.AotSmoke` publishes a warning-clean executable and exercises topology plus a generated JSON handler round trip. Set `PUBSUB_EMULATOR_HOST` to a ready emulator. `GooglePubSubSendBenchmarks` compares acknowledged native and Relayer JSON sends against that emulator. `GooglePubSubBrokerReceiveBenchmarks` compares native streaming pull and drained acknowledgements over fresh 512-message workloads, using the same JSON contract, native flow control and handler on both paths. `GooglePubSubBatchReceiveBenchmarks` compares a [batch handler](#batch-handlers) with the same batching written directly on `SubscriberClient`, with one open callback for each message on both paths. `GooglePubSubReceiveBenchmarks` compares already-delivered JSON processing with the same scoped handler; it diagnoses pipeline cost independently of network acquisition and is not a broker-throughput result. `GooglePubSubPoolBenchmarks` measures reusable state bursts within and beyond the fixed retention capacity. All use `MemoryDiagnoser`; local results are diagnostic, not performance compliance claims.

Relayer retains at most 256 reusable send states per topic publisher and 256 callback replies per consumer. Larger concurrent bursts remain supported: a pool miss allocates and returned overflow is collected rather than retained for the transport lifetime. Native string-valued attributes and ordering keys require string conversions on send; the raw send benchmark performs the same conversions.

Poison copies omit service-owned attributes whose keys start with `goog`, which Pub/Sub rejects on publish. Application attributes, CloudEvents, body and ordering key remain preserved. The original delivery is unchanged.

Mixed-destination batches submit messages to each topic's native publisher in input order, then wait for confirmation of every admitted send. Each publisher applies its own native batching thresholds. If you omit the delay threshold, a partial native batch can remain pending until more messages reach its count or byte threshold or the publisher shuts down. Cancellation after admission still waits for the native publisher to finish. A failed batch can leave messages published to multiple destinations, so retrying the batch can produce duplicates under at-least-once delivery.
