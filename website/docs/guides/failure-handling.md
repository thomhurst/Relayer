---
title: Failure handling
description: "Classify errors, retry in process, redeliver with delay and dead-letter with full error history, using native broker features where they exist."
---

See [what survives a failure](reliability.md) to decide which effects must be safe to repeat.

Configure the failure policy on the consumer you register with your transport. For example,
Kafka supports in-process retries and durable dead-letter copies:

```csharp
using Relayer;
using Relayer.Kafka;

services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.Kafka("events", kafka =>
    {
        kafka.TopologyMode = TopologyMode.None; // Provision topics externally.
        kafka.Options.Configure(options => options.BootstrapServers.Add("localhost:9092"));
        kafka.Consume("orders", consumer =>
        {
            consumer.Options.Group = "billing";
            consumer.Failures(new FailureOptions
            {
                RetryDelays = [TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(500)],
                DeadLetterEndpoint = "orders.errors"
            });
            consumer.Handler<OrderPlacedHandler>();
        });
    });
});
```

`OrderPlacedHandler` is your registered [message handler](handlers.md). Provision the source and
error topics through your normal Kafka deployment process. Kafka currently rejects `RedeliveryDelays`,
even when an outbox is registered; see the [Kafka guide](../transports/kafka.md). Other adapters
validate delayed redelivery against their native capabilities and available durable fallback executors.
Applications configure `FailureOptions`; transport authors [compose the failure pipeline](../transports/consume-pipeline.md#failure-policy-composition).

There is one failure pipeline for every transport:

```text
exception
   │
   ├─ classify ──► permanent (configured types, deserialization, unknown type) ──► dead-letter
   │
   ├─ immediate retry (in process, jittered backoff, N attempts)
   │
   ├─ delayed redelivery (native delay if supported, else a scheduled copy) with jitter
   │
   └─ dead-letter (native DLQ, or a copy to the dead-letter endpoint)
```

## Classification

`DefaultFailureClassifier` treats unknown message types, invalid bodies and malformed envelopes as permanent (`DeadLetter`). Other failures are retryable (`Retry`).

Compose your own rules once and share the classifier across consumers:

```csharp
using Relayer;

var classifier = new FailureClassifierBuilder()
    .On<ArgumentException>(FailureAction.DeadLetter)
    .On<TimeoutException>(FailureAction.DeadLetter,
        static (_, context) => context.Attempt > 5)
    .Build();
```

Rules match the declared exception type and its derived types, in registration order. The first matching rule whose predicate returns true wins. Unmatched failures fall back to `DefaultFailureClassifier`, or to a custom `IFailureClassifier` passed to `Build`. Predicates must be thread-safe.

If a predicate or a custom `IFailureClassifier` throws, or returns an undefined `FailureAction`, the consumer logs that error and `DefaultFailureClassifier` decides on the handler's original error. Your configured retries, redelivery and dead-lettering then apply, and the dead-letter metadata describes the handler's error. The log entry has [event ID 3](telemetry.md). Cancellation of the delivery is not a classifier failure and still propagates. Calling `Classify` directly, for example in a unit test, still throws.

If a custom rule retries `MessageEnvelopeException`, an in-process retry checks the missing required header or invalid failure counter again before invoking a handler. An unchanged malformed delivery follows the configured failure policy after the in-process retries are exhausted.

## Retries, redelivery and dead-letters

Consumers retry retryable handler failures three times by default, with backoffs of 100 ms, 500 ms and 1 s before jitter (four total attempts). Jitter shortens each backoff by up to 20%. A brief dependency failure can recover without a dead-letter or another broker delivery. Permanent failures still dead-letter immediately, and durable redelivery is disabled until configured. Retries keep the current native delivery open, so account for this delay in broker lock or acknowledgement deadlines.

A zero entry in `RetryDelays` retries immediately. With `TimeProvider.System`, Relayer rounds
the jittered delay for each positive entry up to a whole millisecond, with a minimum of 1 ms.
The actual wait depends on the system timer resolution. Custom time providers receive
nonzero jittered delays at tick precision and determine how precisely to schedule them.

To opt out and dead-letter on the first failure, call `consumer.Failures(FailureOptions.None)`. To disable only in-process retries while retaining other settings, set `RetryDelays = []` on your `FailureOptions`. Custom retry lists replace the default sequence; setting only `RedeliveryDelays` retains the default in-process retries before each redelivery.

For adapters that support delayed redelivery, add `RedeliveryDelays` to the same options:

```csharp
using Relayer;

var policy = new FailureOptions
{
    RetryDelays = [TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(500)],
    RedeliveryDelays = [TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(5)],
    DeadLetterEndpoint = "orders.errors"
};

// Inside any broker or in-memory Consume declaration:
consumer.Failures(policy).Classify(classifier);
```

Reuse the same policy and thread-safe classifier across consumers and transports, including in-memory tests. A consumer classifier overrides the global `services.AddSingleton<IFailureClassifier>(classifier)` registration; without either, Relayer uses `DefaultFailureClassifier`. The adapter still chooses its native settlement mechanism and validates supported delays at startup.

Delay arrays bind with the standard configuration binder. For example:

```json
{
  "OrdersFailure": {
    "RetryDelays": ["00:00:00.100", "00:00:00.500"],
    "RedeliveryDelays": ["00:00:30"],
    "DeadLetterEndpoint": "orders.errors",
    "Jitter": 0.2
  }
}
```

```csharp
using Microsoft.Extensions.Configuration;
using Relayer;

consumer.Failures(configuration.GetSection("OrdersFailure").Get<FailureOptions>()!);
```

`FailureOptions` also supports Options-pattern registration with `services.AddOptions<FailureOptions>().Bind(section)` and resolution through `IOptions<FailureOptions>.Value`.

A missing or null `RetryDelays` selects the default three retries. A missing or null `CopyTimeout` selects 30 seconds. Explicit values must be between 1 and 4,294,967,294 ms, inclusive. An empty retry array disables immediate retries. Configured arrays replace the defaults rather than append to them. Enable the .NET configuration binding source generator when binding in a trimmed or Native AOT application. Each consumer captures its validated failure policy when the pipeline is composed at startup. Startup errors for invalid jitter, copy timeout, or delay values name the affected consumer, source and transport. Active consumers keep that policy through configuration reloads or changes to the original `FailureOptions` object.

For fallback dead-letter and scheduled redelivery copies, Relayer rounds `CopyTimeout` up to a
whole millisecond when programming the system timer. For example, 1.9 ms programs a 2 ms timeout.
Actual timing depends on system timer resolution. Cancellation of the receive still cancels the copy.

PostgreSQL local endpoints use their fenced outbox row recovery policy (`PostgreSqlOutboxOptions`). They reject a separate `Failures` policy at startup; per-consumer `Classify` is supported. Circuit breaking remains a native adapter option on Kafka, Azure Service Bus, Amazon SQS, RabbitMQ queues, Google Pub/Sub and NATS JetStream, where pause/resume executors are implemented.

Each delay entry permits one more attempt. Explicitly empty retry and redelivery lists mean immediate dead-lettering. Jitter shortens each delay by up to 20%, which keeps configured delays within capability limits.

At composition the pipeline checks every configured delay and the dead-letter destination against the endpoint's [capabilities](../concepts/capabilities.md), and picks the mechanism:

1. Native redelivery, when the delay fits within `MaxRedeliveryDelay`.
2. Otherwise a native scheduled copy, when it fits within `MaxDeliveryDelay`.
3. Otherwise a durable failure-copy scheduler, when the transport supports that fallback and the application registers an `IFailureScheduler` in dependency injection.

Built-in outbox integrations do not register `IFailureScheduler`. [Scheduling outgoing messages through the outbox](sending.md#choosing-the-destination-per-message) uses a separate executor. An `IFailureScheduler` implementation must persist the copy before returning, independently of the failed handler attempt. Relayer can then complete the original delivery.

Native dead-lettering is used only when the endpoint guarantees error metadata. Otherwise a copy goes to the dead-letter endpoint and the original is completed. If no mechanism is available, startup fails.

## Buffered sends and transaction rollback

Each immediate retry starts a new attempt with a fresh DI scope when it needs one. Relayer
[buffers direct sends](sending.md#send-execution) made through the handler's scoped `ISender` and flushes
them only after the handler, middleware, and scope disposal succeed. If the attempt fails before
the flush, Relayer discards the buffered sends. When the attempt's transaction rolls back, it
undoes the writes enlisted in it, including outbox writes.

Retry or redelivery can repeat effects outside that transaction, such as an HTTP request that
succeeded before the handler threw. Make those operations idempotent in your application, for
example by using a stable idempotency key that the external service honors.

## Manual settlement

Settlement is automatic by default. A handler or consume middleware can request an explicit outcome through the context:

```csharp
var settlement = context.Features.GetRequired<ISettlementFeature>();
settlement.DeadLetter("Order has no customer");
// Or: settlement.Retry(TimeSpan.FromMinutes(1));
// Or: settlement.Complete();
```

These calls queue a decision; they do not acknowledge the native delivery inline. Only one request is allowed per attempt. Another request throws `InvalidOperationException`. Negative retry delays and empty dead-letter reasons are rejected. Do not retain this pooled feature after processing, or use it concurrently.

Requests apply after the handler, consume middleware and async scope disposal succeed. `Complete()` also waits for buffered sends to flush. If the handler or middleware throws after any request, the exception wins: the request is cleared and the normal classification, retry and dead-letter policy runs. Each immediate retry starts without a request. Cancellation, scope-disposal errors, send-flush errors and durable fallback errors propagate without a settlement decision.

With an executable `FailurePipeline`, `Retry` and `DeadLetter` discard buffered direct sends, including sends made during scope disposal. The [EF Core consumer boundary](../reference/ef-core-inbox.md) also rolls back its owned transaction for these requests. Without that boundary, the application owns transaction rollback. Calls to native clients remain the application's responsibility. The boundary requests completion before commit when no outcome is pending; further settlement requests during scope disposal throw because the database work is already durable. `Complete` and automatic completion flush successful direct sends as usual.

`Retry(delay)` requests a new delivery using the exact delay, without jitter or the configured in-process retry sequence. `FailurePipeline` chooses native redelivery, then a scheduled copy, then a durable scheduler, using the same capability limits and executors as exception handling. A delay without an executor throws at the request call with an actionable message. The request can then be handled by the normal exception policy. Manual dead-lettering uses native dead-lettering or a durable copy. Copies include the requested reason in `FailureHeaders.DeadLetterReason` (`relayer.dead_letter.reason`). Prior exception history is preserved; manual outcomes do not invent an exception.

Batch handlers use the feature on each `batch.Items[i].Context`. A reported per-item failure overrides that item's request; a thrown batch exception overrides every request. Requests from failed items are cleared before in-process retry. Batch sends share one buffer: when some items complete and others fail, retry or dead-letter, buffered sends make the entire attempt fail because those sends cannot be attributed safely. If every item retries or dead-letters, buffered sends are discarded. With no buffered sends, outcomes remain independent. Cancellation, disposal and fallback failures prevent returning any batch settlement decisions.

When composing the lower-level `ConsumePipelineBuilder` with an explicit `ConsumeFailureDelegate`, successful manual requests become native dispositions directly. That composer owns capability validation, side-effect durability and fallback handling. Transport-specific operations such as Azure Service Bus defer remain available through native transport features.

## Consumer circuit breaking

For Kafka, Service Bus, Amazon SQS, RabbitMQ, Google Pub/Sub and NATS JetStream, the default system timer uses whole milliseconds. Relayer rounds fractional milliseconds up for both `SamplingDuration` and `BreakDuration`. Custom time providers receive the exact configured durations.

Kafka consumers can opt into failure-rate protection with `consumer.Options.CircuitBreaker`. It is disabled by default. The policy counts one logical delivery after its in-process retries, using fixed sampling windows. Only exceptions classified as `FailureAction.Retry` count as circuit failures. Permanent (`DeadLetter`) and intentional (`Discard`) outcomes follow the classifier immediately and count as successful circuit outcomes, so a permanent poison record cannot trap recovery in a loop. Once the minimum throughput and failure ratio are reached, the circuit opens. The threshold-crossing failed delivery is held in its key lane without a dead-letter copy and is never marked processed, so no offset commit passes it. Deliveries while open do not enter handlers and are held the same way. Their partitions fill and Dekaf's native backpressure pauses them.

```csharp
consumer.Options.CircuitBreaker = new()
{
    FailureRatio = 0.5,
    MinimumThroughput = 10,
    SamplingDuration = TimeSpan.FromSeconds(30),
    BreakDuration = TimeSpan.FromSeconds(5),
};
```

These are the defaults when configured. Startup rejects non-finite ratios, ratios outside `(0, 1]`, minimum throughput outside `1..1073741823`, and durations below one millisecond or above the native timer limit. In-process retries run before the circuit records a retryable failure; retryable failures below the threshold still follow the normal dead-letter policy.

After the break duration, one held delivery probes recovery. A failed probe opens the circuit again without copying or committing it; a successful probe closes it and the held deliveries retry. Kafka's native polling and group membership continue while partitions are paused. A held delivery counts as in flight. When its partition stops, through shutdown, revocation or a seek, the held delivery is released at once without being marked processed, so the stop does not wait for `StopTimeout` and the consumer keeps running. The record stays uncommitted and replays on the partition's next owner, after restart or from the seek offset. Delivery remains at-least-once, so completed messages since the last commit can repeat.

Kafka consumers with [exactly-once processing](../transports/kafka.md#kafka-to-kafka-exactly-once) cannot use a circuit breaker, because each transaction commit waits for in-flight records; startup rejects the combination.

[Batch handlers](../transports/kafka.md#batch-handlers) can use the circuit, with these differences:

- **Counting.** The circuit counts each message, so `MinimumThroughput` is a number of messages, not batches. Relayer counts the whole batch before it decides what happens to the failed messages.
- **Pause.** If the circuit opens, the batch is held until each of its messages is handled or dead-lettered. Messages that already succeeded are not passed to the handler again.
- **Recovery.** The unfinished messages of one held batch test recovery together. If one of them has a retryable failure, the circuit opens again, and only the messages that are still unfinished stay held.
- **Release.** Dekaf marks a batch as processed only as a whole. When a held batch is released by a shutdown, revocation or seek, all of its messages are delivered again, including those that had succeeded.

The endpoint's `relayer.circuit.state` metric records actual transitions: 0 closed, 1 open, 2 half-open.

### Service Bus

Service Bus consumers can opt into a failure-rate circuit:

```csharp
bus.Consume("orders", consumer =>
{
    consumer.Options.CircuitBreaker = new ConsumerCircuitOptions
    {
        FailureRatio = 0.5,
        MinimumThroughput = 10,
        SamplingDuration = TimeSpan.FromSeconds(30),
        BreakDuration = TimeSpan.FromSeconds(5),
    };
    consumer.Handler<OrderHandler>();
});
```

The circuit counts completed logical deliveries after in-process retries in fixed sampling windows. It opens when the failure fraction reaches `FailureRatio` after `MinimumThroughput` outcomes in the window. Startup rejects ratios outside `(0, 1]`, nonpositive throughput, and durations outside the native timer range (one millisecond through `uint.MaxValue - 1` milliseconds).

Opening stops the native queue or session processor on a separate control lane, which drains active callbacks before restarting. The threshold-crossing failure and other failures completed while open are abandoned for native redelivery, bypassing the failure pipeline's redelivery/dead-letter policy. Successful work already in flight still settles normally. Callbacks rejected while open or while a probe runs are left unsettled for native lock expiry, avoiding repeated immediate abandonment. Service Bus still owns lock renewal, session ownership, ordering, concurrency and `MaxDeliveryCount`; its own delivery-limit and expiry rules continue to apply. A circuit cannot undo explicit settlement already performed by a handler.

After `BreakDuration`, the native processor restarts and one message tests recovery. Queue and subscription consumers restart with one concurrent call, so a failed test uses one delivery attempt of one message. Success restores the configured `MaxConcurrentCalls` while the processor runs. Session consumers restart with their configured concurrency. They also admit only one message, but the messages that their other calls receive during the test are left unsettled and can use a delivery attempt.

Successful handling, durable sends and native settlement close the circuit. A failed or cancelled probe reopens it. If the probe handler requests `ISettlementFeature.Retry(TimeSpan.Zero)`, Service Bus abandons the delivery and the circuit reopens for another `BreakDuration`. Shutdown drains the native processor and prevents recovery from restarting it. `relayer.circuit.state` records actual transitions: 0 closed, 1 open, 2 half-open, with the existing endpoint tags.

The Service Bus circuit is disabled by default.

[Batch handlers](../transports/service-bus.md#batch-handlers) can use the circuit, with these differences:

- **Counting.** The circuit counts each message, so `MinimumThroughput` is a number of messages, not batches. Relayer counts the whole batch before it decides what happens to the failed messages. Permanent failures count too, as for single messages. A failed completion does not count.
- **Pause.** If the circuit opens, every failed message is abandoned without being dead-lettered, and the completed ones are completed. Messages that no handler has received are abandoned too, instead of staying locked, so other consumers can take them at once. Relayer stops native receives before it abandons a message.
- **Recovery.** The handler gets a batch of one message, without waiting for the batch to fill.
- **Delivery attempts.** Opening the circuit uses one attempt of each message that the consumer holds, which is at most `MaxConcurrentCalls` messages. Each failed test uses one attempt of one message. A message that Service Bus sends just as the processor stops can stay locked until its lock expires, which also uses one attempt. With a native `PrefetchCount` above zero, the client also locks prefetched messages, during the recovery test too, and their locks can expire during the pause.

Abandoning a failed delivery and allowing a rejected delivery's lock to expire both consume native delivery attempts. During a prolonged outage, Service Bus can dead-letter messages at `MaxDeliveryCount` even while the circuit is open. Size `BreakDuration` together with the queue or subscription's `MaxDeliveryCount` and expected outage duration; circuit retention does not override broker limits or message expiry.

If a native circuit stop or recovery start fails, consumption stops and the failure is logged and retained for shutdown. With `AddRelayerServiceBusHealthProviders` and `AddRelayerHealthChecks` registered, consumer health reports the failure as unhealthy. Recreate the application host to resume consumption.

### Amazon SQS

SQS consumers use the same options. The circuit is disabled by default, and startup rejects the same invalid settings:

```csharp
sqs.Consume("orders", consumer =>
{
    consumer.Options.CircuitBreaker = new ConsumerCircuitOptions
    {
        FailureRatio = 0.5,
        MinimumThroughput = 10,
        SamplingDuration = TimeSpan.FromSeconds(30),
        BreakDuration = TimeSpan.FromSeconds(5),
    };
    consumer.Handler<OrderHandler>();
    consumer.Failures(new FailureOptions { DeadLetterEndpoint = "orders-errors" });
});
```

As on Kafka, the circuit counts one delivery after its in-process retries, and only exceptions classified as `FailureAction.Retry` count as failures. Permanent failures still go to the dead-letter queue.

While the circuit is open, the consumer does not call `ReceiveMessage`, and it cancels long polls that are waiting for messages. Running handlers finish, and messages that they complete are deleted as usual. The message that opened the circuit, other retryable failures and received messages that had not started become visible in the queue again at once, without a dead-letter copy. Other consumers of the queue can receive them.

After `BreakDuration`, one worker polls for one message to test recovery. Success resumes every worker with the configured `MaxNumberOfMessages`. Failure opens the circuit for another `BreakDuration`, and so does a handler that requests `ISettlementFeature.Retry(TimeSpan.Zero)`. The circuit stays half-open while the queue is empty.

- **[Batch handlers](../transports/amazon-sqs.md#batch-handlers)** can use the circuit. It counts each message, so `MinimumThroughput` is a number of messages, not batches. Relayer counts the whole batch before it decides what happens to the failed messages. If the circuit opens, they all return to the queue without a dead-letter copy, and the completed ones are deleted. The handler gets a batch of one message when the consumer tests recovery.
- **FIFO queues** keep their order within a message group, because SQS holds back the rest of a group until its first message is deleted.
- **Stop and restart.** The host stops without waiting for the break to end. A consumer that you restart through [`IConsumerControl`](../transports/amazon-sqs.md#start-consumers-later) while its circuit is open stays paused until the break ends.
- **Health.** A paused consumer reports as idle. `relayer.circuit.state` records each change.

Every receive counts as a delivery attempt, so check these settings before you enable the circuit:

- **`maxReceiveCount` in the queue's redrive policy.** Opening the circuit uses one receive of each message that it returns, and each failed probe uses one receive of one message. SQS can still move a message to the redrive policy's dead-letter queue during a long outage. On a FIFO queue with a single message group, every probe receives the same message. Set `maxReceiveCount` and `BreakDuration` for the longest outage you expect.
- **`RedeliveryDelays`.** A returned message has also used one of these redeliveries, so a failure after recovery can reach the dead-letter queue sooner.
- **Visibility timeout.** SQS can hand a message to a long poll just as the consumer cancels it. That message becomes visible again after the visibility timeout.

### RabbitMQ

RabbitMQ queue consumers use the same options. The circuit is disabled by default, and startup rejects the same invalid settings:

```csharp
rabbit.Consume("orders", consumer =>
{
    consumer.Options.CircuitBreaker = new ConsumerCircuitOptions
    {
        FailureRatio = 0.5,
        MinimumThroughput = 10,
        SamplingDuration = TimeSpan.FromSeconds(30),
        BreakDuration = TimeSpan.FromSeconds(5),
    };
    consumer.Handler<OrderHandler>();
});
```

As on Kafka, the circuit counts one delivery after its in-process retries, and only exceptions classified as `FailureAction.Retry` count as failures. Permanent failures still go to the dead-letter destination.

Opening the circuit cancels the native consumer with `basic.cancel`. The pause does not wait for running handlers, and messages that they complete are acknowledged as usual. The message that opened the circuit, other retryable failures and prefetched messages that had not started go back to the queue without a dead-letter copy. Other consumers of the queue can receive them.

After `BreakDuration`, Relayer subscribes again with a prefetch of one and lets one message test recovery. Success restores the configured `PrefetchCount` and resumes the consumer. Failure opens the circuit for another `BreakDuration`, and so does a handler that requests `ISettlementFeature.Retry(TimeSpan.Zero)`.

- **[Batch handlers](../transports/rabbitmq.md#batch-handlers)** can use the circuit. It counts each message, so `MinimumThroughput` is a number of messages, not batches. Relayer counts the whole batch before it decides what happens to the failed messages. If the circuit opens, they return to the queue without a dead-letter copy, and the completed ones are acknowledged. Messages that were waiting for a batch return too. The handler gets a batch of one message when the consumer tests recovery, without waiting for the batch to fill.
- **Stop and restart.** Stopping the host drains running handlers and does not subscribe again. A consumer that you restart through [`IConsumerControl`](../transports/rabbitmq.md#start-consumers-later) while its circuit is open stays paused until the break ends.
- **Connection loss.** Automatic recovery does not restart a paused consumer. If the break ends during an outage, the consumer resumes once the connection recovers.
- **Health.** A paused consumer with an open channel reports healthy. `relayer.circuit.state` records each change.
- **Control failures.** If the consumer cannot be paused or resumed while the connection is open, for example because the queue was deleted, the failure is logged and stops the host.

Check these broker settings before you enable the circuit:

- **Quorum queues count returned messages.** Opening the circuit returns each prefetched message once, and each failed probe returns one message. Recovery can return one more message, when the broker assigns it to the probe subscription just before that subscription is replaced. RabbitMQ 4 drops or dead-letters a message that exceeds the queue's `x-delivery-limit`, which is 20 by default. Set the limit and `BreakDuration` for the longest outage you expect. A quorum queue can also deliver returned messages in a different order.
- **Queues that depend on a consumer.** The broker deletes an auto-delete queue when its last consumer is cancelled, so startup rejects a circuit breaker on a queue that the transport declares with `AutoDelete = true`. Relayer cannot check a queue that it does not declare. Set `x-expires`, if you use it, to longer than `BreakDuration`.
- **`Exclusive` consumers.** Another application can take the queue during the pause. The consumer then cannot resume, and the host stops.

### Google Pub/Sub

Pub/Sub consumers use the same options. The circuit is disabled by default, and startup rejects the same invalid settings:

```csharp
pubsub.Consume(subscription.ToString(), consumer =>
{
    consumer.Options.CircuitBreaker = new ConsumerCircuitOptions
    {
        FailureRatio = 0.5,
        MinimumThroughput = 10,
        SamplingDuration = TimeSpan.FromSeconds(30),
        BreakDuration = TimeSpan.FromSeconds(5),
    };
    consumer.Handler<OrderHandler>();
    consumer.Failures(new FailureOptions { DeadLetterEndpoint = deadLetter.ToString() });
});
```

As on Kafka, the circuit counts one delivery after its in-process retries, and only exceptions classified as `FailureAction.Retry` count as failures. Permanent failures still go to the dead-letter topic.

Opening the circuit stops the native subscriber, so the subscription keeps its messages. Running handlers finish, and messages that they complete are acknowledged as usual. The message that opened the circuit, other retryable failures and received messages that had not started return to the subscription at once, without a dead-letter copy. Other consumers of the subscription can receive them.

After `BreakDuration`, Relayer starts a new subscriber that takes one message to test recovery. Success resumes the consumer with its configured flow control. Failure opens the circuit for another `BreakDuration`, and so does a handler that requests `ISettlementFeature.Retry(TimeSpan.Zero)`. The circuit stays half-open while the subscription is empty.

- **[Batch handlers](../transports/google-pubsub.md#batch-handlers)** can use the circuit. It counts each message, so `MinimumThroughput` is a number of messages, not batches. Relayer counts the whole batch before it decides what happens to the failed messages. If the circuit opens, they return to the subscription without a dead-letter copy, and the completed ones are acknowledged. Messages that were waiting for a batch return too. The handler gets a batch of one message when the consumer tests recovery, without waiting for the batch to fill.
- **Ordering keys.** Returned messages cannot overtake each other inside the consumer. Pub/Sub then delivers the messages of a key again in order.
- **Long handlers.** Recovery starts only after every running handler finishes, so a handler that takes longer than `BreakDuration` delays it.
- **Stop.** The host stops without waiting for the break to end. Running handlers drain within the host's shutdown timeout.
- **Permanent subscriber failures.** If the new subscriber cannot pull, for example because the subscription was deleted, the host stops as it does for any other fatal subscriber failure.
- **Health.** A paused consumer reports as [idle](../transports/google-pubsub.md#health).
- **Metrics.** `relayer.circuit.state` records each change.

Check these settings before you enable the circuit:

- **`MaxDeliveryAttempts` in a native `DeadLetterPolicy`.** Each returned message uses one attempt. Opening the circuit returns at most as many messages as the consumer's concurrency, or the batch size times the concurrency with a batch handler. Each failed probe returns one. Pub/Sub can still forward a message to the native dead-letter topic during a long outage, without Relayer's error history. The default limit is 5 attempts, and consecutive probes can receive the same message, always so when the subscription has a single ordering key. Set the limit and `BreakDuration` for the longest outage you expect. Without a native dead-letter policy there is no limit.
- **`UseLegacyFlowControl`.** With this native setting the client can hold more messages than the consumer's concurrency, and opening the circuit returns all of them. The subscriber that tests recovery always uses the service's flow control.
- **Acknowledgement deadline.** Pub/Sub can send a message just as the subscriber stops. That message is delivered again after the deadline, and later messages with the same ordering key wait for it.

### NATS JetStream

NATS JetStream consumers use the same options. The circuit is disabled by default, and startup rejects the same invalid settings:

```csharp
nats.Consume("orders-worker", consumer =>
{
    consumer.Options.Stream = "orders";
    consumer.Options.CircuitBreaker = new ConsumerCircuitOptions
    {
        FailureRatio = 0.5,
        MinimumThroughput = 10,
        SamplingDuration = TimeSpan.FromSeconds(30),
        BreakDuration = TimeSpan.FromSeconds(5),
    };
    consumer.Handler<OrderHandler>();
    consumer.Failures(new FailureOptions
    {
        RedeliveryDelays = [],
        DeadLetterEndpoint = "orders.dead",
    });
});
```

As on Kafka, the circuit counts one delivery after its in-process retries, and only exceptions classified as `FailureAction.Retry` count as failures. Permanent failures still go to the dead-letter subject.

While the circuit is open, the consumer pulls no messages. Running handlers finish, and messages that they complete are acknowledged as usual. The message that opened the circuit, other retryable failures and buffered messages that had not started return to the stream with a native negative acknowledgement, without a dead-letter copy. They return as soon as the consumer's open pulls have ended, so the server cannot hand them to a pull that is just ending. A handler that is still running delays them by at most one second. Other instances that share the durable consumer can receive them, and those instances are not paused.

After `BreakDuration`, one worker pulls one message to test recovery. Success resumes every worker with the configured `Settings`. Failure opens the circuit for another `BreakDuration`. The circuit stays half-open while there are no messages to pull.

- **[Batch handlers](../transports/nats.md#batch-handlers)** can use the circuit. It counts each message, so `MinimumThroughput` is a number of messages, not batches. Relayer counts the whole batch before it decides what happens to the failed messages. If the circuit opens, they return to the stream without a dead-letter copy, and the completed ones are acknowledged. Batches that are still filling return their messages without running the handler. A batch wait of up to five seconds first runs to its end, and a longer one ends after one second. Failed messages return after that. The handler gets a batch of one message when the consumer tests recovery, without waiting for the batch to fill.
- **Delivery count.** Returned messages raise the native delivery count. Relayer requires unlimited `MaxDeliver`, so a long outage does not use up a delivery limit. Returned messages can also arrive in a different order.
- **Stop and restart.** The host stops without waiting for the break to end.
- **Connection loss.** A paused consumer stays paused while the native client reconnects. If the break ends during an outage, the consumer resumes once the connection recovers.
- **Server restart.** The server does not store negative acknowledgements. If it restarts, or the connection drops before it confirms one, the message is delivered again after the consumer's `AckWait`. The same applies to a message that the server sends to a batch consumer at the moment when the pause cancels its request, which can happen with a batch wait of zero or above five seconds.

## Error history

Incoming `relayer.failure.attempts` and `relayer.failure.redeliveries` accept ASCII decimal digits from `0` through `2147483646` inclusive, in text or UTF-8. Missing counters start at zero. Signs, whitespace and out-of-range values cause a `MessageEnvelopeException`, which dead-letters by default.

With `2147483646` prior attempts, the current attempt is the last representable one (`2147483647`). It can still succeed. If the classifier requests a retry at that limit, Relayer dead-letters the failed item without another immediate retry or delayed redelivery. A manual `Retry(delay)` also dead-letters if the next delivery would exceed either counter limit.

Copies keep the original message ID and trace context. Dead-lettered and redelivered messages carry their failure history: the original ID, total failed attempts, first and last failure times, and retained attempts’ consumer, host, exception type, message and stack trace. History keeps at most eight attempts, retaining the first and latest, with stack traces limited to 2,048 characters and other diagnostic fields and the native dead-letter error description to 1,024 characters. The serialized UTF-8 JSON is capped at 16 KiB; `Truncated` indicates removed diagnostics. Size pressure removes intermediate attempts first, then shortens diagnostic text while retaining first/latest attempt numbers and times. Total attempt counts remain accurate. Copies further reduce history to fit the destination’s declared `MaxMessageBytes` after accounting for portable body, headers and ordering key. If even the first/latest summary cannot fit, only the history header is omitted; attempt and redelivery counters remain. Pub/Sub copies remove previous split history attributes before calculating this budget, including when no replacement history fits. Native settlement budgets the body, failure headers, dead-letter reason and error description against the source limit; native envelope overhead, hidden properties, header-count limits and undeclared size limits remain broker-enforced. Applications must leave room for those fields. Incoming history larger than 16 KiB or malformed JSON is replaced with a truncated history so poison handling can continue. The history is serialized with generated JSON, so it works under Native AOT. SQS visibility retries cannot update native attributes: their retry budget uses the native receive count, and the final copy preserves stored history plus the current delivery’s in-process failures. Earlier visibility-delivery errors are unavailable from SQS; see [SQS receiving](../transports/amazon-sqs.md#receiving-and-durable-settlement).

Delivery remains at-least-once: a crash between sending a copy and completing the original can duplicate it.

For the full contract, including what transport adapters must persist, see the [design document](https://github.com/thomhurst/Relayer/blob/main/docs/design.md#5-failure-handling).
