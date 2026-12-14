---
title: What survives a failure?
description: "Choose direct sends, an outbox and an inbox by tracing an order through retries, outages and crashes."
---

Suppose you save an order, publish `OrderPlaced` and bill the customer. If every saved order must
reach billing, commit the event with the order in an **outbox**. If billing updates a database,
commit its changes with an **inbox** receipt. If billing calls a payment provider, give that
provider a stable idempotency key, such as the order ID plus the charge operation.

## Where can a direct send fail?

These examples assume a durable broker, ordinary single-message handlers and middleware that
forwards the send. Broker durability depends on native acknowledgement and persistence settings.
The in-memory queue disappears on exit. See [send completion](sending.md).

| Failure point | What survives | What happens next |
| --- | --- | --- |
| Outside a handler, the process stops after saving the order but before sending | Only the order. A direct send has no durable queue in the application. | Nothing automatically recreates the event. Reconcile missing events or use an outbox. Sending first instead risks publishing an order that never commits. |
| The broker is down or the caller loses the acknowledgement | After native retries, the call can fail. A timeout can also mean the broker accepted the event but the reply was lost. | The caller must decide whether to retry. Giving up can lose the event. Retrying can duplicate it. Deduplicate by business operation across new sends. |
| A handler awaits a direct send and then throws | The output was only buffered. Relayer discards it. Independent database commits and HTTP calls survive. | [Failure policy](failure-handling.md) can retry the handler or dead-letter the input. Make independent effects safe to repeat. No successful attempt means no buffered output. |
| A handler succeeds, but the broker accepts A and the flush fails on B | A remains published. B may be missing or its outcome unknown. The buffer cannot roll back A. | The single-message pipeline propagates the flush error without an in-process handler retry or dead-letter decision. The input remains unsettled. Broker replay can repeat A and the handler's other effects. Give A and B distinct, stable operation keys. |
| Both outputs reach the broker, then the process dies before input settlement | Both outputs survive. The broker can still deliver the input again. | Without deduplication, replay can repeat both outputs. Protect each downstream effect independently. |

## What changes with a database transaction?

The [PostgreSQL and EF Core example](outbox.md) separates the order transaction, Kafka delivery
and billing transaction. A successful enqueue enlists the event. Only the database commit makes
it durable.

| Failure point | What survives | What happens next |
| --- | --- | --- |
| The order transaction rolls back | Neither order nor outgoing row commits. | There is nothing to dispatch. Retry the whole operation. If the commit result is unknown, check the order's unique key first. |
| The process stops after commit but before dispatch | The order and serialized event survive together. | On restart, [maintenance](../reference/postgres-maintenance.md) picks up eligible unordered rows after the recovery delay and any live claim expires. Keep workers running. Avoid submitting a second order. |
| Kafka stays down | The committed order remains. For a retryable send failure, the pending row and next attempt time survive restart. | [Dispatch](../reference/direct-dispatch.md) backs off and retries. Monitor the backlog. A permanent failure classified as `DeadLetter` needs intervention. `Discard` drops the event. |
| Kafka accepts the event before the dispatcher can record success | A Kafka record and a pending row can coexist. | Recovery can publish the same message ID again. Deduplicate at billing. Deleting the row confirms dispatch, not successful billing. |
| Billing throws or stops before its inbox transaction commits | The inbox insert, participating database changes and enlisted outputs roll back together. External calls and logs can survive. | A retry or replay runs billing again. Reuse the payment key even if the first response never arrived. |
| Billing commits before the Kafka offset is committed | The receipt, saved changes and any outgoing rows survive. | On replay the [inbox](../reference/ef-core-inbox.md) skips the handler for the same consumer and message ID and allows settlement. A new ID, renamed consumer or expired receipt can allow another execution. Keep a unique business key for longer protection. |

Do not rely on a buffered `SendWithoutOutboxAsync` for required output from an inbox handler.
The receipt can commit before the buffer flushes. A crash in that gap can lose the output
because replay skips the handler. Enlist required messages in the same transaction instead.

## Reproduce the boundaries

[Run the Kafka and PostgreSQL recovery exercise](https://github.com/thomhurst/Relayer/tree/main/samples/KafkaEfOutbox#replay-a-committed-order).
Compare the pending message ID before startup with the inbox receipt after a failed attempt and retry.

The automated tests isolate other failure points:

- [Handler failure and partial flush](https://github.com/thomhurst/Relayer/blob/main/tests/Relayer.Tests/FailurePipelineTests.cs) use a transport that can fail on the second send.
- [EF transaction tests](https://github.com/thomhurst/Relayer/blob/main/tests/Relayer.Outbox.PostgreSql.Tests/EnlistmentTests.cs) check atomic saves and rollbacks.
- [Dispatch backoff](https://github.com/thomhurst/Relayer/blob/main/tests/Relayer.Outbox.PostgreSql.Tests/DispatchBackoffTests.cs) exercises an outage across restart. [Maintenance recovery](https://github.com/thomhurst/Relayer/blob/main/tests/Relayer.Outbox.PostgreSql.Tests/MaintenanceTests.cs) kills a dispatcher after simulated acceptance and checks the replayed identity.
- [Kafka inbox crash tests](https://github.com/thomhurst/Relayer/blob/main/tests/Relayer.Outbox.PostgreSql.Tests/KafkaInboxCrashTests.cs) stop the process on either side of the PostgreSQL commit and check replay against Kafka.
