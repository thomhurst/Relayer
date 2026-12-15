---
title: Roadmap
description: "What is implemented in Relayer today and the phases that follow."
---

Sagas (including diagram tooling and timeouts), PostgreSQL durable local transport, PostgreSQL change capture and PostgreSQL tenant catalog dispatch are **preview**, outside the first stable compatibility promise. Their APIs require [explicit compile-time opt-in](reference/diagnostics.md#preview-feature-opt-in). Terraform and Bicep export remain stable in their transport packages. RabbitMQ Streams is not published until send and receive are implemented (#316).


Relayer is in early development. The [proposed 1.0 compatibility checklist](contributing/releases.md#proposed-10-compatibility-checklist) separates release checks from adoption work. Maintainer review is pending. Track progress in [GitHub issues](https://github.com/thomhurst/Relayer/issues).

## Implemented

- [Runnable samples](guides/samples.md) and migration guides from [MassTransit](migration/masstransit.md), [Rebus](migration/rebus.md) and [CAP](migration/cap.md).

- [Aspire integration](guides/aspire.md): explicit Kafka and Service Bus connection wiring, existing health probes and OpenTelemetry dashboard export, with a runnable AppHost sample. Outbox resources use the existing store adapters.

- [Kafka, Service Bus, Amazon SQS, RabbitMQ, Google Pub/Sub and NATS JetStream consumer failure circuits](guides/failure-handling.md#consumer-circuit-breaking): Kafka held records with native backpressure, Service Bus processor stop/drain/restart, paused SQS polling, RabbitMQ consumer cancel/resume, Pub/Sub subscriber stop/restart and paused NATS pulls, retained failures, one half-open probe and endpoint state metrics.

- [PostgreSQL CDC dispatch](reference/postgres-cdc.md): native logical replication wakes unordered recovery; persistent slots and startup catch-up retain at-least-once delivery. Maintenance handles retries and schedules. SQL Server CDC remains planned.

- [Scoped tenant header propagation](guides/multi-tenancy.md) for sends, requests, replies and single-message consumers. Native scoped tenant stores and authorized durable tenant metadata binding are supported; bounded PostgreSQL catalog dispatch is implemented.
- [Explicit saga process diagrams](guides/saga-diagrams.md), with immutable declarations and deterministic Mermaid export, independent of typed runtime transitions.
- [NuGet packaging and tag-triggered releases](contributing/releases.md), with shared metadata, git-derived versions, SourceLink, portable symbols and OIDC publishing. Pre-1.0 packages are published to [NuGet](https://www.nuget.org/packages/Relayer).
- Configuration, named transports, routes and consumers, with startup validation of declarations, options and endpoint capabilities, including [declared scheduling and transaction requirements](guides/sending.md).
- Source-generated message registration, handler registration and dispatch, and System.Text.Json serialization.
- Optional [Protobuf serialization](guides/messages.md#protobuf) and [MessagePack serialization](guides/messages.md#messagepack) with explicit generated contracts, native buffer APIs and Native AOT smoke coverage, and [Avro/schema registry serialization](guides/messages.md#avro) with explicit generated contracts, startup preparation and warning-clean trimming and Native AOT.
- Required CI publishes and runs the Native AOT smoke app with reflection-disabled JSON, generated in-memory handler round trips, messaging spans and creation-context propagation assertions. Trimming and AOT warnings fail the build.
- Compile-time analyzers and a code fix ([diagnostics](reference/diagnostics.md)).
- The scoped send pipeline, send middleware and outbox enlistment hooks.
- [Fluent consume middleware](guides/handlers.md#consume-middleware): consumer-specific and global registration, including existing EF inbox and saga boundaries.
- [Request/response](guides/request-response.md) with explicit endpoints, mandatory timeouts, bounded process-local correlation and ordinary reply durability. Arbitrary reply destinations and temporary queues remain unsupported.
- Provider-owned tracing and direct single/batch send tracing, integrated with the in-memory adapter's delivery and native settlement spans. PostgreSQL outbox enqueue, dispatch and consumer creation links are implemented.
- The [durable outbox store contract](reference/outbox-stores.md), with bounded reads, fenced claims and an optional keyed health adapter, plus the [PostgreSQL read/claim implementation](reference/postgres-store.md).
- [SQL Server durable store primitives](reference/sqlserver-store.md): explicit schema, UUIDv7-ordered reads, atomic fenced mutations and eligible counts. SQL Server ADO.NET/Dapper transactional enqueue, opt-in atomic consumer inbox, commit-triggered unordered dispatch, leased recovery, poison isolation, bounded retention and [dead-row inspection, redrive and purge](reference/sqlserver-store.md#inspect-redrive-and-purge-dead-rows) are implemented; ordered workers with database-sequence ordering are implemented. [EF Core transaction enlistment](reference/ef-core-outbox.md#sql-server) and the [EF Core consumer inbox](reference/ef-core-inbox.md#sql-server) are implemented.
- [MySQL durable store, transactional enqueue and direct dispatch](reference/mysql-store.md), with InnoDB schema SQL, network-order UUIDs, shared store/dispatch contract suites and ADO.NET/Dapper transaction ownership. Opt-in atomic ADO.NET/Dapper consumer inbox is implemented; ordered dispatch with database-sequenced lanes and fenced leases is implemented; leased unordered recovery, poison handling, bounded dead/inbox retention and [dead-row inspection, redrive and purge](reference/mysql-store.md#inspect-redrive-and-purge-dead-rows) are implemented.

- [Schema scripts and database CLI](reference/postgres-schema.md#print-sql) for PostgreSQL, SQL Server and MySQL. Each database also has an application-owned [EF Core migration path](reference/ef-core-outbox.md).
- [EF Core transaction enlistment for PostgreSQL, SQL Server and MySQL](reference/ef-core-outbox.md): implicit saves, explicit transactions, atomic rollback, multiple contexts and one batched insert per transaction.
- [Ordered PostgreSQL dispatch and lane leases](reference/ordered-dispatch.md), including insert-sequence headers and version-guarded consumers.
- [PostgreSQL ADO.NET/Dapper consumer inbox](reference/postgres-outbox.md#atomic-consumer-inbox): opt-in deduplication with atomic business, inbox and outbox commits for handlers without EF Core.
- [EF Core consumer inbox](reference/ef-core-inbox.md): PostgreSQL and SQL Server deduplication, concurrent redelivery, atomic business/inbox/outbox commits, explicit transaction isolation, bounded conflict replay and duplicate metrics. Automatic for the selected outbox context, opt-in for inbox-only consumers.
- [Native tenant store selection](reference/tenant-stores.md): database/schema isolation through application-owned scoped factories, including incoming single-message EF consumers without a fallback tenant. Authorized durable tenant metadata binding is implemented; bounded PostgreSQL catalog dispatch is implemented.
- [Saga state transitions](guides/sagas.md): explicit process state, PostgreSQL and SQL Server optimistic concurrency, and atomic state/inbox/outbox commits using the existing EF Core boundary. [Durable saga timeouts](guides/saga-timeouts.md) compose typed messages, explicit wait correlation and existing transactional scheduled sends.
- [PostgreSQL ADO.NET and Dapper transactions](reference/postgres-outbox.md): scoped enlistment, owned message copies and one atomic batched insert on commit.
- [SQL Server commit-triggered unordered dispatch](reference/sqlserver-store.md#commit-triggered-unordered-dispatch): bounded owned buffers, native batches and fenced outcomes. SQL Server leased recovery, poison rows and maintenance are implemented; ordered dispatch with fenced lane leases is implemented.
- Message lookup for [PostgreSQL](reference/postgres-store.md#find-a-missing-message), [SQL Server](reference/sqlserver-store.md#find-a-missing-message) and [MySQL](reference/mysql-store.md#find-a-missing-message) through API and CLI reports durable outbox state, inbox receipts and lane backlog. PostgreSQL also has opt-in bounded sent-metadata retention.
- [Unordered PostgreSQL direct dispatch](reference/direct-dispatch.md) sends in the background after commit for EF Core and ADO.NET/Dapper writers with a named dispatch store. It uses fenced claims, native transport batches and fenced batch deletion. Register [leased recovery and cleanup](reference/postgres-maintenance.md) for unordered crash recovery and bounded dead/inbox retention. [Poison-row limits and key-scoped parking](reference/postgres-store.md#poison-rows-and-key-release) are implemented, with durable inspection, redrive and purge.
- The consume pipeline and the native receive SPI.
- Explicit [message upcaster chains](guides/messages.md#versioning-and-unknown-types), composed at startup for single-message and batch handlers.
- [Service Bus transport](transports/service-bus.md): named sending and queue/subscription processors, owned/caller-owned clients, native sessions, manual settlement, durable failure handling, telemetry, optional keyed health adapters, and [queue and session conformance tests](transports/conformance.md) against the Floci Azure emulator in Testcontainers. Native send batching, scheduling and non-destructive topology remain available; positive delayed abandon and transactions are not advertised. [Receive primitives](transports/service-bus-receive.md) support application-owned processors.
- [SQS native sending and queue topology](transports/amazon-sqs.md): named AWS SDK v4 clients, standard/FIFO queues, native timers, byte/count-limited batches, partial-failure responses, send telemetry and non-destructive topology. SNS topic publishing, native batch partial failures, raw SQS subscriptions, queue policies and create-only topology are also implemented. SQS standard/FIFO long-poll receivers, visibility retries, durable poison copies, Floci conformance and optional named health adapters are implemented.
- [RabbitMQ connection and topology](transports/rabbitmq.md): named native connections, exchanges, queues, queue bindings and DLX arguments, non-destructive provisioning and passive existence checks with explicit validation limits. Confirmed sends, binary CloudEvents headers, send telemetry and verified optional delayed exchanges are implemented. Native receive/ack/nack, confirmed poison copies and optional health are implemented, with broker conformance including restart and recovery.
- [RabbitMQ Streams connection and topology](transports/rabbitmq-streams.md): owned native stream systems, existence validation and create-only native specifications for streams and super streams. [Planned message execution](https://github.com/thomhurst/Relayer/issues/316) awaits native graceful shutdown that lets in-flight handlers store their offsets before disconnecting.
- [Google Cloud Pub/Sub](transports/google-pubsub.md): native publishing, streaming pull, non-destructive topology, durable poison copies and emulator conformance, with a prepared-client Native AOT round trip. Native scheduling and metadata-preserving durable retries are unsupported.
- [NATS JetStream](transports/nats.md): confirmed sends, durable pull consumers, core retry/dead-letter copies, creation-context tracing, native recovery, read-only configuration checks and create-only topology. Native header strings follow D52; byte-backed headers remain an upstream optimization. The hosted complete-path comparison accepted in [#468](https://github.com/thomhurst/Relayer/pull/468) supports the performance budget on that runner; the guide records the evidence and historical Native AOT initial-connect limitation.
- Generated batch handler execution, durable partial-failure decisions, and validated native/client-side receive executors for transport authors.
- Typed failure classification, in-process retries, delayed redelivery and dead-letter copies with error history. [Service Bus dead-letter management](transports/service-bus.md#inspect-and-redrive-dead-letters) and [Kafka dead-letter management](transports/kafka.md#inspect-and-redrive-dead-letters) provide bounded peek, filtered redrive and native purge; optional [authorized HTTP endpoints](transports/service-bus.md#optional-http-management) are available through `Relayer.AspNetCore`.
- Manual settlement requests through `ISettlementFeature`, with exception precedence and durable capability fallbacks.
- Declared topology with validate and provision modes, JSON export and [AsyncAPI 3.0.0 export](guides/topology.md#asyncapi-export) using source-generated JSON contract schemas. Offline [SQS/SNS Terraform JSON export](guides/topology.md#aws-terraform-export) maps supported native declarations, policies and relationships. Protocol bindings and custom wire-format schemas remain unsupported.
- [Service Bus infrastructure export](guides/topology.md#service-bus-infrastructure-export): offline Bicep and Terraform/AzAPI export of one selected named transport's native queue/topic/subscription declarations. The [managed CLI](guides/topology.md#command-line-export) exports JSON, Bicep and Terraform from explicit application declarations.
- The [in-memory transport](transports/in-memory.md), with native queue and partitioned log semantics.
- The [Kafka adapter](transports/kafka.md), with native topic validation and create-only provisioning, named producers, key-ordered parallel consumer groups on Dekaf's partitioned runtime with contiguous commits and bounded rebalance drain, typed tombstones, durable dead-letter copies, consumer circuit breaking, offset and timestamp replay, [crash-tested Kafka-to-database processing](transports/kafka.md#kafka-to-a-database) through the EF Core inbox, independent startup-prepared JSON schema registries, application logging, receive telemetry, optional native connectivity and receiver liveness health adapters, and Testcontainers conformance. [Kafka-to-Kafka exactly-once](transports/kafka.md#kafka-to-kafka-exactly-once) commits handler sends, dead-letter copies and consumed offsets in one native transaction. [Batch handlers](transports/kafka.md#batch-handlers) run on Dekaf's native batches. Dynamic schema discovery remains planned.
- The packaged transport conformance suite runs ten cases in both in-memory queue and partitioned log modes. They cover delivery and settlement, retries, dead-lettering, scheduling, delayed redelivery, ordering, trace propagation, creation-context copies, reconnect and clean shutdown. The [conformance guide](transports/conformance.md#fixture-responsibilities) lists the cases and links to separate fixtures for `SendDuringOutage` and `FailureHandlingFailure`. The suite also exercises applicable cases for Kafka, Service Bus queues and sessions, RabbitMQ, Amazon SQS, NATS JetStream, Google Pub/Sub and the PostgreSQL durable local transport. Fixtures report explicit skips for cases that require unsupported capabilities. Third-party adapters can use the same native fixture hooks.
- The [test harness and standalone handler context](guides/testing.md), with logical send and native dispatch observations, deterministic in-memory idle detection, typed waits for consumed messages, reset and provider isolation.
- The [performance regression gate](contributing/performance.md), covering end-to-end in-memory send/receive, concurrent delivery, allocation attribution and 100-handler composition. Kafka and Service Bus include raw-client send/receive benchmarks; production budget validation remains separate from local diagnostic runs.
- Core tracing primitives, single and batch delivery spans, native settlement wrappers, consume metrics and generated failure logs. Kafka send, receive and runtime commit instrumentation, plus Service Bus process and native settlement instrumentation and Google Pub/Sub send/process and callback acknowledgement tracing, are implemented; PostgreSQL outbox trace propagation, pending deltas and dispatch lag are implemented; RabbitMQ process and ack/nack telemetry are implemented; SQS receive/process and native delete settlement telemetry are implemented.
- The optional [health integration](guides/health-checks.md), with connectivity, consumer liveness and backlog checks. Kafka, Service Bus, SQS and RabbitMQ companions supply native connectivity and receiver-owned liveness. The outbox adapter accepts application-provided durable stores.

- [PostgreSQL durable local transport](transports/postgresql-local.md): named routes/consumers, transactional completion, shared recovery, ordered lanes and poison handling.

## Native client prerequisites

- [Apache Pulsar](transports/pulsar.md) remains planned. Implementation awaits a verified warning-clean Native AOT byte-message path in a maintained released client. Native-required property strings follow D52; byte-backed properties remain an upstream optimization. No Pulsar adapter or package implementation is available yet.

## Phases

| Phase | Scope | Exit criteria |
|---|---|---|
| 0 | Core abstractions, pipeline, source generator and analyzers, in-memory transport, test harness, telemetry | Handler round trip under Native AOT; benchmarks in CI |
| 1 | Kafka and Azure Service Bus transports; failure pipeline; DLQ and redrive | Broker-restart and rebalance chaos tests pass |
| 2 | EF Core and PostgreSQL outbox and inbox (lanes, direct dispatch, cleanup) | Crash and duplicate tests with multiple instances pass; at most 5% overhead |
| 3 | SQS/SNS and RabbitMQ; SQL Server and MySQL outbox; topology export; multi-tenancy | Every transport passes the conformance suite |
| 4 | Sagas, request/response, change-data-capture dispatch, more transports | — |

The [design document](https://github.com/thomhurst/Relayer/blob/main/docs/design.md) records architectural contracts and target designs; this page records implementation status.

For application setup, see [the outbox and inbox guide](guides/outbox.md). SQL Server CDC remains planned. The Service Bus test suite runs on Floci Azure. The [Pub/Sub emulator migration](https://github.com/thomhurst/Relayer/issues/876) is tracked separately.


Kafka parallel receive wraps Dekaf's partitioned runtime: consumer-wide handler and buffer
limits, `PartitionedProcessingMonitor` health, `PartitionedProcessingControl` replay and commit
observation for the `commit {topic}` span (Dekaf #4054, #4055, #4056 and #4100; Relayer #22).
Kafka-to-Kafka exactly-once wraps its transactional commit policy (Dekaf #4174; Relayer #841).
No production adapter currently uses the fallback core partition scheduler.
