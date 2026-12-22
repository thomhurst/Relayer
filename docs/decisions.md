# Relayer — Decision Record

This document records the architectural decisions behind Relayer: what we chose, why, and what we rejected. [`design.md`](design.md) describes *how* the system works; this document explains *why* it is shaped that way.

Each decision has a status:
- **Accepted** — in force.
- **Proposed** — under discussion.
- **Superseded** — replaced by a later decision, which is linked.

To change a decision, add a new entry that supersedes it rather than editing history.

| # | Decision | Status |
|---|---|---|
| [D1](#d1-wrap-native-clients-do-not-abstract-brokers) | Wrap native clients; do not abstract brokers | Accepted |
| [D2](#d2-target-net-10-and-later) | Target .NET 10 and later | Accepted |
| [D3](#d3-mit-licence-permanently) | MIT licence, permanently | Accepted |
| [D4](#d4-explicit-registration-source-generation-no-reflection) | Explicit registration, source generation, no reflection | Accepted; assembly-wide handler registration superseded by [D72](#d72-handler-registration-belongs-to-the-consumer) |
| [D5](#d5-handlers-implement-ihandlert) | Handlers implement `IHandler<T>` | Accepted |
| [D6](#d6-native-access-through-a-feature-collection) | Native access through a feature collection | Accepted |
| [D7](#d7-stable-message-names-and-cloudevents-on-the-wire) | Stable message names and CloudEvents on the wire | Accepted |
| [D8](#d8-systemtextjson-source-generation-by-default) | System.Text.Json source generation by default | Accepted |
| [D9](#d9-at-least-once-delivery-plus-idempotency) | At-least-once delivery plus idempotency | Accepted |
| [D10](#d10-relayer-owns-the-failure-pipeline) | Relayer owns the failure pipeline | Accepted |
| [D11](#d11-handlers-may-settle-manually) | Handlers may settle manually | Accepted |
| [D12](#d12-outbox-dispatch-direct-for-unordered-lane-leases-for-ordered) | Outbox dispatch: direct for unordered, lane leases for ordered | Accepted; claim protocol superseded by [D29](#d29-durable-dispatch-claims-use-expiring-fencing-tokens) |
| [D13](#d13-kafka-gets-its-own-consumption-model) | Kafka gets its own consumption model | Accepted |
| [D14](#d14-transports-declare-capabilities-validated-at-startup) | Transports declare capabilities, validated at startup | Superseded by [D24](#d24-capabilities-are-valued-and-declared-per-endpoint) |
| [D15](#d15-opentelemetry-in-the-core) | OpenTelemetry in the core | Accepted |
| [D16](#d16-topology-is-declared-default-mode-is-validate) | Topology is declared; default mode is Validate | Accepted |
| [D17](#d17-testing-is-a-first-class-product) | Testing is a first-class product | Accepted |
| [D18](#d18-performance-budget-enforced-in-ci) | Performance budget enforced in CI | Accepted |
| [D19](#d19-dependency-policy) | Dependency policy | Accepted |
| [D20](#d20-sagas-are-out-of-scope-for-v1) | Sagas are out of scope for v1 | Accepted; post-v1 implementation specified by [D43](#d43-saga-transitions-share-the-consumer-transaction-and-retain-completed-state) |
| [D21](#d21-repository-conventions) | Repository conventions | Accepted |
| [D22](#d22-the-kafka-transport-wraps-dekaf) | The Kafka transport wraps Dekaf | Accepted; native reuse rule generalized to every transport by [D42](#d42-every-transport-reuses-its-native-clients-features) |
| [D23](#d23-a-generic-transport-spi-owned-by-the-core) | A generic transport SPI owned by the core | Accepted; core-first log scheduling superseded by [D40](#d40-log-transports-reuse-native-processing-runtimes) |
| [D24](#d24-capabilities-are-valued-and-declared-per-endpoint) | Capabilities are valued and declared per endpoint | Accepted |
| [D25](#d25-telemetry-follows-the-opentelemetry-messaging-span-model) | Telemetry follows the OpenTelemetry messaging span model | Accepted |
| [D26](#d26-generate-default-json-metadata-with-the-official-systemtextjson-generator) | Generate default JSON metadata with the official System.Text.Json generator | Accepted |
| [D27](#d27-configuration-declarations-are-independent-of-pipeline-execution) | Configuration declarations are independent of pipeline execution | Accepted |
| [D28](#d28-a-batch-attempt-owns-one-scope-and-one-direct-send-buffer) | A batch attempt owns one scope and one direct-send buffer | Accepted |
| [D29](#d29-durable-dispatch-claims-use-expiring-fencing-tokens) | Durable dispatch claims use expiring fencing tokens | Accepted |
| [D30](#d30-share-postgresql-schema-sql-with-application-owned-ef-migrations) | Share PostgreSQL schema SQL with application-owned EF migrations | Accepted |
| [D31](#d31-ef-core-buffers-sends-for-an-explicitly-owned-context-and-flushes-at-commit) | EF Core buffers sends for an explicitly owned context and flushes at commit | Accepted |
| [D32](#d32-postgresql-outbox-transactions-own-commit-and-expose-a-compatible-command-connection) | PostgreSQL outbox transactions own commit and expose a compatible command connection | Accepted |
| [D33](#d33-commit-triggered-dispatch-transfers-owned-buffers-to-a-named-worker) | Commit-triggered dispatch transfers owned buffers to a named worker | Accepted |
| [D34](#d34-ordered-postgresql-dispatch-drains-a-locked-lane-before-transfer) | Ordered PostgreSQL lane ownership and transfer | Accepted |
| [D35](#d35-direct-dispatch-bounds-endpoint-capability-retention) | Direct dispatch bounds endpoint capability retention | Accepted |
| [D36](#d36-an-explicit-ef-core-consumer-boundary-owns-the-inbox-transaction) | An explicit EF Core consumer boundary owns the inbox transaction | Accepted |
| [D37](#d37-ordered-dispatch-bounds-validated-endpoint-retention) | Ordered dispatch bounds validated endpoint retention | Accepted |
| [D38](#d38-postgresql-maintenance-leases-recover-unordered-rows-and-bound-retention) | PostgreSQL maintenance leases recover unordered rows and bound retention | Accepted |
| [D39](#d39-named-transports-capture-startup-prepared-serializers) | Named transports capture startup-prepared serializers | Accepted |
| [D40](#d40-log-transports-reuse-native-processing-runtimes) | Log transports reuse native processing runtimes | Accepted |
| [D41](#d41-requests-correlate-ordinary-messages-on-explicitly-declared-endpoints) | Requests correlate ordinary messages on explicitly declared endpoints | Accepted |
| [D42](#d42-every-transport-reuses-its-native-clients-features) | Every transport reuses its native client's features | Accepted |
| [D43](#d43-saga-transitions-share-the-consumer-transaction-and-retain-completed-state) | Saga transitions share the consumer transaction and retain completed state | Accepted |
| [D44](#d44-messagepack-uses-native-generated-formatters-directly) | MessagePack uses native generated formatters directly | Accepted |
| [D45](#d45-tenant-store-selection-reuses-native-scoped-factories) | Tenant store selection reuses native scoped factories | Accepted |
| [D46](#d46-sql-server-primitives-use-native-sqlclient-with-an-explicit-aot-boundary) | SQL Server primitives use native SqlClient with an explicit AOT boundary | Accepted |
| [D47](#d47-sql-server-outbox-transactions-reuse-native-bulk-copy) | SQL Server outbox transactions reuse native bulk copy | Accepted |
| [D48](#d48-mysql-enqueue-owns-native-transactions-and-reuses-mysqlbatch) | MySQL enqueue owns native transactions and reuses MySqlBatch | Accepted |
| [D49](#d49-sql-server-commit-dispatch-reuses-native-rpc-batches) | SQL Server commit dispatch reuses native RPC batches | Accepted |
| [D50](#d50-ordered-lanes-follow-a-database-assigned-insert-sequence) | Ordered lanes follow a database-assigned insert sequence | Accepted |
| [D51](#d51-the-ef-core-consumer-boundary-takes-an-isolation-level-and-replays-conflicts) | The EF Core consumer boundary takes an isolation level and replays conflicts | Accepted |
| [D52](#d52-allocations-a-native-api-requires-count-as-native-client-cost) | Allocations a native API requires count as native-client cost | Accepted |
| [D53](#d53-singleton-only-consumers-open-delivery-scopes-on-demand) | Singleton-only consumers open delivery scopes on demand | Accepted |
| [D54](#d54-service-bus-processors-drain-durable-work-before-settlement) | Service Bus processors drain durable work before settlement | Accepted |
| [D55](#d55-mysql-direct-dispatch-reuses-native-batches-and-fenced-row-counts) | MySQL commit-triggered direct dispatch | Accepted |
| [D56](#d56-postgresql-cdc-wakes-existing-unordered-recovery) | PostgreSQL CDC wakes existing unordered recovery | Accepted |
| [D57](#d57-google-pubsub-uses-prepared-native-api-clients) | Google Pub/Sub uses prepared native API clients | Accepted |
| [D58](#d58-mysql-consumers-share-the-adonet-outbox-transaction) | MySQL consumers share the ADO.NET outbox transaction | Accepted |
| [D59](#d59-sql-server-consumers-reuse-the-adonet-outbox-transaction) | SQL Server consumers reuse the ADO.NET outbox transaction | Accepted |
| [D60](#d60-bound-catalog-dispatch-by-native-connection-lifetimes) | Bound catalog dispatch by native connection lifetimes | Accepted |
| [D61](#d61-aspire-reuses-native-resource-wiring-and-application-telemetry) | Aspire reuses native resource wiring and application telemetry | Accepted |
| [D62](#d62-sql-server-maintenance-reuses-direct-dispatch-and-native-transaction-locks) | SQL Server maintenance reuses direct dispatch and native transaction locks | Accepted |
| [D63](#d63-mysql-ordered-dispatch-uses-innodb-lease-rows-and-native-identity) | MySQL ordered dispatch uses InnoDB lease rows and native identity | Accepted |
| [D64](#d64-sql-server-ordered-dispatch-reuses-native-locks-and-sequence-ranges) | SQL Server ordered dispatch reuses native locks and sequence ranges | Accepted |
| [D65](#d65-mysql-maintenance-uses-native-session-admission-and-existing-dispatch) | MySQL maintenance uses native session admission and existing dispatch | Accepted |
| [D66](#d66-durable-local-work-reuses-outbox-rows-and-native-postgresql-transactions) | Durable local work reuses outbox rows and native PostgreSQL transactions | Accepted |
| [D67](#d67-sqs-visibility-retries-retain-native-receive-semantics) | SQS visibility retries retain native receive semantics | Accepted |
| [D68](#d68-offline-cli-export-loads-an-explicit-application-declaration-factory) | Offline CLI export loads an explicit application declaration factory | Accepted |
| [D69](#d69-retryable-handler-failures-get-three-in-process-retries-by-default) | Retryable handler failures get three in-process retries by default | Accepted |
| [D70](#d70-mysql-send-failures-retain-durable-retry-eligibility) | MySQL send failures retain durable retry eligibility | Accepted |
| [D71](#d71-sql-server-outbox-send-failures-retain-durable-eligibility) | SQL Server outbox send failures retain durable eligibility | Accepted |
| [D72](#d72-handler-registration-belongs-to-the-consumer) | Handler registration belongs to the consumer | Accepted |
| [D73](#d73-postgresql-retryable-outbox-sends-retain-durable-eligibility) | PostgreSQL retryable outbox sends retain durable eligibility | Accepted |
| [D74](#d74-portable-consumer-failure-declarations) | Portable consumer failure declarations | Accepted |
| [D75](#d75-failure-diagnostics-are-bounded) | Failure diagnostics are bounded | Accepted |
| [D76](#d76-ef-transaction-coordination-is-independent-of-the-database-provider) | EF transaction coordination is independent of the database provider | Accepted |
| [D77](#d77-batch-items-report-their-own-failures) | Batch items report their own failures | Accepted |
| [D78](#d78-isolate-failed-outbox-batches-using-native-single-sends-and-confirmed-receipts) | Isolate failed outbox batches using native single sends and confirmed receipts | Accepted |
| [D79](#d79-route-builders-carry-only-the-message-type) | Route builders carry only the message type | Accepted |
| [D80](#d80-rabbitmq-receive-tracing-is-scoped-to-the-consumed-queue) | RabbitMQ receive tracing is scoped to the consumed queue | Accepted |
| [D81](#d81-post-v1-features-require-explicit-preview-opt-in) | Post-v1 features require explicit preview opt-in | Accepted |
| [D82](#d82-several-send-routes-fan-out-through-the-outbox) | Several send routes fan out through the outbox | Accepted |
| [D83](#d83-route-level-native-callbacks-apply-on-outbox-dispatch) | Route-level native callbacks apply on outbox dispatch | Accepted |
| [D84](#d84-a-route-can-choose-its-destination-per-message) | A route can choose its destination per message | Accepted |
| [D85](#d85-applications-start-service-bus-consumers-through-a-keyed-control) | Applications start Service Bus consumers through a keyed control | Accepted |
| [D86](#d86-service-bus-implies-entity-declarations-when-topology-is-none) | Service Bus implies entity declarations when topology is None | Accepted |
| [D87](#d87-generic-code-registers-a-handler-with-its-message-type) | Generic code registers a handler with its message type | Accepted |
| [D88](#d88-kafka-provisioning-waits-for-concurrent-creations-through-read-only-metadata) | Kafka provisioning waits for concurrent creations through read-only metadata | Accepted |
| [D89](#d89-registered-outboxes-require-enlistment-for-automatic-sends) | Registered outboxes require enlistment for automatic sends | Accepted |
| [D90](#d90-ef-core-outbox-selections-own-their-sends) | EF Core outbox selections own their sends | Accepted |
| [D91](#d91-jetstream-consumers-reject-dead-letter-subjects-they-receive) | JetStream consumers reject dead-letter subjects they receive | Accepted |
| [D92](#d92-dead-letter-snapshots-indicate-when-body-bytes-are-unavailable) | Dead-letter snapshots indicate when body bytes are unavailable | Accepted |
| [D93](#d93-generated-json-registrations-apply-to-message-roots) | Generated JSON registrations apply to message roots | Accepted |
| [D94](#d94-named-in-memory-clocks-preserve-binary-compatibility) | Named in-memory clocks preserve binary compatibility | Accepted |
| [D95](#d95-kafka-validation-reports-invalid-topic-names-without-topic-creation) | Kafka validation reports invalid topic names without topic creation | Accepted |
| [D96](#d96-jetstream-validation-reads-consumer-limits-from-the-live-stream) | JetStream validation reads consumer limits from the live stream | Accepted |
| [D97](#d97-retries-stop-at-the-failure-counter-limit) | Retries stop at the failure counter limit | Accepted |
| [D99](#d99-kafka-batch-handlers-take-the-batches-dekaf-has-ready) | Kafka batch handlers take the batches Dekaf has ready | Accepted |
| [D100](#d100-sql-server-ef-core-reuses-the-sql-server-write-path) | SQL Server EF Core reuses the SQL Server write path | Accepted |
| [D101](#d101-the-rabbitmq-circuit-cancels-the-consumer-and-probes-with-a-prefetch-of-one) | The RabbitMQ circuit cancels the consumer and probes with a prefetch of one | Accepted |
| [D102](#d102-the-sqs-circuit-stops-polling-and-returns-messages-at-once) | The SQS circuit stops polling and returns messages at once | Accepted |
| [D103](#d103-sql-server-ef-core-consumers-reuse-the-shared-consumer-transaction) | SQL Server EF Core consumers reuse the shared consumer transaction | Accepted |
| [D104](#d104-saga-persistence-has-one-package-per-ef-core-provider) | Saga persistence has one package per EF Core provider | Accepted |
| [D105](#d105-the-nats-circuit-drains-the-pull-enumeration-and-probes-with-a-pull-of-one) | The NATS circuit drains the pull enumeration and probes with a pull of one | Accepted |
| [D106](#d106-postgresql-consumers-reuse-the-adonet-outbox-transaction-and-reject-discarded-commits) | PostgreSQL consumers reuse the ADO.NET outbox transaction and reject discarded commits | Accepted |
| [D107](#d107-the-pubsub-circuit-stops-the-subscriber-and-probes-with-a-new-one) | The Pub/Sub circuit stops the subscriber and probes with a new one | Accepted |
| [D108](#d108-mysql-ef-core-accepts-any-provider-that-uses-mysqlconnector) | MySQL EF Core accepts any provider that uses MySqlConnector | Accepted |
| [D109](#d109-mysql-ef-core-consumers-reuse-the-shared-consumer-transaction) | MySQL EF Core consumers reuse the shared consumer transaction | Accepted |
| [D110](#d110-mysql-consumers-and-outbox-writes-require-a-live-transaction) | MySQL consumers and outbox writes require a live transaction | Accepted |
| [D111](#d111-mysql-sagas-use-an-integer-version-that-the-save-increases) | MySQL sagas use an integer version that the save increases | Accepted |
| [D112](#d112-rabbitmq-dead-letter-management-holds-one-unacknowledged-batch) | RabbitMQ dead-letter management holds one unacknowledged batch | Accepted |
| [D113](#d113-sqs-batch-handlers-take-the-messages-of-one-native-receive) | SQS batch handlers take the messages of one native receive | Accepted |
| [D114](#d114-sqs-dead-letter-management-hides-one-bounded-batch) | SQS dead-letter management hides one bounded batch | Accepted |
| [D115](#d115-jetstream-dead-letter-management-reads-by-sequence-and-records-the-original-subject) | JetStream dead-letter management reads by sequence and records the original subject | Accepted |
| [D116](#d116-nats-batch-handlers-take-native-fetches) | NATS batch handlers take native fetches | Accepted |
| [D117](#d117-rabbitmq-batch-handlers-collect-copied-deliveries) | RabbitMQ batch handlers collect copied deliveries | Accepted |
| [D118](#d118-pubsub-dead-letter-management-holds-one-bounded-batch) | Pub/Sub dead-letter management holds one bounded batch | Accepted |
| [D119](#d119-service-bus-batch-handlers-hold-native-callbacks-open) | Service Bus batch handlers hold native callbacks open | Accepted |
| [D120](#d120-pubsub-batch-handlers-keep-native-callbacks-open) | Pub/Sub batch handlers keep native callbacks open | Accepted |
| [D121](#d121-the-sqs-circuit-counts-each-message-of-a-batch) | The SQS circuit counts each message of a batch | Accepted |
| [D122](#d122-a-batch-handler-call-can-run-in-one-postgresql-transaction-with-its-inbox-records) | A batch handler call can run in one PostgreSQL transaction with its inbox records | Accepted |
| [D123](#d123-the-rabbitmq-circuit-returns-the-messages-that-wait-for-a-batch) | The RabbitMQ circuit returns the messages that wait for a batch | Accepted |
| [D124](#d124-the-nats-circuit-lets-native-fetches-end-before-it-returns-messages) | The NATS circuit lets native fetches end before it returns messages | Accepted |
| [D125](#d125-the-pubsub-circuit-ends-the-batch-collection-with-its-subscriber) | The Pub/Sub circuit ends the batch collection with its subscriber | Accepted |
| [D126](#d126-the-service-bus-circuit-tests-recovery-of-a-batch-consumer-with-one-call) | The Service Bus circuit tests recovery of a batch consumer with one call | Accepted |
| [D127](#d127-the-kafka-circuit-holds-a-batch-and-retries-its-unfinished-records) | The Kafka circuit holds a batch and retries its unfinished records | Accepted |
| [D128](#d128-the-nats-circuit-ends-its-pulls-before-it-returns-a-message) | The NATS circuit ends its pulls before it returns a message | Accepted |
| [D129](#d129-the-service-bus-circuit-tests-recovery-of-single-message-consumers-with-one-call) | The Service Bus circuit tests recovery of single-message consumers with one call | Accepted |
| [D130](#d130-sql-server-records-a-batch-with-one-insert-that-repeats-after-a-duplicate-key) | SQL Server records a batch with one insert that repeats after a duplicate key | Accepted |
| [D131](#d131-mysql-records-a-batch-with-one-insert-and-finds-its-new-rows-by-timestamp) | MySQL records a batch with one insert and finds its new rows by timestamp | Accepted |
| [D132](#d132-the-ef-core-consumer-transaction-surrounds-batches-on-postgresql-without-its-own-retries) | The EF Core consumer transaction surrounds batches on PostgreSQL without its own retries | Accepted |
| [D133](#d133-the-ef-core-batch-transaction-works-the-same-on-sql-server-and-mysql) | The EF Core batch transaction works the same on SQL Server and MySQL | Accepted |
| [D134](#d134-outbox-dead-letter-redrive-can-start-from-a-peek-cursor) | Outbox dead-letter redrive can start from a peek cursor | Accepted |

---

## D1. Wrap native clients; do not abstract brokers

**Context.** Existing libraries model every broker as a queue. That causes real bugs: for example, Kafka being "force fit" into a RabbitMQ shape (Wolverine #3134) and offsets only being committed after a restart (Brighter #2269). Users also lose access to native features.

**Decision.**
- Each transport wraps a native .NET client for its technology (see D22 for Kafka). Native send, receive, ordering, settlement, and dead-lettering semantics are kept unchanged.
- Native configuration objects are passed through, never re-modelled.
- Relayer adds cross-cutting concerns only.

**Consequences.**
- Portable features (retry, outbox, telemetry) are uniform across transports. Transport-specific behaviour stays transport-specific.
- Moving from one broker to another is *easier* but not free. That is intentional.

**Alternatives rejected.**
- A unified broker model, as in MassTransit or Brighter: it hides semantics and creates lowest-common-denominator bugs.

## D2. Target .NET 10 and later

**Context.** .NET 8 support ended in November 2026. Supporting older targets limits the APIs available for AOT and performance work. .NET 11 ships runtime async as an opt-in preview feature that replaces compiler-generated async state machines.

**Decision.** Target `net10.0` (current LTS) and each later release, currently `net11.0`, with the latest C# language version. Libraries and tests multi-target both; the `net11.0` builds opt in to runtime async (`<Features>runtime-async=on</Features>`). The source generator targets `netstandard2.0`, as Roslyn requires. Methods that use `PoolingAsyncValueTaskMethodBuilder` carry `[RuntimeAsyncMethodGeneration(false)]`: runtime async ignores `[AsyncMethodBuilder]`, so without the opt-out those methods would stop pooling and allocate on every suspension. Benchmarks and samples stay on `net10.0`: BenchmarkDotNet 0.15.8 does not run on .NET 11, and 0.16.0-preview.2 fails to compile the gate benchmarks, so the regression gate still measures the `net10.0` build.

**Consequences.** We can use modern BCL APIs freely. Users on .NET 8 cannot adopt Relayer. Building the repository needs the .NET 11 SDK, and running the tests needs the .NET 10 and .NET 11 runtimes. CI builds both targets everywhere. It runs the test suite and the Native AOT smoke tests on both targets on `main` and on pull requests that change `Directory.Packages.props`, and on `net11.0` only on other pull requests (amended 2026-12). That saves a runner per pull request, but a failure specific to `net10.0` can surface after the merge. Runtime async is still a preview feature, so the `net11.0` assets depend on it staying compatible within .NET 11.

## D3. MIT licence, permanently

**Context.** MassTransit v9 and MediatR moved to commercial licences, and NServiceBus is costly. Users are actively looking for permissive alternatives.

**Decision.** MIT. No dual licensing and no commercial-only features in this repository.

**Consequences.** Comparison benchmarks use only packages that run without a commercial licence key, so CI and any contributor can reproduce them. MassTransit stays on 8.x, its last Apache-2.0 major version, and `renovate.json` blocks v9 (amended 2026-12).

## D4. Explicit registration, source generation, no reflection

**Context.**
- Reflection and runtime code generation block Native AOT (MassTransit #4772) and cause slow cold starts (Wolverine #1577).
- Assembly scanning causes surprises: missed types (NSB #6967) and hidden process-wide state (Wolverine #3521).

**Decision.**
- Handlers, routes, and consumers are registered explicitly in code. The generated `Consume<THandler>(source)` shorthand calls the same consumer and handler registration used by the configuration callback. Its non-generic receiver, `ITransportConsumerBuilder`, lets callers specify only the handler type across all transports.
- An incremental source generator produces dispatch code, serializer contexts, and the message-type registry, plus an optional generated `AddHandlersFromThisAssembly()` that lists handlers explicitly.
- No reflection on the hot path. All runtime packages set `IsAotCompatible`, and CI runs a Native AOT smoke test.
- Optional native integrations with unresolved upstream limitations expose explicit build diagnostics;
  see the SQL Server boundary in D46. Their unsupported paths are not in the core AOT smoke.

**Consequences.**
- Startup is fast and the behaviour is debuggable.
- Users must reference the generator, which ships inside the `Relayer` package.

**Alternatives rejected.**
- Runtime scanning plus `Expression` compilation: incompatible with AOT.

## D5. Handlers implement `IHandler<T>`

**Context.** Convention-based handlers (any method named `Handle`) are concise but implicit and hard to analyse.

**Decision.**
- Handlers implement `IHandler<TMessage>` with `ValueTask HandleAsync(TMessage, MessageContext, CancellationToken)`.
- Batch handlers implement `IBatchHandler<TMessage>` and return a `BatchResult` that can report per-message failures.
- Each message or batch is handled in a fresh DI scope, so scoped services such as a `DbContext` just work (Brighter #1560).

**Consequences.** It is slightly more verbose than conventions, but compile-time analysis and tooling become simple.

**Alternatives rejected.**
- Convention-based method discovery. It could be revisited later as an opt-in generator feature.

## D6. Native access through a feature collection

**Context.** Wrapping must never block access to the native client.

**Decision.**
- `MessageContext` exposes a typed feature collection, following the ASP.NET Core `HttpContext.Features` pattern. Transports register features such as `IKafkaConsumeFeature`, and extension methods such as `context.Kafka()` make them easy to find.
- On the send side, `SendOptions` accepts typed callbacks that receive the native outgoing message.

**Consequences.** Everything native stays reachable. Feature lookup must be allocation-free, so we use a small typed array or dictionary, not `Dictionary<Type, object>` boxing per call.

## D7. Stable message names and CloudEvents on the wire

**Context.**
- Using CLR type names on the wire breaks on rename (Rebus #905) and forces services to share contract assemblies (Rebus #852).
- Users want interop with non-Relayer applications (Wolverine #1592) and several message types on one topic (confluent #1183).

**Decision.**
- `[Message("name", Version = n)]` defines the wire identity.
- Each CLR type has one identity for sending. A consumer may accept further identities for a type it handles, so one handler can receive several names without wrapper types.
- The default wire format is CloudEvents in binary mode, with attributes in native headers.
- A raw mode supports legacy producers.
- Versions are upgraded through explicitly registered upcasters.
- Unknown types are dead-lettered with a reason.

## D8. System.Text.Json source generation by default

**Decision.**
- The default serializer is System.Text.Json with a source-generated context built from the declared message types.
- `IMessageSerializer` is pluggable, with Protobuf, Avro, and MessagePack in separate packages.
- The serializer API is buffer-based (`IBufferWriter<byte>` / `ReadOnlySequence<byte>`).

## D9. At-least-once delivery plus idempotency

**Context.** Exactly-once delivery across arbitrary systems is not achievable. Claims of it mislead users.

**Decision.**
- The guarantee is at-least-once delivery.
- The outbox makes sends atomic with business data.
- The inbox deduplicates by a stable message ID (UUIDv7).
- Exactly-once is offered only Kafka-to-Kafka, using native Kafka transactions.

## D10. Relayer owns the failure pipeline

**Context.** Retry and dead-letter behaviour is inconsistent and buggy across libraries: Brighter #3667 and #1519, Rebus #1154 and #1198, Wolverine #469, SlimMessageBus #454. Polly models in-process retries but cannot model native redelivery or settlement.

**Decision.**
- One pipeline: classify → immediate retry → delayed redelivery (native, or outbox fallback) → dead-letter → redrive.
- Deserialization and contract errors are permanent by default.
- Error metadata covers every attempt.
- The circuit breaker pauses the consumer natively.
- Sends from a failed attempt never escape.

**Consequences.** Relayer maintains its own small retry implementation. Users can still use Polly *inside* handlers.

**Amended 2026-12 (#2403): a failing classifier does not decide the outcome.** When a consumer's `IFailureClassifier` throws or returns an undefined `FailureAction`, Relayer logs that error and `DefaultFailureClassifier` decides on the handler's original error. The configured retries, redelivery and dead-lettering apply as if no custom rule matched. Before, the classifier's error replaced the handler's error, so the message got no decision and a Kafka consumer stopped. Cancellation of the delivery still propagates. `Classify` itself may still throw: the consumer handles the error, not the classifier that `FailureClassifierBuilder` builds.

## D11. Handlers may settle manually

**Decision.**
- Settlement is automatic by default.
- `ISettlementFeature` allows `DeadLetter(reason)`, `Retry(delay)`, and `Complete()` to be requested from a handler.
- Requests are deferred until handling, middleware and async scope disposal succeed. `Complete` also waits for buffered sends. A handler or middleware exception cancels the request and follows the normal failure policy; cancellation, disposal errors, flush errors and fallback errors propagate without settlement.
- One request is allowed per attempt; another request throws. Immediate retries and pooled deliveries start with no request.
- `Retry(delay)` requests a new delivery with the exact delay, without jitter or the exception policy's in-process retries. It uses native redelivery, scheduled copy, then durable scheduler in capability order. Unsupported runtime delays fail at the request call. `Retry` and `DeadLetter` discard buffered direct sends; applications remain responsible for transactional rollback and native side effects.
- Batch requests are per item. Reported failures override the corresponding requests, and a thrown batch exception overrides all requests. Mixed completing/non-completing outcomes with shared buffered sends fail the entire attempt because sends cannot be attributed to individual items.
- A half-open circuit probe that requests `Retry` reopens the circuit once settlement finishes. The circuit waits another break duration before offering a probe.
- Manual outcomes preserve prior exception history without creating a fictitious exception. A dead-letter copy carries the reason in `FailureHeaders.DeadLetterReason` (`relayer.dead_letter.reason`).
- Native extras, such as ASB `Defer`, are reached through the transport feature.

## D12. Outbox dispatch: direct for unordered, lane leases for ordered

**Context.** Polling with `SKIP LOCKED` scans is slow and expensive (CAP #1599) and produces duplicates (CAP #1429). Per-replica cleanup storms are common (CAP #1811), and polling adds latency (SlimMessageBus #275).

**Decision.**
- **Enlistment:** EF Core interceptors, so no `SaveChanges` override is needed and multiple DbContexts are supported. For ADO.NET, a `DbTransaction` subclass, so the normal API is the correct API.
- **Unordered routes:** the committing instance dispatches immediately after commit, using a conditional claim on the row.
- **Ordered routes:** rows are hashed into lanes. Lanes are leased with heartbeats and read in ID order.
- The sweeper and cleanup are single-leader through the same lease table.
- A poison row parks only its own ordering key.
- The schema ships with indexes and migrations.

**Consequences.**
- Low latency, and correct with any number of instances.
- The lease table is an extra moving part, covered by chaos tests.

**Alternatives rejected.**
- Pure polling: too slow and too expensive.
- CDC only: too much operational burden for v1. It remains a later option.

## D13. Kafka gets its own consumption model

Implementation ownership is clarified by [D40](#d40-log-transports-reuse-native-processing-runtimes): the planned parallel path uses Dekaf's native runtime. The consumption requirements below remain in force.

**Decision.**
- Key-ordered parallelism within a partition.
- Offsets are committed at the contiguous-completed watermark.
- Cooperative-sticky rebalancing, with drain-on-revoke and pause tracking per partition.
- Tombstones are first-class.
- Seek and replay API.
- Multiple clusters, each with its own schema registry.
- Client logs flow through `ILoggerFactory` (Dekaf supports this natively).

## D14. Transports declare capabilities, validated at startup

Superseded by [D24](#d24-capabilities-are-valued-and-declared-per-endpoint).

**Decision.**
- Every transport publishes `TransportCapabilities` (delayed delivery, dead-letter, ordering, batching, transactions, maximum message size).
- Each feature either uses the native mechanism or a documented fallback. Otherwise startup fails with a clear error. Behaviour is never silently degraded.

## D15. OpenTelemetry in the core

**Context.** Telemetry is missing or bolted on in many libraries (EasyNetQ #1609, SlimMessageBus #149, Rebus #1163, KafkaFlow #465).

**Decision.**
- One `ActivitySource` and one `Meter`, both named `Relayer`, following the OTel messaging semantic conventions.
- W3C trace context is propagated in native headers.
- The outbox captures trace context at enqueue time.
- Processing duration is measured after settlement.
- Immediate retries share one delivery duration. A retry that completes handling, scope disposal and buffered send flushing clears earlier failures from the duration's `error.type`; each failed attempt is still logged. Unrecovered failures retain the tag, including after durable dead-letter handling or subsequent delivery-token cancellation. A settlement error marks the duration as failed; delivery-token cancellation alone does not.
- Generated failure logs open an identity scope only around the log call. `LoggerFactory` allocates when it pushes an external scope, so successful deliveries must not open a Relayer scope. Failure scopes contain read-only snapshots rather than pooled context references, allowing providers to retain them for asynchronous export. Logging provider failures must not replace the delivery error or bypass durable failure handling.
- Enrichers are supported.

## D16. Topology is declared; default mode is Validate

**Decision.**
- Topology comes from the declared routes and consumers.
- Modes: `Provision`, `Validate` (the default, needing least privilege), and `None`.
- The topology can be exported to JSON, Bicep, or Terraform.
- Kafka provisioning wraps Dekaf 1.29.0's native `NewTopic` and `CreateTopicsAsync`, including native retries and leader readiness. Explicit native declarations are checked in Validate and Provision; route, consumer and dead-letter topics without declarations use existence checks and native creation defaults. Provision is create-only: existing settings, partition counts and replica assignments are never altered. After a concurrent create, fresh all-topic metadata and native configuration reads verify the winning topic without targeted metadata requests that could auto-create a missing topic.
- RabbitMQ checks the UTF-8 byte count of queue names before native declarations in Validate and Provision. RabbitMQ.Client 7.2.2 has no public queue-name validation API. Its short-string encoder throws before the broker can reply ([upstream diagnostic fix](https://github.com/rabbitmq/rabbitmq-dotnet-client/pull/1953)). Relayer adds the invalid queue to the topology report and uses native declarations for the remaining queues.
- Service Bus applications may explicitly trust per-entity native `RequiresSession=true` declarations in Validate/None when topology is externally managed. Trust grants ordering capabilities without Manage access; Provision still verifies native settings. Send-only validation does not peek trusted subscriptions, whose existence and completeness remain the application's responsibility.
- Service Bus Provision compares declared TTLs when the SDK sends a concrete duration. The SDK omits `TimeSpan.MaxValue` from queue, topic, and subscription requests, so the broker owns that setting when the declaration uses the SDK default. The duplicate detection window is relevant when either the declaration or the observed entity enables duplicate detection.

## D17. Testing is a first-class product

**Decision.**
- `Relayer.Testing` provides:
  - an in-memory transport with configurable capabilities;
  - a harness that sees messages through the outbox, waits deterministically for idle, resets, and supports multiple buses;
  - Testcontainers fixtures.
- A transport conformance suite is mandatory for every transport.
- No mutable process-wide statics.
- Relayer's own tests use **TUnit**.

## D18. Performance budget enforced in CI

**Decision.**
- Budget:
  - ≤ 5% throughput overhead versus the raw client on the receive and direct-send paths;
  - zero allocations per message from Relayer's own pipeline in steady state;
  - pipeline build under 50 ms for 100 handlers.
- BenchmarkDotNet suites run in CI, and a regression fails the build.
- Amended 2026-11: the regression gate is an advisory workflow, not part of the required `CI Passed` check. It runs on every push to `main`, on demand, and on pull requests labelled `performance` or that change the gate. Running three full benchmark passes on every PR was slow and failed for reasons unrelated to the change (harness builds against `main`, allocation noise), which blocked merges without catching regressions.
- Amended 2026-12: the gate runs nightly on `main` instead of on every push, and on pull requests only through the `performance` label. The next merge cancelled 80 of the last 100 push runs, so they used runners without producing a result. A nightly run compares with the commit that the previous nightly run measured, so a regression maps to a day of commits instead of one.
- Amended 2026-12: benchmark workflows that measure `main` commit their results to `website/docs/benchmarks/`, and the documentation site shows them. Artifacts expire and need a GitHub sign-in, so readers could not find the numbers. A failed gate still publishes what it measured. Commits that only change these files skip CI and do not cause a nightly run.
- Amended 2026-11 (#155): verified byte-identical comparison inputs make throughput and allocation differences inconclusive execution variation, with all timings, confidence bounds and allocation totals retained. Separate benchmark processes can produce separated confidence intervals without a source change. Changed or unverified inputs keep the 5% throughput and 0.5 B/op regression thresholds; invalid inputs and the absolute 50 ms startup budget still fail. This classification does not establish the raw-client or zero-allocation budgets. Only explicitly documented non-build tooling is excluded from verification; unknown inputs remain hashed.

## D19. Dependency policy

**Decision.**
- The core depends only on `Microsoft.Extensions.*` abstractions and the BCL.
- A transport package depends only on its native client, and supports **only the latest major version** of that client.
- Versions are managed centrally in `Directory.Packages.props`.

## D20. Sagas are out of scope for v1

**Release status:** See [D81](#d81-post-v1-features-require-explicit-preview-opt-in) for the preview compatibility boundary.

**Decision.** Sagas and process managers ship later as `Relayer.Sagas`, built on the inbox and outbox. v1 focuses on a sound core.

**Implementation note.** D43 specifies the post-v1 runtime and optional EF Core persistence package. It does not bring sagas into v1. Completed state is retained; durable process timeouts compose existing scheduled sends as described in D43.

## D21. Repository conventions

**Decision.**
- `Relayer.slnx` solution file.
- Central Package Management.
- Shared settings in `Directory.Build.props`.
- Nullable reference types on, and warnings treated as errors.
- Layout: `src/`, `tests/`, `benchmarks/`, `docs/`.
- CI on GitHub Actions.
- MinVer derives a shared package and assembly version from `v`-prefixed SemVer tags. Untagged builds
  use preview versions (minimum `0.1`). Full Git history is required for CI and release builds.
- Packages include the repository README and icon, commit-bound SourceLink from the .NET SDK, and
  portable PDB symbol packages. Release builds are deterministic with normalized source paths.
- A draft GitHub release tracks `main`, suggesting one patch above the latest version tag; the
  maintainer picks the version by editing its tag. Publishing it releases through NuGet trusted
  publishing, stamped with the tag's version, only for commits on `main` with successful `CI Passed`.
  Commit messages never choose a version. See the
  [release workflow guide](../website/docs/contributing/releases.md) for setup.

## D22. The Kafka transport wraps Dekaf

**Context.** Confluent.Kafka wraps the native librdkafka library. That brings native binaries, interop overhead, logs that bypass `ILogger` (confluent #2386), and an open Native AOT gap (confluent #2146). Those conflict with D4 and D18.

**Decision.**
- `Relayer.Kafka` wraps [Dekaf](https://github.com/thomhurst/Dekaf), a pure C# Kafka client with no native dependencies, Native AOT coverage, and zero-allocation hot paths.
- Dekaf's `ProducerBuilder` and `ConsumerBuilder` are exposed to users unchanged, and its `ConsumeResult` is exposed through `IKafkaConsumeFeature`.
- Where Dekaf already provides a feature (retry and dead-letter topics, transactions, OpenTelemetry instrumentation, partitioned processing), the transport calls it rather than re-implementing it. A Dekaf feature that cannot be used, for example because it would bypass Relayer's uniform failure pipeline or telemetry, is recorded here with the reason, and the missing piece is filed as a Dekaf issue. Relayer does not build a parallel implementation without that record.

**Consequences.**
- No native binaries, and AOT works end to end on Kafka.
- Relayer.Kafka's release cadence follows Dekaf's.
- Consumer handler retries and durable dead-letter copies use the core failure pipeline. Dekaf's hosted retry/dead-letter helpers own dispatch and settlement, so they would bypass the portable classifier and durable-copy contract. The consumer instead wraps Dekaf's `RunPartitionedAsync` record handler (D40): native key ordering, consumer-wide handler/buffer limits, contiguous completion tracking, runtime-managed commits, pause/resume backpressure, drain and seek control. Relayer invokes its receive/failure pipeline inside the native processor and returns only after `Complete` or `SettledByHandler`, so native completion never passes unfinished work.
- **Runtime commits (assessed at Dekaf v1.28.0).** Dekaf's `PartitionedProcessingOptions.CommitObserver` ([Dekaf #4100](https://github.com/thomhurst/Dekaf/issues/4100)) reports the start, outcome and completed-record count of every periodic, revoke, stop and seek commit, counting from completion tracking rather than offset subtraction. Relayer maps each observation onto one `commit {topic}` settle span. The former explicit batch-checkpoint commit exception and the adapter's rebalance counter are removed; Relayer adds no offset store, commit timer, completion watermark or rebalance scheduler.
- `PartitionedProcessingOptions` passes through `KafkaConsumerOptions.Processing` unchanged. `Concurrency` sets `MaxConcurrentHandlers`. Relayer supplies the monitor, control and commit observer and rejects settings that break durable completion: user-managed commits and error policies other than `StopConsumer` (which skip or stall records after failure handling itself fails). Batch handlers use the native batch runtime (D99).
- The consumer circuit uses the concurrent core policy. A rejected or circuit-opening delivery returns `Redeliver` and waits in its key lane for the next circuit transition, then retries. It is never marked processed, and Dekaf's buffer backpressure pauses its partition. Relayer does not pause or seek partitions itself. When its lane starts stopping (revoke, seek or shutdown), a held record leaves unprocessed through Dekaf's `StopRequestedToken` (Dekaf 1.29.0, [Dekaf #4169](https://github.com/thomhurst/Dekaf/issues/4169)), so the stop finishes without waiting for `StopTimeout` and the record replays from the committed offset.
- **Kafka-to-Kafka exactly-once (Dekaf 1.29.0).** `PartitionCommitPolicy.CommitCompletedInTransaction` ([Dekaf #4174](https://github.com/thomhurst/Dekaf/issues/4174)) owns the transaction: one open across all partitions, the commit gate that waits for records already taken, `SendOffsetsToTransactionAsync` with group metadata, and abort and rewind on failure, revoke, loss and seek. Relayer adds no offset tracking. It supplies `TransactionalProducer` like `Monitor`, `Control` and `CommitObserver`: a producer per consumer run, built from the transport's `ConfigureProducer` and a transactional ID, because a transport's shared producer would pull unrelated sends into the consumer's transaction. A consumer-level send redirect points that consumer's buffered handler sends (`SendWithoutOutboxAsync` included, since it only bypasses the outbox and is buffered like any direct send) and failure-pipeline copies on the same transport at that producer (one reference comparison per buffered send, 0 B). Other transports and outbox rows stay outside the transaction. The input consumer defaults to `ReadCommitted` before `ConfigureConsumer` runs. A circuit breaker is rejected at startup because a held record would stall every commit. So is a database consumer boundary with an inbox (EF Core, SQL Server, MySQL): its row commits before the Kafka transaction, so a replay after an abort would skip the handler and lose the aborted output. A tenant-scoped EF Core boundary counts as one, since the delivery scope's context can enable the inbox.
- Dekaf's timestamp seek moves to the partition end when no record matches. Relayer resolves the timestamp with the same native lookup first and fails instead, so operational replay cannot silently skip records.
- Non-transactional Kafka dead-letter copies use Dekaf's default `Acks.All` producer when there is no custom producer configuration. With `ConfigureProducer`, the transport builds a dedicated producer from the same native builder and enforces `Acks.All` on it. Dekaf 1.29.0 configures acknowledgments per producer, so ordinary sends retain their configured acknowledgment mode. Exactly-once consumers keep copies in their existing transaction.
- Until Kafka failure copies have a persistable representation for tombstones and null-valued headers, durable redelivery policies fail at startup even when a durable scheduler is registered. The Kafka consumer does not expose that scheduler to manual settlement either. In-process retries and acknowledged dead-letter copies remain available. This explicit limitation avoids accepting a policy that fails only after receiving native metadata.
- Users who need Confluent.Kafka specifically could be served later by a separate `Relayer.Kafka.Confluent` package. That is not planned.

**Alternatives rejected.**
- Confluent.Kafka: native dependency, AOT gap, and logging that bypasses `ILogger`.

## D23. A generic transport SPI owned by the core

The core-first log scheduling rule below is superseded by [D40](#d40-log-transports-reuse-native-processing-runtimes). The remaining SPI decisions stay in force.

**Context.**
- D1 splits the work correctly: the core owns cross-cutting concerns and each transport owns native behaviour. But `ITransport` only declared a lifecycle. The core had no way to hand a message to a transport, a transport had no way to feed the consume pipeline, and the failure pipeline (D10) had no way to ask a transport to settle.
- Without that seam, every transport would reimplement serialization, the CloudEvents envelope, trace propagation, retries, the dead-letter and delay fallbacks, outbox dispatch and telemetry, each slightly differently. Adding a technology would mean rewriting the basics.
- Log-based brokers (Kafka, Event Hubs, Kinesis, Pulsar, RabbitMQ Streams, JetStream) share one consumption model. Planning it inside `Relayer.Kafka` only (D13) would make each of them rebuild it.
- The SPI must not cost throughput or allocations (D18), and must not hide the native client (D1, D6).

**Decision.**
- The core owns everything that is the same on every broker. A transport owns the native client, the receive loop, the mapping to native messages, and settlement. The SPI is described in [design §2.4](design.md#24-transport-spi).
- **Generics carry native types through the core.** A transport provides a struct `IMessageBinding<TIncoming>` with static abstract members (body, header lookup, delivery count). The core's `ReceivePipeline<TIncoming, TBinding>` is therefore specialized per transport by the JIT and the AOT compiler, with direct, inlinable calls and no boxing. `TIncoming` is whatever the native receive callback provides, such as Dekaf's `ConsumeResult` or ASB's `ProcessMessageEventArgs`.
- **The core decides; the transport settles.** The pipeline returns a `Disposition` struct (`Complete`, `Redeliver(delay)`, `DeadLetter(info)`, or `SettledByHandler`), and the transport maps it to native settlement. The core never returns a disposition the endpoint's capabilities do not declare (D24); it performs every fallback itself, using the transport's send path. Transports contain no fallback code.
- **One send shape.** The core sends through `SendAsync(OutgoingMessage)` and `SendBatchAsync(ReadOnlyMemory<OutgoingMessage>)`. `OutgoingMessage` has the same fields as an outbox row, so direct sends, outbox dispatch, scheduled re-sends and dead-letter copies share one path.
- **Headers are read in place.** `WireString` holds a header value as the native client stores it (UTF-16 or UTF-8) and converts it only when user code asks. The transport's `HeaderNames` encodes its CloudEvents protocol binding. This replaces materializing headers into a dictionary per message.
- **Native access is generic too.** The pipeline exposes the native message as a pooled `NativeMessage<TIncoming>` feature, and each transport's `context.Kafka()`-style extension wraps it in a struct view. No per-transport feature class is allocated per message.
- **Builders are generic.** The core implements `RouteBuilder<TMessage>` and `ConsumerBuilder<TConsumerOptions>` once (handlers, inbox, failure policy, ordering keys). Transports supply native transport and consumer option types and add typed consumer extensions on their own instantiation. Routes carry portable send settings and typed ordering keys; see D79.
- **Original decision (superseded by D42 and #644): log-based consumption lives in the core.** `PartitionScheduler<TIncoming, TBinding, TPartition, TPosition>` implements key-ordered parallelism, contiguous-watermark commits, backpressure, drain on revoke and pause tracking. A log transport implements `IPartitionSource<TPartition, TPosition>` (`Commit`, `Pause`, `Resume`). D13 still holds; its mechanisms are now reusable.
- The implemented scheduler is single-owner: the transport pumps completion observation and native calls, including while fetching is paused. `IPartitionMessageBinding<TIncoming>` compares native keys and releases delivery leases. Assignment tokens fence completion publication; native adapters still own fencing asynchronous commit queues. Bounded ownership drain never releases buffers beneath late handlers. This unused fallback was subsequently removed before release (#644).
- The in-memory transport (phase 0) is the first SPI implementation, and the transport conformance suite is the SPI's executable contract.

**Consequences.**
- A new transport is a binding, a receive loop, a send method, capabilities, topology and option types. Everything else is inherited and behaves the same across transports.
- The SPI is public, so third-party transports use the same seam as first-party ones.
- `SendOptions.ConfigureNative<TNative>` is applied through `ApplyNative<TNative>(TNative)`, without a wrapping closure. Native configurators cannot be persisted, so a send that has them and is enlisted in the outbox fails immediately with an explanation instead of silently dropping them.
- `MessageContext.Headers` moves from `IReadOnlyDictionary<string, string>` to a lazy reader over `WireString` values.

**Alternatives rejected.**
- An abstract `TransportBase<TIncoming, TOutgoing>` with template methods: it couples transports to core internals through inheritance and makes the core harder to evolve. Small generic pieces composed by the transport keep the contract explicit.
- Instance-based binding interfaces: interface dispatch on every header read, and no specialization when `TIncoming` is a reference type. Static abstract members on a struct binding avoid both.
- A headers dictionary per message: it allocates on every receive and loses the native representation.
- Fallbacks implemented by each transport: they would diverge, which is the bug class D10 exists to prevent.

## D24. Capabilities are valued and declared per endpoint

Supersedes [D14](#d14-transports-declare-capabilities-validated-at-startup).

**Context.**
- D14 modelled capabilities as a `[Flags]` enum on the transport. Flags cannot carry limits that change behaviour: SQS delays up to 15 minutes, SQS visibility up to 12 hours, SQS batches of 10, broker message size limits. D14 also listed maximum message size, which a flag cannot express.
- Capabilities differ per endpoint, not per transport: an SQS FIFO queue orders by key and a standard queue does not, an ASB queue may or may not have sessions, and a RabbitMQ exchange may or may not use the delayed-message plugin.
- Some brokers have a native dead-letter queue but cannot dead-letter one message on demand with error metadata. SQS redrive moves a message only after it exceeds `maxReceiveCount`, and the RabbitMQ DLX carries only `x-death`.

**Decision.**
- Transports declare a `TransportCapabilities` record per endpoint through `GetCapabilities(endpoint)`. It includes:
  - `MaxDeliveryDelay` (native scheduled send; `null` when none);
  - `MaxRedeliveryDelay` (native delayed redelivery of a received message; `TimeSpan.Zero` when only immediate redelivery is possible; `null` when none);
  - `DeadLetter` (true only if the broker can dead-letter a specific message on demand and keep Relayer's error metadata);
  - `OrderedByKey`, `MaxBatchSize`, `Transactions`, `PauseResume`, `Replay`, `MaxMessageBytes`;
  - `ConsumptionModel` (`Queue` or `Log`).
- The record holds only what core features need to decide. Transport-specific features stay typed extensions (D6), so the record does not need to be extensible by transports.
- The core resolves each failure action against the endpoint's capabilities:
  - **Redelivery after a delay:** native redelivery if the delay is within `MaxRedeliveryDelay`; otherwise a scheduled re-send of a copy (same message ID, next attempt) if within `MaxDeliveryDelay`, then complete; otherwise an outbox row with `deliver_at`, then complete.
  - **Dead-letter:** native if `DeadLetter` is true; otherwise send a copy with error metadata to the consumer's dead-letter endpoint, then complete.
- Startup validates every route and consumer against its endpoint's capabilities, including the longest configured redelivery delay and the dead-letter path. If no native mechanism or fallback applies, startup fails with a clear error. Behaviour is never silently degraded.

**Consequences.**
- Re-sends and dead-letter copies are at-least-once. A crash between the re-send and the completion can produce a duplicate, which the inbox removes because the message ID is unchanged (D9).
- The in-memory transport can emulate any broker by declaring the same capability values.

## D25. Telemetry follows the OpenTelemetry messaging span model

Refines [D15](#d15-opentelemetry-in-the-core).

**Context.**
- D15 committed to the OpenTelemetry messaging semantic conventions, but design §8 listed spans (`outbox.enqueue`, `outbox.dispatch`, `receive`) and metrics (`relayer.process.duration`, `relayer.send.duration`) that the conventions do not define. Backends and dashboards built on the conventions would not recognize them.
- The conventions define five operation types (`create`, `send`, `receive`, `process`, `settle`), a fixed span kind for each, span names of the form `{messaging.operation.name} {destination}`, and a per-message *creation context* that consumers link to.
- The conventions are still in Development status, so details can change before they become stable.
- Native clients (Dekaf, the Azure SDK, the AWS SDK) have their own instrumentation, which can emit overlapping spans and write trace headers.

**Decision.**
- Relayer emits only operation types, span kinds, span names, attributes and metrics defined by the conventions. Anything Relayer adds uses the `relayer.` prefix. The full mapping is in [design §8](design.md#8-observability).
- **The outbox maps onto `create` and `send`.** Enqueue is a `create` span (`PRODUCER`) whose context is stored in the row as the creation context. Dispatch is a `send` span (`CLIENT`) that links to it. This replaces the `outbox.enqueue` and `outbox.dispatch` spans.
- **One creation context per message,** never modified after it is written. Core-made re-sends and dead-letter copies keep the original's.
- **Process spans link to the creation context.** For a single message with no ambient span, the creation context is also the parent, so producer and consumer share a trace; an option turns this off. With an ambient span, the process span is its child. Batch process spans use links only.
- **No `receive` spans.** Handlers are push-based from the application's point of view, so Relayer emits `process` spans and leaves pull-level spans to the native client's instrumentation.
- **Settlement gets `settle` spans,** named with the system's native operation (`complete`, `ack`, `commit` and so on), as children of the process span. Process duration therefore includes settlement, as D15 requires.
- Single and batch consumers use `ConsumePipelineBuilder.Tracing` with the provider-owned source and native endpoint metadata. Their optional native settlement callback runs after durable work and scope disposal, inside the process span. Batch callbacks receive each resolved disposition; successful manual settlement takes precedence over an earlier failure disposition. A batch consumer takes the same `EndpointTelemetry` and records the same metrics with the same tags, except `relayer.critical_time`, which would need a header read for every message (#2305, #2321). Counters count messages: `messaging.client.consumed.messages` increases once per batch by its size, and `relayer.retries` once per retry by the number of retried messages. `messaging.process.duration` records one value per batch, over the same time as its process span and with the same `error.type`. A batch that an open circuit rejects has no process span and records none of them. The core counts a copy after its send succeeds and a native dead-letter after its settlement succeeds, so transports do not count them. Kafka exactly-once consumers are the exception, because their copies count only after the transaction commits.
- **Metrics use the convention instruments** `messaging.client.operation.duration`, `messaging.process.duration`, `messaging.client.sent.messages` and `messaging.client.consumed.messages`. Durations use seconds and counters use messages. `relayer.process.duration` and `relayer.send.duration` are dropped.
- **One owner per signal and operation boundary.** Prefer the pinned native client's span or instrument when its semantics match, including under failure, batching and retries. Keep distinct application operations in Relayer. The [ownership tables](../website/docs/guides/telemetry.md#signal-ownership) define adapter acceptance criteria and record current gaps. Select owners before starting activities, clocks or tag construction. Export filtering cannot recover collection cost.
- Choose trace and metric subscriptions independently. Neither sampling nor ownership may change W3C propagation. Use native controls that preserve unrelated diagnostics. An independent listener can still activate a second producer.
- Dekaf owns Kafka partition lag, including the partition positions and isolation-aware end offsets. Dashboards collect its observable gauge directly (D42).
- The `relayer.servicebus.receiver.errors` counter is specific to Azure Service Bus because its unit of observation is the SDK's processor error callback. The SDK distinguishes receive failures from session acquisition failures before a message reaches the portable pipeline.
- Outbox pending and dispatch-lag instruments are store-wide, without endpoint dimensions: one transaction can mix transports. Pending records instance-observed durable insert/delete deltas rather than a database snapshot; recovery on another instance can produce negative deltas. Dispatch lag uses the original row timestamp for each native attempt, including retries.
- **Exceptions are logged, not recorded as span events.** Failed spans set `error.type` and status `Error`.
- Relayer pins the conventions version in one place, publishes it as the telemetry schema URL, and migrates through `OTEL_SEMCONV_STABILITY_OPT_IN` once messaging becomes stable.

**Consequences.**
- Messages from Relayer and non-Relayer producers or consumers correlate in any backend that follows the conventions.
- Each transport adapter implements its system's destination format and attributes, and must keep native instrumentation from overwriting the creation context. The conformance suite checks both.
- Span names and constant tags are precomputed per endpoint, so naming costs nothing per message. The zero-allocation budget (D18) is measured with no listener attached, and the cost with tracing on is benchmarked separately.
- A conventions change before stability may change Relayer's telemetry. Such a change is called out in the release notes.

**Alternatives rejected.**
- Relayer-specific span and metric names (`outbox.dispatch`, `relayer.process.duration`): backends would not recognize them, and users would need custom dashboards.
- Using the dispatch span's context as the outbox message's creation context: consumers would correlate with the dispatcher, not with the request that produced the message.
- Always parenting process spans on the creation context: it breaks when processing runs inside another span, and batches cannot have several parents.

## D26. Generate default JSON metadata with the official System.Text.Json generator

Refines [D8](#d8-systemtextjson-source-generation-by-default).

**Context.**
- Relayer discovers `[Message]` types and generates their `JsonSerializerContext` declaration. Roslyn 4.14 runs ordinary generators against the same input compilation, so the SDK's System.Text.Json generator cannot consume that declaration ([Roslyn generator design](https://github.com/dotnet/roslyn/blob/main/docs/features/source-generators.md)). Emitting only `[JsonSerializable]` attributes leaves the context unimplemented.
- JSON contracts depend on properties, constructors, attributes, base types and referenced member types, not just message names and versions. Caching solely by the discovered message set would retain stale metadata after a member edit.

**Decision.**
- Run the official System.Text.Json generator against a temporary compilation containing Relayer's context declaration. Exclude application-declared `[JsonSerializable]` attributes from that compilation so the embedded generator discovers only Relayer's context. Keep the rest of the application source available for contract analysis and preserve source positions for diagnostics. The SDK discovers and generates application contexts from the original compilation.
- Give message roots explicit metadata property names. For transitive payload types that need a safe name, accept an assembly-level `[GenerateMessageJsonType(typeof(...))]` and emit another `[JsonSerializable]` declaration with `TypeInfoPropertyName`. The pinned generator discovers the rest of the graph and applies its existing contract rules.
- Keep the compilation dependency so member and reference changes invalidate JSON generation. Accept the compile-time work on edits rather than silently using stale contracts. Do not retain a mutable driver or compilation in process-wide state.
- Pin the compile-time generator dependency centrally to the supported .NET 10 System.Text.Json version. Embed its assembly in the Relayer generator and load its bytes in an independent assembly load context; a normal analyzer dependency can bind to a newer SDK generator already loaded by a long-lived compiler server (#527). Cache only the immutable implementation type, creating a fresh generator for each run. Each analyzer reload retains its isolated generator assembly for the compiler-server lifetime; the cached type avoids loading another copy per invocation. Ship its license and notices in the analyzer directory. It is not a runtime dependency. Validate SDK and packed-package consumers with reflection disabled and Native AOT when changing that version.
- Forward generator diagnostics, removing a source location only when it refers to the temporary declaration that is not part of the caller's input compilation.

**Consequences.**
- Default registration remains one explicit call, and JSON behavior comes from System.Text.Json rather than a second implementation of its contract rules.
- JSON generation currently reruns when the input compilation changes. A future optimization must preserve invalidation for the complete transitive JSON contract; filtering only message attributes is insufficient.

**Alternatives rejected.**
- Emit a context declaration for the SDK generator to finish: ordinary generators cannot see one another's output on the supported Roslyn baseline.
- Generate JSON contracts ourselves: duplicates System.Text.Json's constructor, converter and member-access rules and risks behavioral divergence.
- Require users to maintain a second list of all message types: adds ceremony to the default registration path and allows the lists to drift.

## D27. Configuration declarations are independent of pipeline execution

**Context.** Issue #6 originally depended on receive and send execution (#4 and #5). Both pipelines need declared routes and consumers to compose, while declaration and named Options validation need neither pipeline. The design also used both `Produce<T>` and `Send<T>` for a destination, despite the single routing API principle.

**Decision.**
- The core owns named, typed transport, route and consumer declarations, available before execution pipelines. Native transport packages wrap `AddTransport<TTransportOptions, TConsumerOptions>` in their own simple registration extensions.
- The single route declaration is `Send<T>` for any native destination. Sending versus publishing remains native routing, as in §3.4.
- Each message type has one route across all transports. Cross-broker fan-out is outside the default routing contract. Superseded by [D82](#d82-several-send-routes-fan-out-through-the-outbox): a message type can have several routes, one per destination. A single route can also declare several destinations on its transport and choose one per message ([D84](#d84-a-route-can-choose-its-destination-per-message)).
- Consumer `Handler<THandler>()` registration is source-generated, just like root handler registration. It adds every single-message and batch descriptor to the shared registry before freezing it, and records the handler on that consumer. The untyped `IConsumerBuilder` keeps generated registration independent of native option types; the callback's typed builder retains access to native `Options`.
- Transport option configuration uses named `OptionsBuilder<T>` and `IOptionsMonitor<T>`. Applications use generated binding for Native AOT rather than a generic reflection-based binder inside the core.
- A core hosted validator reports declaration and named-option errors together before later native transport hosted services start. Pipeline, native capability and topology checks remain responsible for their own execution-specific contracts.

**Consequences.**
- Configuration can ship independently, and the receive and send pipelines consume its immutable declaration lists during composition.
- Native option objects retain their own mutability semantics. Reload updates named options, not routing or topology, and cannot silently restart a native client.
- The current core example uses the generic transport-author seam; native registration extensions arrive with their adapters.

## D28. A batch attempt owns one scope and one direct-send buffer

**Context.** Batch handlers can report per-message failures, but a scoped `ISender`
belongs to the whole handler invocation. A direct send cannot be attributed to a
successful or failed batch item without a second, implicit message context.

**Decision.**
- Compose a homogeneous generated batch handler with the consumer's existing size,
  wait, and concurrency declaration. Each batch attempt uses one fresh async DI scope.
- Retry only failed items unless unattributed buffered sends fail the whole attempt.
  Dispose the attempt's scope before final failure work,
  direct-send flush, or publication of settlement decisions.
- Buffer direct sends for the attempt. Flush only a wholly successful attempt;
  discard a wholly failed attempt's buffer. If partial success has buffered direct
  sends, discard the buffer and route every item through the normal failure policy.
  This bounds poison-message attempts through configured retry, redelivery and
  dead-letter handling. Do not guess which item produced a send or settle an item
  successfully after discarding its sends.
- Handlers that need partial success with outgoing messages use explicit durable
  per-message outbox transactions. At-least-once native redelivery still applies
  if later failure work or scope disposal fails.
- Native batch receive and core accumulation are explicit executors selected before
  receives start. Declaring a capability or batch size never supplies an executor.

**Consequences.** Successful deliveries never settle before scope disposal and all
required durable work. Partial failure with buffered sends can retry or dead-letter
otherwise successful items; use per-message outbox transactions for independent
outcomes with outgoing messages. A failed batch call can repeat already durable work on native
redelivery, as expected for at-least-once delivery. The core does not invent native
settlement or per-message ambient sender semantics.

## D29. Durable dispatch claims use expiring fencing tokens

**Context.** The original conditional-claim sketch in §6.4 does not describe recovery after a claimant crashes.
An instance name alone cannot distinguish an old attempt from a newer attempt by that same instance.
The durable store contract needs explicit recovery and ownership rules before database implementations ship.

**Decision.** Supersede D12's row-claim protocol detail while retaining its direct-dispatch and lane-lease design.
- Claim only pending, unparked rows that are due and have no live claim, using an atomic conditional update.
- Give every dispatch attempt a fresh nonempty fencing token and a future expiry. Never reuse tokens.
- SQL Server and PostgreSQL reject unordered `ClaimDuration` values above 1,000,000 days at registration,
  including PostgreSQL change capture. A fixed cap gives the shared dispatch worker's `DateTimeOffset`
  arithmetic millennia of UTC headroom and fits both providers' native claim expressions.
- Renewal, completion and failed-attempt updates require the matching token and a claim live at the supplied UTC instant.
  Renewal never shortens an expiry. Failure increments attempts, records the error and releases the claim atomically.
- Count the same eligible rows for health, across all lanes. Future schedules, live claims and parked/dead rows are excluded.
- Keep transactional enqueue in the native integration and `IOutboxEnlistment`; expose bounded reads and durable
  dispatch mutations through `IOutboxStore`. The optional health package adapts explicitly named stores.

**Consequences.** Expired claims are recoverable, and stale attempts cannot mutate a newer claim. Database fencing
cannot undo a broker send; crash recovery and sends that outlive their claims can still duplicate delivery.
This preserves the at-least-once contract. Ordered routes additionally require lane ownership; row claims alone
do not guarantee ordering. Schema scripts must persist claim tokens and expiry alongside pending/parked state.
PostgreSQL direct dispatch, maintenance and change capture require a claim duration of at least one microsecond.
The native `TimeSpan` interval conversion truncates smaller positive durations to zero, which would expire the claim immediately.
Relayer rounds accepted claim durations up to a whole microsecond and binds them as elapsed time.
A day of claim duration is 24 hours regardless of daylight saving changes in the database session time zone.

## D30. Share PostgreSQL schema SQL with application-owned EF migrations

**Context.** Schema tooling must be usable before transaction enlistment and dispatch ship. Relayer does not
own an application's DbContext or migration history. Separate EF entity definitions and SQL creation scripts
would introduce two sources of truth for the same durable schema.

**Decision.** The PostgreSQL package embeds one idempotent initial creation script. The CLI prints it and the
EF Core package references the PostgreSQL package to expose it as a SQL migration operation in an application-owned
Npgsql migration. These tables stay outside the application model snapshot. No interception or automatic runtime
migration is registered. Schema evolution uses explicit SQL migration operations; initial creation never silently
upgrades existing definitions. Rollback is application-owned because dropping an outbox destroys durable work.
Lane columns use PostgreSQL integer, matching the durable contract's nonnegative Int32 lane range.

**Consequences.** The CLI, direct deployment and EF migrations create the same columns, constraints and indexes.
The EF helper renders creation SQL from the installed Relayer version. Explicit upgrade scripts must also work
when migration replay has already created the target schema on a fresh database. Applications can freeze
reviewed SQL in their own migrations when they need a fixed historical definition.
The EF integration currently carries the PostgreSQL dependency; future database providers need their own explicit
migration operations. This establishes schema deployment without claiming that database stores, durable sending,
dispatch workers or inbox behavior are implemented.

## D31. EF Core buffers sends for an explicitly owned context and flushes at commit

**Context.** An implicit SaveChanges transaction does not exist when a handler sends its messages.
Several DbContexts can coexist in one DI scope. EF transaction interceptors observe EF's transaction
wrapper; they cannot observe a direct call to a provider's underlying DbTransaction.Commit.
Header prefixes and raw envelope mode also make native headers unsuitable as the only enqueue metadata.

**Decision.** Scoped EF interceptors share an enlistment coordinator. A context selection owns sends
before an implicit save; one active explicit EF transaction is selected automatically, and ambiguous
transactions require explicit selection. The send seam passes an OutboxRecord containing original identity,
stable wire type and creation time. Enlistment copies borrowed storage, then flushes one batched insert
before the EF commit. An implicit save with buffered rows owns a transaction even with no business commands.
Contexts joining the same native transaction share one insert and identical schema/prefix/lane settings.
Buffered rows belong to the native transaction even after a joined context or borrowed EF wrapper is
disposed. Detached participants are excluded from automatic send selection and cannot start another
unit until their pending transaction ends. Retrying EF execution strategies require an explicit
transaction around the complete unit, with clean tracked state on each attempt; implicit saves
with buffered rows reject retrying strategies with an actionable error before opening a transaction.
PostgreSQL is implemented first. Its versioned header codec retains all name/value pairs; deterministic
FNV-1a lane hashing uses UTF-8 ordering keys. Tenant metadata is preserved when explicitly supplied; an application-authorized scoped binding supplies and validates it for tenant stores (D45).

EF Core 10.0.15 runs change detection outside its save failure callbacks. If a save leaves a
Relayer-owned transaction open, disposing the final selection or starting another save disposes that
transaction and discards its buffer.

**Consequences.** No SaveChanges override, entity mapping, header scanning, or process-wide mutable
state is required. Native transaction rollback/disposal abandons buffered sends. Each context's last
successful SaveChanges (including an empty save) establishes its retained-send boundary, initially zero.
A confirmed native automatic savepoint rollback during that context's SaveChanges discards sends since
that boundary, including sends buffered before SaveChanges began, and permits the explicit unit to
continue. Other participating contexts retain their own buffers. If the final EF interceptor result
suppresses a save, Relayer discards sends since that context's last successful save without opening
an owned transaction or advancing the retained boundary. An explicit transaction can still commit
sends retained by earlier saves. EF calls the completion hook after either an empty or a suppressed
save. Relayer extends EF Core 10.0.15's native
[save interceptor aggregator](https://github.com/dotnet/efcore/blob/v10.0.15/src/EFCore/Diagnostics/Internal/SaveChangesInterceptorAggregator.cs)
to run the outbox save callbacks last and observe the final result. EF's service replacement requires
the EF-managed internal service provider.

EF Core also calls the transaction completion hook after a suppressed commit. Relayer extends EF's
[transaction interceptor aggregator](https://github.com/dotnet/efcore/blob/v10.0.15/src/EFCore.Relational/Diagnostics/Internal/DbTransactionInterceptorAggregator.cs)
to run its transaction callbacks last. When the final commit result is suppressed and the transaction
has buffered outbox messages, Relayer rejects the commit before flushing the batch and requires
rollback or disposal before retrying the complete unit.

Successful native savepoint release drops the active checkpoint. Failed/canceled-save callbacks
preserve recovery only after confirmed rollback or native automatic savepoint creation failure.
EF creates the savepoint before any save command
(#826). Relayer does not issue savepoint SQL or emulate database recovery. Manual savepoint rollback,
failed saves without confirmed recovery (including AutoSavepointsEnabled=false), and failed commits
invalidate commit until the whole transaction ends. Callers retry complete units with either a fresh context
or the same context after full rollback (or server abort), disposal of the EF transaction wrapper and any
outbox selections, and clearing/reloading tracked entities. Relayer clears buffered sends and failure/transaction
ownership state when the transaction ends; a new EF transaction selects its context automatically.
Lexical outbox selections still require disposal by the caller.
Commit goes through IDbContextTransaction, including UseTransaction wrappers. Direct provider commits,
ambient TransactionScope, pooled contexts and concurrent use of a scope are outside this integration.
Schema deployment, dispatch, inbox, leases and health polling remain separate concerns.
The explicit `UsePostgreSqlOutbox<TContext>` builder registration composes the existing enlistment,
direct dispatch, ordered dispatch and maintenance registrations, with one shared store configuration.
It leaves native EF provider configuration and schema deployment with the application. Direct-dispatch
hosts validate that matching maintenance is registered before starting workers: process death, queue
overflow and failed sends must leave rows recoverable by default. The composed registration accepts the
existing worker options for tuning (#830) and takes their store settings from the writer options.
Individual registrations remain available for separate deployments; enqueue-only hosts need no local dispatcher.

**Pooling assessment (#356).** EF Core 10.0.14's
[`AddPoolingOptions`](https://github.com/dotnet/efcore/blob/v10.0.14/src/EFCore/Extensions/EntityFrameworkServiceCollectionExtensions.cs#L342-L365)
registers singleton options and invokes their callback with the root provider. Relayer's interceptors
capture the scoped `EntityFrameworkCoreOutbox` also used by `ISender`, including cross-context selection,
shared-transaction participants, buffered sends and scoped dispatch configuration. With scope validation
this resolution fails; without it the root captures a coordinator that subsequent delivery scopes do not use.
Keying buffers by context or transaction does not reconnect that coordinator to the current sender scope.
EF's [`GetResettableServices`](https://github.com/dotnet/efcore/blob/v10.0.14/src/EFCore/DbContext.cs#L917-L973)
resets services in its internal provider, not arbitrary options interceptors; even a reset hook would only
clear state, not supply the next lease's application provider. Pool lease setup likewise does not pass
that provider to interceptors. Supporting pooling would require an explicit per-lease scope-binding API
and corresponding ownership/reset contract, rather than merely moving interceptor fields. Keep both
outbox and consumer boundaries non-pooled so their ownership contract stays uniform. Validate final EF
options as well as the options callback, since EF sets `MaxPoolSize` after invoking that callback.
A singleton root-provider marker also rejects root-bound interceptors inside the callback, including
when DI scope validation is disabled. This guard is necessary because EF validates options extensions
only when building an internal service provider, not when reusing a cached one
([EF 10.0.14 source](https://github.com/dotnet/efcore/blob/v10.0.14/src/EFCore/Internal/ServiceProviderCache.cs)).
The marker retains only its owning root provider; it never captures an application scope.
This restriction concerns DbContext pooling only; native Npgsql connection pooling remains supported.


## D32. PostgreSQL outbox transactions own commit and expose a compatible command connection

**Context.** A DbTransaction subclass can flush buffered messages before native commit, but NpgsqlCommand's
transaction setter accepts only NpgsqlTransaction. Passing a wrapper directly to Dapper on the original
connection therefore fails. Savepoint rollback also cannot safely discard business changes without rewinding
the corresponding message buffer.

**Decision.** The scoped PostgreSQL enlistment begins a native transaction on a caller-owned open connection,
or opens and owns one connection from an application-owned data source. Its DbTransaction wrapper exposes a
borrowed DbConnection view whose commands unwrap that exact transaction for Npgsql. DbCommand.Connection
returns the underlying NpgsqlConnection so Dapper retains PostgreSQL-specific array parameter handling.
Business commands and the
one outbox batch share the native transaction. Writers reuse the EF integration's validation, owned storage,
lossless header codec, lane hashing and fixed-parameter batch SQL. Options are init-only and explicitly bound
through the Options pattern. Savepoints, nested transactions and concurrent scope use are unsupported.

**Consequences.** Dapper callers use transaction.Connection, never the original NpgsqlConnection with the
wrapper transaction. Native configuration and isolation levels pass through unchanged. Native callbacks cannot
be persisted. Commit failure or cancellation ends the unit and releases its buffer; disposal rolls back any
uncommitted native work. A lost commit acknowledgement remains an unknown outcome requiring application
idempotency. Caller-owned connections remain open, while opened data-source connections are disposed without
disposing the data source. Database outbox durability does not imply native broker transaction enlistment or
implement dispatch. Direct native lifecycle calls and SQL transaction-control commands bypass the wrapper
and are outside this contract.

For scheduled sends, startup checks that a due-row worker matches the writer's schema, table prefix and
ordered lane count where applicable. Both ADO.NET transaction entry points refine those capabilities
using the selected connection's Npgsql host, port and database. A scheduled send through `ISender` fails
before enlistment unless a worker matches the active transaction. Separate data sources can share a
target. The database comparison follows D33 and requires a database or configured username.

The shared PostgreSQL batch writer rounds `DeliverAt` up to a microsecond before binding it.
Npgsql's `timestamptz` encoder discards sub-microsecond precision and maps the .NET date extrema to
infinity by default. The insert preserves the finite minimum, and a timestamp beyond the last
microsecond representable by `DateTimeOffset` fails the write. Dispatch keeps using PostgreSQL's
native timestamp comparison against the persisted deadline.

## D33. Commit-triggered dispatch transfers owned buffers to a named worker

**Context.** Direct dispatch must start without a polling interval and must outlive the committing
scope. Waiting for a broker in a commit callback would add network latency to business transactions.
Reusing scoped buffers in the background would corrupt messages when the next unit of work starts.

**Decision.** PostgreSQL direct dispatch is an explicitly named hosted service. EF context options
select the dispatcher and validate matching schema/prefix settings. Its data source is application-owned
and must target the same database as the writer. Scoped ADO.NET enlistment checks both transaction
overloads against the named dispatcher's Npgsql host, port and database settings before opening a writer
connection or beginning a native transaction. The database can default to a configured username.
Only a successful commit transfers owned, reusable message buffers into the worker's bounded channel.
The scope receives cleared replacement buffers.
No per-message task or scoped DbContext travels with the queued commit.

The worker filters ordered and future-due rows and groups by transport/destination within the endpoint's
native batch count. One conditional UPDATE claims the group's eligible rows with fresh tokens and a shared
expiry. The worker sends only acquired rows, skipping the group if its deadline passed before the database
response. Native sends retain the stored envelope and native partial-delivery semantics. Successful groups
send immediately once the stored delivery time is due, without requiring native scheduling support, and
use one batch DELETE with a matching live token per row. Native send failures release live claims and
increment attempts. Completion errors after a successful send leave claims until expiry without consuming
send attempts, and incomplete deletions log a warning about duplicate delivery. There is no in-call heartbeat.

**Consequences.** Commit returns independently of broker latency. Normal competing instances cannot
claim the same row, while expired in-flight sends and partial native failures retain D29's at-least-once
boundary. Queue saturation or a stopped worker leaves durable rows pending. Logging the rejected handoff
is best effort because the transaction already committed. Shutdown drains queued commits until its deadline.
Hosted RabbitMQ drains consumers in `StopAsync` and uses the Generic Host's `StoppedAsync` phase to
drain publishers and close the native connection after outbox workers finish stopping. Hosted NATS uses
the same phases to drain native pulls and keep the JetStream connection available until other hosted
services finish, including consumers that flush buffered sends. A standalone NATS stop still closes
the connection once its own consumers drain.
Recovery polling, ordered lane dispatch and poison-row processing remain separate work; direct dispatch
alone does not recover rows left by overflow, failure or process death. Buffer handoff, sorting and
projection have dedicated allocation benchmarks; native client and database allocations remain excluded.

## D34. Ordered PostgreSQL dispatch drains a locked lane before transfer

**Context.** Expiring leases alone let a successor overtake a slow connected sender. UUIDv7 ordering also
cannot imply transaction commit order, and a database token cannot fence a request already sent to a broker.

**Decision.** Refine D12's ordered dispatch protocol. Members heartbeat in the existing lease table using the
database clock. Live members, sorted by their unique IDs, divide lanes by rank. A member stops renewing
lanes outside its fair share. Successors wait for expiry; shutdown releases leases after native work drains.
Each bounded batch holds its lane lease row lock in a separate database transaction through sequential
native sends, row claims and fenced outcomes. Broker latency never enters the business transaction.
A cancellation deadline of half the lease duration covers the entire batch. Round fractional half-lease
intervals up to whole milliseconds when programming .NET batch and worker shutdown release timers.
Admission stops after one quarter of the lease duration to reserve time for the final send and commit;
healthy slow batches commit their prefix.
A normal stop commits the prefix too. It cancels the native send but not the database work, which keeps the
batch deadline. The worker waits for the send to end, clears the claim of a message that the broker did not
confirm, admits no later row, and commits. The interrupted message counts no attempt. If the deadline expires
first, or a claim cannot be cleared, the batch rolls back. An at-least-once local delivery commits its claim
before the handler runs, so a stop that cancels the handler leaves that claim to expire.
A single native operation must still fit the hard deadline. A connected transaction is never
forcibly revoked. Reads use the pending lane/ID index and never skip a scheduled or live-claimed head.
An indexed anti-join excludes later rows of parked keys while allowing other keys to continue.
On attempt exhaustion, a single fenced statement copies failure metadata into the dead table and retains
the ordered row as the parked barrier at its original sequence. Unordered exhausted rows are removed.
Management redrive resets the retained row in place; explicit purge deletes the barrier and dead copy
in one transaction. Retention excludes dead rows with active barriers so redrive never loses its payload.
These operations reuse the existing lane runtime; management never sends messages itself.
After committed progress, the worker immediately starts another fair scan; only scans with no progress wait
for the polling interval. A busy lane cannot consume another lane's turn by draining without a scan boundary.
Each scan probes assigned lanes' first non-parked heads in one read-only query. Empty, scheduled and
live-claimed lanes incur no lease writes. This probe is only a hint: the worker re-reads and claims under
the lane transaction lock, so a stale probe cannot authorize a send or skip a head. Membership refreshes
when one third of the lease duration has elapsed on the monotonic clock, including between slow lane
batches, rather than once for every lane. The database clock still decides expiry and ownership.
Round persisted membership, lane and row claim durations up to a whole microsecond before binding.
A hosted PostgreSQL worker admits groups of up to four ready lanes to overlap independent database and
broker waits while bounding connection demand. Each slot reuses its own mutation commands, typed
parameters, row buffer and capability cache. All admitted turns drain before membership refresh,
slot reuse or release. Tenant catalog passes retain sequential admission within their turn budget.
Per-row claim and completion statements deliberately remain: each send checks the
head's eligibility, and each outcome checks its live token before advancing. Removing these fences or
batching outcomes would require a separate protocol change; command reuse removes their construction
allocations without weakening that boundary. Native execution, materialization and I/O costs remain
outside the managed command-binding benchmark.

**Consequences.** A crash, database failure or uncertain completion rolls back the batch, so accepted sends can replay.
Ordering follows the database-assigned insert sequence among visible rows (D50), not concurrent writers' commit order. When a database connection
fails while a native request is in flight, that request can arrive late: neither cancellation nor the lease can
retract it. Native ordering semantics and the at-least-once contract remain unchanged. Strict fencing of native
requests requires broker support and is not emulated. Idempotent consumers remain necessary.
Poison-row handling, retry limits and key-scoped parking remain tracked by
[#34](https://github.com/thomhurst/Relayer/issues/34).

**Alternatives rejected.** Lease expiry without a transaction guard permits concurrent connected senders.
Stealing live ownership for faster rebalancing violates safe drain. Claim-only scans can skip a live or
scheduled head. Holding a business transaction across broker I/O couples application durability to the broker.

## D35. Direct dispatch bounds endpoint capability retention

**Context.** Dynamic tenant destinations make a worker-lifetime capability dictionary grow with all
historical destinations, even after their durable messages complete. Native limits vary by endpoint,
so a transport-wide capability entry cannot replace endpoint-specific resolution.

**Decision.** Each unordered PostgreSQL direct worker caches at most 256 successful
`(transport name, destination)` lookups in a preallocated dictionary and insertion-order ring.
On a successful miss at capacity, evict the oldest inserted entry. Resolve and validate native
capabilities before eviction, so failures do not displace valid entries. The next use of an evicted
endpoint resolves its native limits again before claiming rows. Hits do not update eviction order.
The cache belongs exclusively to the existing single-reader worker; it needs no locks or reflection.

**Consequences.** Retained destination references and capability entries are bounded by count.
Hot hits keep one dictionary lookup with no recency writes or managed allocations. A miss at capacity
adds one dictionary removal and ring replacement; dictionary storage is reused. Working sets exceeding
256 entries can cause repeated native capability resolution, including any allocations the native
transport performs. This is the bounded-retention policy requested by #138, rather than a change to
native send, batch limits or durable claims. Dedicated benchmarks compare hot sets and eviction churn
against the previous unbounded lookup; their raw results remain outside the repository.

**Alternatives rejected.** Transport-only keys lose endpoint-specific limits. LRU adds maintenance to
every hit. Clearing the entire cache discards unrelated hot entries at once. A public cache setting
adds configuration surface before evidence shows applications need one.

## D36. An explicit EF Core consumer boundary owns the inbox transaction

**Context.** The inbox key must be durable in the same transaction as business data and outgoing rows.
Inspecting handler dependencies would introduce hidden conventions and cannot identify one owner when
several DbContexts share a scope. A preflight existence query alone races with concurrent deliveries.

**Decision.** `ConsumePipelineBuilder.EntityFrameworkCore<TContext>(consumer)` explicitly selects the
scoped context and owns a transaction around the handler and all inner middleware. Install it first.
The inbox is automatic when that context has outbox interceptors; without them it is opt-in per
consumer. Schema and prefix follow the outbox context's scoped configuration. PostgreSQL's unique
`(consumer, message_id)` key and `INSERT ... ON CONFLICT DO NOTHING` serialize concurrent duplicates.
An insert that loses to a committed row skips the handler, records a duplicate metric and permits
normal native settlement. A rollback lets the waiting delivery process the original UUIDv7 identity.

**Consequences.** Handler saves do not commit the unit. Exceptions, cancellation and non-complete
settlement requests roll back business data, inbox and outgoing rows before ordinary failure handling.
Successful handling requests completion if no outcome is pending, then commits before scope disposal
and native settlement. The one-request rule rejects any later settlement request, so disposal cannot
retry or dead-letter work after commit. Native acknowledgement loss
therefore redelivers safely. Retrying EF strategies are supported through the native
`IExecutionStrategy.ExecuteAsync` operation and verification callbacks. Every strategy attempt runs
the complete inner pipeline in a fresh scope, context and transaction; only native transient
classification triggers these retries. Handler failures still flow to Relayer's consumer policy.
Verification runs only after an attempt reaches commit. The retrying PostgreSQL inbox insert returns
the native full transaction ID. On a fresh connection, verification matches the exact inbox row's
`xmin` and checks `pg_xact_status` for that full ID before considering the attempt committed. A
concurrent duplicate's row cannot authorize flushing the failed attempt's direct sends. Without
an inbox there is no commit verification or duplicate protection. The original delivery scope keeps
the strategy's context alive and is
restored before ordinary failure handling. Failed-attempt sends and settlement requests are cleared
after scope disposal. Composition selects the original middleware directly for non-retrying contexts that omit an explicit
isolation level (D51), so their per-message work and allocations are unchanged. Retrying contexts add native strategy Task
callbacks and fresh DI scopes, with bounded reusable operation state; no parallel retry policy is
implemented. Pooled contexts and ambient transactions remain rejected. Batch consumers were added by D132. Handlers must not end the owned
transaction or perform native settlement. Inbox retention is provided by PostgreSQL maintenance (D38).

## D37. Ordered dispatch bounds validated endpoint retention

**Context.** An ordered worker can outlive arbitrarily many tenant destinations. Retaining every
historical endpoint leaks destination references and native capability objects after rows complete.
Ordering support and other native limits vary by endpoint, so a transport-only key is unsafe.

**Decision.** Each ordered PostgreSQL worker retains at most 256 successful `(ITransport, destination)`
lookups in a preallocated dictionary and insertion-order ring, shared across its sequential lane loop.
Use the FIFO policy selected for unordered direct dispatch in [#160](https://github.com/thomhurst/Relayer/pull/160):
hits do not update eviction order; a successful miss at capacity replaces the oldest inserted entry.
Resolve native capabilities and validate `OrderedByKey` before eviction. Exceptions and unsupported
endpoints are not retained, so a later attempt can recover without replacing valid entries.

**Consequences.** Retained endpoint count is bounded. Hot hits require one dictionary lookup and no
recency writes or Relayer allocations. Misses at capacity add removal, insertion and ring replacement;
storage is reused. Working sets over 256 endpoints can repeatedly resolve native capabilities, including
any native client allocations. An evicted endpoint is validated again before its next native send,
inside the existing durable claim/failure protocol. Retained capabilities remain snapshots, so topology
changes still require a worker restart. No lane, lease, send or settlement semantics change.
Benchmarks compare hot sets and churn against the previous unbounded lookup; raw evidence stays outside
the repository. This applies the bounded-retention requirement of #159 without adding public options.

**Alternatives rejected.** Transport-only keys lose endpoint-specific ordering support. LRU writes on
every hit. Clearing the whole cache discards unrelated entries together. Sharing the unordered cache's
positive-batch-size validator would change the ordered sender's contract; its sends remain sequential.

## D38. PostgreSQL maintenance leases recover unordered rows and bound retention

**Context.** Commit-triggered direct dispatch can leave durable rows after queue overflow or process death.
Ordered lanes already recover independently. Retention must not delete undelivered messages or run concurrent
cleanup jobs on every replica.

**Decision.** Register maintenance explicitly with immutable named settings. Use separate `sweeper` and `cleanup`
rows in the existing lease table. Database-clock expiries govern idle leadership; hold the lease row's transaction
lock throughout each connected pass. Across all three SQL providers, keep the acquisition deadline for
empty passes taking less than a quarter of the lease, avoiding a redundant write. Renew all other passes
from completion. Round the persisted lease duration up to
a whole microsecond for acquisition and renewal. Release owned leases on graceful shutdown.
Read bounded unordered, due, unclaimed pending rows older than a configured `created_at` threshold. Traverse by
ID up to a fixed high-water mark captured at traversal start, then wrap after an empty pass within that boundary.
This revisits failed or newly eligible older rows even under continuous newer traffic, while failed rows do not
starve later work. Reuse direct dispatch's native grouping,
row fencing and batch deletion. Recovery claim/completion mutations share the leadership transaction, using
one pooled connection per pass. A crash rolls these mutations back and permits replay; direct dispatch keeps
its independent auto-committed claims. No pass holds one pool connection while waiting to borrow another.
Ordered rows remain exclusively with their lane dispatcher.

Delete sent outbox rows on completion, never pending or parked rows by age. Each cleanup pass deletes bounded
batches of dead rows by `failed_at` and inbox records by `processed_at`; either retention can be disabled.
Across PostgreSQL, SQL Server and MySQL, cleanup admits at most `CleanupBatchLimit` batches per enabled
table in one turn (default 10). Visit tables in rounds and rotate the first table across turns. Each
bounded delete commits and releases native admission and its connection before rechecking leadership
for the next delete. A full final batch resumes after the next recovery sweep (or tenant catalog pass),
so sustained expiry cannot monopolize recovery. Cancellation or lease loss stops further admission;
completed batches remain committed. Keep the existing parked-payload and concurrent-completion guards.
Inbox retention defines a finite deduplication window and must cover the application's replay horizon.

Validate PostgreSQL recovery and finite retention ages at registration, including catalog dispatch.
Cap these ages at 1,700,000 days so the existing database-clock subtraction stays in PostgreSQL's
timestamp range even with a clock as early as 0001 AD and time-zone adjustments.
Round fractional microseconds up in the native PostgreSQL interval before binding each cutoff.
Preserve its calendar-day component, since PostgreSQL treats a calendar day and 24 hours
differently across daylight saving transitions.

Opt-in PostgreSQL sent history retains only ID, destination and completion time in a separate table.
Reuse PostgreSQL's data-modifying CTE and `DELETE RETURNING` pattern from poison completion: capture only
rows removed by the matching live claim, in the same statement and transaction. Direct, ordered, recovery,
CDC and tenant dispatch share this policy. Disabled workers retain their original completion SQL, chosen at
construction, with no extra per-message work. Enabled completion adds one metadata insert/upsert and index
writes per deleted row, without another round trip or body copy. This is database diagnostic evidence of
completion after native acceptance, not a broker-delivery or consumer-processing guarantee. The existing
leased cleanup deletes bounded oldest-first history batches using a positive finite retention duration.
Lookup reports sent metadata through the existing read-only snapshot only when explicitly enabled
(`RetainSentMessages` or the CLI `--sent-history` switch). Default lookups do not require the history table;
enabled lookups validate its presence with an actionable schema-deployment error. See
[sent-history configuration and limits](../website/docs/reference/postgres-maintenance.md#sent-message-history).

**SQL Server and MySQL lookup (#2238).** MySQL lookup reads one native read-only consistent snapshot, like PostgreSQL.
SQL Server uses a snapshot transaction when the database allows snapshot isolation. Relayer does not require that
setting. Otherwise the lookup reads the outbox, then the dead table, and holds a key-range lock on an absent dead ID
while it reads the outbox again. No move can then hide the message between reads. The range lock is not on the outbox,
because it would also cover the next row, which an ordered worker can lock for a whole native send. Workers lock their
lease for that time too, so this path reads lane details uncommitted and skips uncommitted inbox receipts. Only a lookup
of the message being sent waits for the send.
The lookup locks the dead table before the outbox, and a worker that records a final failure locks them in the opposite
order, so they can deadlock (#2290). The lookup has the lower deadlock priority. SqlClient's native retry provider runs it
again for error 1205 only, up to four attempts in total, which is the budget of the EF Core conflict strategy. The
provider wraps the whole read, because `SqlCommand.RetryLogicProvider` does not cover errors raised while later results
are read.

**SQL Server sent history (#2263).** The options, the stored columns and the cleanup match PostgreSQL. Completion uses
SQL Server's `DELETE ... OUTPUT deleted.id, deleted.destination INTO`, so one statement deletes the row and records it, and
only a current claim can do so. Disabled workers keep their completion SQL, chosen at construction. `OUTPUT INTO` cannot
update an existing record, and a unique key on the ID would reject the completion of a message whose ID the application
reused, after its send. The message would then be sent again without end. The history therefore has a non-unique clustered
index on the ID and one record per completed send, and lookup reports the latest. A resend after a crash still has one
record, because an uncompleted send records nothing. `OUTPUT INTO` also rejects a target with enabled triggers, foreign
keys or check constraints. Workers run an empty completion at startup, so such a target or a missing permission fails
before the first send. Registration rejects workers for the same tables that disagree on the option.
See [sent-message history](../website/docs/reference/sqlserver-store.md#sent-message-history).

**MySQL sent history (#2280).** The options, the stored columns and the cleanup match the other stores. MySQL cannot
delete a row and record it in one statement, so completion runs `INSERT ... SELECT ... FOR UPDATE` and then `DELETE` in
one `READ COMMITTED` transaction. The insert checks the claim and locks the row. The delete checks only `ROW_COUNT()`, so
a claim that expires between the statements cannot leave a record beside a live row. Ordered dispatch uses the
transaction that it already has. Direct dispatch and recovery use one transaction per completed batch, as they do without
history (D55), and also for a batch of one message. The message ID is the primary key, and `ON DUPLICATE KEY UPDATE`
keeps the latest send of a reused ID, as on PostgreSQL, so a reused ID cannot fail a completion after its send. Cleanup
deletes history at `READ COMMITTED`, because the gap locks of MySQL's default isolation level block workers that record
new sends. Disabled workers keep their completion SQL. Workers run the insert without rows at startup, so a missing
table or permission, or statement-based binary logging, fails before the first send.
See [sent-message history](../website/docs/reference/mysql-store.md#sent-message-history).

**Consequences.** Recovery remains at-least-once; crashes between native acceptance and completion replay the
stored identity. A lease-row connection failure cannot retract an in-flight native request. Large backlogs drain
across multiple bounded passes, and native calls can delay cleanup. Poison handling and retry backoff remain
separate work. D36 defines the EF Core inbox boundary. No schema evolution or expiry of undelivered messages
is required.

**Hosted startup (#1003).** The shared SQL maintenance loop waits for the Generic Host's
`IHostApplicationLifetime.ApplicationStarted` signal before taking leases or claiming rows.
The host signals after hosted service startup, including destination transports. Cancelling the worker
before that signal leaves the rows untouched. This applies to PostgreSQL, SQL Server and MySQL.

## D39. Named transports capture startup-prepared serializers

**Context.** Named Kafka clusters can use independent registries, credentials and schemas. An application-wide
serializer cannot isolate those contracts. The synchronous buffer-based body interface in D8 cannot await
registry discovery, and Dekaf's synchronous deserializer fetches unknown or evicted schemas synchronously.

**Decision.** Refine D8 with explicit `transport.UseSerializer(factory)` selection. Send routes and consumers
capture the same keyed singleton at startup; transports without an override use the application serializer.
Named overrides use private registrations so application keyed serializer services stay independent of transport selection.
Startup validates source-generated JSON metadata for routes and consumed wire contracts on transports
using the built-in serializer. Contracts exclusive to custom serializers can omit runtime JSON metadata.
Do not resolve unused default JSON metadata when every transport has an override. Await optional
`IMessageSerializerInitializer` preparation before hosted receivers start, including concurrent startup.
Keep successful preparation when host startup is retried.
Validate JSON metadata for each accepted upcast source when composing its reader, including handlers
added through `ConfigurePipeline`.

Use the container's singleton disposal for serializer factories. .NET 11 dependency injection deduplicates
shared factory results by reference ([dotnet/runtime#128768](https://github.com/dotnet/runtime/pull/128768)).
.NET 10 captures every disposable factory result. On .NET 10, the first named factory returning a disposable
instance gives the container the original instance. Further named registrations use non-disposable aliases.
When a named factory resolves and returns the application serializer through its service provider, the
named registration uses a non-disposable alias so the application registration retains ownership.
`UseSerializerFromServices` selects an existing singleton without changing its disposal ownership. The keyed
transport registration stores a non-disposable alias on both frameworks. The application registration retains
its native lifetime and disposal behavior, whether the resolver selects an interface, a concrete type or a key.
The resolver must return an existing singleton. `GetMessageSerializer` unwraps the alias before pipeline
composition so preparation, identity and per-message calls use the original instance.

The optional `Relayer.Kafka.SchemaRegistry` package prepares explicit JSON writer contracts with Dekaf's
AOT-safe serializer and native configuration. Accept only the prepared writer schema ID for each message
type. Read that known five-byte prefix and source-generated JSON directly, without synchronous registry
fetches or per-message discovery. Other schema versions require explicit wire types and upcasters.

**Consequences.** Serializer selection adds no lookup to existing send or consume operations. Registry HTTP
errors fail startup. Registry IDs remain local to each serializer and never replace stable CloudEvents
message identity. Dynamic discovery, registry rules/validation, latest-version selection, header/GUID
identities and Protobuf schema registry adapters remain planned. `Relayer.Kafka.Serialization.Avro` follows the
same fixed-contract startup boundary. Its Kafka-qualified package and namespace explicitly communicate the transitive Dekaf Kafka client dependency, even when used with other transports. Rename the former `Relayer.Serialization.Avro` package rather than introduce a registry-free codec path: the pinned Dekaf `AvroPocoSchemaRegistrySerializer` already owns generated-code serialization, schema preparation and the schema-ID wire prefix. Continue using Dekaf's generated POCO writer and cache-only reader after
asynchronous warmup. Unknown IDs never trigger discovery. Segmented bodies use a pooled contiguous copy
required by the native reader; no parallel Avro codec or reflection fallback is introduced. The original Dekaf 1.25.0 publish probe found Apache.Avro/Newtonsoft.Json dynamic paths in native startup schema preparation ([Dekaf #4060](https://github.com/thomhurst/Dekaf/issues/4060)). Dekaf 1.26.0 removes those paths under Native AOT, verified by a warning-clean native writer/reader preparation probe. Dekaf 1.28.0 turns POCO rule support off under `PublishTrimmed` and `PublishAot` through a feature switch, removing the remaining Apache.Avro/Newtonsoft.Json paths. A trimmed JIT publish and a Native AOT publish of registration, preparation and a round trip are both warning-clean with warnings as errors, so registration carries no trimming or dynamic-code annotation. No diagnostics are suppressed. Registry rules remain unsupported by this adapter. No broker send, receive or settlement semantics change.

## D40. Log transports reuse native processing runtimes

Supersedes D23's core-first log scheduling rule and clarifies implementation ownership for D13, following #239. The rest of D23's generic SPI remains in force.

**Context.** D23 put key ordering, completion watermarks, backpressure and ownership drain in the core to avoid rebuilding them for each log transport. Kafka is currently the only production log transport, and Dekaf already provided these mechanisms at the decision-time version 1.25.0 in [`RunPartitionedAsync`](https://github.com/thomhurst/Dekaf/blob/v1.25.0/src/Dekaf/Consumer/PartitionedProcessing.cs) and its [key-ordered dispatcher](https://github.com/thomhurst/Dekaf/blob/v1.25.0/src/Dekaf/Consumer/KeyOrderedPartitionDispatcher.cs). Driving the core scheduler from Kafka, as proposed in #221, duplicates the native runtime and conflicts with D1 and D22.

**Decision.**
- Inspect the pinned native client's source before selecting a log processing model. Reuse its scheduling, completion tracking, backpressure and ownership drain. File missing native capabilities upstream and wrap what exists. A parallel implementation needs a recorded decision naming the native feature and why it cannot be used.
- Kafka's parallel adapter wraps Dekaf's `RunPartitionedAsync` and maps configuration onto `PartitionedProcessingOptions`. Use native key ordering, per-partition handler/buffer limits, pause/resume, stop policy/timeout and commit policy/interval. Relayer retains its receive/failure pipeline, durable disposition before native completion, commit tracing and health integration. It does not use the core scheduler for Kafka.
- No supported transport needs the fallback scheduler or completion window. Remove these public APIs and their related options, bindings and tokens before release (#644). Any future fallback requires a concrete native-feature gap and a new recorded decision.
- The pre-release API audit (#644) found only scheduler-specific tests, benchmarks and smoke consumers. Remove those alongside the unused implementation rather than publishing an unsupported extension point.

**Consequences.** #22 (which consolidates #182) replaced the serial Kafka adapter with the native parallel adapter on Dekaf 1.28.0; #221's duplicated runtime did not merge. Consumer-wide limits, oldest outstanding record health and runtime-aware replay must preserve their contracts; the native gaps and implementation status are recorded in [design §7](design.md#7-kafka-done-properly) and the [Kafka guide](../website/docs/transports/kafka.md). Missing native support is not permission to silently weaken those contracts or rebuild the runtime. D22's native reuse rule still applies; #240 separately tightens its exception wording.

**Alternatives rejected.**
- Require every log transport to use the core scheduler: duplicates clients that already own processing and adds a second ownership protocol.
- Remove the scheduler immediately: preempts the next log transport's native-client assessment; #239 explicitly retains that decision for its design.
- Keep the Kafka duplication until native gaps close: makes an unrecorded exception to D1/D22 and creates a second runtime to retire later.

## D41. Requests correlate ordinary messages on explicitly declared endpoints

**Context.** Request/response (§14, #47) requires application-level correlation and a bounded deadline. Dekaf 1.25.0 exposes producer/consumer headers, not an application RPC runtime. Azure.Messaging.ServiceBus 7.21.0 exposes native `ReplyTo`/`CorrelationId` properties and application properties; these do not own pending application calls. RabbitMQ.Client 7.2.2 provides native reply properties and Direct Reply-To, whose endpoint and acknowledgement semantics differ from ordinary declared consumers. AWS's temporary queue request/response helper is a separate Java client, not AWSSDK.SQS 4.0.100.22. Existing Relayer routes and binary CloudEvents bindings already preserve extension headers; no new broker send, receive, scheduling or settlement runtime is needed.

**Decision.** Explicit `Request<TRequest,TResponse>` registration declares an ordinary request send route and a dedicated single-message reply consumer. Each call supplies a finite positive timeout. Carry `replyto` and `correlationid` extensions in the route's existing binary CloudEvents binding. Use a provider-owned bounded slot table with a fresh identity per reservation; parse correlation from borrowed text/UTF-8 without allocating a lookup key. Request orchestration owns completion and deadline resources, separate from the pooled per-message send/consume pipeline. Release reservations on every terminal outcome; ignore late, duplicate and unmatched correlations without changing normal settlement.

Requests send immediately rather than waiting for a handler send buffer or outbox commit. Reject raw-envelope and outbox-required request routes. Responses use the ordinary scoped sender and its existing durability boundary. A response's configured route must match the incoming reply address. The reply consumer source and the advertised reply destination default to the same address. When a broker names its receive and publish endpoints separately, such as a Pub/Sub subscription and topic, the request declaration can specify the fixed publish destination explicitly. When the requester declares a response send route to that destination on the same named transport, startup requires exactly one fixed CloudEvents response route across all transports. A requester may omit the local response route when another application sends the replies. Native reply properties, temporary queues, Direct Reply-To and multi-destination response routing remain reachable through native clients; this feature does not emulate them or claim their delivery guarantees.

**Consequences.** Request endpoints must be exclusive to the requesting process, with a matching declared response route. State does not survive restart and competing requesters must not share a reply queue. Existing native consumer limits and implementation status still apply. A timeout cancels the native send cooperatively; it cannot retract accepted work. Ordinary direct sends and consumers retain their performance contracts; the additional send-path work is two empty-metadata checks, with no steady-state allocation. Benchmark coverage compares direct send with opt-in request orchestration; its completion, correlation string and deadline allocations are explicit costs of starting a request, not added to ordinary traffic.

## D42. Every transport reuses its native client's features

Generalizes D22's native reuse rule, which was written for Dekaf, to every transport. The rest of D22 remains in force, and D40 remains the specific application of this rule to log processing runtimes.

**Context.** D1 says each transport wraps a native client and keeps native semantics unchanged, but the rule to search for and call a feature the client already ships, and to record why when it cannot be used, was only written down for Dekaf in D22. Azure.Messaging.ServiceBus, AWSSDK.SQS/AWSSDK.SimpleNotificationService and RabbitMQ.Client also ship capabilities that Relayer could otherwise rebuild, such as scheduled delivery, concurrency and prefetch, session and lock renewal, retry policies, dead-lettering and OpenTelemetry instrumentation. Without a general rule, those transports could grow parallel implementations that D22 would forbid for Kafka.

**Decision.**
- Before implementing a capability in any transport or in the core on a transport's behalf, inspect the native client at the version pinned in `Directory.Packages.props`: its source where available, not only its documentation. Also check Relayer's existing code.
- Where the native client already provides the capability, the transport calls it rather than re-implementing it.
- A native feature that cannot be used, for example because it would bypass Relayer's uniform failure pipeline, durable settlement or telemetry, is recorded in this file with the reason, and the missing piece is filed as an issue on that client's repository. Relayer wraps what exists.
- Relayer does not build a parallel implementation without that record.

**Consequences.**
- Every transport follows the same reuse rule, so reviewers apply one standard across Kafka, Azure Service Bus, SQS/SNS and RabbitMQ.
- Transport behaviour tracks native client improvements, and gaps are fixed upstream where possible instead of being hidden in Relayer.
- Existing transport code that already duplicates a native feature without a record is a defect to fix or record, not a precedent.

**Alternatives rejected.**
- Keep the rule Kafka-specific: leaves the other transports free to duplicate their native clients, which contradicts D1.
- Repeat the rule in each transport's decision: multiplies wording that drifts; one general rule with transport-specific records is easier to keep consistent.

## D43. Saga transitions share the consumer transaction and retain completed state

Extends D20's post-v1 scope; it does not change the v1 boundary.

**Context.** #248 requires explicit process state, atomic outgoing work and optimistic concurrency. EF Core 10.0.14 already checks concurrency tokens, and Npgsql.EntityFrameworkCore.PostgreSQL 10.0.3 maps a uint row version to PostgreSQL xmin. Native primary-key uniqueness detects concurrent creation. D31/D36 already supply scoped sender enlistment and the consumer's atomic inbox/outbox transaction. The failure pipeline already rolls back a failed attempt and retries in a fresh scope. None of these need a second implementation.

**Decision.** Keep typed execution in `Relayer.Sagas` and persistence in optional `Relayer.Sagas.EntityFrameworkCore`. State queries and native EF model configuration remain application code. Startup validates an explicit non-generated correlation key, native xmin row version and the selected outbox context. Save state, inbox identity and outgoing messages in the existing consumer transaction, and leave settlement and complete-attempt retries to the existing pipelines. A send-only transition still issues a native version-checked update. Keep completed rows as tombstones so later starting messages cannot recreate a completed process. Deleting retained state deliberately ends that protection. Diagram metadata remains independent of execution. Durable process timeouts (#249) use ordinary typed messages with application-owned process and wait identities, sent through ISender with SendOptions.DeliverAt inside this same boundary. Existing PostgreSQL due-row dispatch owns delivery; the consumer inbox owns duplicate message IDs. Replacing or clearing the wait identity logically invalidates old timeouts; completed tombstones skip transitions, and missing state keeps the existing explicit failure. No new scheduler, cancellation store, timeout registration API or retry loop is introduced. See the [timeout guide](../website/docs/guides/saga-timeouts.md).

**Execution state.** Reuse the continuation and ExecutionContext restoration pattern from `ConsumePipeline.CoreOperation` and a provider-owned, peak-retaining cross-thread pool (`SendRoute` uses a bounded idle pool under D52). A plain async ValueTask requires a state-machine object on suspension; the runtime's pooled async builders use [thread-local and per-core caches](https://github.com/dotnet/runtime/blob/v10.0.14/src/libraries/System.Private.CoreLib/src/System/Runtime/CompilerServices/PoolingAsyncValueTaskMethodBuilderT.cs#L256-L283) and do not guarantee reuse after worker changes. The saga executor therefore retains its typed load/transition/save operation until the caller consumes GetResult, then clears completion references and returns it to its owning pool. Generated handler registration adds the typed singleton explicitly. There are no process-wide mutable pools, background threads, timers, per-message callback allocations or additional retry loops. The EF save hook returns the native task directly.

Calling CoreOperation recursively would create another consumer scope and repeat the consume/settlement lifecycle. SendRoute owns send buffers and transport dispatch rather than typed state loading. Neither can execute a saga transition directly. The small saga operation uses their established patterns within the existing consumer boundary; it does not replace a native locking, scheduling, settlement or transaction feature. Benchmarks compare native EF updates with saga updates, and use a reusable synchronous/cross-thread read fixture to attribute execution allocations independently of native EF allocations. Lifecycle tests cover every suspension stage, exceptions, cancellation, execution-context isolation and reservation until GetResult. Local benchmark timings remain diagnostic under D18.

**Consequences.** The provider-independent runtime and generated dispatch are Native AOT tested. EF persistence inherits the provider's trimming, compiled-model and query restrictions; this decision does not claim to make EF Core AOT compatible. Ordinary non-saga send/receive paths retain their existing contracts. The additional execution complexity serves the zero-allocation requirement without introducing a separate saga transaction, inbox, outbox, retry or lock provider. See the [state-transition guide](../website/docs/guides/sagas.md) for supported registration and calls.

### Completion storage assessment (#726)

Retain the hand-written operations in `ConsumePipeline.CoreOperation`, `ReceivePipeline.State`,
`SendRoute.Operation`, `SendTracing.State` and `SagaExecution`. The runtime pooled builders are
useful on paths where cache misses are acceptable, but do not satisfy D18's zero steady-state
allocation requirement for these overlapping operations. This is an allocation decision, not
permission to exchange CPU, throughput or latency for allocations.

The installed .NET 10.0.14 and .NET 11.0.0 implementations were inspected through their
checksum-verified SourceLink sources ([10.0.14](https://github.com/dotnet/dotnet/blob/0427b9abbead3fa64c6655eb4290c537397131fa/src/runtime/src/libraries/System.Private.CoreLib/src/System/Runtime/CompilerServices/PoolingAsyncValueTaskMethodBuilderT.cs),
[11.0.0](https://github.com/dotnet/dotnet/blob/297acf930fb0f5c07fd4e51d78e521b4ad2e5d1f/src/runtime/src/libraries/System.Private.CoreLib/src/System/Runtime/CompilerServices/PoolingAsyncValueTaskMethodBuilderT.cs)).
For each state-machine type, they retain one box per thread and one per processor. `GetResult`
returns a box to the consuming thread's cache; completion by itself does not return it. Worker
changes alone need not allocate, and serial warmed runs can be allocation-free. However,
concurrent operations can exhaust those caches repeatedly, even with a fixed caller and
alternating completion workers. Runtime async on net11.0 also ignores custom builders unless
`RuntimeAsyncMethodGeneration(false)` keeps the compiler-generated state machine.

`PooledBuilderCompletionBenchmarks` compares native completion, context-owned hand-written
completion and minimal void/result pooled-builder wrappers over the same reusable native
sources. It covers synchronous and asynchronous completion, one and 64 overlapping operations,
ambient execution context and alternating dedicated completion workers on both target frameworks.
The shared fixture counts caller and worker bytes separately; MemoryDiagnoser alone does not
attribute allocations on the dedicated workers. The minimal wrappers already incur repeated
allocation in the overlapping asynchronous case, while owned completion retains its storage.
That necessary-condition failure rules out replacing any of the five operations now. The
experiment does not copy the full pipeline algorithms or establish full-pipeline throughput:
passing it in a future runtime would require equivalent production prototypes, native baselines
and D18 throughput measurements before any replacement.

| Operation | Ownership and behavior a future replacement must preserve |
| --- | --- |
| `ConsumePipeline.CoreOperation` | Continuation storage belongs to the rented context; handler, durable failure work, async scope disposal, buffered sends and settlement retain their ordering and execution context. |
| `ReceivePipeline.State` | Native message/header state and the context survive processing; cleanup precedes completion, and continuation storage stays reserved until `GetResult`. Both disposition and settled-result entry points remain supported. |
| `SendRoute.Operation` | The route owns serialization/header buffers and deadline resources; reset precedes publishing completion, and asynchronous operations return to the bounded idle pool only after consumption. |
| `SendTracing.State` | Tracing scratch buffers and activity cleanup stay owned through completion, and the state clears caller continuation references before returning to its provider-owned pool. |
| `SagaExecution` | Typed load/transition/save state restores application execution context at every suspension and returns to its owner only after consumption. Its peak-retaining pool differs from D52's bounded send pool. |

`PooledBuilderCompletionTests` checks overlapping completion, ambient context restoration,
immediate reuse, fault identity and cancellation tokens. Production contracts remain covered by
`ConsumePipelineTests`, `ReceivePipelineTests`, `ReceiveContinuationTests`, `SenderTests`,
`SendTracingContinuationTests`, `SendTracingPoolTests` and `SagaExecutionTests`; in particular,
these cover completed-but-unconsumed operations, inline continuation reuse and application
execution-context changes. No production algorithm or public behavior changes in this assessment.

## D44. MessagePack uses native generated formatters directly

**Context.** MessagePack-CSharp 3.1.12 retained reflective paths in its high-level APIs. Relayer originally called individual formatters and rejected compression to pass strict Native AOT publishing. MessagePack-CSharp 4.0.0 provides AOT-compatible serializer and reader APIs with explicit options. See the [upstream resolution](https://github.com/Cysharp/MessagePack-CSharp/issues/1666#issuecomment-7408706175).

**Decision.** Write with the native generic buffer serializer. Read with the native MessagePack reader so Relayer can require exactly one non-nil value. The whole-message deserialize overload in v4.0.0 accepts trailing bytes ([upstream request for an exact read](https://github.com/Cysharp/MessagePack-CSharp/issues/2338)). When a native message processor is configured, use its framing and decoding APIs and validate the complete frame and its decoded value. The application selects native options and installs any optional compression package.

**Consequences.** Generated and built-in formatters work with `DefaultAot` without application switches. Uncompressed bodies retain the native wire format. Native message processors own compression and decompression. Relayer preserves its malformed-body exception contract for both raw and framed messages.

## D45. Tenant store selection reuses native scoped factories

**Release status:** See [D81](#d81-post-v1-features-require-explicit-preview-opt-in) for the preview compatibility boundary.

Replaces the proposed library-owned `IOutboxStoreResolver` facade in design §6.6. The remaining tenant
propagation, durable metadata and bounded dispatcher requirements are unchanged.

**Context.** EF Core 10.0.14 already creates options through an `IServiceProvider` callback with scoped
options and context lifetimes. Npgsql's 10.0.3 EF provider accepts an application-owned `NpgsqlDataSource`,
and the native connection string supports database and search-path selection. Relayer's existing
interceptors enlist that context's connection and transaction. Its PostgreSQL transaction overloads
also accept native connections or data sources. A second resolver contract would wrap the same native
configuration without adding a durable guarantee.

**Decision.** Applications select authorized tenant stores through their normal scoped factories and
pass native configuration through unchanged. Relayer does not add a competing resolver or native
configuration model. Validate manual scoped outbox units and explicitly composed tenant endpoints
against multiple PostgreSQL databases and schemas, including overlapping inbox IDs and rollback.
Application-owned data sources retain their native ownership and pool semantics.

**Consequences.** With `AddRelayerTenancy`, single-message `EntityFrameworkCore<TContext>` consumers
compose without resolving a startup context. Applications authorize and select stores through native
scoped factories after header restoration. The boundary validates provider, context pooling and
outbox options before transactions in delivery/retry scopes; native execution strategies remain
authoritative. The existing immutable outbox configuration is attached through EF's native options
extension facility, so delivery validation does not enumerate interceptor sequences or retain a
worker-lifetime tenant cache. Providers without tenancy retain startup validation. Saga state model
validation still requires a startup context.

For durable tenant/store/header binding, the same native scoped factory supplies an
`OutboxTenantBinding` alongside the existing store options after authorizing the tenant and selecting
the native resource. It is an application assertion about store ownership, not another store resolver
or an authentication mechanism. Tenant-enabled PostgreSQL and EF outbox registrations require it.
The immutable binding validates the current scoped tenant, exactly one matching outgoing tenant header,
and any supplied durable metadata; it fills missing durable metadata with the authorized ID. Rejected
enlistments invalidate the unit. Transaction commit revalidates the scope, while EF also validates
before transaction start and SaveChanges. Native transaction and retry semantics remain authoritative;
applications create a fresh authorized scope per retry. Tenant enumeration and a shared dispatch
connection budget remain separate work.

## D46. SQL Server primitives use native SqlClient with an explicit AOT boundary

**Context.** #288 requires Microsoft.Data.SqlClient-backed durable store primitives. SqlClient 7.1.1 supplies
native pooling, cancellation, typed SQL parameters and conditional autocommit statements. A strict .NET 10
Native AOT publish of its open/read/mutation paths fails with IL2026, IL2057, IL2067 and IL2070 in native
diagnostics, authentication and configuration code. This remains tracked by
[SqlClient #1947](https://github.com/dotnet/SqlClient/issues/1947); the authentication subset has its own
[pending backport #4349](https://github.com/dotnet/SqlClient/issues/4349). The pinned release has no complete
warning-clean path. SqlClient's object-valued parameter API also boxes scalar values on assignment.

**Decision.** Apply the optional-native-integration boundary used in D39: SQL Server schema tooling stays
AOT safe, but constructing or registering its durable store exposes `RequiresUnreferencedCode` and
`RequiresDynamicCode` diagnostics. SQL Server runtime trimming and Native AOT remain unsupported until the
native client supplies a warning-clean path. Keep the core AOT smoke independent of this optional provider;
do not suppress native warnings, weaken its CI gate, or introduce another SQL client/authentication stack.
All other packages keep their existing contracts. Reuse the existing binary header codec through the core.
Store IDs and fencing tokens as RFC-order binary(16), because SQL Server uniqueidentifier ordering does not
match UUIDv7 ordering. Use datetimeoffset(7) for UTC-instant eligibility and atomic conditional statements for
fencing. Reuse per-store exactly typed scalar boxes and UUID/payload buffers at the native API boundary.
Reject ambient transactions so dispatcher mutations complete durably in native autocommit.

**Consequences.** SQL Server reads, claims and health queries are usable independently of future enqueue,
inbox, workers and maintenance integrations. Native driver allocations and I/O remain visible in performance
coverage; Relayer does not install its own pool, retry engine or reflection path. The SQL Server AOT exception
is explicit at the API and in the site, and does not change ordinary direct send/receive guarantees.
Follow-up [#309](https://github.com/thomhurst/Relayer/issues/309) tracks warning-clean native runtime support.

## D47. SQL Server outbox transactions reuse native bulk copy

**Context.** #290 adds SQL Server ADO.NET/Dapper enlistment to D46's durable primitives.
SqlClient 7.1.1 supplies local transactions and `SqlBulkCopy` with an external `SqlTransaction`,
streaming `DbDataReader` input, constraint checks and insert triggers. Like Npgsql in D32,
`SqlCommand.Transaction` accepts only its provider transaction, so Dapper cannot pass a wrapper to
commands created on the original connection.

**Decision.** Apply D32's transaction and borrowed command-connection lifecycle to SQL Server.
Copy original envelopes using the core's lossless binary header codec, RFC-order UUID bytes and
established UTF-8 lane hash. Commit streams reusable rows into native `SqlBulkCopy` with
`CheckConstraints | FireTriggers` on the business transaction, then commits natively. Reuse native bulk
copy instead of row SQL, table-valued schema types, a private batch engine or a custom pool.
A connection-string overload owns its opened pooled connection; the open-connection overload leaves
the caller's connection open. Immutable options bind explicitly and validate on startup. Savepoints,
nesting, ambient transactions and concurrent scope use are rejected or unsupported. D46's explicit
SqlClient trimming/AOT restriction also applies to enlistment construction and registration.

For #481, retain SqlClient 7.1.1's independent 30-second `BulkCopyTimeout` default
([native source](https://github.com/dotnet/SqlClient/blob/v7.1.1/src/Microsoft.Data.SqlClient/src/Microsoft/Data/SqlClient/SqlBulkCopy.cs#L174)).
Do not infer it from connection-string or individual business-command timeouts: those configure
`SqlCommand`, and a transaction can contain commands with different deadlines. Document this limit
explicitly. This decision leaves native behavior unchanged and introduces no timeout or retry engine.

**Consequences.** Business writes and sends are atomic. Failure, cancellation and disposal release the
buffer and dispose the uncommitted native transaction. A lost commit acknowledgement remains an unknown
outcome. Cancellation remains native: some server-side bulk-copy waits may require the server response or
native timeout before returning ([SqlClient #4965](https://github.com/dotnet/SqlClient/issues/4965)).
No parallel cancellation/retry engine is added. Completed Task read results and byte/character storage are reused after warmup at the streaming boundary. Benchmarks expose
native allocations separately from owned-buffer copying. Enlistment does not add SQL Server EF Core (added by D100),
inbox, workers, scheduling or maintenance; future scheduling through ISender fails until a matching
worker exists. See the [SQL Server guide](../website/docs/reference/sqlserver-store.md).

## D48. MySQL enqueue owns native transactions and reuses MySqlBatch

**Context.** MySqlConnector commands accept only native MySqlTransaction instances. Transactional
business writes and buffered sends need one explicit commit boundary, with the D32 connection-view
pattern for ordinary ADO.NET and Dapper calls. MySqlConnector 2.6.2 already supplies MySqlBatch,
including packet construction, execution and cancellation. MySqlBulkCopy requires local-infile
configuration and a reader or row source, which is unnecessary for ordinary transactional enqueue.

**Decision.** MySqlOutbox returns a DbTransaction wrapper over a native transaction. Commands from
transaction.Connection unwrap that same transaction. Commit flushes owned messages through native
MySqlBatch before native commit. Rollback, failed flush and disposal discard the complete unit.
The data-source overload owns only its opened connection; caller-supplied open connections remain
application-owned. Core shares the existing owned message buffer, metadata validation, header codec
and stable lane hash with PostgreSQL. MySQL parameters reuse network-order UUID bytes, UTC timestamp
buffers and reusable MemoryStream array slices without changing native connection settings.
Before binding a scheduled delivery deadline, the batch rounds it up to the next UTC microsecond
when needed. MySqlConnector's date encoders discard sub-microsecond precision, and MySQL cannot
store it in `DATETIME(6)`. A deadline past the final representable microsecond fails the flush and
rolls back the transaction.

**Consequences.** No parallel batching or bulk-loading protocol is introduced. MySqlBatch is marked
experimental upstream and does not guarantee one round trip on MySQL; packet and execution behavior
remain native. Savepoints, nested transactions, overlapping scope operations and ambient transactions
are rejected or unsupported. Participating tables must use InnoDB. Callers must not execute DDL,
transaction-control SQL or other implicit-commit statements: MySQL can commit those independently of
the wrapper, and Relayer cannot restore atomicity afterward. Lost COMMIT acknowledgements retain the
native unknown-outcome semantics. Scheduling support remains false until matching workers exist;
transactional enqueue alone never promises delivery. See the [MySQL store reference](https://relayer.tomlonghurst.dev/docs/reference/mysql-store).

## D49. SQL Server commit dispatch reuses native RPC batches

**Context.** #329 adds independently useful unordered dispatch after D47's native commit. SqlClient 7.1.1's
[`SqlBatch`](https://github.com/dotnet/SqlClient/blob/v7.1.1/src/Microsoft.Data.SqlClient/src/Microsoft/Data/SqlClient/SqlBatch.cs)
groups commands through native RPC batches, including cancellation and sequential result reading.
[`SqlDependency`](https://github.com/dotnet/SqlClient/blob/v7.1.1/src/Microsoft.Data.SqlClient/src/Microsoft/Data/SqlClient/SqlDependency.cs)
uses process-wide listener state and Service Broker query notifications. Service Broker's native conversation
queues require explicit database infrastructure; they do not represent this process's already-owned committed buffers.

**Decision.** Reuse the PostgreSQL direct-dispatch lifecycle: after durable commit, transfer owned buffers to a
bounded local queue, group destinations using the shared bounded capability cache, and invoke the ordinary
named native transports. Use SqlBatch for independently fenced autocommit claims and completion, preserving
binary UUID order and native pooling. Read explicit per-statement row counts so trigger row counts cannot
inflate successful completion. Do not add a cross-process listener, notification runtime or recovery poll.
Service Broker remains an optional mechanism to assess for recovery work, not a prerequisite for local commit dispatch.

Require an explicit native Initial Catalog for the dispatcher. Compare the writer's actual database and data source
before opening a transaction, without opening a second pooled connection (which could exhaust Max Pool Size = 1).
Use exact database spelling so case-sensitive databases cannot be confused. Connection strings and all native
pool/authentication settings pass through unchanged. The ordinary transaction integration still permits login defaults
when no dispatcher is selected. Configuration mismatches fail explicitly rather than stranding rows in another store.

**Consequences.** SQL Server unordered commit dispatch is opt-in; ordered dispatch, inbox, recovery, poison rows and
retention remain separate work. Full queues, shutdown, future rows and unknown send outcomes retain durable rows.
Native failures update attempts under the live token; successful sends followed by failed or expired completion do
not consume another send attempt. D46's unsupported trimming/AOT boundary remains explicit. Buffer-transfer
benchmarks isolate Relayer's reusable copy/swap/group work; database and native transport costs remain separate.

## D50. Ordered lanes follow a database-assigned insert sequence

**Status.** Accepted. Implemented for PostgreSQL, MySQL (D63) and SQL Server (D64).

**Context.** D34 reads each lane in ascending `id` order. The `id` is a UUIDv7 created on the application
host when the message is sent, while its row is inserted at flush, immediately before commit (D31, D32).
Two instances whose clocks differ can therefore give the later of two strictly sequential commits the
smaller `id`. When both rows are pending in one scan, the lane sends them in the wrong order for the same
ordering key. A handler that sends early and commits late has the same effect on one instance. D34 excludes
only concurrent writers from its ordering guarantee; these transactions are not concurrent.

**Decision.** Refine D34's read order while retaining its lane leases, locks, deadlines and fencing.
- The outbox table gains `seq`, a database-assigned identity value set when the row is inserted.
- Ordered lanes read and index pending rows by `(lane, seq)`. The parked-key anti-join compares `seq`. Unordered pending rows keep a partial UUID index and their existing read/recovery cursors.
- One transaction's rows are inserted in send order, so their `seq` values keep that order. PostgreSQL uses `UNNEST WITH ORDINALITY ORDER BY position`; shared EF contexts merge their reusable rows by a scope-local enqueue position before insertion.
- Ordered PostgreSQL dispatch carries `seq` as the reserved `relayer.outbox.sequence` decimal header, replacing producer-supplied copies. `MessageContext.OutboxSequence` parses it lazily; missing or malformed values are absent. Unordered dispatch does not add it. Consumers compare it only within one ordering key, source table and tenant; it is not a business version for concurrent writers.
- `id` remains the stable message identity for the inbox, native message IDs and fenced claims.
- PostgreSQL ordered redrive requires the original parked row and updates it in place. If it is missing
  or no longer parked, fail the entire management transaction with the row ID. The final failure transition,
  redrive and purge lock/update their durable rows transactionally, so this indicates inconsistent state,
  not an ordinary concurrent management race. Silently skipping it hides a broken ordering invariant;
  recreating it would assign a new sequence and could reorder the key. Operators must restore the original
  durable row and sequence or explicitly purge the dead copy to discard it.
- Other database stores adopt the same rule with their native identity or sequence feature.

**Consequences.** Sequential transactions are dispatched in commit order whatever the host clocks say.
Transactions whose business writes conflict already commit one after the other before they flush, so
their `seq` values also follow commit order. A sequence is non-transactional: it takes no lock that a
business transaction can wait on, and it cannot raise a serialization failure. Transactions that are
genuinely concurrent still have no defined order, and a row committed late can still be dispatched after
a higher `seq`; idempotent, version-guarded consumers remain necessary. Existing tables need an explicit
SQL migration (D30). The upgrade preserves existing rows' former UUID order because historical insertion order is unavailable; it must run with writers and dispatchers stopped, in one application-owned transaction where transactional DDL is supported. MySQL DDL commits implicitly; its stopped, multi-step upgrade requires a backup before deployment. Identity values can have gaps; keep the sequence's default cache of one and do not reset it.

**Alternatives rejected.**
- A per-key advisory lock held from flush to commit gives strict commit order, but makes same-key writers queue
  on a lock Relayer introduced.
- Ordering by `created_at` or a database timestamp has the same race as `id` at lower resolution.
- Dispatching only rows older than the oldest in-flight transaction removes late arrivals but orders by
  transaction start, which is wrong for writers that waited on each other.

## D51. The EF Core consumer boundary takes an isolation level and replays conflicts

**Status.** Accepted. Implemented for PostgreSQL by [#354](https://github.com/thomhurst/Relayer/issues/354).

**Context.** D36's consumer boundary owns the transaction around the handler and opens it at the provider
default. The handler must not end or replace it, so an application that needs Repeatable Read or
Serializable for a multi-row invariant cannot use the boundary. Under those levels a conflict is an
expected outcome, not a poison message, and PostgreSQL reports a duplicate inbox key committed after the
snapshot as a serialization failure rather than as zero inserted rows.

**Decision.** Refine D36.
- The boundary accepts an optional isolation level and passes it to the native transaction. The default
  stays the provider default.
- The database package classifies native serialization failures and deadlocks from the handler or the
  commit as conflicts. A conflict replays the complete handler in a fresh scope within a bounded budget
  and does not count toward dead-lettering. Exhaustion follows ordinary failure handling.
- The core stays free of database dependencies; classification lives beside the provider.

**Consequences.** Handlers can rely on database isolation instead of hand-written locks. A replay after an
inbox conflict sees the committed key and skips the handler. Explicit isolation without an application
retrying strategy selects EF Core 10.0.14's native `ExecutionStrategy`, with three zero-delay retries
and PostgreSQL `40001`/`40P01` classification beside the provider. EF owns exception unwrapping,
budget enforcement and exhaustion; D36 supplies complete fresh-scope callbacks. No parallel retry
loop is introduced. These conflicts guarantee rollback, so no unknown-commit verification is needed.
Application-configured retrying strategies remain authoritative for classification, count and delays,
including conflicts; no second retry budget wraps them. Omitting isolation and native retries retains
the original path. Isolation is selected once at composition and passed to the native overload;
the default gains no per-message branch, scope or allocation.

**Alternatives rejected.**
- Letting the handler open its own transaction breaks the atomic inbox, business and outbox commit.
- Sending conflicts through broker redelivery spends the delivery count on expected contention.

## D52. Allocations a native API requires count as native-client cost

**Context.** D18 budgets zero allocations per message from Relayer's own pipeline and excludes the serializer
and the native client. Three transports stalled on allocations that sit exactly on that line: the Service Bus
processor callback must return a `Task` ([#24](https://github.com/thomhurst/Relayer/issues/24)), the AWS SDK
takes the SQS body and attributes as `string` ([#223](https://github.com/thomhurst/Relayer/issues/223)), and
RabbitMQ.Client before 7.3.0 accepted header values only as exact-length arrays or strings
([#273](https://github.com/thomhurst/Relayer/issues/273)). Relayer's code performs each allocation, but any
caller of that client pays it. D1 wraps native clients; a budget that blocks a transport because of its
client's signature contradicts that. Per-message DI scopes for scoped handlers raised the same question.

**Decision.** Refine D18's exclusion; its 5% throughput and startup budgets are unchanged.
- An allocation counts as native-client cost when the native API's signature requires that object and a
  raw-client benchmark doing the same work allocates at least as much. The measured comparison against the
  raw client, not absolute zero, is the test at the native boundary.
- Each such allocation is named in the transport's site page and pinned by a benchmark or allocation test, so
  it cannot grow unnoticed.
- Where the client could plausibly accept a non-allocating form, file the request upstream and remove the
  conversion when it ships. Do not build a replacement for the client call (D42).
- Retained memory is bounded. A cache that removes a recurring boundary allocation has a fixed capacity and
  allocates on a miss; unbounded retention is never an acceptable way to reach zero.
- Kafka, Service Bus, RabbitMQ, SQS and SNS send-state pools retain at most 256 idle objects per pool,
  matching Google Pub/Sub. Overflow allocates temporary state, dropped after native completion
  (and final asynchronous consumption where applicable). The maintainer approved this
  repeated-overflow allocation trade-off in [#727](https://github.com/thomhurst/Relayer/issues/727#issuecomment-6876252806);
  no per-pool configuration is exposed. Kafka also drops operations above 64 messages and UTF-8 scratch buffers above 4 KiB after completion (#1795).
- Direct-send routes, scoped senders and send tracing each retain at most 1,024 idle objects per pool (#2188), because
  native clients such as RabbitMQ Streams allow about 1,000 unconfirmed sends by default. A route keeps at most 64
  operations whose body buffer exceeds 16 KiB, which bounds its retained body buffers to about 19 MiB. The shared
  `SlotPool<T>` scans only its first page (64 by default) and keeps further items in a bounded `ConcurrentQueue<T>`,
  so rent and return cost does not grow with concurrency. Send tracing previously retained its peak without a limit.
- Handler attempt buffers retain up to 128 send entries per consume context. Entries with more than
  64 KiB of combined body and UTF-8 metadata storage, more than 64 header slots, or oversized native
  callback storage are dropped when the attempt clears. Overflow can allocate again on later attempts,
  following the direct-send retention policy from [#693](https://github.com/thomhurst/Relayer/pull/693).
- A scoped handler's DI scope, its service cache and the handler instance are application lifetime cost, not
  pipeline cost. Singleton handlers keep the zero-allocation path.
- Everything else Relayer adds per message stays at zero, and still needs maintainer approval to change.

**Consequences.** Service Bus receive, SQS send and RabbitMQ send can ship on their native clients. Budgets are
stated per transport as "Relayer adds N B over the raw client" with the native-required objects listed.
Reviewers check the raw-client comparison and the pin instead of asking for a maintainer exception each time.
RabbitMQ.Client 7.3.0 supports memory-backed header values (rabbitmq/rabbitmq-dotnet-client#2144).
Relayer now borrows UTF-8 slices and retains the string conversion cache only for native content types.
RabbitMQ publishers apply the 256-entry send-state limit to batch slots and awaiters per channel.
Overflow slots and oversized awaiter arrays are temporary and can allocate again on subsequent batches.

**Alternatives rejected.**
- Strict absolute zero: blocks every client whose API takes strings or returns `Task`.
- Per-transport exceptions granted one at a time: the same question, re-argued for each adapter.
- Bypassing the client (direct HTTP or AMQP framing) to avoid its allocations: replaces what D1 wraps.

## D53. Singleton-only consumers open delivery scopes on demand

**Context.** D18 requires zero allocations from Relayer's own pipeline. Microsoft DI scopes cannot be pooled, and
each fresh scope allocates even when a singleton handler never uses it. The failure pipeline also resolved the
scoped `ISender` for every attempt, which grew the scope's service cache and, because pooled senders were
disposable, its disposal list.

**Decision.** A failure-pipeline consumer whose handlers are all singletons resolves them from a long-lived
composition scope and opens the attempt's scope on the first `MessageContext.Services` read. That read also attaches
the attempt's scoped sender, so buffering and failed-attempt semantics are unchanged. Lifetimes come from the
final registration in `IRelayerBuilder.Services`. Scoped and transient handlers, tenant propagation, batch consumers,
the explicit failure-delegate path and pipelines composed outside `AddRelayer` keep one eager scope per attempt.
Pooled senders are not disposable: `EndAttempt` returns them, so scopes record nothing for them.

**Consequences.** A singleton handler that does not read `Services` adds no DI allocation. Default scoped handlers
keep their scope, service cache and handler instance, classified as application lifetime cost by D52. A
sender resolved from an ordinary application scope is no longer returned to the pool, so that scope may allocate one
sender, and an attempt that finds the pool empty allocates one too.

**Alternatives rejected.** Reusing scopes would leak scoped state between deliveries. Finding the current attempt
through `AsyncLocal` allocates on every write, and a thread-static is unsafe once middleware suspends. Inferring
lifetimes by resolving handlers twice at startup would construct application services as a side effect.

## D54. Service Bus processors drain durable work before settlement

**Context.** Native processors own receive concurrency, sessions, retries of transport operations and
lock renewal. Their stop operation cancels the native callback token before awaiting callbacks.
Passing that token into durable handling prevents an otherwise graceful stop from completing settlement.
A topic/subscription delivery also cannot be retried by scheduling a copy to its topic without delivering
that copy to unrelated subscriptions.

**Decision.** Compose one core pipeline per native processor declaration. Pass the unchanged native
options, require PeekLock and AutoCompleteMessages=false, and validate portable concurrency against
the native concurrency at startup. Non-session and session bindings retain their original callback
objects. Core settlement runs inside the process span after durable work and asynchronous scope disposal.
A consumer-owned cancellation token keeps that work alive during native stop; the host drain deadline
cancels it. A cancelled drain requires a new host. The native callback token remains available unchanged.
Successful manual native settlement is final: a later handler exception propagates without another
settlement or retry, and portable and native settlement cannot be combined in one attempt.

**Consequences.** Immediate abandon and dead-letter operations retain failure metadata through native
property modifications. Positive delayed redelivery is rejected at composition; applications can use
in-process RetryDelays. No retry copy is broadcast through a topic. Composition checks that a declared
queue or subscription's MaxDeliveryCount allows the first delivery plus the policy's native abandons.
An implied entity has no known limit, so this check only uses explicit declarations. The optional
Relayer.AzureServiceBus.HealthChecks companion package keeps health dependencies out of the transport.
Its receiver slots track the oldest active callback only when explicitly enabled, and connectivity
uses read-only peek or a fresh send-link attachment on the existing client, never a probe message.
Fresh send links are necessary because the SDK caches message-batch limits after the first attachment.
The processor callback type is `Func<ProcessMessageEventArgs, Task>`, and a `Task` is single-use, so a suspended
callback needs a new one. `ReceivePipeline.ProcessSettledAsync` returns a plain `ValueTask` because settlement has
already run, and `AsTask` then allocates the smallest available `Task`; health tracking stays in a pooled frame.
D52 classifies the required suspended callback Task as native-client cost, pinned against a raw SDK callback.

**Alternatives rejected.** Mutating native options hides configuration mistakes. Auto-complete and
ReceiveAndDelete can settle before work is durable. Treating the native stop token as the drain deadline
abandons successfully completed work at shutdown. Scheduling subscription retries through their topic
changes native routing. Adding health dependencies to every transport user violates optional integration.

## D55. MySQL direct dispatch reuses native batches and fenced row counts

**Context.** MySQL enqueue (D48) commits durable rows but has no commit-triggered sender.
MySqlConnector 2.6.2 already provides packet construction, execution and cancellation through
[MySqlBatch](https://github.com/mysql-net/MySqlConnector/blob/2.6.2/src/MySqlConnector/MySqlBatch.cs).
Its per-command `RecordsAffected` is hardcoded to zero, tracked in
[MySqlConnector #1696](https://github.com/mysql-net/MySqlConnector/issues/1696). MySQL's Event
Scheduler executes SQL at scheduled times; it cannot notify application-owned native transports
of a local transaction commit.

**Decision.** Apply D33/D35's bounded owned-buffer handoff and capability cache to ADO.NET
MySQL commits. Reuse native conditional InnoDB updates/deletes, `MySqlBatch` and `SELECT ROW_COUNT()`
for each fenced outcome. Keep UUID and timestamp parameter storage reusable, as in D48. Do not
implement a second packet protocol or replace native transport sends. The writer and worker's
explicit database, server, port and table prefix must agree; validate before the transaction.
Direct dispatch validates native autocommit at startup. Since later connections may have different
session settings, each dispatch claim, completion and send retry checks `@@SESSION.autocommit` and
reports a disabled session in the mutation result without another database round trip. Failure
recording commits the dead copy and live-row transition in an explicit transaction.
Direct claims use the client UTC timestamp at `DATETIME(6)` precision. Round the duration up
before formatting the expiry so the stored deadline is at least that duration from the claim timestamp.

**One commit per batch (#2281).** A claim or completion of more than one row runs in one native
transaction. Autocommit would make each row wait for its own durable commit, which dominated the
cost of a batch. One row still autocommits, because an explicit transaction adds two round trips.
The transaction uses `REPEATABLE READ`, MySQL's default, because MySQL rejects `READ COMMITTED`
writes under statement-based binary logging. Sent history keeps `READ COMMITTED` and already
rejects that logging mode at startup. A batch now holds its row locks until it commits. Direct
dispatch and recovery can therefore deadlock when both claim the same rows in a different order.
MySQL then rolls back one batch before its send, and recovery finds any rows that remain. Sorting
each batch by message ID would avoid this, but it would change the order in which a batch is sent.

**Consequences.** MySQL batching remains experimental upstream and does not promise one round
trip. A failed claim batch claims no rows, and no send begins without all outcomes being read. A
failed completion keeps every row of the batch, so all of its messages are sent again, which
at-least-once delivery allows. Completion failure never increments broker failure attempts. Queue
overflow, shutdown, expiry and post-send database errors leave durable work with the same at-least-once
boundary as D33. Ordered dispatch, inbox and recovery remain separate deliverables; no eventual
delivery guarantee is inferred from commit notification alone. See the
[MySQL reference](../website/docs/reference/mysql-store.md#commit-triggered-unordered-dispatch).

## D56. PostgreSQL CDC wakes existing unordered recovery

**Release status:** See [D81](#d81-post-v1-features-require-explicit-preview-opt-in) for the preview compatibility boundary.

**Status:** Accepted.

**Context.** Npgsql 10.0.3 already provides `LogicalReplicationConnection`, `pgoutput` decoding, persistent
slots and WAL feedback. Relayer already owns durable reads, fenced claims, native transport grouping and
completion in PostgreSQL recovery. Replicating payload buffers or building another send/checkpoint runtime
would duplicate those mechanisms. Logical replication commit events do not notify future due times or
claim expiry. The existing schema differs from Debezium's default column names.

**Decision.** Register an explicit optional native replication connection factory and pass native slot and
pgoutput options unchanged. Require non-streaming V1 committed transactions and an application-provisioned
persistent slot with INSERT-only, unfiltered outbox publications. Capture triggers bounded unordered
recovery through a fixed ID boundary, including an initial catch-up on each connection. PostgreSQL owns
slot exclusivity; existing row fencing arbitrates with direct dispatch and the maintenance sweeper without
acquiring its idle leadership lease. Feedback follows committed database mutations, never a cancelled or
failed database transaction. Native send failures remain durable and may be checkpointed; maintenance
handles retries, expired claims, due schedules and retention. Ordered rows remain with existing lane leases.

PostgreSQL can decode a commit before the inserted rows are visible to SQL on the primary. A successful scan
can therefore advance feedback while leaving an insert pending. Use the existing maintenance sweep to recover
these rows. Waiting for SQL visibility before feedback can deadlock when the writer waits for that same feedback.

Npgsql handles primary keepalives internally, and its receive position can advance ahead of the reader's
dispatch transactions. Offer opt-in checkpoints through PostgreSQL's `pg_logical_emit_message` with
native `messages: true`. Each transactional marker supplies a commit in the existing read loop. Keep
feedback on that loop so it advances only after earlier outbox dispatch completes. Leave supplied
`PgOutputReplicationOptions` unchanged, and use local commit for marker writes so they do not depend
on replication feedback. Validate slot usability from the native catalog at startup and before
reconnection because Npgsql's transient SQLSTATE classification includes invalidated slots. Round
reconnect and idle checkpoint intervals up to whole milliseconds before scheduling the .NET timers.

**Consequences.** CDC can dispatch new rows before the next maintenance poll through the existing unordered
recovery pipeline. A crash after broker acceptance can duplicate delivery.
The application provisions and monitors WAL retention and must use the writer's database for both
connections. Native transient failures reconnect; other runtime failures fault the worker and stop the
host under its default BackgroundService exception policy. Npgsql can report a connection that broke during
dispatch as a `NullReferenceException` or a disposed-object failure from the next stream read
([npgsql/npgsql#6700](https://github.com/npgsql/npgsql/issues/6700)). Treat only those stream read failures as
transient; the same exceptions from dispatch still fault the worker. Dispatch runs inline, so broker stalls delay
later capture and can grow retained WAL. Operations must monitor retention and repair permanent failures.
SQL Server CDC remains planned. Debezium can use explicit column mappings and connector-specific binary
header/payload handling, with a separate slot and one delivery owner; it does not inherit Relayer's lane,
scheduling or settlement protocol. See the [CDC reference](../website/docs/reference/postgres-cdc.md).

## D57. Google Pub/Sub uses prepared native API clients

**Context.** Google.Cloud.PubSub.V1 3.39.0 already provides PublisherClientImpl batching, ordering and
retry behavior, and SubscriberClientImpl streaming recovery, flow control, lease extension and callback
Ack/Nack settlement. Its public constructors accept prepared native API clients. The convenience builders
retain Google authentication/JSON and reflective gRPC transport selection that fail strict AOT publishing,
even with GrpcNetClientAdapter selected. This limitation is tracked in
[google-cloud-dotnet #13328](https://github.com/googleapis/google-cloud-dotnet/issues/13328).

**Decision.** Require caller-owned PublisherServiceApiClient and SubscriberServiceApiClient instances.
Pass native publisher/subscriber settings unchanged through their native Clone operations; create native
high-level runtimes through their public constructors. Expose API clients and topic publishers through a
keyed typed service and the native delivery feature. Applications own channel and authentication setup.
Do not wrap authentication, add another reconnect/flow-control engine, suppress AOT warnings or weaken D4.
The strict AOT smoke uses managed gRPC public constructors and generated JSON against the emulator;
production authentication paths need separate application validation.

The native subscriber intentionally faults on an initial streaming-write `IOException`, including a
replacement stream opened after an established connection drops (see
[google-cloud-dotnet #16088](https://github.com/googleapis/google-cloud-dotnet/issues/16088)). Preserve
that fatal lifecycle: applications recreate the host against the existing durable subscription instead
of adding an adapter retry engine. Outage conformance may explicitly recreate its DI application only
after recognizing the exact native subscriber failure caused by the injected TCP reset. Unrelated
shutdown errors remain failures, and every acknowledged message must still arrive on the same endpoint.

SubscriberClientImpl.StopAsync uses the cancellation token to signal a native hard stop. Its returned task
still waits for native shutdown, including handler cleanup. Bound the host's wait with Task.WaitAsync and
retain the shutdown task for disposal. Disposal joins that task and treats cancellation-only completion
as expected when the host deadline requested the hard stop.

If a later subscriber cannot start, the named transport requests native shutdown for every subscriber
started by that attempt and joins their shutdown before reporting the startup error. If rollback also
fails, report the startup and shutdown errors together.

Nack cannot change broker attributes, and native DeadLetterPolicy cannot supply on-demand dead-lettering
with Relayer error history. Keep these capabilities unavailable to the core durable failure policy. Reuse
the existing core retry and acknowledged dead-letter-copy path, with explicit destination topics. Native
Nack remains the SDK's unchanged response to callback failures. PublisherClient.PublishAsync has no
cancellation parameter: hold borrowed storage through completion, then observe cancellation. Never
simulate scheduling, transactions or settlement guarantees the broker does not provide.

The service limits attribute values to 1,024 UTF-8 bytes. Frame larger logical Relayer error histories
losslessly across reserved relayer.failure.history.part.N attributes with a relayer.failure.history.parts
count, and reconstruct only on an error-history lookup. This is Relayer metadata serialization, not a
second broker delivery mechanism. Check the native 100-attribute and key/value limits on failure copies;
if complete metadata cannot fit, fail without acknowledging or silently truncating the original.

**Consequences.** Native send batching and streaming concurrency remain native; declaration Concurrency
must equal the native maximum outstanding element count. Pub/Sub CloudEvents use the native ce- attribute
binding. Native callback replies queue acknowledgements after durable work; ack spans describe that
handoff, not confirmation of an acknowledgement RPC. Native-required strings and callback Tasks remain
visible in native comparisons; Relayer pools its own delivery and send state. See the
[transport guide](../website/docs/transports/google-pubsub.md) for lifecycle, capability and validation limits.

## D58. MySQL consumers share the ADO.NET outbox transaction

**Context.** MySqlConnector 2.6.2 already owns native begin/commit/rollback, cancellation and
rollback-on-disposal. D48's scoped outbox and command connection already enlist business commands
and buffered sends in one native transaction. The existing consumer transaction middleware seam
and settlement pipeline order durability and scope disposal before acknowledgement. PostgreSQL's
EF Core boundary (D36) provides the behavioral reference, but cannot run on a MySQL ADO.NET scope.

**Decision.** Add an explicit MySQL single-message consumer boundary using those existing pieces.
Deduplication remains opt-in. InnoDB's primary key on exact consumer bytes and network-order UUIDv7
identity serializes duplicates; native `INSERT IGNORE` reports an insert independently of
`CLIENT_FOUND_ROWS`. Strict UTF-8 consumer validation bounds inputs to the schema so truncation is
not an alternative successful result. Do not add an application lock, native retry loop or commit
verification mechanism. Native failures propagate to complete-attempt consumer failure handling;
redelivery of an unknown commit checks the same durable inbox key.

Expose the scoped outbox's current command transaction. Reject handler commit/rollback while the
consumer owns it, detect premature disposal, and use the existing buffered outbox flush for commit.
Request completion before commit so disposal cannot reject already durable work. Noncomplete
outcomes and exceptions dispose the transaction and roll back before normal failure handling.

**Consequences.** The integration supports ADO.NET/Dapper business writes on InnoDB and optional
unordered direct dispatch. Native implicit commits, DDL and nontransactional business tables remain
unsupported, as in D48. EF Core, saga persistence, ordered workers and inbox retention remain
separate work. Batch consumers were added by D131. Existing scoped enlistment/transaction allocations remain visible in comparisons;
no inbox buffers are allocated on the enqueue-only path, and the insert batch and its SQL are created only
when a transaction commits outgoing messages (#2235). See the
[MySQL guide](../website/docs/reference/mysql-store.md#atomic-consumer-inbox).

## D59. SQL Server consumers reuse the ADO.NET outbox transaction

**Status.** Accepted.

**Context.** #332 needs atomic inbox identity, handler business writes and outgoing rows. The existing
EF consumer is specific to Npgsql and cannot enlist SQL Server business writes. SqlClient 7.1.1's
[SqlTransaction](https://github.com/dotnet/SqlClient/blob/v7.1.1/src/Microsoft.Data.SqlClient/src/Microsoft/Data/SqlClient/SqlTransaction.cs)
already owns native commit, rollback and disposal, and D47 wraps it for ADO.NET/Dapper enlistment.
The inbox primary key supplies uniqueness, and its row lock makes a concurrent duplicate wait.
No distributed lock, pool or retry engine is needed.

**Decision.** An explicit outer `.SqlServer(consumer, connectionString, inbox: true)` boundary owns
the existing scoped outbox transaction. Expose its borrowed `CurrentTransaction` for business commands.
Insert the `(consumer, message_id)` inbox key before handling through a conditional insert.
A competing delivery waits for commit or rollback; a committed key skips the handler.
Consumer names are binary case-sensitive, bounded to 256 UTF-16 code units and reject
trailing spaces so SQL padding cannot alias accepted names. Inbox UUIDs use native `uniqueidentifier`
for equality; ordered outbox IDs retain D46's binary representation.

**Inbox locking (#2224).** Only the primary key coordinates deliveries, so different messages never wait for each other.
The first version checked for the key with `UPDLOCK, HOLDLOCK`. That locked the range up to the next
existing key, which is the whole table while it is empty.

- The check reads with `READCOMMITTEDLOCK`. It waits for an open delivery of the same message, sees its commit at
  every isolation level and takes no range lock, also under Serializable. `FORCESEEK` keeps it off other rows.
- Two deliveries that both find no row race to the insert. The loser waits for the winner. After a commit it gets error
  2627, which the batch catches and reports as a duplicate. The batch turns `XACT_ABORT` off, because that setting
  would doom the transaction on this error. Every other error is rethrown unchanged.

Alternatives rejected, measured on SQL Server 2022: an insert without the check, and a transaction-owned
`sp_getapplock`. Both coordinate correctly, but a transaction that only skips a committed duplicate then took about
7 ms instead of 1.4 ms on the test machine. `IGNORE_DUP_KEY` needs an index change on deployed tables.

Commit/rollback by handlers is rejected; premature disposal rolls back and fails the delivery. Ordinary
failure handling receives native failures after transaction disposal. Retry/dead-letter requests roll back;
otherwise request immutable completion before committing, as in D36. Count duplicates only after commit.

**Consequences.** The opt-in inbox supports ADO.NET/Dapper single-message consumers with the existing
SQL Server outbox registration, schema/options and direct dispatcher. EF Core (added by D103), sagas, batch consumers (added by D130),
provider retry strategies and inbox retention workers remain separate work. The connection string fixes
the database per pipeline; outbox options fix the schema/prefix at composition. A mismatching reloaded
scope fails before opening a transaction; restart the pipeline to select a new schema/prefix. D46's trimming/AOT restriction
continues to apply. See the [SQL Server guide](../website/docs/reference/sqlserver-store.md#atomic-consumer-inbox).

## D60. Bound catalog dispatch by native connection lifetimes

**Release status:** See [D81](#d81-post-v1-features-require-explicit-preview-opt-in) for the preview compatibility boundary.

**Context.** Npgsql 10.0.3 `PoolingDataSource` sets `MaxConnections` from that data source's
`MaxPoolSize`; returning a connection retains its connector in that pool. `NpgsqlDataSource`
`OpenConnectionAsync` and `CreateCommand` use native pooling/connection ownership. There is no
aggregate pool limit over independent application-owned sources. Relayer already has fenced direct
claims, transactional unordered recovery/retention and ordered membership/lane leases. Replacing
those with tenant-specific implementations would duplicate their durability and ordering semantics.

**Decision.** Add a PostgreSQL `ITenantSource` snapshot of authorized native data sources and explicit
store options, with one fixed-concurrency scheduler invoking those existing operations serially per
store. The scheduler's admission limit bounds all catalog connections, including leases and release.
Do not start hosted workers per tenant, mutate native configuration, build a pool, or wrap native
connections. Require application-owned native `Pooling=false` dispatcher sources so idle per-source
pools cannot accumulate physical connections beyond that limit. Writers may use separate native
pooled sources; existing fixed-store registrations retain their configuration and behavior.

**Consequences.** The physical bound applies to catalog dispatch, not business transactions or other
workers. Unpooled native connection setup is visible in the catalog benchmark; this opt-in feature
makes no throughput claim against pooled fixed-store dispatch. Applications that require pooled
dispatch can continue using fixed-store registrations with explicitly managed per-source budgets.
Catalog refreshes and turns are finite, bounded by cancellation deadlines. Round fractional milliseconds
up when programming .NET timers for catalog polling, tenant turns, lease release and shutdown.
Per-store reusable buffers and queues live only while cataloged; removing a store retires queues and releases fenced leases
under the same admission limit. Native expiry recovers interrupted release. Source ownership,
authorization, provisioning and immutable snapshot publication remain application responsibilities.

## D61. Aspire reuses native resource wiring and application telemetry

**Context.** Aspire 13.6 supplies Kafka and Service Bus resources, `WithReference`
connection injection, readiness probes and OTLP dashboard configuration. Relayer already
supplies native transport option builders, keyed health adapters, durable outbox stores
and its `Relayer` ActivitySource/Meter. The original package table proposed an
`Aspire.Hosting` dependency without an application-side connection contract.

**Decision.** Keep AppHost resource declaration on Aspire's native APIs. `Relayer.Aspire`
is an optional, transport-neutral application-side package: `AddRelayerInstrumentation`
subscribes the application's existing OpenTelemetry providers. Typed `UseAspireConnection`
methods live in each existing transport package and configure its named options from
`ConnectionStrings`. Applications therefore acquire only their chosen native clients;
`Relayer.Aspire` depends on core and OpenTelemetry hosting, with no transport or AppHost
orchestration dependencies. Native configuration callbacks stay reachable.
Health registration and HTTP readiness probes use existing APIs directly. Outbox resource
connections go to the existing database adapters; schema, transaction enlistment and workers
remain explicit. No native resource, exporter, client, health runtime or transaction is reimplemented.

**Consequences.** Configuration is captured during registration and connection changes
require restart. Applications choose sampling/exporters (including those from ServiceDefaults),
authentication and health policy. The sample uses native Kafka and Service Bus emulator resources;
other transports can use their existing configuration directly. See the
[Aspire guide](../website/docs/guides/aspire.md).

## D62. SQL Server maintenance reuses direct dispatch and native transaction locks

**Context.** D47/D49's durable SQL Server rows survive missed commit notifications and crashes.
SqlClient 7.1.1's [SqlDependency source](https://github.com/dotnet/SqlClient/blob/v7.1.1/src/Microsoft.Data.SqlClient/src/Microsoft/Data/SqlClient/SqlDependency.cs)
provides Service Broker query notifications, including process-wide listener state. Notifications do not
replace retry, scheduled-row recovery or bounded retention. We inspected that implementation and SQL Server's
[Service Broker facilities](https://learn.microsoft.com/en-us/sql/database-engine/configure-windows/sql-server-service-broker)
and [sp_getapplock](https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-getapplock-transact-sql).

**Decision.** Apply D38's bounded high-water traversal and separate durable idle leases to SQL Server.
Use native transaction-owned application locks with zero wait to arbitrate connected leadership, and hold
that transaction through dispatch and retention. Reuse the direct dispatcher, capability cache, native batches
and fenced mutations on that same connection, avoiding a second sender or waiting on a second pool slot.
Database clock expiry governs idle leadership. Acquisition and renewal round the persisted lease duration
up to a whole millisecond. Row fencing still arbitrates against direct dispatch.
No new notification or wake mechanism is introduced; Service Broker remains application-owned.

Transfer malformed header rows to a raw dead copy under a live fenced claim. Count recovery configuration
failures and native send failures; an atomic update/dead-copy/delete transaction dead-letters exhausted
unordered rows and parks exhausted ordered rows. Retention preserves dead copies of parked barriers.
Recovery and retention reuse the same SQL Server UTC cutoff calculation. A cutoff below the timestamp
range matches no rows. The [SQL Server maintenance guide](../website/docs/reference/sqlserver-store.md)
describes this behavior.
If application-owned repair makes a parked row pending again, the fenced failure mutation uses native
`OUTPUT INTO` and `MERGE` to refresh the retained dead snapshot by message ID on the next terminal
failure. The live row keeps its identity and sequence.
The maximum send-attempt setting must match all dispatchers for a store. Completion failures after native
success do not consume attempts. Future scheduled ISender registration remains separate; D64 adds ordered lane workers.

**Consequences.** Recovery is at least once; rollback after native acceptance replays the original identity.
A connected pass can delay its own cleanup, while another replica immediately skips its active leadership.
Explicit idempotent schema deployment creates missing dead and lease tables without implicit migrations.

## D63. MySQL ordered dispatch uses InnoDB lease rows and native identity

**Context.** MySqlConnector 2.6.2 supplies native transactions, cancellation and sequential
`MySqlBatch` commands. MySQL 8.4 supplies `AUTO_INCREMENT`, conditional updates and InnoDB row
locks. Event Scheduler runs SQL in the server; it cannot execute application transport sends
or track their completion.

**Decision.** Reuse D34's polling, membership, bounded admission and lease-row transaction lock
across native sends, using MySQL database time and conditional statements with explicit ownership
checks. Persist membership, lane and message-claim deadlines with the lease duration rounded up to a whole
microsecond. Native identity follows the existing batch flush's send order (D48). Core shares the
capability cache and sequence-header projection. No parallel notification engine is introduced.
When a MySQL writer selects a store by name, host startup checks its lane count against any
local ordered worker with the same name. New writer scopes also check the running worker's
count when resolving reloaded writer options.

**Consequences.** Live lanes are fenced across workers, including slow or cancelling sends.
Native statement-level auto-increment locking remains unchanged; no per-key writer lock is added.
The explicit upgrade preserves former UUID order for old rows and documents implicit DDL commits.
Exhausted rows park in place, preserving their sequence and key barrier. The parking transaction also
writes the dead copy, as in D34, so `IDeadLetterManager` lists ordered rows. Redrive and purge follow
D34 and D50. Unordered recovery and maintenance are provided by D65. Ordered polling
does not enable writer scheduling until registration can validate a matching scheduling worker.


## D64. SQL Server ordered dispatch reuses native locks and sequence ranges

**Status.** Accepted.

**Context.** #330 adds ordered dispatch to the existing SQL Server relational outbox. The pinned
[SqlClient 7.1.1 bulk-copy source](https://github.com/dotnet/SqlClient/blob/v7.1.1/src/Microsoft.Data.SqlClient/src/Microsoft/Data/SqlClient/SqlBulkCopy.cs)
provides native streaming and transaction enlistment, but its input order alone is not a database sequence
assignment contract. SQL Server supplies [native sequence range allocation](https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-sequence-get-range-transact-sql)
and conditional SQL updates with transaction/key-range locks. These cover the required primitives.
[Service Broker conversation-group locks](https://learn.microsoft.com/en-us/sql/database-engine/service-broker/conversation-group-locks)
serialize readers of Service Broker queues; they do not lease this existing relational outbox. Adopting those
queues would replace its persistence/write path. SqlClient's
[SqlDependency source](https://github.com/dotnet/SqlClient/blob/v7.1.1/src/Microsoft.Data.SqlClient/src/Microsoft/Data/SqlClient/SqlDependency.cs)
uses process-wide listener state and query notifications; this violates D17 and cannot supply due-time or
expired-lease recovery alone.

**Decision.** Apply D34's bounded sequential lane lifecycle using native conditional SQL and
`UPDLOCK, HOLDLOCK` on the lease key, retained through the send transaction. Database time controls
membership, ownership, schedules and fenced message mutations. Persist membership, lane and message-claim
deadlines with the lease duration rounded up to a whole millisecond. Do not create a second lock service,
notification runtime, or custom database retry mechanism. Fair membership and send deadlines follow the
existing PostgreSQL worker, and both providers reuse the bounded endpoint capability cache and insert-sequence
header projection. Poll only bounded assigned-lane heads; Service Broker/query notifications are not installed.

Use one native `sp_sequence_get_range` reservation immediately before an ordered `SqlBulkCopy` flush;
map the returned range to buffered send positions. Mixed batches retain their relative send order as well.
This uses the database's own sequence allocator instead of relying on bulk insertion order or sorting UUIDs.
Unordered-only bulk copies keep server-default sequence assignment. UUIDs remain message/claim identities.

Create the sequence with `CACHE 1000` (#2453). With `NO CACHE`, SQL Server flushes its log for every generated value,
so an unordered commit paid one flush per row. The cache belongs to the server, not to a session, so values keep
their allocation order across sessions. After a crash the sequence continues above the cached values: they become a
gap and are never issued again. The schema script also adds the cache to a sequence deployed without one.
Reserving a range for unordered commits too was rejected: `sp_sequence_get_range` needs `UPDATE` permission on the
sequence, which writers that insert through the column default do not need today, and it adds a round trip.

The explicit upgrade preserves legacy UUID order and resumes the native sequence above migrated rows.
Never restart it during ordinary operation; gaps and unordered concurrent writers are allowed under D50.

**Consequences.** Connected owners cannot knowingly overlap a lane, even if its lease expires during a
still-locked send transaction. Broken connections and uncertain native sends can still duplicate delivery;
no broker ordering or settlement is emulated. Exhausted ordered rows park in place with their original
sequence/error and a key-scoped barrier. The parking transaction also writes the dead copy, as in D34, so
`IDeadLetterManager` lists ordered rows. Redrive and purge follow D34 and D50; unordered recovery and
retention follow D62. Ordered membership uses a separate `ordered_leases` table so existing maintenance `leases` rows keep their native uniqueidentifier ownership schema. D46's SqlClient AOT/trimming
boundary remains explicit. Ordered flushes add one native range RPC per transaction; lane reads/claims
and header preparation have dedicated managed and real-database benchmark coverage.

## D65. MySQL maintenance uses native session admission and existing dispatch

**Context.** Durable MySQL rows outlive missed commit notifications and crashed senders. MySqlConnector
2.6.2 supplies native transactions, commands, batches and pooled connections, but no application
outbox recovery runtime. MySQL Event Scheduler executes SQL, not application transport sends.

**Decision.** Use separate database-time sweeper/cleanup leases, with zero-wait native `GET_LOCK`
session admission scoped to database/table prefix. Hold admission across one bounded pass and
explicitly release it before returning the pooled connection. Connected passes cannot overlap
after idle leadership expiry. The database-time row preserves idle leadership between passes;
the session lock is authoritative while a pass is connected. Release uses the native command timeout
and logs cleanup failures without replacing a pass error; the native client discards broken sessions.
Recovery uses the admission session and MySQL UTC time for scans, row claims, fenced dispatch
mutations and durable retry deadlines. Each maintenance pass checks session autocommit as part of
admission so retention only counts durable deletes. Leadership and row claims are separate.
Session loss and broker uncertainty retain the existing at-least-once boundary. Support one
writable primary.

Recover due unordered rows through D55's dispatcher and a fixed upper UUID boundary, revisiting
retries despite continuous inserts. Preserve ordered lanes and parked barriers. Quarantine malformed
rows using a raw dead copy under a live claim. InnoDB transactions atomically record failed attempts,
copy exhausted rows to dead storage, then delete unordered rows or park ordered rows. Failed
completion after broker acceptance never consumes attempts. Bound indexed dead/inbox retention
independently; preserve parked rows and their dead copies. Ordered decoding isolates malformed
rows through the existing lane failure/parking path, retaining the original sequence and raw payload.

Guard recovery and retention cutoffs with MySQL's `TIMESTAMPDIFF` and `CASE` before subtracting
the age. A cutoff below the supported `DATETIME(6)` range matches zero rows. Maintenance requires a
positive claim duration and rounds it up to a whole microsecond on the database clock. Direct dispatch
requires at least one microsecond so its `DATETIME(6)` claim expiry advances past the claim timestamp.
Registration caps both durations at 1,000,000 days to leave clock headroom for native SQL and .NET
expiry calculations.

**Consequences.** Maintenance is explicit, named, immutable configuration. Each pass needs one
connection. Concurrent passes can share a pool without holding one session while waiting for another.
No Event Scheduler privilege or server change is required. Native transports still own broker retry,
ordering and settlement. Deployment adds dead/lease tables without changing existing definitions. Registration alone does not advertise new writer scheduling capabilities.

## D66. Durable local work reuses outbox rows and native PostgreSQL transactions

**Release status:** See [D81](#d81-post-v1-features-require-explicit-preview-opt-in) for the preview compatibility boundary.

**Context.** #361 proposes process-local consumption of durable work without a broker round trip.
The existing PostgreSQL outbox already owns transactional enqueue, fenced row claims, ordered lane leases,
scheduling, recovery and poison-row parking. A local handler invoked from `ITransport.SendAsync` alone
cannot atomically commit its business work and the dispatcher's later deletion on another connection.

Native-first assessment: Npgsql [10.0.3 transaction source](https://github.com/npgsql/npgsql/blob/v10.0.3/src/Npgsql/NpgsqlTransaction.cs)
provides the active connection, commit, rollback and disposal. PostgreSQL 18
[notification source](https://github.com/postgres/postgres/blob/REL_18_0/src/backend/commands/async.c)
explicitly discards the notification queue at reboot; LISTEN/NOTIFY is a wake-up mechanism, not a durable
work queue. Native row locks, conditional DELETE and transactions already supply the storage primitives.
No database extension is required; introducing an extension-owned queue would add deployment requirements
and a second durable store alongside rows that already enlist in the business transaction.

**Decision.** Permit a narrow D1/D42 exception for the PostgreSQL local transport: reuse the outbox
as its durable queue, rather than emulating an existing broker's features. Do not build another table,
claim protocol, retry scheduler, ordering mechanism or dead-letter store. Reuse D50 lanes and the existing
poison transitions. Notifications may only accelerate discovery; durable rows remain authoritative.
Workers that can claim rows for a local transport must share its `NpgsqlDataSource` instance.
Startup rejects a separate pool before it can claim those rows when the configured host, port, database,
schema and table prefix match the local transport. Host aliases can compare as different hosts.

First expose `PostgreSqlOutboxStore.CompleteAsync(claim, transaction, cancellationToken)` for independently
useful application-owned workers. It executes the existing fenced deletion against the supplied native
transaction's database and this store's schema/prefix. Expiry uses `clock_timestamp()` at deletion, not a
caller timestamp or the start of a potentially long transaction. The caller commits or rolls back; false
means it must roll back all associated business work. No transaction is retained or rebound to the store.

**Consequences.** #458 supplies the primitive; #459 adds named local routes and consumers. Direct dispatch opens a native transaction; maintenance and ordered dispatch lend their existing transaction. The consume settlement callback carries row identity and claim token into fenced deletion and rolls back on a lost fence. Native savepoints isolate failed handler writes before the existing retry/poison transition; discard rolls back handler writes before completion. Atomic per-consumer admission bounds local concurrency. On hosted direct dispatch, a rejected unordered row stays unclaimed and the worker retains a bounded handoff until a receiver releases capacity. The same commit queue wakes its single reader, which retries through the existing claim path while other destinations can continue. The bound is QueueCapacity deferred rows per worker. Overflow, shutdown and rejected admission in other workers leave the original row for shared recovery. Npgsql notification waits listen for server messages and cannot report release of a Relayer handler slot, which is process-local. Local attempts drain on shutdown before worker cancellation. A local consumer may set `RedeliveryDelays` and `MaxAttempts` on `PostgreSqlLocalConsumerOptions` (#804): the same fenced poison transition takes that consumer's attempt limit and writes the next delay to `deliver_at`, so no second scheduler or retry table is introduced. A consumer may instead set `Completion = AtLeastOnce` (#837) for handlers that do not write through the delivery transaction: the claim commits in a short transaction, the handler runs with no lent transaction or connection, and a second short statement fenced by the same claim token deletes the row or records the same retry/poison transition. Hosted direct dispatch can overlap unordered attempts within the same admission limit when concurrency exceeds one. For such a consumer it reserves the free slots first, then claims that many rows in one statement and starts each separately (#2294), because one claim round trip per row capped the start rate below the configured concurrency. Rows claimed elsewhere give their slots back before any handler starts. Expiry and cancellation are checked again before each start, and a failed claim statement leaves the whole group to recovery. The transport still declares `MaxBatchSize = 1`, because Atomic completion and recovery run one row at a time. Recovery runs such rows after its pass commits and returns its connection, and an ordered lane commits its time-bound lease before the handler and renews it afterwards, so per-key order holds. Atomic stays the default.

PostgreSQL retry deadlines use microsecond-resolution intervals. At local consumer registration, convert
configured delays to Npgsql's native interval and round fractional microseconds up. Preserve the original
calendar-day component so precision rounding does not change how PostgreSQL applies days across
daylight-saving transitions. Both dispatch paths bind the same rounded schedule.

Native row locks serialize deletion with competing claims. Rollback restores both business work and the row;
a successful deletion remains provisional until commit. This permits atomic completion only for work in
that same transaction, not exactly-once external effects. Existing broker dispatch and settlement are unchanged.
Standalone local sends own their PostgreSQL transaction. Startup rejects `SendTransactionRequirement.Native`
for local routes. For application-owned transactions, enlist sends through the PostgreSQL outbox.


## D67. SQS visibility retries retain native receive semantics

**Status:** Accepted.

**Context.** AWSSDK.SQS exposes native ReceiveMessage, ChangeMessageVisibility, DeleteMessage and DeleteMessageBatch requests, not a consumer processor. The pinned 4.1.0 [client source](https://github.com/aws/aws-sdk-net/blob/5d82abcaca99382a303fbba588e68673dc2d0fa2/sdk/src/Services/SQS/Generated/AmazonSQSClient.g.cs) delegates batch deletion to the SDK request pipeline and requires checking individual outcomes even after HTTP success. Its [receive request](https://github.com/aws/aws-sdk-net/blob/fc1467e31596c357719f389b56100a5e7fcf8d73/sdk/src/Services/SQS/Generated/Model/ReceiveMessageRequest.g.cs) documents invisible FIFO groups; its [visibility request](https://github.com/aws/aws-sdk-net/blob/fc1467e31596c357719f389b56100a5e7fcf8d73/sdk/src/Services/SQS/Generated/Model/ChangeMessageVisibilityRequest.g.cs) cannot replace message attributes and cannot extend the original receive's twelve-hour ceiling. A replacement FIFO dispatcher, visibility renewal runtime or retry-history cache would duplicate native behavior or introduce non-durable state.

**Decision.** Thin bounded workers use the existing ReceivePipeline and FailurePipeline. FIFO queues retain one-message native long polls so SQS owns group ordering across workers and processes. Standard queues allow native `MaxNumberOfMessages` values 1–10 (default 1), without changing single-message handler registration or configured handler concurrency. For configured multi-message receives, each worker advances serially through handlers to their durable settlement boundary, retaining isolated borrowed deliveries and pipeline contexts until native `DeleteMessageBatch` returns. Only completed durable work enters that request. Each pipeline succeeds only for its own successful entry; per-entry errors, omitted outcomes and whole-request failures remain failures with native redelivery, without a parallel delete retry policy. Graceful stop drains the returned batch; aborted drain never processes or deletes its remaining messages. Native SDK retries remain unchanged. Bodies are encoded into retained pooled UTF-8 storage; headers remain lazy native strings. SQS owns group ordering and delivery attempts; the binding derives redeliveries from native receive count plus any count on a durable copy. Visibility changes preserve existing native attributes, so history includes previously persisted errors and the current delivery's in-process errors, not exceptions from earlier visibility deliveries. This qualifies the every-attempt history guarantee for this immutable native operation. Durable poison copies reuse the existing failure pipeline before native deletion; unsupported configured delays reuse IFailureScheduler. A scheduled replacement has its own SQS receive count, so startup requires native `maxReceiveCount` to exceed the longest consecutive run of native visibility retries in the composed policy. The adapter adds no parallel broker capability.

**Consequences.** Applications must configure visibility to cover durable work for the entire received batch, including serial handler work and deletion. Standard consumers reserve up to ten pipeline contexts per worker; native bodies and request entries are retained per worker, with pooled asynchronous settlement waits. Expiration retains native duplicate-delivery semantics. Remaining visibility is checked against monotonic time captured before the receive request; repeated visibility changes do not restart the deadline. The optional health companion uses read-only queue APIs and oldest active worker timestamps. No throughput/allocation budget is relaxed.

## D68. Offline CLI export loads an explicit application declaration factory

**Status:** Accepted.

**Context.** The topology JSON schema intentionally excludes native options. Infrastructure exporters already consume `ITopology` plus named native transport options. A second CLI declaration schema would duplicate those options and lose application configuration; discovering registrations by scanning assemblies would violate D4.

**Decision.** The existing managed `dotnet-relayer` tool accepts an explicit assembly path and fully qualified type with `public static IServiceProvider CreateTopologyServices()`. This trusted application factory returns declaration-only services. The tool resolves only `ITopology` and the existing infrastructure exporters, buffers the complete artifact, disposes services, then writes stdout. It never starts a host. The factory must not start consumers, construct broker clients or perform network I/O. Application and tool use matching Relayer versions; shared Relayer/native SDK and Microsoft.Extensions contracts bind to the tool, while application-only dependencies resolve from the application's build/publish output.

**Consequences.** Dynamic assembly loading and this single named-method lookup are confined to the managed CLI, which does not claim Native AOT/trimming compatibility. Core and transport libraries retain their AOT/trimming guarantees and unchanged per-message paths. Applications supply untrimmed managed declaration assemblies, including their dependency files; Native AOT applications share registration code with a separate managed declaration project. No assembly scanning, runtime code generation, broker discovery, provisioning implementation or alternative native configuration model is introduced. See the site's [CLI contract](https://relayer.tomlonghurst.dev/docs/guides/topology#command-line-export) for runnable declarations and commands.

## D69. Retryable handler failures get three in-process retries by default

**Context.** Empty failure options immediately dead-lettered every handler exception, including transient dependency failures. The existing `FailurePipeline` already provides jittered backoffs, fresh attempt scopes, buffered-send discard, cancellation and native durable failure handling. Native client retries operate at a different boundary: Dekaf 1.27.0's `KafkaConsumer.ConsumeAsync` yields records, Azure.Messaging.ServiceBus 7.21.0's `ServiceBusRetryPolicy.RunOperation` retries client operations, and RabbitMQ.Client 7.2.2's `AsyncDefaultBasicConsumer.HandleBasicDeliverAsync` is a delivery callback. They do not rerun Relayer's scoped handler pipeline. This change reuses the existing handler retry mechanism and leaves native receive, settlement and client retry policies unchanged; no parallel native retry implementation is added.

**Decision.** A new `FailureOptions`, including the policy constructed by default for each transport consumer, permits three additional in-process attempts at 100 ms, 500 ms and 1 s. Existing jitter shortens each delay by up to 20%. Durable redelivery remains opt-in. Permanent classification still bypasses retries. `FailureOptions.None` creates an explicit policy with empty retry and redelivery lists; setting `RetryDelays` to empty also disables in-process retries without losing custom dead-letter or redelivery settings. Configuring any retry sequence replaces the default, while configuring only redelivery retains it.

**Consequences.** A retryable delivery has at most four attempts before its configured durable redelivery or dead-letter path. Backoff adds up to 1.6 seconds to an exhausted delivery, within the same native lock/acknowledgement lifetime; applications must account for their handler duration and broker deadlines. Successful deliveries do no additional per-message work or allocation. The default arrays are owned by each options instance, avoiding mutable shared policy storage.


## D70. MySQL send failures retain durable retry eligibility

**Context.** #668 found that broker outages consumed MySQL outbox poison budgets, parking ordered
keys or dead-lettering unordered work. Native retries already run inside each send: Azure Service Bus
7.21.0's [AmqpSender](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpSender.cs)
uses `ServiceBusRetryPolicy.RunOperation`. Dekaf 1.27.0's Kafka-specific
[OutboxRelayService](https://github.com/thomhurst/Dekaf/blob/v1.27.0/src/Dekaf.Outbox/OutboxRelayService.cs)
has in-memory bucket backoff, not durable eligibility for Relayer's multi-transport MySQL rows.
MySqlConnector 3.0.0 supplies conditional updates and native transactions, not application send scheduling.
The existing `deliver_at` checks, fenced mutations, direct dispatcher and ordered head barrier already
provide the required durable mechanism; MySQL Event Scheduler cannot invoke application transports.

**Decision.** After a failed native send, reuse a fenced update to retain the row and persist exponential
backoff in `deliver_at` (1 second to 5 minutes), clearing its claim. Calculate the delay before incrementing
`attempts` because MySQL single-table UPDATE assignments are evaluated left to right; cap diagnostic
attempts at 30 to avoid overflow. No in-process send retry loop, extra table or broker scheduler is added.
Ask the registered `IFailureClassifier` about each failed send, through the code PostgreSQL uses (D73), now
`OutboxDispatchFailures` in the core package (#2405). `Retry` retains eligibility as above and never uses the poison budget.
`DeadLetter` runs the existing poison transition with a limit of one. `Discard` deletes the fenced row. It writes no sent
history, because a `sent` record says that the broker accepted the message. Without a registered classifier, or when
it fails, `DefaultFailureClassifier` decides. Originally every send exception was retried, because a failed batch did
not show which row was rejected; D78 now sends each unconfirmed row on its own, so each has its own error. Explicit store
failure calls and preparation failures retain their poison transitions. Success and completion uncertainty
retain their existing fenced behavior.

**Consequences.** Broker outages no longer poison durable work. Retry deadlines survive worker replacement;
a delayed ordered head blocks its lane until eligible, preserving order. Applications must add rules
for permanent rejections; without one, such a message is retried until an operator repairs it. The classifier runs while
the ordered lane transaction or the recovery session is held, so a slow one delays other messages. Preparation failures still count previous diagnostic attempts toward
the poison budget; repair can require resetting attempts. Success does no additional database work or
allocation. See the [MySQL reference](../website/docs/reference/mysql-store.md#recovery-poison-rows-and-retention).
## D71. SQL Server outbox send failures retain durable eligibility

**Status:** Accepted. Qualifies the failure policy in D62 and D64.

**Context.** Native clients own in-operation retries: for example
[ServiceBusRetryPolicy.RunOperation in 7.21.0](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Primitives/ServiceBusRetryPolicy.cs)
waits and retries before throwing after exhaustion. Dekaf 1.27.0's separate Kafka-specific
[OutboxRelayService](https://github.com/thomhurst/Dekaf/blob/v1.27.0/src/Dekaf.Outbox/OutboxRelayService.cs)
backs off failed bucket heads in memory. Neither persists eligibility for Relayer's multi-transport SQL
Server rows across worker replacement. Counting those send failures toward poison handling makes a
broker outage require manual recovery of otherwise healthy messages.

**Decision.** Reuse the existing fenced mutation and `deliver_at` column for one-second exponential
backoff capped at five minutes after an explicitly retryable native send fails. Retryable sends never enter the poison-budget
transition; their diagnostic attempt count saturates at 30. Preparation failures and explicit low-level
`RecordFailureAsync` calls retain poison handling.

Ask the registered `IFailureClassifier` about each failed send, through the `OutboxDispatchFailures` code that PostgreSQL
(D73) and MySQL (D70) use (#2409). `DeadLetter` runs the existing poison transition with a limit of one. `Discard` deletes
the fenced row and writes no sent history, because a `sent` record says that the broker accepted the message. Without a
registered classifier, or when it fails, `DefaultFailureClassifier` decides, so an outage is retried until it ends.
Originally the classifier was not used, because it needs a consume context, and unclassified sends used the poison
budget; D73 has since built that context for a failed send.

Each dispatcher keeps its optional `RetrySendFailure` predicate over the native exception, so existing configurations do
not change. When it is set, it replaces the classifier: true retries durably, and false or an exception uses the poison
budget. Configure the same policy across direct, maintenance and ordered workers. No broker exception types are guessed. Native
clients retain their in-operation retries; no extra in-process send loop or broker scheduler is added.

**Consequences.** Broker outages recover automatically after the durable deadline, including after
worker replacement. A permanent rejection without a classifier rule is now retried until an operator repairs it, instead of
being dead-lettered after `MaxDispatchAttempts`. The classifier runs while the ordered lane or recovery transaction is
held, so a slow one delays other messages. Ordered heads retain their existing due-time lane barrier. The schema and low-level
store contract remain unchanged; callers using `RecordFailureAsync` directly still own permanent-failure
classification. See [SQL Server recovery](https://relayer.tomlonghurst.dev/docs/reference/sqlserver-store#recovery-poison-rows-and-retention).


## D72. Handler registration belongs to the consumer

**Status:** Accepted. Supersedes D4's optional assembly-wide handler registration.

**Context.** Root builder registration added DI services and generated descriptors but did not select a consumer. Users could register a handler and still have no dispatch path. Consumer registration already performs both jobs through `IConsumerBuilder.AddHandler` and the shared registry.

**Decision.** Generate `Handler<THandler>()` only for `IConsumerBuilder`. Remove the root builder overload and `AddHandlersFromThisAssembly()`. Applications explicitly select each handler inside its consumer callback. RLY003 points to that call for handlers that only their own compilation can register; a public handler may be registered by a referencing host, so it is not reported. Source generation continues to discover contracts at compile time; it does not register discovered handlers automatically. Manual pipeline composers use descriptors registered by their consumer declaration.

**Consequences.** One application call selects dispatch and registers DI, preserving explicit topology, typed native options, AOT safety and existing handler lifetimes. Existing applications move builder-level registrations into consumer callbacks. Dispatch and native broker behavior are unchanged, with no additional steady-state work or allocation.

## D73. PostgreSQL retryable outbox sends retain durable eligibility

**Context.** Native sends already retry within their operation: Azure.Messaging.ServiceBus 7.21.0
[`ServiceBusRetryPolicy.RunOperation`](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Primitives/ServiceBusRetryPolicy.cs)
keeps its attempt count in memory and throws after exhaustion. Dekaf 1.27.0's
[`OutboxRelayService`](https://github.com/thomhurst/Dekaf/blob/v1.27.0/src/Dekaf.Outbox/OutboxRelayService.cs)
also backs off a failed head, but belongs to the separate Kafka-specific Dekaf.Outbox package and
tracks bucket backoff in memory. Neither can persist eligibility for Relayer's multi-transport
PostgreSQL rows across worker replacement. Existing dispatch used its poison budget for broker outages.

**Decision.** After a native send fails, reuse the fenced PostgreSQL mutation and `deliver_at`
column to persist exponential delays from one second to five minutes. Do not add native send
retry loops or replace broker retry policies. Retryable sends never enter the poison-budget
transition; their diagnostic attempt counter saturates at 30. Explicit permanent classifications
retain immediate poison handling, and discard deletes the fenced row without a dead copy. It writes no sent
history, because a `sent` record says that the broker accepted the message (#2406). A discarded local-handler failure still
records it, because the message reached its consumer. Preparation failures and explicit low-level
RecordFailureAsync retain their existing attempt budget. Ordered heads retain their existing
due-time lane barrier. No new schema or broker scheduling feature is introduced.

**Consequences.** PostgreSQL outages recover automatically without manual redrive. Native send
failures reuse the registered `IFailureClassifier` in a fresh DI scope, with the original row identity,
wire type, headers, attempt and tenant context. Local consume failures retain their existing classified
action. The PostgreSQL package does not reference native broker packages: applications can use native
signals such as Azure.Messaging.ServiceBus 7.21.0's
[`ServiceBusException.IsTransient`](https://github.com/Azure/azure-sdk-for-net/blob/4e4c19469fe598b9f28a73d065514106985e7560/sdk/servicebus/Azure.Messaging.ServiceBus/src/Primitives/ServiceBusException.cs),
verified from the pinned package's checksum-matched source. Unclassified native failures still use the
existing default classifier, so non-contract errors retry indefinitely until repaired or covered by a
permanent rule. A classifier that throws, cannot be created or returns an undefined action is logged and
the default classifier decides on the original send failure, so an application error cannot lose the
attempt or roll back earlier sends in an ordered batch. `MaxDispatchAttempts` still bounds local-handler `Retry` failures, including ordered poison barriers, unless the local consumer sets its own `MaxAttempts` (D66).
It does not bound native-send `Retry`; applications must configure native
permanent-error rules and monitor pending rows. A retrying ordered head blocks its key until recovery.

Existing native batch behavior was checked in ServiceBusSendTransport, KafkaProducerTransport,
SqsSendTransport and RabbitMqNativeTransport.Send. SQS exposes partial failures in its native response;
other native batches can reject before sending or partially send. `ITransport.SendBatchAsync` exposes
one exception rather than a portable per-row receipt. After failure, use each existing native `SendAsync`
once under its original live claim to isolate rows, and apply the same classifier per failed row. The
first single-send `Retry` ends isolation: remaining claims receive fenced durable backoff using that
error, without further native sends or classification. This bounds a full outage to one batch and one
single send, while `DeadLetter`/`Discard` decisions allow isolation to continue. This
is a bounded isolation pass, not a retry scheduler or replacement for native client retries. It may
duplicate a row that the batch already sent, as allowed by at-least-once delivery. Successful batches
are unchanged, and cancellation or known claim expiry stops isolation. No broker outcome is inferred
from an aggregate exception and no native client API is reimplemented.

Classifier contexts, scopes and the isolation pass exist only on failure; successful dispatch adds no
work or allocation. SQL Server and MySQL follow-ups are tracked independently under #646. The low-level
store mutation contract remains unchanged; callers using it directly own their failure classification.

Preparation failures retain the existing diagnostic attempt count, including previous retryable sends.
If routing becomes invalid after an extended outage, its first preparation failure can exhaust that
budget. Repair such configuration through the existing dead-letter redrive workflow.

## D74. Portable consumer failure declarations

**Decision.** `ConsumerBuilder.Failures(FailureOptions)` captures retry, redelivery and dead-letter settings in the core consumer definition. `Classify(IFailureClassifier)` overrides the optional global classifier for that consumer. Broker adapters and in-memory hosted consumers compose the existing `FailurePipeline`, retaining native settlement and capability validation. Native circuit options remain on adapters that implement pause/resume; no circuit executor is emulated. PostgreSQL local consumers retain their existing fenced outbox recovery policy and reject separate failure policies rather than ignoring them.

Delay options are bindable arrays. `FailureOptions` retains its convenience constructor and provides a real public parameterless constructor for `OptionsFactory<T>`. Its properties use public setters as a narrow exception to the init-only options convention: the .NET configuration binding source generator skips init-only properties when binding an existing instance through `AddOptions<FailureOptions>().Bind(section)`. This preserves standard Options-pattern binding and Native AOT support; policies are captured and composed at startup, and reload does not rebuild consumers. `CopyTimeout` uses null for its 30-second default so configuration binding preserves missing settings without accepting an explicit zero timeout. Null `RetryDelays` selects D69's default sequence at composition; empty disables it. This avoids the configuration binder appending configured entries to a pre-populated default array. In-memory native redelivery retains failure headers per queued message or per log-group receiver, preventing attempt/history resets without sharing mutable consumer state across groups.

In-memory consumers use only native redelivery for retries, including manual settlement requests. Scheduled-copy and outbox redelivery fallbacks are rejected when the requested delay exceeds `MaxRedeliveryDelay`: sending another message to the source would fan out to unrelated log groups and could wait for admission credit still owned by the current delivery. Native redelivery retains both the group and that credit. Dead-letter copies to a separate configured endpoint remain supported.

Unordered queues compute an absolute UTC deadline when they accept a redelivery disposition. The transport caps their advertised limit to the clock's remaining UTC range at construction and checks the live clock at settlement. Manual settlement keeps the validated deadline through callback exit. Ordered queues and logs use elapsed time for retained-head retries.

## D75. Failure diagnostics are bounded

**Status:** Accepted; supersedes D10's every-attempt diagnostic retention guarantee.

**Context.** Unbounded exception history can exceed native message/header limits and prevent durable poison settlement. The history is Relayer-owned metadata (D10); native clients cannot bound its application JSON for us. Existing native settlement, copy and Pub/Sub attribute splitting remain in use.

**Decision.** Retain at most eight attempts, preserving first and latest, with 2,048-character stacks and 1,024-character diagnostic fields/native dead-letter error descriptions. Limit generated JSON to 16 KiB using its actual UTF-8 byte length including escaping. Remove intermediate attempts before shortening text. Mark incomplete history with `Truncated`; preserve total attempt counts and first/last timestamps. Incoming malformed or larger-than-16-KiB history is replaced with truncated history before deserialization.

Copies budget against the destination's declared `MaxMessageBytes`, subtracting portable body, headers and ordering key. Native settlements budget body and failure headers against the source declaration, because the lazy header SPI cannot enumerate original properties. If even the first/latest summary cannot fit, omit only the history header and retain counters. Native overhead, hidden properties, native callbacks and attribute counts remain broker-enforced; application data is never removed to make room. Native send failure still prevents settlement.

**Consequences.** Full exception diagnostics belong in application logs/traces. All new work runs on failure/manual settlement paths; the successful receive and send paths are unchanged. See the site's [failure handling contract](../website/docs/guides/failure-handling.md).


## D76. EF transaction coordination is independent of the database provider

**Decision.** Keep EF transaction ownership, savepoints, buffer lifetime, inbox/settlement coordination
and execution-strategy replay in `Relayer.Outbox.EntityFrameworkCore`. Put PostgreSQL configuration,
commands, conflict classification and public registration/migration extensions in
`Relayer.Outbox.PostgreSql.EntityFrameworkCore`, which depends on the neutral package and
`Relayer.Outbox.PostgreSql`. The neutral package never references a native database client.

The PostgreSQL integration continues to use the existing Npgsql batch, dispatcher, SQL schema and
EF execution strategies/interceptors; the provider seam does not introduce a transaction or retry engine.
Other providers can supply their native operations without adding reverse dependencies to coordination.
D104 adds SQL Server saga persistence in its own package.
`Relayer.Sagas.EntityFrameworkCore` remains intentionally PostgreSQL-only: its state contract uses
PostgreSQL `xmin`, and its consumer composes the PostgreSQL inbox/outbox registration. It therefore
depends on `Relayer.Outbox.PostgreSql.EntityFrameworkCore`; making saga persistence portable is
separate work, not a consequence of making transaction coordination provider-neutral.
Unsupported providers fail at options configuration when known, otherwise at native EF options validation.
Tenant-selected contexts retain delivery-scope validation before opening a transaction.

**Pre-release compatibility.** PostgreSQL applications must replace their EF outbox package reference
with `Relayer.Outbox.PostgreSql.EntityFrameworkCore` and rebuild because registration types move
assemblies. Existing namespaces, option types and method call sites remain. D100 adds SQL Server
and D108 adds MySQL. The site's [support matrix](../website/docs/reference/outbox-stores.md#database-integration-support)
is the source of truth for available combinations.

## D77. Batch items report their own failures

**Status:** Accepted; supersedes D5's `BatchResult` representation of per-message failures.

**Context.** Index-keyed failure dictionaries can attribute an in-range index from a reordered or filtered collection to the wrong delivery. This is application handler association, not a native broker capability.

**Decision.** Delivered `BatchItem<TMessage>` values report failures with `Fail(exception)`. `BatchResult.Success` succeeds unmarked items and `BatchResult.Failure(exception)` fails every delivered item. Opaque item handles contain the original delivery index and a generation of the pooled dispatcher state. Default, manually constructed and expired handles reject failure marking, including while that state serves another invocation. Repeated marking replaces the item's exception; null exceptions are rejected. The index-keyed partial-failure API is removed.

**Consequences.** Item copies preserve delivery association through filtering and reordering without allocating a handle per message. The dispatcher writes into the existing attempt error storage. Deserialization failures, manual settlement precedence, durable settlement and ambiguous buffered sends retain the existing execution and native settlement paths (D11, D28); no native capability is duplicated. Items and contexts remain borrowed for the handler invocation only.

## D78. Isolate failed outbox batches using native single sends and confirmed receipts

**Status:** Accepted. Qualifies D70, D71 and D73's batch-failure handling; durable retry and poison policies remain unchanged. MySQL and SQL Server later gained per-row classification (D70, D71).

**Context.** #647 remains possible when a failed batch outcome is assigned to every row. Even D73's
stop after the first single-send `Retry` can indefinitely hold healthy neighbours behind an unclassified
permanent rejection. Native clients already provide all send mechanics: Service Bus 7.21.0
[`SendMessagesAsync`](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Sender/ServiceBusSender.cs)
is atomic per native batch; the adapter can split a supplied group. Dekaf 1.27.0
[`ProduceAllAsync`](https://github.com/thomhurst/Dekaf/blob/v1.27.0/src/Dekaf/Producer/KafkaProducer.cs)
returns metadata on success and throws on aggregate failure. RabbitMQ.Client 7.2.2
[`BasicPublishAsync`](https://github.com/rabbitmq/rabbitmq-dotnet-client/blob/v7.2.2/projects/RabbitMQ.Client/Impl/Channel.cs)
publishes individual messages; Relayer's batch drains those native calls. AWS SQS/SNS 4.1.0 provide
native `Successful` and `Failed` entry lists, already retained by Relayer's batch exceptions
([SQS source](https://github.com/aws/aws-sdk-net/blob/4.1.0.0/sdk/src/Services/SQS/Generated/Model/SendMessageBatchResponse.g.cs),
[SNS source](https://github.com/aws/aws-sdk-net/blob/4.1.0.0/sdk/src/Services/SimpleNotificationService/Generated/Model/PublishBatchResponse.g.cs)).

**Decision.** On failed unordered batches, PostgreSQL, SQL Server and MySQL direct/recovery dispatch
invoke existing native `SendAsync` at most once per unconfirmed row under its original live claim.
Continue after any individual failure; apply each provider's existing classification/backoff policy only
to that row. Cancellation or known claim expiry stops new native sends. Complete successes with the
existing fenced store mutation, never treating a completion error as a send failure. An error-only
`IBatchSendFailure` transport contract exposes confirmed successes without database providers taking
native broker dependencies; SQS/SNS implement it using native response IDs and already completed
chunks/groups. Confirmed successes are completed without another send. This is failure isolation,
not another native retry scheduler or an implementation of broker batching.

**Consequences.** A failed batch costs at most one batch plus `BatchSize` single calls, including an
outage, so one unclassified rejected row cannot repeatedly charge its neighbours. Unknown batch
acceptance can duplicate delivery under at-least-once semantics. Live token fencing protects each
outcome; expired or replaced claims remain recoverable. Successful batches perform the same sends
and completions and allocate no additional memory. Isolation changes only failure-path work.

## D79. Route builders carry only the message type

**Context.** All ten transport route option classes were empty. Their generic parameter added no native configuration or routing behavior, but propagated through every transport registration, route declaration and serializer extension.

**Decision.** Use `TransportBuilder<TTransportOptions, TConsumerOptions>`, `RouteBuilder<TMessage>` and `RouteDefinition<TMessage>`. Remove route `Options` and the empty route option classes. Retain portable `SendRouteOptions`, native transport/consumer configuration and typed ordering selectors unchanged. Add transport-specific route extensions when a concrete native setting needs them rather than reserving an empty options type. This refines D23 and D27; it changes declaration signatures only, with no steady-state pipeline changes.

## D80. RabbitMQ receive tracing is scoped to the consumed queue

**Context.** A topic binding can deliver arbitrary routing keys to one queue. Caching process and
settlement operations by exchange/routing key bounded retention to 256 entries but still allocated
and evicted on each distinct delivery, even without tracing. RabbitMQ.Client 7.2.2 owns dispatch,
subscriber transport instrumentation and native acknowledgement; Relayer's existing message binding
already enriches process and settlement spans with delivery metadata after sampling.

**Decision.** Compose one process/ack/nack operation set per declared consumer using its queue as the
destination. Keep routing keys as recorded-span attributes through the existing binding, rather than
span names or sampler inputs. Preserve native client instrumentation and settlement unchanged.

**Consequences.** Receive samplers see the queue, operation, system and configured server at creation,
not the delivery routing key. Send sampler inputs are unchanged. Wildcard traffic needs no tracing
lookup, lock, eviction or route-dependent allocation; state is fixed per consumer.

## D81. Post-v1 features require explicit preview opt-in

**Decision:** Keep all existing implementations in place. Sagas (including diagram tooling and EF Core persistence), PostgreSQL local transport, PostgreSQL change capture, and PostgreSQL tenant catalog dispatch are preview and outside the first stable release's compatibility promise. Their public API uses `ExperimentalAttribute` with IDs RLYEXP001 through RLYEXP004 respectively; callers explicitly suppress the relevant diagnostic to opt in. Stable PostgreSQL outbox and native scoped tenant selection remain stable.

Terraform and Bicep exporters stay in their transport packages and ship as stable. `Relayer.RabbitMQ.Streams` is not packable until #316 delivers send and receive; its source and tests remain in the repository.

This resolves the release scope of D20, D45, D56, D60 and D66 without removals, relocation or runtime behavior changes. Repository builds explicitly opt in to exercise preview implementations and samples. Consumer projects must make their own opt-in.

## D82. Several send routes fan out through the outbox

**Context.** D27 limited each message type to one route, so an application could not send one logical message to a broker topic and to another transport's queue without extra message types (#802). A native topic or exchange already fans out within one broker; across brokers, or to several queues, there is no native operation that covers every destination.

**Decision.**
- A message type can declare `Send<T>` for several destinations, on one transport or several. A repeated transport and destination fails startup validation, including RabbitMQ destinations that parse to the same exchange and routing key. There is no separate publish API (§3.4).
- A send to several routes enlists one outbox row per route, in declaration order, in the caller's transaction. All rows share the envelope message ID, time and parent context, so consumers deduplicate by message ID. Each route records its own send span, so its creation context is that route's span.
- Outbox rows need distinct keys. The first row's ID is the message ID, which keeps single-route rows and lookups unchanged; each later row gets its own UUIDv7 ID, which dead-letter and failure tooling reports for that row.
- A direct send to several routes cannot be atomic, so it fails before any send, including through a handler's send buffer. Use an outbox transaction.
- Composition requires a registered outbox executor for several logical routes. It rejects a native transaction requirement on any of those routes because fan-out can only enlist in the outbox transaction.
- Typed tombstones require one fixed route on a capable transport. They cannot be persisted in the outbox, so a typed tombstone for a message with several logical routes fails without sending to any destination.
- Ordering keys, capability checks, transaction requirements and the per-send configuration callback apply per route. Request and response types keep exactly one route, because the reply must match one native destination.

**Consequences.** Single-route sends keep their pooled path, with one extra virtual call and no allocation. A fan-out send pools its loop state and runs one operation per route. `OutboxRecord.Id` identifies the row; it equals the envelope message ID except on later fan-out rows.

**Alternatives rejected.**
- Best-effort direct fan-out: a partial failure leaves some destinations sent and others not, with no durable record of which.
- Several handlers per PostgreSQL local consumer: covers only local handlers, not broker destinations.

## D83. Route-level native callbacks apply on outbox dispatch

**Context.** Per-send native callbacks cannot be persisted, so outbox sends could not set native properties other than the default Service Bus `Subject` (#808). Stored rows carry the destination, body and headers, and every dispatch path ends in the transport's send.

**Decision.** A transport may offer a typed route extension, starting with `route.ServiceBus(static (outgoing, message) => ...)`, that stores one native callback on the route definition. The transport keeps the callbacks per destination and matches each send to its route by the route's CloudEvents type header, so direct sends, batches and outbox dispatch from every store apply it the same way. The callback receives the serialized `OutgoingMessage`, not the message object, which keeps dispatch serializer-free. It runs before a per-send callback and before envelope properties are written. A route callback needs the CloudEvents envelope; startup rejects it on a Raw route or on a route of another transport.

**Consequences.** Sends to a destination without route callbacks pay one array-length check. Matching scans the headers once and compares the type value without allocating. Messages forwarded to a destination with the same type, such as dead-letter copies, also get that route's callback.

## D84. A route can choose its destination per message

**Context.** Issue #801: each route had one fixed destination, and fan-out (D82) sends to every route, so an envelope type carrying many logical events, or destinations partitioned by a message field, needed one CLR type per destination.

**Decision.** `Send<TMessage>(destinations, selector)` declares a route with several destinations on one transport and a selector that returns one of them per message. Each destination becomes an ordinary route declaration, so capability validation, topology provisioning and exporters see every destination unchanged; together they count as one route, which can still take part in a fan-out ([D82](#d82-several-send-routes-fan-out-through-the-outbox)) alongside the message type's other routes. A destination declared both in a selector route and in another route fails startup validation like any repeated destination. At composition, the first declaration builds one send route per destination and a frozen ordinal lookup from the selected name. Routes without a selector pay one null check per send. A selected name outside the declared set fails the send. Selector routes do not carry replies (D27's reply-address match needs a fixed destination) or tombstones (a tombstone has no message to select from).

**Consequences.** The selected destination flows into `OutgoingMessage.Destination`, so outbox rows store it and dispatch is unchanged. Send tracing and capabilities stay per destination.

## D85. Applications start Service Bus consumers through a keyed control

**Context.** Service Bus processors started with the host, so a host that came up before its subscriptions existed logged `MessagingEntityNotFound` on every native retry. The only workaround removed Relayer's internal hosted-service registration (#820).

**Decision.**
- `ServiceBusTransportOptions.AutoStartConsumers` (default true) controls whether the host starts the native processors. The host composes and validates consumers either way.
- The core `IConsumerControl`, resolved as a keyed service with the transport name, starts and stops a transport's consumers while the host runs. Service Bus implements it with the native `StartProcessingAsync` and `StopProcessingAsync`, through the same drain as host shutdown. Both calls are idempotent. Keyed start in a Generic Host requires its `ApplicationStarted` signal, and start fails after host shutdown.
- The interface lives in the core so other transports can implement it without a second API; until they do, no keyed control is registered for them.
- Kafka implements it with `KafkaTransportOptions.AutoStartConsumers` (#864). Each start runs a new native consumer from the transport's Dekaf builder, and each stop closes it after the drain. A stopped `RunPartitionedAsync` discards records it fetched but did not process, so running the same native consumer again would skip them; a new group member resumes at the committed offset, and closing at stop hands the partitions to other members.
- Amazon SQS and RabbitMQ implement it through the same `AutoStartConsumers` option and a shared core hosted-service gate. RabbitMQ opens its connection and publisher channels with the host, so sending works while its consumers wait, and uses native `BasicConsumeAsync` and `BasicCancelAsync` for start and stop.

**Consequences.** No per-message cost. A deferred processor reports unavailable consumer health until it starts, the same as a stopped one.

**Alternatives rejected.**
- A per-consumer start gate delegate: it covers deferred start but not pause and resume, and it needs a background task the host does not observe.
- Downgrading `MessagingEntityNotFound` at startup: it hides a real misconfiguration and still burns native retries.

## D86. Service Bus implies entity declarations when topology is None

**Context.** Issue #853: a Service Bus consumer or send destination also needed a native declaration in transport options, even with `TopologyMode.None`, where nothing is validated or provisioned. Apps whose topology is owned elsewhere wrote placeholder declarations that could drift from their routes and consumers.

**Decision.** With `TopologyMode.None`, the transport implies each entity the routes and consumers name that the options do not declare: a consumer implies its queue, or its topic and subscription; `SessionProcessorOptions` implies `RequiresSession`; a send destination is a queue, or a topic when `TrustedSessionEntities` names it. Explicit declarations win and are still validated against consumers. Validate and Provision keep requiring declarations, because they need the native settings to check or create.

**Consequences.** Implied entities live in a copy of the options built at startup, so the caller's options and the infrastructure exporter see only explicit declarations. The exporter still fails on a route or consumer entity that is not declared, so it never emits incomplete infrastructure. Ordering by key still needs explicit trust (D16).
## D87. Generic code registers a handler with its message type

**Context.** Issue #852: the generated `Handler<THandler>()` ([D72](#d72-handler-registration-belongs-to-the-consumer)) is emitted per compilation and switches on the handler types that compilation names, so a shared helper whose handler is a type parameter cannot register it. The issue suggested a descriptor generated next to each handler and reached through a static abstract interface; that needs every handler to be `partial`, every helper to add the constraint, and an instance member on `IConsumerBuilder` to avoid ambiguity with the generated extension.

**Decision.** Core adds `Handler<THandler, TMessage>() where THandler : class, IHandler<TMessage>`. A generic helper already knows the message, which is all the generator would have discovered for a single contract, so a sealed generic `HandlerDescriptor<TMessage>` in core resolves the handler from DI and calls `HandleAsync` directly: no reflection, no runtime code generation, AOT-safe, and the same dispatch shape as generated descriptors. It registers one single-message contract. It rejects tombstone and saga handlers at registration. The saga base class implements an internal marker so core can detect saga handlers without taking a dependency on the saga package. Batch handlers also use the generated overload. The generated `Handler<THandler>()` stays the default because it registers every contract and saga state. RLY003 counts a type argument passed to any generic method whose type parameter is constrained to a handler contract, so helpers in referenced assemblies register their handler without a marker attribute.

**Consequences.** Library helpers compile and dispatch without generator support in their own compilation. Steady-state per-message work is unchanged. A non-registration API that constrains a type parameter to a handler contract also silences RLY003 for its argument.

## D88. Kafka provisioning waits for concurrent creations through read-only metadata

**Context.** Dekaf 1.29.0's `CreateTopicsAsync` owns retries and leader readiness for topics it creates. A concurrent creator can receive `TopicAlreadyExists` before the topic appears in a fresh client's metadata. The native `WaitForTopicLeadersAsync` is private, and the public admin API has no equivalent read-only wait. [Dekaf #4190](https://github.com/thomhurst/Dekaf/issues/4190) requests that capability; current upstream `main` has the same gap.

**Decision.** Provision uses native creation unchanged, then reads all-topic metadata until every declared topic is visible. While a topic is absent, reads are separated by 100 ms and bounded by native `TopicCreationOptions.TimeoutMs` plus host cancellation. At 0 ms the verification deadline is already expired, so Provision raises a timeout before creating a verification client. A fresh native admin client is needed for each read because `ListTopicsAsync` caches its initial metadata. No targeted metadata request, create retry, broker mutation or settings reconciliation is added by this wait. Once topics are visible, native metadata and `DescribeConfigsAsync` verify explicit declarations. Native failures propagate; only missing metadata is retried. This startup-only exception to D42 reuses the available native reads and must be replaced by the native wait when available.

**Consequences.** Concurrent application startup can verify the winning topic without a false missing-topic failure. Existing topics remain unchanged. No steady-state per-message work changes.

## D89. Registered outboxes require enlistment for automatic sends

**Context.** `SendAsync` previously sent directly when a registered outbox had no active transaction. A missing consumer database boundary or forgotten EF Core context selection could therefore publish a message before business data committed. The maintainer approved changing this pre-release default in [#885](https://github.com/thomhurst/Relayer/issues/885) on 2026-11-19.

**Decision.** When an `IOutboxEnlistment` is registered in the scope, `ISender.SendAsync` and `MessageContext.ReplyAsync` require its `IsActive` state before entering the send pipeline. An inactive outbox causes an actionable exception naming transaction activation and EF Core's `EnlistRelayerOutbox()`. The `SendAsync` diagnostic also names the explicit `SendWithoutOutboxAsync` alternative for ordinary sends. Active transactions and selected pending EF Core units of work enlist through the existing integration. Without an outbox registration, automatic sends remain direct. `SendViaOutboxAsync` still requires a registered, active outbox. `SendWithoutOutboxAsync` bypasses enlistment, subject to existing route requirements and handler-attempt buffering. No broker transaction or database transaction is created implicitly.

**Consequences.** Applications that relied on the inactive-outbox fallback must activate their business transaction or explicitly select direct sending. `SendRouteOptions.TransactionRequirement.None` does not restore the fallback; it leaves route-specific guarantees unspecified. The common path adds only constant-time checks and no allocations. Native send, transaction, settlement and outbox dispatch implementations are unchanged. See the [upgrade guide](https://relayer.tomlonghurst.dev/docs/migration/outbox-sends).

## D90. EF Core outbox selections own their sends

**Context.** A scoped sender follows the innermost EF Core selection. Code holding two context selections needs to express which database should commit each event.

**Decision.** When application code selects a context with `db.EnlistRelayerOutbox()`, use the returned handle's `EnqueueAsync` method. Each handle binds the existing send pipeline to its own context. Existing scoped senders keep their selection and explicit transaction semantics.

**Consequences.** Enqueue completion means the selected context has enlisted the send. Its transaction commits or rolls back the row. The extension now resides on `DbContextOutboxExtensions`. Already compiled applications reference the original declaring type and the `IDisposable` return signature. Keep that static method as a forwarding shim hidden from IntelliSense.

## D91. JetStream consumers reject dead-letter subjects they receive

**Context.** Issue #984 reported that a durable consumer could receive the confirmed dead-letter copy of its own failure. NATS.Client.JetStream 3.4.1 exposes the live consumer filters through `GetConsumerAsync` and stream membership through `ListStreamNamesAsync(subject)`. Its consumer name listing has no subject filter, and the matcher in NATS.Client.OpenTelemetry is private. [nats.net #1306](https://github.com/nats-io/nats.net/issues/1306) requests a public matcher.

**Decision.** Before starting native pulls, ask JetStream which streams capture the configured dead-letter subject, including for externally managed topology. If the consumer's own stream captures it, use `GetStreamAsync` to read the live input subject transform (#1118). Use the existing startup-only token comparison for its source and for `FilterSubject` and `FilterSubjects`. If an applicable transform has a literal destination, check that stored subject against the consumer filters. Reject startup when a filter permits the stored subject or when an applicable destination template prevents validation. JetStream owns evaluation of substitutions and mapping functions. An unfiltered consumer permits every stored subject in its stream.

**Consequences.** Filtered consumers can still use a dead-letter subject whose stored subject falls outside their filters. A subject captured by another stream remains usable. The read-only startup check requires the native stream names API and, for a subject captured by the consumer's stream, the stream info API. There is no steady-state per-message cost.

## D92. Dead-letter snapshots indicate when body bytes are unavailable

**Context.** Service Bus exposes AMQP Data as bytes. Its SDK exposes AMQP Value and Sequence through the native message. Reading the byte accessor for either layout prevented peek and filtered redrive (#1209).

**Decision.** Keep `DeadLetterMessage.Body` as owned byte memory. Use `HasByteBody` to indicate when a snapshot has no byte representation. Service Bus exposes the native message through `Features` ([D6](#d6-native-access-through-a-feature-collection)). The HTTP snapshot uses JSON null for unavailable body bytes and base64 for available bytes.

**Consequences.** One native delivery with a Value or Sequence body can be inspected and selected by ID. An empty Data body remains distinguishable from unavailable bytes. Redrive uses the SDK's received-message copy constructor for all layouts.

## D93. Generated JSON registrations apply to message roots

Refines [D8](#d8-systemtextjson-source-generation-by-default).

**Context.** The System.Text.Json generator exposes metadata for every discovered payload type. When a contracts library includes another library's message as a nested payload, its context could change the standalone message's wire format depending on registration order (#1125).

**Decision.** Generated registration lists its declared message roots. Serialization, deserialization, and AsyncAPI choose the last applicable context for a standalone message. Generated contexts apply to their listed roots. Explicit `UseJsonSerializer` contexts apply to every registered message type they cover. System.Text.Json still resolves nested payload metadata within the enclosing message's context.

**Consequences.** Adding a dependent contracts library preserves the standalone message's wire format. Earlier binaries still load through the original registration overload. Rebuild those libraries to apply root scoping. Context selection runs during setup and schema export.

## D94. Named in-memory clocks preserve binary compatibility

**Context.** A named Options callback configures an existing instance, so it cannot assign the init-only `InMemoryTransportOptions.TimeProvider` (#1436). Relayer 0.2.0 shipped the accessor with the `IsExternalInit` modifier. [Replacing `init` with `set`](https://github.com/dotnet/csharplang/blob/main/proposals/csharp-9.0/init.md#breaking-changes) would change its binary signature and require recompilation of callers that use object initializers.

**Decision.** Use `UseTimeProvider` inside the named `Configure` callback and retain the shipped init accessor. Both use the same assignment. The hosted transport and failure pipeline read the resulting clock during startup and use their existing `TimeProvider.System` fallback.

**Consequences.** Compiled callers can still use the initializer. Hosted tests can supply a clock per named transport through the existing Options callback. No scheduling, redelivery or retry logic changes.

## D95. Kafka validation reports invalid topic names without topic creation

**Context.** The all-topic metadata read cannot distinguish an invalid topic name from an absent valid name. In Dekaf 1.29.0, the standalone admin client's `DescribeTopicsAsync` by name allows Kafka to auto-create a missing topic. `CreateTopicsAsync` with `ValidateOnly` uses the CreateTopics API, which requires create permission. [Dekaf #4204](https://github.com/thomhurst/Dekaf/issues/4204) requests a read-only named describe option.

**Decision.** Keep `TopologyMode.Validate` on native all-topic metadata and config reads. When a declared topic is missing or invisible, use [Kafka's topic-name rules](https://github.com/apache/kafka/blob/4.0.2/clients/src/main/java/org/apache/kafka/common/internals/Topic.java) to direct the operator to fix malformed names. This narrow D42 exception applies to startup diagnostics. Use native named metadata when the standalone admin client can guarantee a read-only request.

**Consequences.** Validate needs topic metadata access and checks explicit settings with its existing config reads. It cannot create a missing topic. Provision uses native topic creation and Kafka's own validation. There is no per-message work.

## D96. JetStream validation reads consumer limits from the live stream

**Context.** JetStream uses `config.consumer_limits` from the parent stream when a consumer omits `MaxAckPending` or `InactiveThreshold`. NATS.Client.JetStream 3.4.1's `GetStreamAsync` drops that field when deserializing `StreamConfig`. [nats.net #1307](https://github.com/nats-io/nats.net/issues/1307) requests native support.

**Decision.** Under D42, use the native NATS connection's request API to read the two fields from the existing JetStream stream-info response, once per stream per validation call that needs them. Apply the limits to omitted consumer settings before running the existing topology comparison. Use `GetStreamAsync` for this read once the native model exposes the field. When server or account configuration can supply an omitted setting, accept effective consumer info values that JetStream can choose as defaults. For `MaxAckPending`, apply this fallback only when the consumer and stream both omit the setting.

**Consequences.** Validation honors the broker's stream limits for declared and externally managed streams and still reports drift in explicit consumer settings. Reading inherited limits requires permission to request stream info. Provision continues to use native create-only APIs. There is no per-message work.

## D97. Retries stop at the failure counter limit

**Context.** A delivery can reach the last representable attempt while the retry policy still permits more work. Incrementing again would overflow, and repeating the same number would make failure history inaccurate.

**Decision.** Limit D10 and D11 retries to representable attempts and redeliveries. Allow the final attempt to succeed. If a retry would overflow the attempt number or send a counter the next delivery cannot read, use the existing dead-letter path for that item. Preserve explicit discard and completion decisions.

**Consequences.** A retryable failure at the limit retains its final attempt number. Manual retries at the limit carry a dead-letter reason without an invented exception.

## D99. Kafka batch handlers take the batches Dekaf has ready

**Context.** Dekaf's `RunPartitionedBatchesAsync` hands a batch handler the records that are ready, up to `MaxHandlerBatchSize`. It has no maximum wait. Relayer's `Batch(maxSize, maxWait)` promises to wait up to `maxWait` for a fuller batch, and Relayer cannot add that wait, because Dekaf holds the next records until the handler returns.

**Decision.** Run `IBatchHandler<TMessage>` on `RunPartitionedBatchesAsync` and the core batch pipeline (D28), without a second batching loop.

- `TimeSpan.Zero` is now a valid batch wait and means "process what is ready". Kafka requires it and rejects any other wait at startup. The in-memory transport accepts it too, through the core receive executor, so a test can use the production declaration (#2246). The executor asks for the first delivery with `Timeout.InfiniteTimeSpan` and takes later ones only when they are ready. A native wait is requested in [Dekaf #5162](https://github.com/thomhurst/Dekaf/issues/5162); support positive waits by passing them through once it ships.
- The batch size sets the native `MaxHandlerBatchSize`. Dekaf lowers the size when its buffer cannot hold a full batch for each handler, so Relayer's defaults size the buffer to fit and startup rejects supplied options that do not.
- Dekaf marks a batch processed as a whole, so Relayer returns only after every record has a durable outcome. A failure that escapes the failure pipeline replays the whole batch.
- Exactly-once processing is supported, because the batch attempt's sends and failure copies already use the consumer's send redirect. A circuit breaker holds the batch and counts each message ([D127](#d127-the-kafka-circuit-holds-a-batch-and-retries-its-unfinished-records)).

**Consequences.** Key ordering stays the default, so a batch holds one key and topics with mostly unique keys get batches of one. Applications that want large batches choose the native partition ordering. A retried item runs after later items of its batch; handlers that need strict order also fail the later items with the same key.

**Alternative rejected.** Accepting a positive wait as an upper bound that Dekaf always meets early would start the consumer, but silently ignore the setting.

## D100. SQL Server EF Core reuses the SQL Server write path

**Context.** D76 separated EF Core transaction coordination from PostgreSQL. #2203 adds SQL Server. SqlClient supplies the transaction, `SqlBulkCopy` and dispatch primitives that D47 and D49 already use. EF Core's SQL Server provider supplies savepoints and the retrying execution strategy.

**Decision.** `Relayer.Outbox.SqlServer.EntityFrameworkCore` plugs SQL Server into the shared coordinator. It writes with D47's bulk copy on EF Core's native `SqlTransaction` and wakes the existing SQL Server workers after commit. It adds no writer, worker or retry engine.

SQL Server buffers use the core's `BufferedOutboxMessage`, as PostgreSQL does, so the coordinator and the dispatcher exchange the same rows without a copy. The provider configuration prepares its batch for a native transaction; the shared batch contract has no provider types.

Registration method names include `SqlServer` (`UseSqlServerOutbox`, `AddRelayerSqlServerOutbox`). An application can then reference both provider packages without ambiguous calls. `EnlistRelayerOutbox` and `HasRelayerOutbox` apply to every provider, so they move to the neutral package. Type forwards and hidden members keep compiled callers working.

Scheduled sends follow the PostgreSQL rule on every store (#2212). The outbox accepts `DeliverAt` only when the service provider also registers a due-row worker for the writer's server, database and tables: maintenance for unordered rows, or ordered dispatch with the writer's lane count. Otherwise the send fails at enqueue and the error names the registration. The existing workers deliver due rows, because SQL Server Agent and the MySQL Event Scheduler cannot call application transports. D46's trimming and Native AOT restriction applies.

**Consequences.** PostgreSQL call sites do not change. D103 adds the EF Core consumer inbox and D104 adds saga persistence. The writer and the dispatcher must use the same server and database; Relayer checks this before it writes the messages.

## D101. The RabbitMQ circuit cancels the consumer and probes with a prefetch of one

Applies [D10](#d10-relayer-owns-the-failure-pipeline) to RabbitMQ queues (#2194).

**Context.** RabbitMQ has no command that pauses a consumer. `basic.cancel` stops deliveries, but prefetched messages are already in the client, and a message returned with `basic.nack` before the cancel takes effect comes straight back. RabbitMQ.Client 7.3.0 has no failure-rate policy. Its `BasicCancelAsync` removes the consumer from the set that automatic recovery restores.

**Decision.** Reuse the core `ConsumerCircuit` and the native `BasicCancelAsync` and `BasicConsumeAsync` calls.

- One task per consumer owns every cancel and consume. Handlers, the break timer and `RecoverySucceededAsync` only signal it, so a cancel never waits for a handler.
- While the circuit is open, a retained or rejected delivery is returned only after the broker confirms the cancel.
- The probe subscription uses a prefetch of one. Closing the circuit replaces it with a subscription that has the configured prefetch. Otherwise each failed probe would return a full prefetch window, and a quorum queue counts every return towards its delivery limit.
- Only retryable failures count, as on Kafka. Classic queues have no delivery limit, so a permanent failure at the head of the queue would fail every probe.
- Startup rejects the circuit on a queue declared with `AutoDelete`, because the broker deletes that queue on cancel.

**Consequences.** Consumers without a circuit breaker keep one subscription. Closing the circuit costs one extra cancel and consume. On a quorum queue it can also cost one message a delivery attempt: the broker can assign a message to the probe subscription after the probe is acknowledged, then return it when the cancel takes effect. A resume that fails while the connection is open faults the consumer, as other native channel errors do.

**Alternative rejected.** Holding deliveries unacknowledged during the break, as the Kafka adapter does, hides them from other consumers of the queue and is bounded by the broker's consumer acknowledgement timeout.

## D102. The SQS circuit stops polling and returns messages at once

Applies [D10](#d10-relayer-owns-the-failure-pipeline) to SQS queues (#2204).

**Context.** SQS has no command that pauses a consumer, and AWSSDK.SQS has no failure-rate policy. A consumer pauses when it stops calling `ReceiveMessage`. Every receive counts toward the queue's `maxReceiveCount`, so a message that returns to the queue while another worker still waits in a long poll is received again and loses an attempt for nothing.

**Decision.** Reuse the core `ConsumerCircuit` as a gate in front of each worker's native `ReceiveMessage` call.

- Opening the circuit cancels pending long polls before the failed message returns. One shared token covers every poll until the circuit opens, so a poll allocates nothing.
- Failed and rejected messages return with a visibility timeout of zero, so healthy consumers of the same queue can take them.
- After the break, one worker polls with `MaxNumberOfMessages` set to one. A failed probe then uses one receive of one message.
- The circuit records an outcome before settlement. SQS deletes a received batch together after its last handler, so the successes of a batch would otherwise count after all of its failures.
- Only retryable failures count, as on Kafka. A redrive policy is optional, so a permanent failure at the head of a queue could fail every probe.

**Consequences.** A failed delete does not count as a circuit failure and does not reopen the circuit after a successful probe. SQS can hand a message to a poll that is being cancelled; the message reappears after its visibility timeout. Consumers without a circuit breaker make the same native calls as before.

**Alternative rejected.** Hiding returned messages until the break ends would avoid cancelling polls, but it also hides them from healthy consumers of the queue.

## D103. SQL Server EF Core consumers reuse the shared consumer transaction

**Context.** #2217 asks for the EF Core consumer inbox on SQL Server. D76 keeps transaction ownership, settlement and execution-strategy replay in the neutral package. D59 already has a SQL Server inbox insert. EF Core's `SqlServerRetryingExecutionStrategy` retries transient errors, but the application must tell it whether an attempt with a lost commit response was committed. PostgreSQL answers that with the row's transaction ID. SQL Server does not expose the transaction that wrote a row.

**Decision.** `SqlServerEntityFrameworkCore<TContext>` composes the shared consumer transaction. The name follows D100, so it does not conflict with the PostgreSQL method. The ADO.NET and EF Core consumers share one inbox insert.

- **Commit verification.** With a retrying strategy, the insert writes an explicit `processed_at`: the server time plus a random offset of up to 1.7 seconds in 100 ns steps. Verification looks for that exact value on a new connection. The offset keeps a competing delivery that reads the same clock tick from matching. Verification reads with `READCOMMITTEDLOCK`, so it waits for a commit that is still in progress.
- **Isolation.** The default is an explicit Read Committed, as in D59. SqlClient keeps the last isolation level on a pooled connection, so an unspecified level could inherit another consumer's level.
- **Conflict replay.** An explicit isolation level without a retrying strategy retries errors 1205 and 3960, with D51's budget. An application's retrying strategy stays authoritative.

**Alternatives rejected.** A new inbox column for an attempt ID needs a schema upgrade on deployed databases. `CURRENT_TRANSACTION_ID()` is not stored with the row, and reading the transaction log needs elevated permissions.

**Consequences.** The schema does not change. `processed_at` can be up to 1.7 seconds in the future, which does not affect retention.

## D104. Saga persistence has one package per EF Core provider

Extends [D43](#d43-saga-transitions-share-the-consumer-transaction-and-retain-completed-state) to SQL Server (#2228).

**Context.** `Relayer.Sagas.EntityFrameworkCore` references Npgsql, and its state class has a `uint` version for PostgreSQL's `xmin`. SQL Server's native token is an eight-byte `rowversion`, which EF Core already maps and checks. The class that loads and saves state has no PostgreSQL code. The PostgreSQL package is published, so its callers must keep compiling.

**Decision.** Keep the PostgreSQL package and add two:

- `Relayer.Sagas.EntityFrameworkCore.Relational` holds `EntityFrameworkCoreSaga` and the shared key and version checks. Applications get it through a provider package. The PostgreSQL package forwards the moved type, so compiled callers keep working.
- `Relayer.Sagas.SqlServer.EntityFrameworkCore` holds `SqlServerSagaData`, with a `byte[]` version, and `SqlServerSaga<TContext, TState>`. The names follow D100, so one application can use both providers. It composes D103's consumer transaction and requires the outbox, as PostgreSQL does.

`EntityFrameworkCoreSaga` now accepts any `SagaData` state. The registration methods still require the provider's state class, and startup rejects a version that the database does not generate. D111 makes an exception for MySQL.

**Alternatives rejected.** Making `Relayer.Sagas.EntityFrameworkCore` provider-neutral, as D76 did for the outbox, needs one fewer package but removes the PostgreSQL registration from a published package. One package for both providers makes every SQL Server application install Npgsql. A `ulong` version with a value converter avoids one small array per loaded state but hides the native type.

**Consequences.** D43's transaction, retry and retention rules apply unchanged. Startup checks the EF Core model, not the deployed table. Timeouts use the scheduled sends that D100 describes.

## D105. The NATS circuit drains the pull enumeration and probes with a pull of one

Applies [D10](#d10-relayer-owns-the-failure-pipeline) to NATS JetStream consumers (#2229).

**Context.** NATS.Net 3.4.1 has no failure-rate policy. Each worker runs one native `ConsumeAsync` enumeration. With `DrainOnCancel`, which Relayer requires, cancelling its token stops pulling, hands over the messages that the server already sent and then ends the enumeration. The durable consumer and the connection stay usable for another `ConsumeAsync` call. Relayer requires unlimited `MaxDeliver`, so returning a message does not use up a delivery limit.

**Decision.** Reuse the core `ConsumerCircuit` and the native `ConsumeAsync` and `NakAsync` calls.

- Opening the circuit cancels the current enumerations before the failed message returns. Closing it starts new ones.
- The failed message, and messages that the circuit rejects, return with a confirmed NAK without a delay, so healthy consumers of the same durable consumer can take them. The NAK carries no failure headers, because the circuit does not change the failure history.
- After the break, one worker enumerates with `MaxMsgs` set to one and stops after one message. A failed probe then returns one message.
- Only retryable failures count, as on Kafka. Without a delivery limit, a permanent failure at the head of the stream would fail every probe.
- A `ConsumeAsync` call that is cancelled or times out while the connection drops is made again. It waits for the native reconnect. Permanent native failures still fault the hosted consumer.

**Consequences.** Consumers without a circuit breaker make the same native calls as before. Messages return only after the cancelled pulls have ended ([D128](#d128-the-nats-circuit-ends-its-pulls-before-it-returns-a-message)). A worker whose handler is still running drains after that handler ends. The server keeps returned messages in memory only, so after a server restart `AckWait` controls their redelivery.

**Alternatives rejected.** The native `PauseConsumerAsync` pauses the durable consumer for every application instance, including healthy ones, and needs server 2.11 and API permissions. A NAK with the break duration as its delay also hides the message from healthy consumers.

## D106. PostgreSQL consumers reuse the ADO.NET outbox transaction and reject discarded commits

**Context.** #2222 asks for the ADO.NET/Dapper consumer inbox on PostgreSQL, which D58 and D59 provide for MySQL and SQL Server. D32 already has the scoped transaction and command connection, and the EF Core package has the inbox insert (D36).

PostgreSQL discards a transaction after any failed statement. `COMMIT` then performs a rollback and reports it only in its command tag. Npgsql 10.0.4 and 11.0.0 return normally from `CommitAsync`. A handler that catches a SQL exception and returns would therefore have its message settled without its work. The EF Core consumer had the same defect for raw SQL commands.

**Decision.** `PostgreSql(dataSource, consumer, inbox)` wraps the handler in the existing outbox transaction, with the ownership and settlement rules of D58.

- **One insert.** `PostgreSqlInbox` in the ADO.NET package holds the insert and the commit verification for both PostgreSQL packages.
- **Discarded commits.** Both consumers call Npgsql's `SaveAsync` after the handler. PostgreSQL rejects `SAVEPOINT` in a discarded transaction with `25P02`, so the delivery fails and follows the failure policy. Npgsql sends the savepoint together with `COMMIT`, so it adds no round trip. The ADO.NET consumer skips it when it writes outgoing messages, because that insert fails in the same way.
- **Tenants.** The schema and prefix come from the outbox options of the delivery scope. With tenancy, composition checks only that the outbox is registered, because a tenant exists only during a delivery.

**Allocations (#2235).** A delivery used to build the outgoing insert command and its SQL even when the handler sent nothing. That was about 5 KB of the 6 KB that Relayer added to each message. A singleton now keeps the SQL and a bounded pool of these commands. A scope rents a command only to commit outgoing messages, and returns it only after a successful insert. About 0.9 KB per message remains:

- **Options.** `IOptionsSnapshot` creates its cache and the options for every scope. Keep it, because applications select a tenant's store with a scoped registration and new scopes read reloaded settings.
- **Scope.** Dependency injection tracks the scoped services of a delivery.
- **Transaction objects.** The outbox, its transaction and its command connection stay new for every delivery. A handler can keep a reference to them. A pooled object cannot tell an old reference from the current one, so an old handler could write into another delivery's transaction. The buffered messages belong to the outbox for the same reason.

**Alternatives rejected.** A query before every commit adds a round trip. Tracking failed commands in the connection wrapper misses errors raised while reading results, and cannot tell when a handler has recovered with its own savepoint.

**Consequences.** Conflicts and unknown commit outcomes go to the failure policy, as in D58. A caller that begins and commits its own outbox transaction keeps Npgsql's commit behavior. Sagas are not supported. Batch consumers were added by [D122](#d122-a-batch-handler-call-can-run-in-one-postgresql-transaction-with-its-inbox-records). See the [PostgreSQL guide](../website/docs/reference/postgres-outbox.md#atomic-consumer-inbox).

## D107. The Pub/Sub circuit stops the subscriber and probes with a new one

Applies [D10](#d10-relayer-owns-the-failure-pipeline) to Google Pub/Sub subscriptions (#2233).

**Context.** `SubscriberClient` in Google.Cloud.PubSub.V1 3.40.0 has no pause, no failure-rate policy and no way to change its flow control while it runs. `StopAsync` is final: a stopped client cannot start again, and only the first call is observed. With `NackImmediately` it cancels running handlers and returns their messages. With `WaitForProcessing` it stops pulling, lets running handlers finish and still calls the handler for messages that the client already holds. A subscription with a native dead-letter policy counts each returned message as a delivery attempt.

**Decision.** Reuse the core `ConsumerCircuit`. Stop the native subscriber with `WaitForProcessing` and start a new one after the break, over the same API client.

- The stop begins before the failed message returns. A subscriber that still pulls could receive it again at once and use another attempt.
- After the circuit opens, messages that the stopping subscriber holds return without running a handler, even when the break has already ended. Otherwise one could test recovery ahead of a returned message with the same ordering key.
- A new subscriber starts only after the old one has finished its handlers and sent its replies, so one key never has messages in two subscribers of the same consumer.
- The probe subscriber sets `MaxOutstandingElementCount` to one and turns off `UseLegacyFlowControl`, so the service sends it one message. Success replaces it with a subscriber that has the configured settings. A consumer that already takes one message at a time keeps the probe's subscriber.
- The pause passes its own stop timeout. The client's default is `MaxTotalAckExtension`, and a value of 30 seconds or less cancels running handlers at once. A host stop passes the same timeout, with or without a circuit breaker, so only the host's stop deadline cancels handlers (#2241). A host stop during the pause still applies that deadline.
- Only retryable failures count, as on Kafka. A subscription has no delivery limit by default, so a permanent failure could fail every probe.

**Consequences.** Opening the circuit returns at most the messages that the client holds, which the service limits to the consumer's concurrency. Each failed probe returns one. A handler that outlasts the break delays recovery. Pub/Sub can send a message just as the stream closes; it is delivered again after the acknowledgement deadline. A subscriber that fails permanently after the break faults the consumer, as at any other time. Consumers without a circuit breaker make the same native calls as before, except for the stop timeout above.

**Alternative rejected.** Holding callbacks during the break would keep the native subscriber and return nothing. The client would extend those leases until `MaxTotalAckExtension`, which hides the messages from healthy consumers, and a message held for a key would have to wait for an earlier one that was already returned.

## D108. MySQL EF Core accepts any provider that uses MySqlConnector

**Context.** #2234 adds MySQL to the shared EF Core coordinator. MySQL has no EF Core provider from Microsoft, and the MySQL outbox already uses MySqlConnector 3. In December 2026 the choices are:

- `Pomelo.EntityFrameworkCore.MySql` uses MySqlConnector, but its latest release supports only EF Core 9.
- `Microting.EntityFrameworkCore.MySql` is a maintained fork of Pomelo. Version 10 supports EF Core 10 and version 11 supports EF Core 11.
- `MySql.EntityFrameworkCore` uses Oracle's MySql.Data driver, whose transactions the MySQL outbox cannot use.

**Decision.** `Relayer.Outbox.MySql.EntityFrameworkCore` depends on EF Core's relational package and MySqlConnector, not on a provider. The application installs the provider. Relayer checks that the context's connection is a `MySqlConnection`, not the provider's name, so another provider that uses MySqlConnector works without a Relayer release. Tests run with the Microting provider, which is the only one that supports both target frameworks with MySqlConnector.

The package follows D100. It writes with the MySQL outbox's existing `MySqlBatch` on EF Core's native `MySqlTransaction`, wakes the existing MySQL workers after commit and adds no writer, worker or retry engine. Method names include `MySql`. `UseMySqlOutbox` takes a `MySqlDataSource`, as the MySQL worker registrations do.

`EntityFrameworkCoreOutboxOptions.Schema` is rejected, because a MySQL schema is a database and the connection selects it.

**Alternative rejected.** A dependency on the Microting provider would permit the driver check at configuration, but would tie every application and Relayer release to one fork.

**Consequences.** When the context has a connection string, the driver is known only after the provider creates the connection. A wrong driver therefore fails when the context first enlists, saves or begins a transaction, not when its options are built. D109 adds the EF Core consumer inbox and D111 adds saga persistence.

## D109. MySQL EF Core consumers reuse the shared consumer transaction

Extends [D103](#d103-sql-server-ef-core-consumers-reuse-the-shared-consumer-transaction) to MySQL (#2243).

**Context.** The neutral package owns the consumer transaction, settlement and execution-strategy replay (D76). The MySQL outbox already has an inbox table and an `INSERT IGNORE` statement that waits for a competing delivery. As on SQL Server, the retrying strategy needs to know whether an attempt with a lost commit response was committed. MySQL does not store the writing transaction with a row, and it has no `RETURNING` clause.

**Decision.** `MySqlEntityFrameworkCore<TContext>` composes the shared consumer transaction. The ADO.NET and EF Core consumers share the insert statement and the consumer name rules.

- **Driver check.** Startup checks the context's connection type, as D108 does, not the provider's name.
- **Commit verification.** With a retrying strategy, the insert writes an explicit `processed_at`: the server time plus a random offset of up to 16 seconds in microsecond steps. The same command reads the value back. Verification looks for that exact value on a new connection. Both reads use `FOR SHARE`: the first does not start the handler's snapshot early, and the second waits for a commit that is still in progress.
- **Isolation.** The default is InnoDB's Repeatable Read. MySqlConnector sets the level for every transaction, so a pooled connection does not keep another consumer's level.
- **Conflict replay.** An explicit isolation level without a retrying strategy retries error 1213, with D51's budget. An application's retrying strategy stays authoritative.

**Alternatives rejected.** A new inbox column for an attempt ID needs a schema upgrade on deployed databases. A default of Read Committed does not avoid the gap lock described below.

**Consequences.** The schema does not change. When a delivery rolls back while a duplicate waits, InnoDB gives the duplicate a gap lock, at Read Committed as well as at Repeatable Read. Inserts of neighbouring inbox rows then wait until that duplicate's handler ends, and several waiting duplicates can deadlock. The ADO.NET consumer has the same behavior. Deliveries of different messages do not wait for each other otherwise.

## D110. MySQL consumers and outbox writes require a live transaction

Applies the rule of [D106](#d106-postgresql-consumers-reuse-the-adonet-outbox-transaction-and-reject-discarded-commits) to MySQL (#2253).

**Context.** InnoDB rolls back the complete transaction on a deadlock. Code can catch error 1213 and continue. Later statements then commit on their own, and `COMMIT` succeeds with nothing to commit. Relayer stored the outgoing messages of such a unit without its business work or inbox row, and acknowledged the delivery.

MySqlConnector 3.0.0 has no public transaction state. It discards the server's in-transaction flag ([mysql-net/MySqlConnector#472](https://github.com/mysql-net/MySqlConnector/issues/472)), and a MySQL error response does not carry that flag. `CommitAsync` sends a fixed `commit`, so nothing can travel with it.

**Decision.** The outbox insert batch starts with `SAVEPOINT relayer_commit; RELEASE SAVEPOINT relayer_commit`. Outside a transaction MySQL ignores `SAVEPOINT` and rejects `RELEASE` with error 1305. The server then skips the rest of the batch, and Relayer reports that the unit must be retried. The ADO.NET and EF Core packages share this batch, so the check covers both consumers and transactions that the application begins.

A consumer whose handler sent no messages through the outbox sends the same two statements in one command of their own before the commit. The maintainer accepted this round trip in #2253, so that deliveries are correct by default, as on PostgreSQL. It applies to single messages, batches and sagas. A duplicate that skips the handler is not checked.

**Cost.** A transaction that stores messages needs no additional round trip. It sends two short statements in the existing batch, and each scope that sends allocates one command object. A consumer transaction without messages needs one more round trip per message, or per batch on a batch consumer. In a local measurement against MySQL 8.4 it took a median of 0.35 ms, and network latency adds to that. Its commands are pooled.

**Alternatives rejected.** An option for the consumer check would go unnoticed until work is lost. MySqlConnector's `SaveAsync` and `ReleaseAsync` need one round trip each. A savepoint at the start of the transaction needs its own round trip when the inbox is off. Tracking failed commands misses errors raised while reading results, and commands that do not pass through Relayer.

**Consequences.** A handler that commits implicitly, for example with DDL, now fails its delivery also when it sends no messages. A transaction that the application begins itself and commits without messages still has the defect, except after a failed `SaveChanges` on a context with the outbox. The check cannot detect a deadlock in a session with `autocommit=0`, because MySQL then starts a new transaction implicitly.

## D111. MySQL sagas use an integer version that the save increases

Extends [D104](#d104-saga-persistence-has-one-package-per-ef-core-provider) to MySQL (#2256).

**Context.** D104 requires a version that the database generates. MySQL has no equivalent of PostgreSQL's `xmin` or SQL Server's `rowversion`. The nearest is a timestamp column with `ON UPDATE CURRENT_TIMESTAMP(6)`. Two updates in the same microsecond, or a clock that moves back, can repeat a value. The second update then overwrites the first without an error. The EF Core outbox (D108) and consumer transaction (D109) for MySQL already exist.

**Decision.** `Relayer.Sagas.MySql.EntityFrameworkCore` holds `MySqlSagaData`, with a `long` version, and `MySqlSaga<TContext, TState>`. It composes D109's consumer transaction and requires the outbox, as the other providers do.

- **Version.** The version is an ordinary EF Core concurrency token. `EntityFrameworkCoreSaga` increases it by one when it saves loaded state, also when the handler only sends messages. EF Core checks the loaded value in the `UPDATE`. New state starts at zero, and the primary key detects concurrent creation.
- **Startup check.** The version must be a concurrency token that the database does not generate on update, because EF Core does not write a generated value. A column default is accepted.
- **Provider.** The package does not depend on an EF Core provider. The driver check of D108 applies.

**Alternatives rejected.** A `BEFORE UPDATE` trigger generates a version, but every application must deploy it, and MySQL cannot return the new value from the `UPDATE`. A `SaveChanges` interceptor also covers updates outside sagas, but changes how the application's context saves. A locking read (`FOR UPDATE`) needs the application to write it in each query and makes messages wait for complete handlers.

**Consequences.** An update outside a saga, such as a manual SQL correction, must increase the version itself. Otherwise a concurrent saga does not detect it. D43's transaction, retry and retention rules apply unchanged. PostgreSQL and SQL Server sagas issue the same statements as before, at the cost of one type check per saved transition. A transition that catches a deadlock fails its delivery, as D110 describes.

## D112. RabbitMQ dead-letter management holds one unacknowledged batch

Implements `IDeadLetterManager` for RabbitMQ (#2261).

**Context.** AMQP 0-9-1 can only read a queue by taking its messages. RabbitMQ.Client 7.3.0 provides `BasicGetAsync`, `BasicAckAsync`, `BasicNackAsync`, `QueuePurgeAsync` and confirmed publishing, but nothing that peeks or moves selected messages. The broker's shovel plugin moves a whole queue and is not part of the client.

**Decision.** Each operation gets at most the requested number of messages without automatic acknowledgement, on its own channel of the transport's connection. It settles what it handled and returns the rest.

- **Peek.** Peek returns every message. There is no position to continue from, so it returns no cursor and rejects one.
- **Return.** Messages are returned with an explicit `basic.nack`. Closing the channel returns them too, but RabbitMQ 4.3 and later count only that toward a quorum queue's delivery limit. The client ignores the AMQP shorthand of delivery tag 0 when automatic recovery is on, so the nack names the highest unsettled tag.
- **Redrive.** The complete batch is received before the first publish, so a message that fails again at once is not examined twice. A separate channel publishes with the transport's confirmed channel options, because a failed publish can close its channel.
- **Headers.** Redrive removes `CC` and `BCC`. The broker confirms a message when any of its queues exists, so a kept `CC` header could confirm a message that never reached a deleted source queue. It also removes the broker's delivery counts.
- **Recovery.** A recovered channel ignores acknowledgements for old deliveries without an error. The operation fails when its channel closes, instead of publishing the rest of the batch as duplicates.
- **Purge.** `QueuePurgeAsync` empties the whole queue, but the contract promises a bounded batch. Purge gets and acknowledges messages.
- **Sources.** A source is a queue. The default exchange names it in the routing key. For a named exchange, only a declared binding with the same exchange and routing key does. Other endpoints are not listed, and the error for an unknown source says how to configure them. As on Kafka, two source queues cannot share a dead-letter queue.

**Consequences.** A peek hides messages from other consumers for a moment and sets their `Redelivered` flag. Before RabbitMQ 4.3 it counts toward a quorum queue's delivery limit, after which the broker deletes the message. Relayer cannot read the limit through AMQP, so the guide tells users to turn it off for dead-letter queues. Normal message handling does not change.

## D113. SQS batch handlers take the messages of one native receive

Extends [D67](#d67-sqs-visibility-retries-retain-native-receive-semantics) to `IBatchHandler<TMessage>` (#2257).

**Context.** `ReceiveMessage` returns up to ten messages, and `DeleteMessageBatch` deletes up to ten with a result for each entry. `WaitTimeSeconds` ends when the first message is available, so SQS has no wait for a fuller batch. AWSSDK.SQS 4 supplies the requests, not a consumer.

**Decision.** Pass the messages of one native receive to the core batch pipeline (D28), without a second batching loop.

- `Batch(maxSize, TimeSpan.Zero)` sets `MaxNumberOfMessages`. Startup rejects sizes above ten, a different native value and any other wait, as Kafka does (D99).
- FIFO queues are rejected. They receive one message at a time, so that SQS keeps the order of each group (D67).
- A circuit breaker counts each message of a batch ([D121](#d121-the-sqs-circuit-counts-each-message-of-a-batch)).
- The pipeline settles a batch in order after every message has a durable outcome. Completed messages wait for the last settlement, which sends one `DeleteMessageBatch` inside the process span. A visibility change that fails does not stop that delete. Each error names its own message, because the pipeline attributes a settlement error to the message that it settled last.

**Consequences.** The visibility timeout must cover the whole batch. A failure that escapes the failure pipeline, such as a dead-letter copy that cannot be written, returns the whole batch. Single-message consumers keep the D67 path.

**Alternative rejected.** `BatchReceiveExecutor` could fill a batch from several receives to honor a positive wait. The visibility timeout of the first messages would then run while later receives wait.

## D114. SQS dead-letter management hides one bounded batch

Implements `IDeadLetterManager` for Amazon SQS (#2262).

**Context.** SQS can only read a queue by receiving its messages, which hides them for the visibility timeout. AWSSDK.SQS 4 provides `ReceiveMessage`, `SendMessage`, `DeleteMessage`, `ChangeMessageVisibility`, `PurgeQueue` and `StartMessageMoveTask`, but nothing that peeks or moves selected messages.

**Decision.** Each operation receives at most `maxMessages` messages with a 60-second visibility timeout, and makes the messages that it does not delete visible again.

- **Native move task.** `StartMessageMoveTask` has no filter and no limit on the number of messages, so it cannot implement `RedriveAsync`. The guide names it as the way to move a whole queue.
- **Native purge.** `PurgeQueue` empties the whole queue, but the contract promises a bounded batch. Purge receives and deletes messages.
- **Peek.** There is no read position. Peek returns no cursor and rejects one that is passed in.
- **Cancellation.** A receive that has started is not cancelled. SQS could otherwise hide messages whose receipt handles never reach the manager. The long poll lasts one second, so cancellation takes effect after it.
- **Redrive.** The whole batch is received before the first send, as on RabbitMQ (D112). When a slow filter has used half of the hold, the manager extends it before the send. SQS rejects the extension once the message is visible again, and the message is then not sent.
- **FIFO deduplication.** SQS accepts but does not deliver a message whose deduplication ID it saw in the last five minutes. A redrive uses `relayer-redrive-` and the SQS message ID of the dead copy. No earlier send can have that ID, and repeating a redrive after a failed delete does not deliver the message twice within the five minutes.
- **Repeated failure.** A failure copy normally uses the envelope identity for deduplication. If a redriven message fails again within five minutes of its first copy, SQS drops the second copy, and the consumer then deletes the last message. The dead-letter copy of a redriven message therefore keeps the redrive ID. Scheduled redelivery keeps the envelope identity, because an outbox cannot store a native callback.

**Consequences.** A peek hides messages from other receivers for a moment and raises their receive count. If the process stops during a call, the messages return within 60 seconds. A FIFO queue offers at most ten messages of one group while those are hidden, so peek and redrive reach no further in that group. Purge deletes each native batch before the next receive and has no such limit. Normal message handling does not change.

**Alternative rejected.** A random deduplication ID for each redrive also avoids the five-minute window, but a repeated redrive after a failed delete would then deliver the message twice.

## D115. JetStream dead-letter management reads by sequence and records the original subject

Implements `IDeadLetterManager` for NATS JetStream (#2267).

**Context.** A stream is a log that can be read without taking messages. NATS.Client.JetStream 3.4.1 provides `INatsJSStream.GetAsync` (the next message of a subject from a sequence), `DeleteMessageAsync` and `PurgeAsync` with a subject and an exclusive sequence. It has nothing that moves a message. A consumer can filter on wildcards or several subjects, so a failure copy alone does not say where its message came from.

**Decision.** The manager uses those native calls on the transport's connection and adds no consumer.

- **Sources.** A source is a configured `DeadLetterEndpoint` subject. Consumers can share one, unlike on Kafka and RabbitMQ, because each message names its own destination. `DeadLetterSource.Destination` therefore names the consumers' streams.
- **Original subject.** Every failure copy carries the subject on which the consumer received the message, in the `relayer.failure.subject` header. Each new failure replaces it. For a copy without the header, redrive uses the consumer filter when it is one literal subject. Otherwise the message stays in place and the error says why. Any publisher to the dead-letter subject can write the header, so redrive accepts only a subject that a consumer of this source can receive: the consumer's stream must capture it, and the subject under which that stream stores it must match the consumer's filter. A wildcard does not include subjects that start with `$`. A mirror or a stream with sources does not list the subjects of its origin, so the consumer needs a filter whose first token is not a wildcard, and the transforms of the mirror or source and of the stream that captures the subject must leave it unchanged. The stream that captures the subject must also be an origin of the consumer's stream, directly or through other mirrors and sources. Redrive sends the name of the accepting stream as the native `Nats-Expected-Stream` header, so JetStream rejects the message if the subject has moved. An origin in another account or domain is not visible, so only that name is checked, and the call fails when there are several such origins. Without this check, a forged header could make the application publish to a subject that its sender may not use, such as the JetStream API.
- **Stored subject.** The manager finds the stream that captures the subject and applies D91's rule for a stream subject transform. A template destination is an error, as at startup. So is a transform that can store another captured subject under the same stored subject, because a purge or redrive would also take that subject's messages. A source of that stream that can add messages under the stored subject is an error for the same reason. This includes a source that keeps the subject, because its origin can already have stored another subject under it, and an origin in another account or domain is not visible.
- **Cursor and identity.** The stream sequence is the cursor and the message ID. Failure copies have no native message ID, and a malformed message can lack a CloudEvents ID.
- **Redrive.** The message is published like a failure copy: creation context kept, publish controls removed, except for the new `Nats-Expected-Stream`. It is deleted after JetStream accepts the new message, and that delete is not cancelled. The call stops at the stream's last sequence when it started, so a message that fails again at once is not examined twice.
- **Purge.** The manager reads up to the requested number of messages to find the last sequence, then sends one native purge for the subject up to it.
- **Denied operations.** A stream with `DenyDelete`, `DenyPurge` or `Sealed` is rejected before anything changes. Otherwise each redrive would add a copy and keep the original.

**Alternatives rejected.** A temporary consumer would also read the messages, but needs more permissions and leaves state on the server until it expires. `GetDirectAsync` needs `AllowDirect` on the stream, and a replica can return old data. A fixed `Nats-Msg-Id` for each redrive would suppress a deliberate second redrive as a duplicate.

**Consequences.** Every consumer whose filter matches the subject receives a redriven message. A consumer's stream with a subject transform delivers the rewritten subject, so that is the subject which Relayer records. Publishing that subject applies the transform again. If the stream does not capture it, or the consumer's filter does not match the result, the redrive fails and the message stays. A template destination also fails, because Relayer leaves its evaluation to JetStream. The header is written only when a message fails, so normal message handling does not change.

## D116. NATS batch handlers take native fetches

Extends D28 to NATS JetStream consumers (#2268).

**Context.** NATS.Client.JetStream 3.4.1 has `FetchAsync`, which ends after `MaxMsgs` messages or after `Expires`, and `FetchNoWaitAsync`, which ends when nothing more is ready. The client rejects an `Expires` below one second. Its other receive call, `ConsumeAsync`, is an endless stream of single messages without a batch or a maximum wait.

**Decision.** Pass each native fetch to the core batch pipeline (D28), without a second batching loop. Single-message consumers keep `ConsumeAsync`.

- `Batch(maxSize, maxWait)` sets `MaxMsgs` and `Expires`. Unlike Kafka (D99), NATS has a native maximum wait, so positive waits of at least one second are supported. The wait starts with the request, not with the first message.
- `TimeSpan.Zero` means "process what is ready". `FetchNoWaitAsync` takes the batch. When nothing is ready, `NextAsync` waits for one message on the server and another `FetchNoWaitAsync` takes the rest, so an idle consumer does not poll.
- Each message is settled with its own confirmed ACK, as for single messages. The client has no batch acknowledgement and each confirmation is a round trip, so the core pipeline starts all ACKs of a batch and then waits for all of them, as on Service Bus (D119, #2304). A failed ACK leaves only its own message to `AckWait`. The pipeline logs each failed ACK and marks the shared process span once, after all of them have ended.
- Startup compares the batch with the live consumer. It rejects a size above `MaxBatch` or `MaxAckPending`, a wait above `MaxExpires` (for `TimeSpan.Zero`, the wait of the idle `NextAsync` request), and a wait that is not shorter than `AckWait`. It also rejects the pinned-client policy, which native fetches do not support, and native settings that `Batch` replaces.
- A circuit breaker counts each message of a batch ([D124](#d124-the-nats-circuit-lets-native-fetches-end-before-it-returns-messages)).
- A native fetch ends at once and without an error when no server answers for the consumer (503). `ConsumeAsync` retries that slowly and fails after `MaxConsecutive503Errors`. The batch loop does the same with a delay that grows from 1 to 15 seconds.
- A native fetch discards what it receives after its token is cancelled. A stop therefore ends an idle wait at once, but gives a fetch that already has messages, or that does not wait, one second to finish.

**Consequences.** `AckWait` must cover the wait and the handling of the whole batch. A failure that escapes the failure pipeline, such as a dead-letter copy that cannot be written, leaves the whole batch to `AckWait`. A message that the server sends in the moment that a stop cancels an idle wait also returns after `AckWait`.

**Alternatives rejected.** `BatchReceiveExecutor` would cap the batch at the endpoint's `MaxBatchSize`. For NATS that is the publish window of 64 and has no meaning for a fetch. Its remaining work, the choice between native and client-side batching, does not apply, because NATS always has a native fetch. Filling a batch from `ConsumeAsync` would add a timer and a buffer that the native fetch already has.

## D117. RabbitMQ batch handlers collect copied deliveries

Implements `IBatchHandler<TMessage>` for RabbitMQ queue consumers (#2269).

**Context.** RabbitMQ.Client 7.3.0 delivers one message for each callback and has no batch receive. It reuses the body memory when the callback returns, and a dispatcher with a concurrency of one does not deliver the next message before then. The core's `BatchReceiveExecutor` collects single messages up to a size and a wait.

**Decision.** Native callbacks copy each message into a queue and return. The core executor collects batches from that queue, and the core batch pipeline (D28) processes them.

- **Body.** The callback copies the body into pooled storage, which the batch returns after it settles. Holding the callback instead would need one native dispatcher for each message of a batch, and parallel dispatchers do not keep the queue order. Single-message consumers keep reading the native memory. The callback passes the copy to the native consumer, which creates one `BasicDeliverEventArgs` for each delivery, as it does for a single message. That object is immutable and handlers can read it through `RabbitMqDelivery`, so it is not pooled.
- **Concurrency.** `Concurrency` sets the number of batches that run at once. `ConsumerDispatchConcurrency` must stay 1, so that messages are collected in queue order. One worker collects at a time, so each batch holds consecutive messages.
- **Prefetch.** Startup rejects a `PrefetchCount` below the batch size times `Concurrency`, because such batches could never fill. Zero, the native value for no limit, is accepted. Relayer does not raise the value itself, because it cannot tell the default from a chosen value.
- **Acknowledgement.** Each message is acknowledged separately. With `multiple: true`, one acknowledgement would also cover earlier messages that failed or that another batch still holds.
- **Recovery.** Delivery tags keep rising across recovery, and the client ignores settlement of tags from a lost channel. When the recovered subscription starts, messages up to the last received tag are dropped before a handler sees them, because the broker delivers them again.
- **Closed channel.** When the broker closes only the channel, the native client does not recover it. The native `ChannelShutdownAsync` event then fails the consumer at once, as for a single-message consumer (#2283). Workers that wait for messages or run handlers would not notice.
- **Failure outside the failure pipeline.** When a dead-letter copy or an acknowledgement fails, the messages that were not settled return to the queue after the same one-second backoff as a single message. The batch pipeline reports which ones were settled, because settling a message twice makes the broker close the channel.
- **Stop.** Collection ends at once, running batches finish, and one `basic.nack` with `multiple: true` returns the rest. Every other message of the channel is settled by then. Closing the channel would return them too, but newer brokers count that toward a quorum queue's delivery limit (D112).
- **Circuit breaker.** It counts each message and returns the waiting ones ([D123](#d123-the-rabbitmq-circuit-returns-the-messages-that-wait-for-a-batch)).

**Consequences.** A batch that was filling when the connection dropped can be smaller, because the dropped messages had taken up room in it. Single-message consumers keep their path and its cost.

## D118. Pub/Sub dead-letter management holds one bounded batch

Implements `IDeadLetterManager` for Google Pub/Sub (#2275).

**Context.** Pub/Sub reads a topic only through a subscription, and a pull hides the messages until their acknowledgement deadline. Google.Cloud.PubSub.V1 3.40.0 provides `PullAsync`, `AcknowledgeAsync`, `ModifyAckDeadlineAsync`, `PublishAsync` and `SeekAsync`, but nothing that peeks or moves selected messages.

**Decision.** Each operation pulls at most `maxMessages` messages, holds them for 60 seconds, and sets the deadline of those that it does not acknowledge to zero. It calls the transport's native API clients directly.

- **Sources.** A source is a declared subscription on a consumer's dead-letter topic. A topic without one is not listed, and the error for an unknown source says to declare it. Several subscriptions on one topic each hold their own copy, so they are rejected. As on Kafka, two source topics cannot share a dead-letter topic.
- **Ordered dead-letter subscriptions are rejected.** When an ordered subscription redelivers a message, it also redelivers every later message with the same key, including acknowledged ones. A filtered redrive returns the messages that it does not select, so the redriven copies would come back.
- **Shared topic.** A filtered subscription can use its source topic as its dead-letter topic. Redrive would then publish a message that the filter excludes again, so the manager rejects it.
- **Peek.** There is no read position. Peek returns no cursor and rejects one that is passed in.
- **Short pulls.** The manager pulls until it has the requested number, a pull finds nothing new, or 30 seconds have passed. A pull waits at most three seconds through the native call deadline, and the caller cannot cancel it, because Pub/Sub could hide messages whose acknowledgement IDs never arrive.
- **Outage.** An expired pull can mean an empty subscription or a service that does not answer. When nothing was received, one pull with `ReturnImmediately` and the same three-second limit tells them apart. Google discourages that flag because it can miss messages, so it is only the second check.
- **Hold.** The complete batch is extended after every pull, and again when a slow filter has used half of the hold. Pub/Sub can accept an extension that comes too late, so the manager uses its own clock and does not send a message whose hold has ended.
- **Redrive.** The whole batch is received before the first publish, as on RabbitMQ (D112). The message goes to the topic of the consumer's subscription, so every subscription on that topic receives it.
- **Purge.** `Seek` acknowledges everything before a time, but the contract promises a bounded batch. Purge pulls and acknowledges messages.

**Consequences.** A call that finds fewer messages than requested takes about three seconds. A retry policy on the dead-letter subscription delays returned messages, and a native dead-letter policy counts each peek as a delivery attempt. The guide tells users to leave both unset. Normal message handling does not change.

**Alternative rejected.** Pulling only with `ReturnImmediately`, as `gcloud pubsub subscriptions pull` does, makes an empty call fast, but it can report stored messages as missing.

## D119. Service Bus batch handlers hold native callbacks open

Implements `IBatchHandler<TMessage>` for Azure Service Bus queue and subscription consumers (#2273).

**Context.** `ServiceBusProcessor` in Azure.Messaging.ServiceBus 7.21.0 calls back once for each message and has no batch callback. While a callback is open, the processor renews the lock of its message. The core's `BatchReceiveExecutor` collects single messages up to a size and a wait.

**Decision.** Keep the native processor. Each callback adds its message to the core collector and stays open until that message is settled. The core batch pipeline (D28) processes the batches.

- **Native batch receive is not used.** `ServiceBusReceiver.ReceiveMessagesAsync` returns several messages, but its `maxWaitTime` only limits the wait for the first one, and the receiver does not renew locks. Relayer would have to build its own receive loop, lock renewal, error recovery and drain, which the processor already has.
- **Shared collector.** `BatchCollector<T>` in the core holds the queue, the timed wait, the workers and the stop logic. RabbitMQ (D117) and Google Pub/Sub (D120) use the same class.
- **Concurrency.** Each message of a batch occupies one native callback, so startup requires `MaxConcurrentCalls` to equal the batch size times `Concurrency`. Fewer callbacks could never fill the batches, and more would only hold locks on waiting messages. Relayer does not change the native value itself.
- **Batch wait.** Startup requires a wait shorter than `MaxAutoLockRenewalDuration`, because a lock could otherwise be lost before the batch is full. A renewal duration of zero turns renewal off, and Relayer then accepts any wait, because it does not always know the lock duration of the entity.
- **Settlement.** Service Bus has no batch completion, and each completion is a request to the broker. The core pipeline therefore starts all settlements of a batch and then waits for all of them. RabbitMQ and SQS keep settling in order, because their settlement calls only write to a socket or a shared delete request. NATS overlaps its settlements too, because it waits for a confirmation of each acknowledgement (D116).
- **Failure outside the failure pipeline.** When a settlement fails, only the callbacks of unsettled messages fail. The processor then reports the error and abandons each message, as for a single-message handler.
- **Unreadable bodies.** A message with an AMQP Value or Sequence body fails alone. The core reads the native body before the batch runs, so one such message would otherwise fail its whole batch until the broker dead-letters every message in it.
- **Stop.** Native receives stop first, then collection. Messages that no handler received are abandoned at once, while running batches finish. Leaving them to lock expiry would block them for up to the lock duration and also count as a delivery.
- **Sessions.** Startup rejects batches on session consumers. A batch would need several open callbacks in one session, which gives up the session's order.
- **Circuit breaker.** It counts each message and returns the waiting ones ([D126](#d126-the-service-bus-circuit-tests-recovery-of-a-batch-consumer-with-one-call)).

**Consequences.** A batch does not keep the order of the queue, as with any processor that has more than one concurrent call. Each message costs one task for its open callback, which the native client needs to know when handling ends. Single-message consumers get one null check for each message and no allocation.

## D120. Pub/Sub batch handlers keep native callbacks open

Implements `IBatchHandler<TMessage>` for Google Pub/Sub consumers (#2274).

**Context.** `SubscriberClient` in Google.Cloud.PubSub.V1 3.40.0 calls back once for each message, runs several callbacks at a time, and takes one `Ack` or `Nack` from each. It extends the acknowledgement deadline while a callback is open. It has no batch callback. The core's `BatchReceiveExecutor` collects single messages up to a size and a wait.

**Decision.** Each callback puts its message in a queue and stays open until the message has a reply. The core executor collects batches from that queue, and the core batch pipeline (D28) processes them. The queue and the collection are shared with RabbitMQ (D117) in `BatchCollector`.

- **Unary pull rejected.** `PullAsync` returns several messages, but Relayer would have to build its own receive loop, deadline extension, flow control and reconnect, which the streaming client already has.
- **Flow control.** The client opens no more callbacks than `MaxOutstandingElementCount`. Startup requires the batch size times `Concurrency`, as it requires `Concurrency` for single messages. With a smaller value a batch could never fill, and with a larger one the extra messages would only wait inside this consumer.
- **Ordering keys.** On an ordered subscription, the client holds the next message of a key until the callback of the previous one returns. A batch then has at most one message for each key, and the order is kept across concurrent batches. The held messages use up flow control, so batches with few keys stay small. Relayer does not release a callback early to fill them, because its reply is the acknowledgement.
- **Settlement.** Callbacks return after the whole batch has an outcome. Each one returns its own reply. When the pipeline fails, for example because a dead-letter copy cannot be published, messages that already have a reply keep it and the others return `Nack`, as a single message does.
- **Stop.** The client stops pulling first. Then collection ends at once and every message that no handler received returns `Nack`, also those that the client still passes on. Running batches finish.
- **Hard stop.** The client cancels the callbacks' token at the stop deadline and after a permanent failure, and then waits for open callbacks. That token ends the collection and cancels the running batches, so a batch that is filling cannot delay the report of a failure.
- **Circuit breaker.** It counts each message and returns the waiting ones ([D125](#d125-the-pubsub-circuit-ends-the-batch-collection-with-its-subscriber)).

**Consequences.** The native API needs one task for each open callback, so a batch consumer allocates one completion for each message. Code that batches directly on the client needs the same. Single-message consumers keep their path and its cost.

## D121. The SQS circuit counts each message of a batch

Extends [D102](#d102-the-sqs-circuit-stops-polling-and-returns-messages-at-once) to the batch handlers of [D113](#d113-sqs-batch-handlers-take-the-messages-of-one-native-receive) (#2314).

**Context.** The core circuit admitted single deliveries, so startup rejected it on every batch consumer. SQS pauses by not calling `ReceiveMessage`, so no batch has to be held while the circuit is open.

**Decision.** The core batch pipeline (D28) enters the circuit once for a batch and records one outcome for each message after its in-process retries.

- **Decide after the whole batch.** Retryable failures wait until every message of the batch is counted. If the circuit is then open, they return to the queue without a dead-letter copy. Otherwise they follow the failure policy. Deciding one failure at a time would copy the first messages of the batch that opens the circuit.
- **Count the batch in one step.** The circuit adds all outcomes of the batch, then compares the failure ratio once. The order of messages in the batch then cannot open the circuit.
- **Permanent failures** count as handled and are dead-lettered, as for single messages (D102).
- **Escaped errors.** When an error leaves the pipeline, SQS delivers the whole batch again, so every message counts as failed.
- **The probe polls for one message.** The handler gets a batch of one. A failed probe then uses one receive of one message, instead of one receive of up to ten. A larger batch that was already on its way can also become the probe. It closes the circuit only if none of its messages has a retryable failure or asks for another delivery.

**Consequences.** `MinimumThroughput` counts messages, not batches. Consumers without a circuit breaker make the same native calls and allocate nothing extra. RabbitMQ supports it since [D123](#d123-the-rabbitmq-circuit-returns-the-messages-that-wait-for-a-batch), NATS since [D124](#d124-the-nats-circuit-lets-native-fetches-end-before-it-returns-messages), Pub/Sub since [D125](#d125-the-pubsub-circuit-ends-the-batch-collection-with-its-subscriber), Service Bus since [D126](#d126-the-service-bus-circuit-tests-recovery-of-a-batch-consumer-with-one-call) and Kafka since [D127](#d127-the-kafka-circuit-holds-a-batch-and-retries-its-unfinished-records).

**Alternative rejected.** Probing with a full batch would test the handler's usual load, but each failed probe would bring up to ten messages closer to `maxReceiveCount`.

## D122. A batch handler call can run in one PostgreSQL transaction with its inbox records

Extends the PostgreSQL ADO.NET and Dapper consumer boundary to `IBatchHandler<TMessage>` (#2311).

**Context.** D28 rejects all middleware on batch consumers, because middleware runs once for each message and a batch has one handler call. An application that wrote batches to PostgreSQL had to deduplicate them itself. #2222 left batches out of the PostgreSQL inbox.

**Decision.** `pipeline.PostgreSql(dataSource, consumer, inbox)` also works on a batch consumer. One transaction surrounds each handler call and holds the inbox records, the business changes and the outgoing messages.

- **Registration.** The call site is the same as for single messages. The boundary implements the internal `IConsumeBatchTransaction`, and `BuildBatch` accepts it only as the sole middleware. Every other middleware is still rejected at startup. The interface stays internal until a second store needs it.
- **One insert.** `INSERT ... SELECT unnest(@ids) ORDER BY id ON CONFLICT DO NOTHING RETURNING message_id` records the batch in one round trip and returns the new IDs. PostgreSQL waits for an overlapping transaction itself. All instances lock keys in ID order, so overlapping batches do not deadlock on inbox rows.
- **All or nothing.** When an item fails or asks for another outcome, the transaction rolls back. Items without an outcome of their own get an error and follow the failure policy, as D28 does for buffered direct sends. A requested outcome still applies to its own message. A second copy of a message in the same batch shares the outcome of the transaction. A message that an earlier transaction handled completes even after a rollback, because its record is already committed.
- **Unreadable messages fail alone.** Messages are deserialized, and their IDs are parsed, before the transaction starts. Those that fail have no work in the transaction, so rolling back the others would only spread one poison message. A committed attempt therefore flushes its direct sends even if such a message failed.

**Consequences.** One item that always fails uses up the retries of its whole batch, and then every message of that batch takes the final action of the policy. The consumer continues with the next batch. The handler can receive fewer messages than the transport delivered. A duplicate is deserialized before it is recognized, so a handled message that can no longer be read goes to the failure policy.

**Alternatives rejected.** A savepoint for each item needs the handler to work on one item at a time, which removes the reason for a batch. Running the items again one by one after a failure would call a batch handler in a way that the consumer did not configure. Running the single-message boundary for each item would open one transaction for each message.

## D123. The RabbitMQ circuit returns the messages that wait for a batch

Extends [D101](#d101-the-rabbitmq-circuit-cancels-the-consumer-and-probes-with-a-prefetch-of-one) to the batch handlers of [D117](#d117-rabbitmq-batch-handlers-collect-copied-deliveries) (#2319). The batch pipeline counts messages and decides after the whole batch, as for SQS (D121).

**Context.** A batch consumer holds messages that no handler has seen: the batch that is filling and the prefetched messages behind it. The native client has no call that returns them, and the channel stays open during a pause, so the broker does not return them either.

**Decision.** Keep the native cancel and consume of D101, and empty the client between them.

- **Waiting messages.** After the broker confirms the cancel and the native dispatcher has handed over every earlier delivery, the collector gives up its queue and the batch that is filling. Each message is returned with its own `basic.nack`. One request with `multiple: true` would also return the messages of batches that still run.
- **Same channel.** A resumed subscription does not mark earlier deliveries as lost, because running batches still have to settle them. Only a subscription that native recovery restores does.
- **Probe.** The probe subscription has a prefetch of one, so the collector ends a batch after one message instead of waiting for the batch time.
- **Rejected batches.** A batch that the circuit rejects returns to the queue only after its subscription is cancelled, also while a probe runs. It would otherwise come straight back to the probe subscription.

**Consequences.** The queue shows every message as ready during the break, except those of batches that still run. On a quorum queue, opening the circuit costs each waiting message one delivery attempt, as for single messages (D101). Consumers without a circuit breaker make the same native calls and allocate nothing extra.

**Alternative rejected.** Stopping the collector and its workers for each pause would reuse the code for a host stop. Workers of the new collector would then run beside batches of the old one and exceed `Concurrency`.

## D124. The NATS circuit lets native fetches end before it returns messages

Extends [D105](#d105-the-nats-circuit-drains-the-pull-enumeration-and-probes-with-a-pull-of-one) to the batch handlers of [D116](#d116-nats-batch-handlers-take-native-fetches) (#2325). The batch pipeline counts messages and decides after the whole batch, as for SQS (D121).

**Context.** `DrainOnCancel` exists only for `ConsumeAsync`. In NATS.Net 3.4.1, a cancelled `FetchAsync`, `FetchNoWaitAsync` or `NextAsync` discards what the server sends after the cancellation. Those messages return only after `AckWait`. Under load, an idle worker has often just sent its request when another worker's batch opens the circuit.

**Decision.** Use the state handling and the confirmed NAK of D105 with the native fetches of D116.

- **Pause.** No new request is sent. A batch wait of up to five seconds ends by itself: the server then sends nothing more, so no message is discarded. Longer waits, and the idle request of a wait of zero, get one second and are then cancelled, also when they have no messages yet. The circuit rejects what they received, so those messages return without running the handler.
- **Returned messages wait for the fetches.** The server offers a returned message to any open request, so a fetch that is about to be cancelled could receive it and discard it. Relayer therefore sends the NAKs only after the open fetches of this consumer have ended, including those of a newer pause. Completed messages are acknowledged at once.
- **Probe.** One worker calls `NextAsync`, with the batch wait or the idle wait as its limit. It does not wait for a full batch, and a failed probe returns one message. A batch that was already on its way can also become the probe, as on SQS.

**Consequences.** Messages can return up to one second after the circuit opens, or up to the batch wait when that is at most five seconds. With a longer wait, or a wait of zero, a message that the server sends at the moment when a fetch is cancelled still returns after `AckWait`, as for a stop (D116). A native drain for fetches would remove both limits ([nats-io/nats.net#1321](https://github.com/nats-io/nats.net/issues/1321)). Consumers without a circuit breaker make the same native calls and allocate nothing extra per message.

**Alternative rejected.** `ConsumeAsync` with `DrainOnCancel` would close that last gap, but batches would then need the timer and the buffer that D116 rejects.

## D125. The Pub/Sub circuit ends the batch collection with its subscriber

Extends [D107](#d107-the-pubsub-circuit-stops-the-subscriber-and-probes-with-a-new-one) to the batch handlers of [D120](#d120-pubsub-batch-handlers-keep-native-callbacks-open) (#2330). The batch pipeline counts messages and decides after the whole batch, as for SQS (D121).

**Context.** A stopped `SubscriberClient` completes only after every open callback has a reply. A batch consumer keeps the callbacks of waiting messages open, so a batch that is filling would hold up the stop. `Nack` as the reply returns a message at once.

**Decision.** Each native subscriber already has its own collector and workers, which end with it. The circuit ends them as a host stop does.

- **Waiting messages.** When the circuit opens, the native subscriber stops pulling first. Then the collection ends, and every message that no handler received returns `Nack`, also those that the client still passes on. Running batches finish.
- **Concurrency and order.** The next subscriber starts after the old one has completed, as in D107. Batches of two subscribers never run at the same time, and an ordering key never has messages in both.
- **Probe.** The probe subscriber takes one message, so its collector ends a batch after one message instead of waiting for the batch time. Success does not end that collection. A message that the probe subscriber already holds runs alone and keeps its delivery attempt.

**Consequences.** Opening the circuit returns at most the batch size times `Concurrency` messages. A batch that outlasts the break delays recovery. The client can lose an acknowledgement or a return when several callbacks finish during a stop ([googleapis/google-cloud-dotnet#16178](https://github.com/googleapis/google-cloud-dotnet/issues/16178)). That message is delivered again after the acknowledgement deadline. Consumers without a circuit breaker make the same native calls and allocate nothing extra.

**Alternative rejected.** Emptying the collector and keeping its workers for the next subscriber would gain nothing. A native subscriber cannot resume, and its successor has to wait for the running batches anyway.

## D126. The Service Bus circuit tests recovery of a batch consumer with one call

Extends the Service Bus consumer circuit to the batch handlers of [D119](#d119-service-bus-batch-handlers-hold-native-callbacks-open) (#2329). The batch pipeline counts messages and decides after the whole batch, as for SQS (D121).

**Context.** The circuit stops `ServiceBusProcessor` and starts it again after the break. The native stop waits for every open callback, and a batch consumer has up to the batch size times `Concurrency` of them. Service Bus counts an abandoned message and an expired lock as one delivery attempt each. In Azure.Messaging.ServiceBus 7.21.0, `ServiceBusProcessor.UpdateConcurrency` changes the number of concurrent calls, also while the processor runs.

**Decision.** Keep the native stop and restart. A pause ends the collector as a host stop does, and the restart creates a new one.

- **Rejected and waiting messages are abandoned.** A single-message consumer leaves the messages that its circuit rejects locked until their locks expire, so that they do not come straight back. For a batch consumer, Relayer cancels the native receives first and abandons afterwards. The cost is the same one attempt, and other consumers can take the messages at once.
- **Failed messages wait for the same moment.** A batch that opens the circuit abandons its failed messages only after the native receives are cancelled. The processor could otherwise receive them again and use another attempt. The wait also covers callbacks that fail outside the failure pipeline, because the processor abandons their messages itself.
- **One native call tests recovery.** The restart sets the concurrency to one with `UpdateConcurrency`, and the collector ends a batch after one message. A failed test then uses one attempt of one message, instead of one attempt of every message that the processor could hold.
- **Success resumes without a restart.** `UpdateConcurrency` restores the configured value on the running processor.
- **Every failure counts**, also a permanent one, as for single messages on Service Bus. `MaxDeliveryCount` removes a message that fails every test.

**Consequences.** Opening the circuit uses one attempt of each message that the consumer holds. The native stop does not take back a receive request that it has already sent, so a message can arrive at the stopped client and stay locked until its lock expires. A host stop has the same limit. Relayer does not change a native `PrefetchCount`, so prefetched messages can also lose their locks during a pause. Consumers without a circuit breaker make the same native calls and allocate nothing extra.

**Alternatives rejected.** Holding the other messages during a test with full concurrency would keep them ready for a success, but a failed test would use an attempt of each one. Closing the processor and creating a new one for each start would take back open receive requests, but the native client already supports restarting and changing the concurrency.

## D127. The Kafka circuit holds a batch and retries its unfinished records

Extends the Kafka consumer circuit to the batch handlers of [D99](#d99-kafka-batch-handlers-take-the-batches-dekaf-has-ready) (#2331). The batch pipeline counts messages and decides after the whole batch, as for SQS (D121).

**Context.** Kafka cannot return a record, so the circuit holds failed and rejected records in their lanes. Dekaf 1.36.1 marks a batch processed as a whole, when the callback returns. `PartitionBatchProcessorContext` has no `MarkProcessed`, unlike the context for single records ([Dekaf #5282](https://github.com/thomhurst/Dekaf/issues/5282)).

**Decision.** Hold the native callback of a batch until each of its records is handled or dead-lettered.

- **Outcomes are kept per record.** After each attempt, only the records without an outcome stay in the held batch. The handler does not get the others again, and the circuit does not count them again.
- **The recovery test uses the unfinished part of one held batch.** The first batch that enters the half-open circuit is the test. It passes only if none of its records has a retryable failure. Records that succeed in a failed test are finished too.
- **A stop releases the batch.** The wait observes the native `StopRequestedToken`, as for single records. A revoke, a seek or a host stop therefore does not wait for `StopTimeout`.
- **Exactly-once processing** still rejects a circuit breaker, because a held batch would stall every transaction commit.

**Consequences.** The next batch of a lane starts only after the held batch is finished, so ordering is the same as without a circuit. Releasing a held batch replays all of its records, including the finished ones, because Dekaf has marked none of them. Consumers without a circuit breaker make the same native calls and allocate nothing extra. With one, the bookkeeping is pooled per handler.

**Alternative rejected.** Testing recovery with one record is right for transports that limit delivery attempts. Kafka has no such limit, so a failed test with several records brings none of them closer to the dead-letter topic. One record would also split the batch into more handler calls, and a record that always fails would keep the healthy records behind it from being tested.

## D128. The NATS circuit ends its pulls before it returns a message

Extends [D105](#d105-the-nats-circuit-drains-the-pull-enumeration-and-probes-with-a-pull-of-one) for consumers that handle one message at a time (#2348). [D124](#d124-the-nats-circuit-lets-native-fetches-end-before-it-returns-messages) already does this for batches.

**Context.** D105 sent the NAK while the cancelled `ConsumeAsync` calls still drained. The server offers a returned message to any open pull, and can lose it to one that is just ending. Nobody then receives it until `AckWait`. With `MaxMsgs` above one, which is the default, the pull of the worker that handles the failed message is open too. A worker cannot wait for its own pull inside its handler pipeline, because the pull ends only when the enumeration continues.

**Decision.** The pull loop sends the NAKs, not the settlement step of the pipeline.

- A message that the open circuit returns stays with its worker while the worker's native enumeration drains to its end. The worker then waits for the other pulls that the pause cancelled, and sends its NAKs. Every worker ends its own pull before it waits, so workers whose messages fail together never wait for each other.
- A running handler keeps its worker's pull open. The wait therefore lasts at most one second. After that, the NAK goes out as before.
- Once a worker holds a message to return, it returns the rest of that pull without running a handler, even if the break ends while the pull still drains. A handler would keep the worker's own pull open.
- The `nak` span starts after the process span has ended, and keeps it as its parent.

**Consequences.** This consumer no longer receives its own returned message during the pause, unless a handler runs for more than a second after the circuit opens. In that case the message can wait in that worker's buffer until its handler ends, or be lost to its ending pull until `AckWait`. A connection loss or a stop does not extend the wait. Consumers without a circuit breaker make the same native calls and allocate nothing extra per message.

**Alternatives rejected.** Waiting only for the pulls of idle workers needs no limit, but leaves the pulls of the failed workers open, and those are the ones that end next. An unlimited wait for every pull would let one long handler hold the messages back from healthy instances.

## D129. The Service Bus circuit tests recovery of single-message consumers with one call

Extends [D126](#d126-the-service-bus-circuit-tests-recovery-of-a-batch-consumer-with-one-call) to queue and subscription consumers without a batch handler (#2341).

**Context.** The processor restarted with its configured concurrency, and the circuit admitted one message. The other calls each received a message that the circuit rejected. Those messages stayed locked until their locks expired, which used one delivery attempt each in every failed test.

**Decision.**

- **One native call tests recovery.** The restart sets the concurrency to one with `UpdateConcurrency`, and a success restores the configured value on the running processor. The limit is lowered only while the processor is stopped, because a running processor cancels the handlers above a lower limit.
- **A failed test keeps its callback open until the native receives are cancelled.** The processor receives again as soon as a callback returns, which could be before the stop. The circuit would then reject the next message. The failed message is settled before this wait, so other consumers can take it at once.
- **Session consumers keep their configured concurrency.** In Azure.Messaging.ServiceBus 7.21.0, `ServiceBusSessionProcessor.UpdateConcurrency` does not close the receivers of the sessions that it removes while the processor is stopped. In a test, such a session stayed locked for a minute, until its lock expired. Every recovery could therefore delay healthy sessions. [An SDK issue](https://github.com/Azure/azure-sdk-for-net/issues/65828) asks for a fix.

**Consequences.** A failed test uses one attempt of one message for queues and subscriptions. The rules for opening the circuit do not change: messages that it rejects then are still left to lock expiry. A native `PrefetchCount` above zero still locks more messages. Consumers without a circuit breaker make the same native calls and allocate nothing extra.

**Alternatives rejected.** Abandoning the rejected messages at once would use the same number of attempts. Limiting only the calls per session would still receive one message for each session.

## D130. SQL Server records a batch with one insert that repeats after a duplicate key

Extends [D122](#d122-a-batch-handler-call-can-run-in-one-postgresql-transaction-with-its-inbox-records) to the SQL Server ADO.NET and Dapper boundary of [D59](#d59-sql-server-consumers-reuse-the-adonet-outbox-transaction) (#2324).

**Context.** D122 needs a statement that records all IDs of a batch and returns the new ones. SQL Server has no `ON CONFLICT DO NOTHING`. Its duplicate key error (2627) undoes the whole statement and does not list the duplicates.

**Decision.** `pipeline.SqlServer(consumer, connectionString, inbox)` also works on a batch consumer, with the rules of D122 for failed items, unreadable messages, requested outcomes and repeats. Both stores share the bookkeeping of IDs in the core's internal `InboxBatch`. `IConsumeBatchTransaction` stays internal, because both stores ship with Relayer.

- **One round trip.** The insert takes the IDs that have no row yet, in key order, and returns them through `OUTPUT`. On error 2627 it rolls back to a savepoint and runs again in the same SQL batch. The next attempt sees the row that caused the error. Each error means that another transaction recorded at least one more ID, so the number of IDs limits the attempts. Any other error, or one attempt too many, goes to the failure policy.
- **Locking.** The check uses the hints of D59: it waits for an open delivery of the same message and takes no range lock. `LOOP JOIN` keeps it on single keys, where a merge join would read the rows of other open batches. `ROWLOCK` keeps the insert off shared pages. All instances insert in key order, so overlapping batches wait instead of deadlocking. SQL Server does not guarantee the lock order of an `INSERT ... SELECT ... ORDER BY`: the order follows from the query plan that `LOOP JOIN` and `MAXDOP 1` ask for. Another plan could at worst cause a deadlock, which goes to the failure policy.
- **Savepoint.** A failed insert keeps its lock on the key that caused the error. A repeated attempt would then hold a later key while it waits for an earlier one, and could deadlock with another batch. Rolling back to a savepoint releases the lock.
- **IDs as one binary value.** `OPENJSON` needs compatibility level 130, and a table-valued parameter needs a type in the deployed schema. A `varbinary(max)` value needs neither, and gives one query plan for all batch sizes. SqlClient sends a whole `byte[]` without a copy, but copies `SqlBytes` and `SqlBinary`. Relayer therefore reuses one array for each power of two and fills unused slots with an ID of the batch, which the statement ignores as a repeat.

**Alternatives rejected.** Measured on SQL Server 2022. The race had 16 workers whose batches of 40 messages overlapped, with a quarter of the transactions rolled back. Times are medians of the insert for batches of 500 messages in an existing transaction.

| Insert | Deadlocks in 1,280 racing batches | 500 new messages | 500 repeated messages |
| --- | --- | --- | --- |
| **One insert, repeated from a savepoint** | 0 | 8 ms | 4 ms |
| One insert, repeated without a savepoint | 4 | 8 to 9 ms | 4 ms |
| The single-message insert in a T-SQL loop | 0 | 17 to 19 ms | 11 to 20 ms |

`IGNORE_DUP_KEY` needs an index change on deployed tables, as D59 notes.

**Consequences.** SQL Server can escalate to a table lock when one statement takes about 5,000 locks, so batches of that size can block each other. The guide says to stay below it. The loop would avoid this, but it costs every normal batch more. The trimming and Native AOT restriction of D46 still applies.

## D131. MySQL records a batch with one insert and finds its new rows by timestamp

Extends [D122](#d122-a-batch-handler-call-can-run-in-one-postgresql-transaction-with-its-inbox-records) to the MySQL ADO.NET and Dapper boundary of [D58](#d58-mysql-consumers-share-the-adonet-outbox-transaction) (#2346).

**Context.** D122 needs a statement that records all IDs of a batch and returns the new ones. MySQL has no `RETURNING` clause. An affected row count says how many rows are new, but not which.

**Decision.** `pipeline.MySql(dataSource, consumer, inbox)` also works on a batch consumer, with the rules of D122 for failed items, unreadable messages, requested outcomes and repeats. It uses the core's `InboxBatch`, like the other stores.

- **One round trip.** One command with three statements chooses a timestamp, inserts all IDs with it, and selects the rows of the batch that have it. As in D109, the timestamp is the current time plus up to 16 random seconds, in the existing `processed_at` column. `LAST_INSERT_ID(value)` carries it between the statements, because MySqlConnector rejects user variables unless the connection string allows them.
- **No false match.** An existing row could have the same timestamp by chance. The `ON DUPLICATE KEY UPDATE` clause moves such a row by one microsecond, so it does not match. It leaves every other existing row unchanged.
- **Locking.** All instances insert in key order. At MySQL's default isolation level, the insert holds record locks on the batch's own keys and no gap locks, so different batches do not wait for each other. `STRAIGHT_JOIN` and `FORCE INDEX` keep the select on single keys. It uses `FOR SHARE`, because a plain read would start the transaction's snapshot before the handler.
- **Exclusive lock on duplicates.** When a transaction rolls back while several batches wait for its row, InnoDB can give all of them a lock that stops the others from inserting. This is a [documented deadlock](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html). `INSERT IGNORE` takes a shared lock on a duplicate and met this case far more often than `ON DUPLICATE KEY UPDATE`, which takes an exclusive one. `IGNORE` would also turn other insert errors into warnings, and a message that was not recorded would look like a duplicate.
- **IDs as one JSON value.** `JSON_TABLE` reads them from one parameter, so the SQL text is the same for every batch size and Relayer reuses one buffer.

**Alternatives rejected.** Measured on MySQL 8.4. The race had 16 workers whose batches of 40 messages overlapped, with a quarter of the transactions rolled back. The deadlock ranges cover repeated runs at `REPEATABLE READ` and `READ COMMITTED`. Without rollbacks, both forms of the single insert had none. Times are medians of the insert for batches of 500 messages in an existing transaction.

| Insert | Deadlocks in 1,280 racing batches | 500 new messages | 500 repeated messages |
| --- | --- | --- | --- |
| **One insert with `ON DUPLICATE KEY UPDATE`** | 0 to 10 | 6 to 7 ms | 5 ms |
| One insert with `INSERT IGNORE` | 55 to 119 | 5 ms | 4 ms |
| One `INSERT IGNORE` and row count for each message, in one command | 127 to 160 | 29 ms | 22 ms |

A column for the attempt would need a schema change. Reading the existing rows before the insert would take gap locks at the default isolation level, and could miss a row that another transaction commits in between.

**Consequences.** A deadlock after a rollback is still possible. It goes to the failure policy, as D58 decides for every native error. When a handler catches a deadlock and returns, its whole batch fails, as D110 describes.

## D132. The EF Core consumer transaction surrounds batches on PostgreSQL without its own retries

Extends [D122](#d122-a-batch-handler-call-can-run-in-one-postgresql-transaction-with-its-inbox-records) to the EF Core boundary on PostgreSQL (#2350).

**Context.** The EF Core boundary for single messages can repeat an attempt itself: through the retrying execution strategy of the application, or through a conflict strategy when the application passes an isolation level. Each of these attempts needs a new scope and `DbContext`. A batch attempt gets one scope from the batch pipeline, which also creates a new one for every retry of the failure policy.

**Decision.** `consumer.EntityFrameworkCore<TContext>(consumer)` also works on a batch consumer, with the rules of D122 for failed items, unreadable messages, requested outcomes and repeats. It uses the insert of D122 and the `InboxBatch` bookkeeping of D130. The failure policy is the only retry loop.

- **Retrying execution strategies fail at startup.** EF Core does not let the boundary begin a transaction outside such a strategy. The error names the fix: a `DbContext` without `EnableRetryOnFailure`, and the retries of the failure policy.
- **An isolation level is allowed.** A serialization failure or deadlock rolls the batch back and follows the failure policy, as in the ADO.NET boundary. The three immediate conflict retries of single messages do not apply.
- **An unknown commit needs no verification.** When a commit fails after PostgreSQL applied it, the retry or redelivery finds the inbox records and completes the messages. As in the ADO.NET boundary, direct sends of that attempt are lost, because they are not part of the transaction. Without an inbox, the retry can repeat the work, as it can for single messages.
- **Other EF Core boundaries fail at startup.** SQL Server, MySQL (until [D133](#d133-the-ef-core-batch-transaction-works-the-same-on-sql-server-and-mysql)) and sagas share the boundary type. `BatchRejection` on `IConsumeBatchTransaction` gives each of them its own message.

**Alternatives rejected.** Running the batch pipeline inside the native strategy would add a second retry loop that creates scopes, resets the items of the batch and verifies commits. The failure policy already does the first two, and the inbox makes the third unnecessary. Hiding the retrying strategy from the boundary would ignore a setting of the application without telling it. Rejecting an isolation level would leave batches without Serializable transactions.

**Consequences.** An application that shares a context with `EnableRetryOnFailure` between HTTP requests and a batch consumer needs a second context type for the consumer. At Serializable, a duplicate of a batch that is still open costs one retry.

## D133. The EF Core batch transaction works the same on SQL Server and MySQL

Extends [D132](#d132-the-ef-core-consumer-transaction-surrounds-batches-on-postgresql-without-its-own-retries) to the EF Core boundaries on SQL Server and MySQL (#2382).

**Context.** D132 left these two databases out. The statements that record a batch already existed for their ADO.NET boundaries (D130, D131).

**Decision.** `consumer.SqlServerEntityFrameworkCore<TContext>(consumer)` and `consumer.MySqlEntityFrameworkCore<TContext>(consumer)` also work on a batch consumer, with all rules of D132. They run the inserts of D130 and D131 on the transaction of the `DbContext`.

- **Every EF Core store supports batches.** The batch members of the internal `OutboxConfiguration` are now abstract, so a new store cannot leave them out. Only sagas, tenant selection and retrying execution strategies still fail at startup.
- **Isolation levels.** The inserts of D130 and D131 read the latest commit at every isolation level. A duplicate of an open batch therefore waits and then completes, where PostgreSQL raises a serialization failure at Serializable. SQL Server keeps Read Committed as the default, for the reason in D103.
- **Multiple active result sets.** EF Core creates no savepoints on a SQL Server connection with this option. The savepoint of D130 starts and ends inside one SQL batch, and a test covers it with the option on.

**Alternatives rejected.** Recording the batch through `DbSet.AddRange` and `SaveChanges` would fail the whole batch on one duplicate, and would put inbox entities into the application's model and change tracker.

**Consequences.** The check of D110 covers a whole MySQL batch: when the handler catches a deadlock and returns, all messages of the batch follow the failure policy. The ADO.NET boundary does the same.

## D134. Outbox dead-letter redrive can start from a peek cursor

Extends the shared outbox dead-letter manager (#2429).

**Context.** `PeekAsync` pages through all dead rows, but `RedriveAsync` always started at the lowest ID and reads at most 1000 rows, or 100 over HTTP. An operator could see a later message and could not redrive it without redriving or purging the earlier ones.

**Decision.** `IDeadLetterManager.RedriveFromAsync(source, cursor, filter, maxMessages)` scans the rows after a cursor that `PeekAsync` returned. The HTTP redrive request accepts the same value as `cursor`. The PostgreSQL, SQL Server and MySQL managers support it through the row query that peek already uses. The row limit, locks and single transaction are those of `RedriveAsync`.

- **A default interface method.** Existing implementations of `IDeadLetterManager` keep working. The default rejects the cursor with an `ArgumentException`, the type that managers already use for a bad peek cursor, so HTTP returns `400`. No source ignores a cursor.
- **Most brokers reject a cursor.** RabbitMQ, SQS and Pub/Sub have no read position. Service Bus receives from the head of the queue, and Kafka redrive follows the committed offsets of its group.
- **`null` is an error over HTTP.** `nextCursor` is null after the last page. A client that passes it on would otherwise redrive from the first message.
- **Purge has no cursor.** It has no filter, so a purge from a cursor would delete rows that the caller did not select.

**Alternatives rejected.** A new parameter on `RedriveAsync` breaks every implementation. An overload of `RedriveAsync` makes calls that pass `null` or `default` ambiguous. A redrive by message ID needs new SQL for each database and a second way to select messages.

**Consequences.** To redrive one message, pass the cursor that was used to read its page, not the cursor which that page returned.

**Amended 2026-12 (#2432): JetStream redrives from a cursor.** The cursor already holds the stream sequence at which the next read starts (D115), so `RedriveFromAsync` starts its scan there with the same native read. A cursor of another subject or a malformed one fails before any request. The other brokers still reject a cursor.
