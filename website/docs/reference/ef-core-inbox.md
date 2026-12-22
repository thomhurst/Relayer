---
title: EF Core consumer inbox
description: "Deduplicate deliveries and commit handler changes and outgoing messages in one PostgreSQL, SQL Server or MySQL transaction."
---

`Relayer.Outbox.PostgreSql.EntityFrameworkCore` supplies a database boundary for consumers using
the Npgsql EF Core provider. Each handling attempt owns one transaction. An inbox insert claims
`(consumer, message_id)` before the handler runs. The insert, saved business changes and any outgoing
outbox rows commit together after the handler and all inner middleware finish. Native settlement
still runs through the consume pipeline after commit and asynchronous scope disposal.

`Relayer.Outbox.SqlServer.EntityFrameworkCore` supplies the same boundary for the SQL Server provider, and
`Relayer.Outbox.MySql.EntityFrameworkCore` supplies it for providers that use MySqlConnector. The examples on this page
use PostgreSQL. See [SQL Server](#sql-server) and [MySQL](#mysql) for the registrations and the differences.

Create the [PostgreSQL schema](postgres-schema.md) first. Register an ordinary scoped DbContext and
the [EF Core outbox](ef-core-outbox.md), using the same scoped provider as the handler's `ISender`.
Attach the boundary to the consumer declaration:

```csharp
using Relayer;
using Relayer.Kafka;
using Relayer.Outbox.EntityFrameworkCore;

services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.Kafka("events", kafka =>
    {
        kafka.Options.Configure(o => o.BootstrapServers.Add("localhost:9092"));
        kafka.Consume("orders", consumer =>
        {
            consumer.Options.Group = "billing";
            consumer.EntityFrameworkCore<OrdersDbContext>("orders.billing");
            consumer.Use<MyConsumeMiddleware>();
            consumer.Handler<OrderPlacedHandler>();
        });
    });
});
```

`EntityFrameworkCore<TContext>` must be the first middleware registration, so the transaction
surrounds all subsequent middleware. The selected context comes from the delivery's DI scope;
no assembly scanning or handler dependency inspection occurs. Its identity is an application-declared
consumer name, distinct from the message type. Keep the name stable across restarts and replicas.
Different consumer names can process the same message independently.

The transport builds the pipeline and retains its native failure and settlement behavior.
See [consume middleware](../guides/handlers.md#consume-middleware) for ordering, singleton lifetime,
global registration and the startup configuration hook. Low-level manual composition remains available.

When that context has `AddRelayerOutbox`, the inbox is enabled automatically and uses that context's
schema and table prefix. Outbox registration on another context does not enable it. `SendAsync`
joins the active transaction; the handler calls `SaveChangesAsync` as usual. Several saves stay in
the same transaction. The middleware commits after the handler returns, including when handling
produces no outgoing messages. To send due unordered rows after commit, configure
[unordered direct dispatch](direct-dispatch.md) on the selected outbox context. Without a dispatcher,
committed rows remain pending.

## Inbox without an outbox

For a scoped Npgsql DbContext without `AddRelayerOutbox`, opt in explicitly on that consumer:

```csharp
consumer.EntityFrameworkCore<OrdersDbContext>("orders.billing", inbox: true);
```

Without `inbox: true`, this declaration still owns the transaction but does not deduplicate.
An optional `EntityFrameworkCoreOutboxOptions` argument selects the schema and prefix for an
inbox-only context. With an outbox, configure those options on `AddRelayerOutbox` instead; its
scoped configuration is authoritative, including configuration reloads for newly created scopes.

## Batch handlers

The same boundary works on a consumer with a [batch handler](../guides/handlers.md#batch-handlers). One transaction then
surrounds each handler call. On SQL Server, call `SqlServerEntityFrameworkCore` instead, and on MySQL
`MySqlEntityFrameworkCore`:

```csharp
kafka.Consume("orders", consumer =>
{
    consumer.Options.Group = "billing";
    consumer.Batch(100, TimeSpan.Zero);
    consumer.EntityFrameworkCore<OrdersDbContext>("orders.billing");
    consumer.Handler<CreateInvoices>();
});

public sealed class CreateInvoices(OrdersDbContext database, ISender sender) : IBatchHandler<OrderPlaced>
{
    public async ValueTask<BatchResult> HandleAsync(Batch<OrderPlaced> batch, CancellationToken cancellationToken)
    {
        foreach (var item in batch)
        {
            database.Invoices.Add(new Invoice(item.Message.OrderId));
            await sender.SendAsync(new InvoiceCreated(item.Message.OrderId), cancellationToken: cancellationToken);
        }

        await database.SaveChangesAsync(cancellationToken);
        return BatchResult.Success;
    }
}
```

The saved changes, the inbox records and the outgoing messages of the batch commit together. Duplicates, failed items,
unreadable messages, overlapping batches and the circuit breaker follow the same rules as batches with ADO.NET and Dapper
on [PostgreSQL](postgres-outbox.md#batch-handlers), [SQL Server](sqlserver-store.md#batch-handlers) and
[MySQL](mysql-store.md#batch-handlers). In short, the handler gets only the messages that
were not handled before, and one failed message rolls back the whole batch.

These rules are specific to EF Core:

- **Retries.** The [failure policy](../guides/failure-handling.md) runs a failed batch again in a new scope, with a new
  `DbContext` and transaction. The next attempt does not see tracked entities of the failed one. If a
  commit succeeds but its response is lost, the next attempt finds the inbox records and skips the handler. Direct sends
  of the first attempt are then lost, so send through the outbox.
- **`EnableRetryOnFailure` is not supported.** A context with a retrying execution strategy fails at startup. Give the
  batch consumer its own context type without that option. The failure policy also retries connection errors.
- **Isolation level.** You can pass `isolationLevel`. A serialization failure, snapshot update conflict or deadlock then
  follows the failure policy. The immediate conflict retries of [single messages](#transaction-isolation) do not apply.
- **SQL Server.** Keep batches below 5,000 messages, because SQL Server can lock the whole inbox table from about that size.
- **MySQL.** Do not catch a deadlock in the handler and continue. MySQL has already rolled back the transaction, so the
  whole batch fails and follows the failure policy.
- **Unsupported.** Sagas and `AddRelayerTenancy` fail at startup with a batch handler. So does any other middleware,
  including global middleware.

## Transaction isolation

Omitting `isolationLevel` keeps the provider default (normally Read Committed on PostgreSQL).
Pass the native `System.Data.IsolationLevel` when the handler needs a stronger invariant:

```csharp
consumer.EntityFrameworkCore<OrdersDbContext>("orders.billing",
    isolationLevel: System.Data.IsolationLevel.Serializable);
```

For single messages, with an explicit isolation level and no configured retrying EF execution strategy, Relayer uses
EF Core's native execution strategy to retry PostgreSQL serialization failures (`40001`) and
deadlocks (`40P01`) immediately, up to three retries per handling attempt. These conflicts can
originate in the inbox insert, handler, save or commit. Each replay runs the complete handler and
inner middleware in a fresh DI scope, DbContext and transaction. Conflicts within that budget do
not consume the ordinary failure policy's retries or dead-letter budget. Exhaustion raises EF's
`RetryLimitExceededException` into normal consumer failure handling; each ordinary retry gets a
new conflict budget. Other errors go directly to normal failure handling.

At Repeatable Read or Serializable, a duplicate inbox insert waiting on a transaction that commits
after its snapshot can raise `40001` instead of returning zero rows. A fresh attempt sees the
committed inbox row and skips the handler.

If the application configures a retrying EF execution strategy (for example `EnableRetryOnFailure`),
that strategy remains authoritative for classification, retry count and delays, including conflicts.
The default provider strategy classifies both conflict codes as transient. Relayer does not add a
second retry budget around it. With neither an explicit isolation level nor a retrying strategy,
the original transaction path and normal consumer failure policy are unchanged.

## SQL Server

Create the [SQL Server schema](sqlserver-store.md), register the context with `UseSqlServer`, and call
`SqlServerEntityFrameworkCore<TContext>` instead of `EntityFrameworkCore<TContext>`:

```csharp
using Microsoft.EntityFrameworkCore;
using Relayer;
using Relayer.Kafka;
using Relayer.Outbox.EntityFrameworkCore;

services.AddDbContext<OrdersDbContext>(options =>
    options.UseSqlServer(connectionString, native => native.EnableRetryOnFailure()));
services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.UseSqlServerOutbox<OrdersDbContext>(connectionString);
    relayer.Kafka("events", kafka =>
    {
        kafka.Options.Configure(o => o.BootstrapServers.Add("localhost:9092"));
        kafka.Consume("orders", consumer =>
        {
            consumer.Options.Group = "billing";
            consumer.SqlServerEntityFrameworkCore<OrdersDbContext>("orders.billing");
            consumer.Handler<OrderPlacedHandler>();
        });
    });
});
```

The inbox is automatic when the context has the [SQL Server outbox](ef-core-outbox.md#sql-server). Without an outbox,
pass `inbox: true`. The handler, redelivery, failure and retry rules on this page apply, with these differences:

- The consumer name has at most 256 UTF-16 code units and no trailing space. It is case-sensitive.
- The transaction uses Read Committed unless you pass `isolationLevel`. SqlClient keeps the last isolation level on a
  pooled connection, so Relayer sets the level for every delivery.
- With an explicit isolation level and no retrying execution strategy, Relayer retries deadlocks (error 1205) and
  snapshot update conflicts (error 3960) up to three times per handling attempt. `Snapshot` requires
  `ALLOW_SNAPSHOT_ISOLATION` on the database.
- A concurrent duplicate waits for the first delivery and then skips the handler. It does not raise a conflict at any
  isolation level.
- With `EnableRetryOnFailure`, Relayer verifies an unknown commit by the timestamp of this attempt's inbox row. For
  these consumers, `processed_at` can be up to 1.7 seconds later than the server time, which keeps the value distinct
  for each attempt.
- The inbox insert locks only the row of its own message, so handlers for different messages can run at the same time.
- [SQL Server maintenance](sqlserver-store.md#recovery-poison-rows-and-retention) deletes old inbox rows.
- [Sagas](../guides/sagas.md#sql-server) use this boundary through `SqlServerSaga`. The [trimming and Native AOT restriction](sqlserver-store.md) of the
  SQL Server packages applies.

## MySQL

Create the [MySQL schema](mysql-store.md#deployment-and-registration), register the context with an
[EF Core provider that uses MySqlConnector](ef-core-outbox.md#mysql), and call `MySqlEntityFrameworkCore<TContext>`
instead of `EntityFrameworkCore<TContext>`:

```csharp
using Microsoft.EntityFrameworkCore;
using MySqlConnector;
using Relayer;
using Relayer.Kafka;
using Relayer.Outbox.EntityFrameworkCore;

// The EF Core provider requires Allow User Variables on a data source.
await using var dataSource = new MySqlDataSource(
    "Server=localhost;Database=orders;User ID=app;Password=...;Allow User Variables=true");
var serverVersion = new MySqlServerVersion(new Version(8, 4, 0));

services.AddDbContext<OrdersDbContext>(options =>
    options.UseMySql(dataSource, serverVersion, native => native.EnableRetryOnFailure()));
services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.UseMySqlOutbox<OrdersDbContext>(dataSource);
    relayer.Kafka("events", kafka =>
    {
        kafka.Options.Configure(o => o.BootstrapServers.Add("localhost:9092"));
        kafka.Consume("orders", consumer =>
        {
            consumer.Options.Group = "billing";
            consumer.MySqlEntityFrameworkCore<OrdersDbContext>("orders.billing");
            consumer.Handler<OrderPlacedHandler>();
        });
    });
});
```

The inbox is automatic when the context has the [MySQL outbox](ef-core-outbox.md#mysql). Without an outbox, pass
`inbox: true`. The handler, redelivery, failure and retry rules on this page apply, with these differences:

- The consumer name has at most 768 UTF-8 bytes. Case and trailing spaces matter.
- The transaction uses Repeatable Read, the InnoDB default, unless you pass `isolationLevel`.
- With an explicit isolation level and no retrying execution strategy, Relayer retries deadlocks (error 1213) up to
  three times per handling attempt. Without either, a deadlock goes to normal failure handling.
- A deadlock rolls back the complete transaction, including the inbox row. Do not catch it in the handler and continue.
  Relayer checks the transaction before the commit, so the delivery fails and follows the failure policy. When the handler
  sent nothing through the outbox, this check needs one more round trip to the database. It cannot detect a deadlock in a
  session with `autocommit=0`.
- Do not run statements that commit implicitly, such as DDL or `TRUNCATE`, in the handler. The delivery then fails,
  although MySQL has kept the work.
- A concurrent duplicate waits for the first delivery and then skips the handler. If the first delivery rolls back, one
  waiting duplicate runs the handler. InnoDB can end other waiting duplicates with a deadlock, so enable retries.
- Handlers for different messages can run at the same time. There is one exception: when a duplicate runs after the
  first delivery rolled back, InnoDB keeps a gap lock until that handler ends. New inbox rows next to it wait.
- With `EnableRetryOnFailure`, Relayer verifies an unknown commit by the timestamp of this attempt's inbox row. For
  these consumers, `processed_at` can be up to 16 seconds later than the server time, which keeps the value distinct
  for each attempt. The database user needs `SELECT` on the inbox table.
- [MySQL maintenance](mysql-store.md#recovery-poison-rows-and-retention) deletes old inbox rows.
- [Sagas](../guides/sagas.md#mysql) use this boundary through `MySqlSaga`.

## Redelivery and failure

The original message ID must be a non-empty UUIDv7. Invalid identities enter normal consume failure
handling before invoking the handler or writing to the database. The database's unique key on
consumer and message ID coordinates concurrent instances: a second insert waits for the first transaction. If the first
commits, the duplicate skips the handler and completes normally. If it rolls back, the waiting
delivery inserts its own inbox row and runs the handler.

Handler errors, failed saves, failed outbox writes and cancellation roll back the transaction before
normal failure handling. PostgreSQL discards a transaction after any failed statement, even if the handler catches
the exception from a raw SQL command; the delivery then fails with error `25P02` instead of completing without its work.
A requested `ISettlementFeature.Retry` or `DeadLetter` also rolls back
business changes, inbox and outbox; `Complete` commits. `RequestedDisposition` exposes the pending
request to transaction middleware; custom `ISettlementFeature` implementations must supply this
property. Make settlement requests before the handler and inner middleware
return. Before committing, the boundary requests `Complete` when no outcome is pending, including
for duplicates. The one-request-per-attempt rule then rejects further requests during scope disposal
with `InvalidOperationException`; disposal cannot retry or dead-letter already committed work. A
disposal error prevents native settlement, and redelivery acknowledges the committed duplicate.
This also applies with native EF retries enabled: cleanup errors propagate without retrying the
transaction or entering the consumer handler-failure policy, even when the error is transient.
An acknowledgement failure after commit leaves durable data
intact, and redelivery skips the handler. Commit failures with an unknown outcome remain safe to
redeliver: the committed inbox row determines whether the handler runs again.

On Kafka, the record's offset is committed only after this transaction commits. Broker-backed crash tests
kill the consumer before and after the database commit and check that the replay writes business rows,
inbox rows and outbox rows once. See [Kafka to a database](../transports/kafka.md#kafka-to-a-database).

Each suppressed duplicate records `relayer.inbox.duplicates` on the registered `Relayer` meter,
with the stable consumer name under `relayer.consumer`. Message IDs are never metric dimensions.

## EF Core connection retries

Contexts configured with `EnableRetryOnFailure` are supported for single-message handlers, including contexts shared with HTTP
request handlers. [Batch handlers](#batch-handlers) reject them. Relayer runs the complete handler and inner middleware through EF Core's native
execution strategy. Each transient-fault retry uses a fresh DI scope, DbContext and transaction;
failed-attempt business writes, inbox rows and outgoing rows roll back together. Configure the native
provider's retry count and delays as usual. Non-transient handler errors still follow
[Relayer's consumer failure policy](../guides/failure-handling.md).

When a transient commit error leaves its outcome unknown, the strategy checks the inbox row and
the attempt's PostgreSQL transaction ID on a fresh connection. Confirmation that this attempt
committed completes processing without replaying the handler and flushes its buffered direct sends.
A failure before commit bypasses verification. If a duplicate committed the same message after
an attempt rolled back, the normal inbox check suppresses that message on retry and the failed
attempt's direct sends are discarded. Each native attempt uses the outbox configuration of its fresh
scoped DbContext, including reloaded schema and prefix.

Retrying inbox consumers use PostgreSQL's transaction status functions, available since PostgreSQL 13.
Enable the inbox through `AddRelayerOutbox` or explicitly through `inbox: true` to verify commits.
Without an inbox, unknown commits can replay business work. Keep external side effects idempotent
even with an inbox. Database rollback cannot undo an HTTP call.

The provider-default path without configured retries retains its original transaction middleware. Retrying contexts additionally
use native strategy callbacks and a fresh scope per attempt.

## PostgreSQL Serializable isolation

The real-PostgreSQL `SerializableIsolationTests` test uses the consumer's
`isolationLevel: IsolationLevel.Serializable` option and checks the server's actual isolation level before the inbox
insert. With 16 concurrent writers in 32 synchronized batches, distinct UUIDv7 inbox keys and one
outgoing row per transaction, all 512 attempts committed: zero `40001` serialization failures and
zero `40P01` deadlocks, matching the 512-attempt control without inbox/outbox statements. Direct
dispatch, recovery sweeps and retention deletes operate while writer transactions remain open.
A transaction-start counter rejects replay, so conflict retries cannot mask a failed attempt.
See the [outbox measurement](ef-core-outbox.md#postgresql-serializable-isolation) for versions,
method and the other enqueue paths.

This bounded result for unrelated business rows and distinct inbox keys is not a guarantee against
all Serializable conflicts. In particular, a duplicate inbox key committed after a Serializable
snapshot can make `INSERT ... ON CONFLICT DO NOTHING` raise `40001`, rather than return zero rows.
That case requires a fresh whole-transaction attempt which sees the committed inbox row. Application
read/write dependencies can also cause failures. The [isolation option](#transaction-isolation)
replays these conflicts within a bounded budget in fresh scopes; the provider-default path remains
Read Committed and does not opt into conflict-specific replay.

## Boundaries

Use one database boundary per consumer. The middleware owns transaction completion: handlers must
not commit, roll back, dispose or replace its transaction, use a different database connection for
their durable work, or settle the native message themselves. Save changes in the selected context;
Relayer does not call `SaveChanges` on your behalf. External HTTP calls and direct broker sends are
outside the database transaction and need their own idempotency.

Context pooling and ambient transactions are unsupported. Composition rejects
pooled contexts and other providers for fixed stores. With `AddRelayerTenancy`, composition does not
resolve a DbContext; the same validation runs against the selected context in each delivery/retry scope,
before opening its transaction. Authorize incoming tenants in the scoped factory before selecting resources;
see [native tenant store selection](tenant-stores.md#consumer-and-dispatch-boundary). Both EF Core transient retries and Relayer consumer retries
run whole attempts in fresh scopes and DbContexts. Register scoped services for the lifetime of a delivery;
do not share a scope concurrently. Configure [inbox retention and cleanup](postgres-maintenance.md)
to bound retained history; deleting a row ends its deduplication protection.
