---
title: SQL Server durable store
description: "SQL Server ADO.NET/Dapper transactions, commit-triggered dispatch, leased recovery, poison isolation and bounded retention."
---

See the [database integration support matrix](outbox-stores.md#database-integration-support) for EF Core and ADO.NET inbox/outbox availability.

`Relayer.Outbox.SqlServer` implements the [durable store contract](outbox-stores.md) using
`Microsoft.Data.SqlClient` and SQL Server's native connection pooling. It supplies reads, atomic claims,
renewal, completion, failure persistence, eligible backlog counts and scoped ADO.NET/Dapper transaction
enlistment, opt-in consumer inbox deduplication, unordered dispatch, leased recovery, poison isolation,
retention and ordered dispatch with fenced lane leases. To send through a `DbContext`, add
`Relayer.Outbox.SqlServer.EntityFrameworkCore`; see [EF Core on SQL Server](ef-core-outbox.md#sql-server).
PostgreSQL's worker registrations do not accept this provider.
Registering a durable store alone does not make `ISender` transactional.

**Native AOT and trimming are currently unsupported for SQL Server runtime operations.** The store uses
Microsoft.Data.SqlClient 8.0.0. Earlier strict .NET 10 Native AOT publish checks with SqlClient 7.1.1
failed with IL2026, IL2057, IL2067 and IL2070 in authentication, configuration
and diagnostics code.
Outbox/store construction and registration carry `RequiresUnreferencedCode` and `RequiresDynamicCode` diagnostics; see
[the upstream Native AOT issue](https://github.com/dotnet/SqlClient/issues/1947).
Schema SQL/options remain AOT safe. This restriction is specific to this optional native provider.

## Deployment and registration

Write the initial schema with your application's deployment tooling. The script creates the outbox and inbox
tables, pending and ordered indexes, and a filtered `(lane, seq)` parked-row index. It also creates the native
insert sequence, maintenance leases, a separate `ordered_leases` membership table, and the dead-letter
table and retention indexes. The script sets the SQL Server options required to create filtered indexes,
so ODBC `sqlcmd` can apply it with default settings.

If a deployment stops before creating all indexes, rerun the script to create the missing indexes on outbox
tables that already have the insert sequence. Existing column and index definitions stay as deployed.
The filtered `outbox_parked_idx` includes `ordering_key` for the parked-key check. The filtered
`outbox_pending_idx` includes `deliver_at`, `claim_expires_at` and `created_at` so the recovery sweep
can check eligibility before reading message bodies. To update existing indexes, recreate them in your
migration using the definitions from the generated script and your configured prefix.

The insert sequence uses `CACHE 1000`. Earlier versions created it with `NO CACHE`, which makes SQL Server flush its
log once for every unordered message in a commit, so large commits are slow. To fix an existing deployment, rerun the
script, which needs `ALTER` permission on the sequence, or run this in your migration:

```sql
ALTER SEQUENCE [dbo].[relayer_outbox_sequence] CACHE 1000;
```

This example uses the default schema and prefix. The change does not restart the sequence.

Use the explicit upgrade below for pre-sequence tables. Your application owns schema evolution and rollback.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.SqlServer;

var options = new SqlServerOutboxOptions
{
    Schema = "messaging", // null selects dbo
    TablePrefix = "orders_",
    Lanes = 32,
    MaxDispatchAttempts = 10
};
var sql = SqlServerOutboxSchema.CreateScript(options);
// Execute sql through your normal deployment tooling before using the store.
services.AddRelayerSqlServerOutboxStore("orders", connectionString, options);
```

To review the SQL or run it in your own deployment, print the same script with the
[`dotnet relayer` tool](postgres-schema.md#print-sql):

```shell
dotnet relayer db script --provider sqlserver --schema messaging --prefix orders_
```

The default schema is `dbo` and the default prefix is `relayer_`.

Resolve `IOutboxStore` with `GetRequiredKeyedService<IOutboxStore>("orders")` inside a DI scope.
Store names are explicit and case-sensitive. Each scope gets a separate instance; await each operation
before starting another on that instance. The native connection string passes through unchanged, including
pooling, authentication and encryption settings. Connections return to SqlClient's pool after each operation.
SqlClient 8.0 enables `MultiSubnetFailover` by default for eligible TCP connections. Pool acquisition
and login share one `Connect Timeout` budget, so a busy pool can leave less time to log in.
See the [SqlClient 8.0 release notes](https://github.com/dotnet/SqlClient/releases/tag/v8.0.0).
Schema and prefix options are immutable. Identifiers are escaped, with a 128 UTF-16 code unit limit for
each schema, table and index name. Keep deployment and registration options identical.

The optional `Relayer.HealthChecks` package can adapt this named store through
`AddRelayerOutboxHealthProvider("orders")`; see [health checks](../guides/health-checks.md).

## ADO.NET and Dapper transactions

Register one scoped enlistment using the options and database connection string from schema deployment:

```csharp
using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Outbox.SqlServer;

services.AddRelayerSqlServerOutbox(options);

// In an application DI scope:
var outbox = serviceProvider.GetRequiredService<SqlServerOutbox>();
var sender = serviceProvider.GetRequiredService<ISender>();
await using var transaction = await outbox.BeginTransactionAsync(connectionString);
await transaction.Connection!.ExecuteAsync(
    "INSERT INTO orders (id) VALUES (@Id)", new { Id = order.Id }, transaction);
await sender.SendAsync(new OrderPlaced(order.Id));
await transaction.CommitAsync();
```

`BeginTransactionAsync` returns `DbTransaction`. Create business commands or call Dapper through
**`transaction.Connection`**, passing this transaction. SqlClient commands accept only `SqlTransaction`;
the connection view creates native commands and unwraps the matching transaction. Commands created on
the original `SqlConnection` cannot accept the wrapper. Native parameters, command settings and isolation
levels pass through unchanged.

An overload accepts an already open, caller-owned `SqlConnection`; it stays open after completion.
The connection-string overload owns its pooled native connection and disposes it after completion,
without changing native configuration. Disposing the borrowed connection view does not close that
connection. Commit, rollback and transaction disposal support synchronous and asynchronous calls.
Disposing the enlistment scope abandons an unfinished transaction.

Inside an active transaction, `ISender.SendAsync` and `SendViaOutboxAsync` copy the original envelope
into reusable owned buffers. No broker send occurs. Commit writes all rows through native `SqlBulkCopy`
with `CheckConstraints` and `FireTriggers`, using the **same native transaction** as business commands,
then commits. Defaults initialize dispatch state. Large batches do not create one SQL parameter per
field or hit the 2100-parameter limit. Rollback, disposal, insertion failure and cancellation discard
buffered rows and roll back uncommitted business writes. Start another unit after completion; old
commands cannot attach to it. A lost commit acknowledgement can still have committed, so use application
idempotency for unknown outcomes.

Bulk writes retain SqlClient's independent `BulkCopyTimeout` default of **30 seconds**.
A business command's `CommandTimeout` (including Dapper's timeout) and the connection string's
`Command Timeout` do not change that limit. Relayer does not infer a bulk-copy timeout from a business
command: several commands in the same transaction can have different timeouts. This preserves
[native SqlClient bulk-copy behavior](https://github.com/dotnet/SqlClient/blob/v7.1.1/src/Microsoft.Data.SqlClient/src/Microsoft/Data/SqlClient/SqlBulkCopy.cs#L174).
Size application transactions so their bulk write fits this limit under expected database contention;
if a timeout occurs, the unit rolls back rather than committing business writes alone.

Options are init-only. `AddRelayerSqlServerOutbox(configurationSection)` binds `Schema`, `TablePrefix`
and positive `Lanes` without runtime reflection, validates at host startup, and reloads for new scopes.
Relayer's validation runs alongside application validators in either registration order.
Keep the lane count identical across writers. Lanes use the UTF-8 ordering key's FNV-1a hash modulo
`Lanes`, matching PostgreSQL. One scoped `IOutboxEnlistment` integration is allowed.

Successive configuration registrations combine their sections. A later section overrides keys it supplies.
Reloading a contributing section refreshes the options monitor. A new scope reads the combined settings and resolves
fresh validator dependencies, while an existing scope keeps its resolved snapshot.

Use one unit at a time per scope. Ambient `TransactionScope`, nested transactions and savepoints are
rejected. Do not complete native transactions, close native connections or issue SQL transaction-control
commands behind the wrapper. Native per-send callbacks cannot be persisted. Transaction enlistment alone
installs no worker, retry or scheduler; see [scheduled sends](#scheduled-sends). Cancellation is passed to SqlClient; some server-side bulk-copy waits can end
only when the server responds or the native timeout expires ([SqlClient #4965](https://github.com/dotnet/SqlClient/issues/4965)). Cancellation before native commit still
rolls back the complete unit.

### Scheduled sends

Set `DeliverAt` on a send to store the message now and deliver it later:

```csharp
await sender.SendAsync(new PaymentReminder(orderId),
    options => options.DeliverAt = DateTimeOffset.UtcNow.AddDays(1));
```

A hosted worker delivers the message after that time. Register the worker that matches the send:

- Without an ordering key: [`AddRelayerSqlServerMaintenance`](#recovery-poison-rows-and-retention).
- With an ordering key: [`AddRelayerSqlServerOrderedDispatch`](#ordered-dispatch).

The worker must use the outbox's server, database, schema and table prefix. Ordered dispatch also needs the same
lane count. Name the database (`Initial Catalog`) in the worker's connection string. Relayer compares the
`Data Source` text and the database name when the transaction begins, so use the same spelling in both connection strings.
Direct dispatch does not deliver future messages.

Without a matching worker in the same service provider, the send fails before it is stored, and the error names the
registration to add. In a writer-only process, use a transport with native scheduling through `SendWithoutOutboxAsync`,
or send from the process that hosts the workers.

SQL Server's clock decides when a message is due. Maintenance delivers it on the next sweep, and never earlier than
`RecoveryDelay` after the send (30 seconds by default). Ordered dispatch delivers it on the next poll. A scheduled
message at the head of a lane holds back the later messages in that lane.

## Atomic consumer inbox

Register the scoped outbox above, deploy its schema, then register the SQL Server consumer boundary
first in the consume pipeline:

```csharp
pipeline.SqlServer("orders-v1", connectionString, inbox: true);

// Inside a handler, inject SqlServerOutbox and ISender:
var transaction = outbox.CurrentTransaction!;
await transaction.Connection!.ExecuteAsync(
    "INSERT INTO orders (id) VALUES (@Id)", new { Id = order.Id }, transaction);
await sender.SendAsync(new OrderPlaced(order.Id));
// Relayer owns commit, rollback and disposal.
```

`inbox` defaults to `false`; enable it explicitly to deduplicate. Use a stable consumer name across
replicas and restarts, at most 256 UTF-16 code units with no trailing space. Names are case-sensitive.
Deduplication requires the original nonempty UUIDv7 message ID and keys it by consumer. The inbox uses
`uniqueidentifier` for equality only; the outbox's RFC byte ordering remains unchanged.

The boundary opens one native read-committed transaction. The inbox table's primary key serializes
competing deliveries of the same identity. A committed key
skips handling and increments `relayer.inbox.duplicates`; rollback permits redelivery to run the handler.
Duplicate detection uses an explicit SQL result and works when connections inherit `SET NOCOUNT ON`.
Business writes through `CurrentTransaction.Connection`, inbox identity and outgoing rows commit
atomically before broker settlement. An acknowledgement failure can redeliver committed work safely.
Handler failures, cancellation and requested retry/dead-letter outcomes roll back before existing failure
handling and settlement. Cancellation during an inbox lock wait can surface SqlClient’s native
`SqlException` server-attention error instead of `OperationCanceledException`; rollback still completes
before the failure leaves the boundary. Completion is requested before commit when none is pending; scope disposal
cannot change an already durable outcome.

Each delivery locks only its own inbox row until the transaction ends. A concurrent delivery of the same message waits
for that row. Deliveries of different messages do not wait for each other in the inbox. They can still wait for each
other on the business rows that their handlers change.

When two deliveries of one message start at the same moment, SQL Server can raise a duplicate key error (2627) inside
the inbox statement. The statement handles it, so it does not reach the failure policy. It can still appear in SQL Server
Extended Events.

Do not commit, roll back, dispose or replace the consumer transaction inside the handler. Commit and
rollback calls are rejected, while premature disposal rolls back and causes handling to fail. Business
commands must use the borrowed connection, and must not issue SQL transaction-control commands or
close its native connection. Nested boundaries and ambient transactions are unsupported. This integration
supports ADO.NET/Dapper only. For EF Core, use the [EF Core consumer inbox](ef-core-inbox.md#sql-server).
[Saga persistence](../guides/sagas.md#sql-server) needs the `Relayer.Sagas.SqlServer.EntityFrameworkCore` package. There is no
provider retry strategy or automatic conflict replay: existing failure handling receives native failures.
The connection string selects one fixed database per pipeline; outbox options select its deployed schema and prefix at composition.
Changing schema or prefix requires rebuilding the pipeline; a mismatching scope fails before opening its transaction. Native AOT/trimming restrictions above apply to this boundary too.

Retain inbox keys for as long as messages can be redelivered. SQL Server maintenance can clean up inbox keys;
deleting a key allows that identity to execute again. Outgoing messages still require the separately registered
dispatcher and recovery described below.

### Batch handlers

The same boundary works on a consumer with a [batch handler](../guides/handlers.md#batch-handlers). One transaction then
surrounds each handler call:

```csharp
kafka.Consume("orders", consumer =>
{
    consumer.Options.Group = "billing";
    consumer.Batch(100, TimeSpan.Zero);
    consumer.ConfigurePipeline(pipeline => pipeline.SqlServer("billing", connectionString, inbox: true));
    consumer.Handler<CreateInvoices>();
});

public sealed class CreateInvoices(SqlServerOutbox outbox, ISender sender) : IBatchHandler<OrderPlaced>
{
    public async ValueTask<BatchResult> HandleAsync(Batch<OrderPlaced> batch, CancellationToken cancellationToken)
    {
        var transaction = outbox.CurrentTransaction!;
        var invoices = batch.Items.Select(item => new { item.Message.OrderId });
        await transaction.Connection!.ExecuteAsync(new CommandDefinition(
            "INSERT INTO invoices (order_id) VALUES (@OrderId)", invoices, transaction,
            cancellationToken: cancellationToken));

        foreach (var item in batch)
        {
            await sender.SendAsync(new InvoiceCreated(item.Message.OrderId), cancellationToken: cancellationToken);
        }

        return BatchResult.Success;
    }
}
```

Dapper runs this insert once for each invoice. For large batches, use one set-based statement.

- **Duplicates.** Relayer records all message IDs in one round trip. The handler gets only the messages that were not
  handled before, so its batch can be smaller than the received one. A message that appears twice in a batch reaches the
  handler once. If nothing is left, the handler does not run.
- **Failures.** One transaction cannot keep the work of some messages and discard the rest. When you call `item.Fail`, or
  request a retry or dead-letter for one message, the whole batch rolls back. A requested outcome still applies to its own
  message. Every other message follows the [failure policy](../guides/failure-handling.md), including those that your
  handler finished. Configure in-process retries, so that a batch gets another chance after one bad message. When the
  retries are used up, the policy moves on all messages of the batch, for example to the dead-letter queue. Use smaller
  batches, or a single-message handler, when single messages fail often.
- **Unreadable messages.** A message that cannot be deserialized, or has no UUIDv7 ID, fails alone before the handler
  runs. The rest of the batch continues.
- **Overlapping batches.** If another instance is handling some of the same messages, the batch waits for that transaction.
  Relayer records IDs in a fixed order, so that overlapping batches do not deadlock on them. Your own statements can still
  deadlock. SQL Server then ends one transaction, and that batch follows the failure policy.
- **Different messages.** Batches without a common message do not wait for each other in the inbox. Keep batches below
  5,000 messages: from about that size, SQL Server can
  [lock the whole table](https://learn.microsoft.com/sql/relational-databases/sql-server-transaction-locking-and-row-versioning-guide#lock-escalation)
  instead of single rows.
- **Circuit breaker.** On a transport whose batch handlers support a [circuit breaker](../guides/failure-handling.md), it
  counts every message that rolled back as a failure, so one bad message can count for its whole batch. If the circuit
  opens, those messages return to the queue, stream or subscription without a dead-letter copy. Messages that were already handled still complete.
  A Kafka circuit breaker holds the rolled-back messages instead, and tries them again after the break.
- **Other middleware.** The boundary must be the only middleware of a batch consumer, including global middleware.

## Commit-triggered unordered dispatch

Deploy the schema first. Select a named worker explicitly in the scoped outbox options:

```csharp
var options = new SqlServerOutboxOptions
{
    Schema = "messaging",
    TablePrefix = "orders_",
    Lanes = 32,
    MaxDispatchAttempts = 10,
    DispatchStoreName = "orders"
};
services.AddRelayerSqlServerOutbox(options);
services.AddRelayerSqlServerDirectDispatch("orders", connectionString, options,
    new SqlServerDirectDispatchOptions
    {
        QueueCapacity = 256,
        BatchSize = 100,
        ClaimDuration = TimeSpan.FromSeconds(30)
    });
```

Register the named `ITransport` services used by the stored routes and start the application's host.
The registration adds a hosted worker and a keyed `IOutboxStore`. It does not create tables.
Writer and dispatcher must use the same schema, prefix and database; mismatches fail before starting
the writer transaction. The dispatcher connection string must specify `Initial Catalog` (or `Database`),
with the database's exact spelling. Server aliases must match the writer's native `DataSource`.
This validates caller-owned connections, including `ChangeDatabase`, without opening another pooled
connection or relying on a login's default database. `DispatchStoreName` is optional: without it, transactions only persist messages.
The configuration overload for transaction enlistment also binds `DispatchStoreName`.
For direct dispatch and maintenance, `ClaimDuration` must be greater than zero and at most
1,000,000 days in both code and configuration.

After a successful synchronous or asynchronous commit, unordered buffers move to a bounded
in-process queue. The committing scope can end or begin another transaction while the worker sends.
No activity or scoped service travels with the queued buffers. Native endpoint capabilities and
`BatchSize` bound each send; single messages use `SendAsync`, groups use `SendBatchAsync`.
`SqlBatch` groups fenced claim and completion statements through the native client. Claims use fresh
tokens. SQL Server UTC determines when a stored schedule is due and whether a claim is still live.
Completion deletes only rows still owned by the live token. An expired claim leaves the row available
for later recovery, even if the broker accepted the message. Delivery remains at least once.
Failed sends follow the [failure classifier](#failed-sends). By default they record the error, increment a diagnostic attempt count
(saturating at 30), and release live claims with a durable `deliver_at` deadline based on SQL Server UTC.
Retry delays start at one second, double after each failed send and stop growing at five minutes.
Native clients still own retries within each send. See batch failure isolation below. A completion
failure after a successful send retains the claim without incrementing send attempts.

**This worker does not poll or recover rows.** Ordered rows, future schedules, overflow and commits
after shutdown remain durable. A full or stopped queue attempts to log an error. A logging failure leaves
the commit result intact. Shutdown drains queued work until the host's cancellation deadline. Hosted
[RabbitMQ](../transports/rabbitmq.md) publishers stay available during this drain regardless of registration
order. Applications must register the maintenance worker below to recover missed sends and to accept
[scheduled sends](#scheduled-sends).

Commit notification is local to this process. It does not enable Service Broker or query notifications,
create conversation queues or claim cross-process wakeup support. Application-owned native Service Broker
configuration remains separate from this worker.

## Recovery, poison rows and retention

Deploy `SqlServerOutboxSchema.CreateScript(options)` explicitly, including on existing stores: it now
creates missing `outbox_dead`, `outbox_sent` and `leases` tables and retention indexes without changing existing columns.
Register a named worker using the connection string and store settings from the direct-dispatch example:

```csharp
services.AddRelayerSqlServerMaintenance("orders", connectionString,
    new SqlServerMaintenanceOptions
    {
        Schema = options.Schema,
        TablePrefix = options.TablePrefix,
        MaxDispatchAttempts = options.MaxDispatchAttempts,
        BatchSize = 100,
        RecoveryDelay = TimeSpan.FromSeconds(30),
        SweepInterval = TimeSpan.FromSeconds(5),
        LeaseDuration = TimeSpan.FromSeconds(30),
        ClaimDuration = TimeSpan.FromSeconds(30),
        CleanupInterval = TimeSpan.FromMinutes(1),
        CleanupBatchLimit = 10,
        DeadRetention = TimeSpan.FromDays(30),
        InboxRetention = TimeSpan.FromDays(7)
    });
```

An `IConfiguration` overload snapshots the same init-only properties into named Options settings.
`SweepInterval` and `CleanupInterval` must each be greater than zero and at most 4,294,967,294 ms.
Use `"infinite"` for either retention in configuration, or `null` in code, to disable that cleanup.
Keep the inbox retention window longer than the application's replay horizon: deleting a key permits
that message to run again.

If subtracting `RecoveryDelay`, `DeadRetention`, or `InboxRetention` from the SQL Server UTC clock
puts the cutoff before January 1, year 1, that recovery or cleanup query matches zero rows.

Hosted maintenance waits for the application to finish starting before claiming rows.
By then, hosted transports have finished starting, regardless of registration order.

Each recovery pass uses SQL Server UTC to read and claim at most `BatchSize` due, unordered pending
rows older than `RecoveryDelay`, using a fixed UUID high-water mark before wrapping. The worker
revisits failed, previously claimed and newly due older rows even while newer rows arrive. Nonempty passes continue immediately, committing and releasing
transaction admission between bounded batches. `SweepInterval` (five seconds by default) is the idle delay
after exhausting the fixed scan, losing admission, or a pass error. Failed rows are attempted at most once
per scan; locked, scheduled and otherwise ineligible rows do not cause a retry loop. Cleanup is checked
between batches.
Ordered lanes and parked rows remain untouched.
This registration also enables unordered [scheduled sends](#scheduled-sends).
Recovery reuses direct dispatch's endpoint grouping, capability cache and fenced claims in one database
transaction. A crash or database error rolls back the whole pass, including completions for messages
already accepted by the broker; those messages can all replay with their original identities. Delivery
is at least once. Recovery decrements `relayer.outbox.pending`, and records `relayer.outbox.dead_lettered`
for rows it moves to dead storage, only after the pass commits; a rolled-back pass publishes neither. Row locks remain held through native sends until the pass commits or rolls back.
Maintenance also refreshes the
[`relayer.outbox.dead.depth` and `relayer.outbox.parked.depth` gauges](../guides/telemetry.md#outbox-depth-gauges)
for alerts that stay raised until dead or parked rows are handled.

Separate durable `sweeper` and `cleanup` leases use the database clock. Native transaction application
locks serialize connected passes without waiting behind another leader. Acquisition and renewal round
`LeaseDuration` up to a whole millisecond for the persisted deadline. Graceful shutdown releases
owned leases. The lease release timeout also uses `LeaseDuration` rounded up to a whole millisecond.
Choose `ClaimDuration` above database and broker latency. These workers poll; they
do not enable Service Broker, query notifications or CDC.

Each pass refreshes its leadership lease on acquisition. An empty pass that takes less than a quarter
of `LeaseDuration` keeps that deadline. All other passes renew at completion.

Malformed encoded headers are transferred immediately to `outbox_dead`, with the raw payload and an
actionable `last_error`, and logged as an error with the message ID and that reason.
Recovery can quarantine these rows and dispatch other eligible rows in the
same pass when the outbox table has `AFTER UPDATE` or `AFTER DELETE` audit triggers that do not return
result sets. Recovery records missing transports and invalid endpoint capabilities as failed
attempts without stalling unrelated groups. These preparation failures use
`MaxDispatchAttempts` (default 10). Unordered rows that exhaust this budget leave the outbox.

### Failed sends

When a send fails after the native client's own retries, direct dispatch, recovery and ordered dispatch ask the
registered `IFailureClassifier` what to do:

| Action | Unordered message | Ordered message |
| --- | --- | --- |
| `Retry` | Stays pending and is sent again after a stored delay | The same, and its lane waits |
| `DeadLetter` | Moves to `outbox_dead` | Is parked and copied to `outbox_dead`. Later messages with its key wait until you [redrive or purge it](#inspect-redrive-and-purge-dead-rows) |
| `Discard` | Is deleted without a dead copy or a `sent` record | The same, and the next message is sent |

The delay starts at one second and doubles up to five minutes. Retried sends never use up `MaxDispatchAttempts`, also after a
worker is replaced.

When a batch of unordered messages fails, the worker logs the batch error and sends each message again on its own.
If such a single send also fails and the classifier returns `Discard`, the worker logs that error with the message ID,
because no row keeps it. For `Retry` and `DeadLetter` the row keeps the error, so an outage does not add a log entry per message.

Register rules that tell permanent broker rejections from outages. For example, with Azure Service Bus:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer;

services.AddSingleton<IFailureClassifier>(new FailureClassifierBuilder()
    .On<Azure.Messaging.ServiceBus.ServiceBusException>(FailureAction.DeadLetter,
        static (error, _) => !error.IsTransient)
    .Build());
```

Failures that match no rule, and all failures without a registered classifier, use `DefaultFailureClassifier`: contract
failures are dead-lettered and everything else is retried until it succeeds. A broker outage therefore recovers by
itself, but a permanent rejection without a rule is retried forever and, for an ordered message, blocks its lane.

:::note Changed default
Earlier versions ignored the classifier and counted every failed send against `MaxDispatchAttempts` unless
`RetrySendFailure` was set. To keep that limit, set `RetrySendFailure = static _ => false`.
:::

The same registration also classifies handler failures of consumers that have no classifier of their own, so check that its
rules suit failed sends too.

The classifier is resolved in a new DI scope for each failure. It receives the message ID, stable type, headers and
attempt, and the scope's `TenantContext` has the message's tenant. If the classifier throws, cannot be created or returns
an undefined action, the worker logs an error and `DefaultFailureClassifier` decides on the original send failure. If the
claim expires before the decision is stored, the message stays pending and can be sent again.

The ordered and recovery workers call the classifier inside their database transaction. Keep it fast, and do not query the
outbox tables from it: the transaction holds locks on them.

`RetrySendFailure` on `SqlServerOutboxOptions`, `SqlServerMaintenanceOptions` and `SqlServerOrderedDispatchOptions` replaces
the classifier for that worker. If it returns true, the send is retried as above. If it returns false or throws, the failure
counts towards `MaxDispatchAttempts`, and the message is then dead-lettered or parked. Set the same predicate on every worker.

After a batch fails, direct and recovery dispatch try each unconfirmed row once with native
`SendAsync` under its original live claim. Confirmed native successes (including SQS/SNS response
entries) complete without another send. Only a failed single send is classified against that row;
healthy neighbours complete independently. At most `BatchSize` single sends follow a failed batch.
Cancellation stops isolation, and no new send starts after known claim expiry. Native acceptance can
be uncertain, so isolation can duplicate delivery under at-least-once semantics.
Explicit low-level `RecordFailureAsync` calls retain the poison transition. Completion errors after broker
success do not consume send attempts.
Grant the store's database principal `INSERT` and `UPDATE` permissions on the dead table for
terminal failure recording.

### Retention cleanup

Dead rows expire from their failure time and inbox records from their processing time.
Pending and parked outbox rows never expire; dead payloads referenced by parked rows are protected.
Cleanup visits each enabled table in rounds, deleting at most `BatchSize` rows per statement and
at most `CleanupBatchLimit` batches per table per turn (default 10, range 1–100). A table stops for
that turn when a delete removes fewer than `BatchSize` rows. Each batch commits and releases its
connection and native admission lock before the next batch rechecks leadership. Cancellation or
lease loss stops further admission; already committed batches remain deleted. The first table
rotates between turns so a busy table cannot repeatedly prevent other tables from making progress.
The same batch limits apply when SQL Server sessions use `SET NOCOUNT ON`.

Idle cleanup follows `CleanupInterval` independently of `SweepInterval`. A retention cutoff before
the earliest `datetime2` timestamp leaves that table intact, and cleanup continues with the other
enabled tables. A failed cleanup waits for `CleanupInterval` before retrying. Recovery continues
from its current scan position.
The error entry names the job that failed: `sweeper` (recovery), `cleanup`, `depth` (dead-letter
counts) or `lease release`. Only a `sweeper` failure delays recovery of missed sends.
A full final batch schedules another cleanup after the next recovery sweep, rather than waiting
`CleanupInterval`. Recovery therefore gets a turn even under sustained expiry. Once all tables have
returned a partial batch, cleanup returns to `CleanupInterval`. These limits bound work admitted per
turn, not database latency; native command timeouts and cancellation still govern a blocked delete.
They are not a measured cleanup capacity guarantee. Tune the limits for your workload and monitor
retained row counts and database load.

System-clock idle waits round fractional milliseconds up. A custom `TimeProvider`
with finer timer precision receives the exact remaining wait.

### Sent-message history

By default the worker deletes a row after the broker accepts its message, and nothing records that it was sent. To keep a
small record of each sent message, set `RetainSentMessages = true` on the `SqlServerOutboxOptions` passed to direct
dispatch and to every durable store, and on `SqlServerOrderedDispatchOptions` and `SqlServerMaintenanceOptions`:

```csharp
services.AddRelayerSqlServerDirectDispatch("orders", connectionString,
    new SqlServerOutboxOptions { RetainSentMessages = true });
services.AddRelayerSqlServerMaintenance("orders", connectionString,
    new SqlServerMaintenanceOptions
    {
        RetainSentMessages = true,
        SentRetention = TimeSpan.FromDays(7)
    });
```

With `UseSqlServerOutbox<TContext>`, set it on the ordered dispatch and maintenance options; direct dispatch then uses it
too. Registration fails when workers in one application use different values for the same server, database, schema and
table prefix. Relayer cannot compare workers in separate processes, so configure those identically yourself.

Name the database (`Initial Catalog` or `Database`) in every worker's connection string. Direct dispatch and maintenance
require it, but ordered dispatch accepts a connection string without it and is then left out of this comparison, because
the database is unknown until login. Use the same `Data Source` text and database spelling too: Relayer does not detect
that two server aliases, or two spellings of a database name, mean the same database. A worker that is not compared and
has the option off leaves its sent messages out of the history without a startup error.

Rerun the [schema script](#deployment-and-registration) before you enable the option on an existing database, or call
`CreateRelayerSqlServerSchema` from a new [EF Core migration](ef-core-outbox.md#sql-server-migration). The script adds the
`outbox_sent` table, which holds only the message ID, destination and `sent_at`.

The worker records the message in the same SQL statement that deletes its row, so a worker that lost its claim records
nothing, and a pass that rolls back keeps neither change. A message that is sent again after a crash has one record. If
your application reuses a message ID, each completed send has its own record.

SQL Server does not allow enabled triggers, foreign keys or check constraints on a table that this kind of statement
writes to. Do not add them to `outbox_sent`. Every worker login needs `INSERT` on the table, and the maintenance login
also needs `SELECT` and `DELETE`. Each worker runs a completion that matches no rows when it starts. A missing table, a missing
permission or a trigger therefore fails startup instead of failing after a message was sent.

Maintenance deletes records older than `SentRetention` (seven days by default, and always positive) with the batch limits
described above. Keep maintenance running with `RetainSentMessages` enabled while records exist. If you disable the
option, existing records stay until you delete them.

When the option is disabled, workers run the same SQL as before and do not need the table. When it is enabled, each
message adds one metadata row and one index entry in the same round trip. `SqlServerOutboxClaimBenchmarks` and
`SqlServerOrderedDispatchBenchmarks` compare both settings. [Message lookup](#find-a-missing-message) can report these
records.

## Storage and UUID ordering

The outbox columns match `OutboxRecord`: `id`, `lane`, `ordering_key`, `transport`, `destination`,
`message_type`, `headers`, `body`, `created_at`, `deliver_at`, `attempts`, `last_error`, `tenant_id`,
plus `seq`, `status`, `claim_token` and `claim_expires_at`. `seq` is assigned by a native SQL Server sequence; UUIDs remain stable identities and unordered read cursors.

`id` and `claim_token` use **binary(16) in RFC/network byte order**. Use
`id.ToByteArray(bigEndian: true)` when writing through native SQL, and
`new Guid(bytes, bigEndian: true)` when reading. Do not use the default mixed-endian `Guid.ToByteArray()`,
SQL Server `uniqueidentifier` ordering, or a direct cast from `uniqueidentifier` to binary. Sorting and
exclusive `AfterId` cursors compare the same 16 RFC bytes, including across UUIDv7 timestamp boundaries.
Message IDs must be nonempty UUIDv7 values supplied by the writer; the schema rejects empty IDs.

Strings use `nvarchar(max)` except the constrained `pending`/`parked` status. Bodies and headers use
`varbinary(max)`. Timestamps use `datetimeoffset(7)`, preserving 100 ns precision and comparing UTC
instants even when offsets differ. Lanes are nullable nonnegative SQL `int` values. Attempts start at zero.
Token and expiry must both be null or both be present, and a present token must be nonempty.

The binary header format is shared with PostgreSQL: little-endian 32-bit version `1`, then entry count,
then each UTF-8 name and raw value prefixed by a little-endian 32-bit byte length. Duplicate names,
entry order, empty values and arbitrary value bytes survive storage. Corrupt headers fail explicitly.
Do not populate `headers` with JSON or empty bytes. Native writers must preserve the original CloudEvents
identity, stable versioned wire message type, creation context, body, ordering key and schedule. They must
reject native callbacks, which cannot be persisted. Use the scoped transaction integration below to enqueue through `ISender`.

## Ordered dispatch

Use the same options and connection string as in [schema deployment](#deployment-and-registration).
Register the named native `ITransport` adapters and add an ordered worker:

```csharp
services.AddRelayerSqlServerOutbox(options);
services.AddRelayerSqlServerOrderedDispatch("orders", connectionString,
    new SqlServerOrderedDispatchOptions
    {
        Schema = options.Schema,
        TablePrefix = options.TablePrefix,
        Lanes = options.Lanes,
        MaxDispatchAttempts = options.MaxDispatchAttempts,
        BatchSize = 100,
        LeaseDuration = TimeSpan.FromSeconds(30),
        PollInterval = TimeSpan.FromSeconds(1)
    });
```

The worker waits for the .NET host to finish startup before joining a lane group or dispatching rows.
This gives hosted transports time to initialize even when services start concurrently.

Writers and workers must target the same database, schema, prefix and lane count. Drain before changing
lane count. A configuration-section overload binds these immutable settings through named options without
reflection; native SqlClient runtime trimming/AOT restrictions still apply. Register unordered direct dispatch
separately. Ordered dispatch does not require `DispatchStoreName`.

The worker sends its heartbeat and reads live members in one round trip. A single read-only query
checks the first unblocked row in each assigned lane. A delayed or claimed head keeps later rows waiting.

The database clock controls membership, lane leases, schedules and fenced message claims. Membership,
lane and message-claim deadlines round `LeaseDuration` up to a whole millisecond. Ordered membership
uses `ordered_leases`, separate from the maintenance `leases` table. Members rebalance lanes into fair
shares, and each worker stops renewing lanes outside its share. A new owner waits for the previous
owner's lease to expire. A lane transaction locks its ownership row across sequential native sends,
preventing another connected worker from stealing
an in-flight lane even after expiry. Hard send deadlines use half the lease duration; admission stops after
one quarter. A normal shutdown cancels the send in progress, commits the messages that the broker already accepted,
leaves the interrupted message ready for the next worker, and releases membership/leases when possible;
otherwise they expire. A crash, an expired deadline or a failed commit rolls back the batch. A disconnected or cancellation-insensitive native send may still complete, so delivery
remains at least once. Up to `BatchSize` accepted sends can replay after a rollback.

Lanes read by database `seq`, including scheduled and claimed heads. Future or live-claimed heads block
the lane; the worker never skips them. Failed sends follow the same [failure classifier](#failed-sends) as unordered dispatch.
A retried head holds the lane until its deadline, then retries automatically, so a broker outage never parks its key.
`DeadLetter`, or exhausting `MaxDispatchAttempts` on preparation failures, parks the
original row, preserving its sequence and error. Later rows with exactly the same key remain behind that barrier, while other keys
in the lane can proceed. After committing a park, the worker scans again immediately for other ready keys.
The same transaction copies the row to `outbox_dead`, where you can
[inspect, redrive or purge it](#inspect-redrive-and-purge-dead-rows). The worker increments
`relayer.outbox.dead_lettered` only after that transaction commits.
Ordered dispatch does not add an unordered recovery or retention worker.

Use the manager instead of your own SQL to make a parked row pending again. If your tooling does it and leaves the
`outbox_dead` copy, redrive fails for that row while it is pending. If the row parks again, its copy is updated
with the latest error, attempt count and failure time.

A native sequence range is reserved immediately before each ordered bulk flush and assigned in send
position order. Sequential transactions therefore dispatch in commit order even when their UUIDv7 values
sort backwards. Concurrent transactions have no defined commit order. Gaps are normal, and a server
crash can skip up to 1,000 cached values; later values are still higher. Do not reset or reuse the sequence.
Each ordered send replaces producer-supplied `relayer.outbox.sequence` headers with the database value;
see [sequence guards and native-send limits](ordered-dispatch.md#guard-a-projection-against-stale-delivery).
Native transport ordering and settlement are unchanged; destinations must advertise native ordering by key.

### Upgrade pre-sequence tables

Stop all writers and workers. Execute `SqlServerOutboxSchema.UpgradeOrderedDispatchScript(options)` in
one explicit, application-owned transaction, then commit before restarting. The script refuses autocommit
and already-upgraded tables. It assigns existing rows their historical UUID order because their original
insert order cannot be recovered, creates the ordered index and `ordered_leases` table, and continues the sequence
after the migrated maximum. Test your deployment/rollback procedure on a database copy first.

```csharp
using Microsoft.Data.SqlClient;
using Relayer.Outbox.SqlServer;

await using var connection = new SqlConnection(connectionString);
await connection.OpenAsync();
await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync();
await using var upgrade = new SqlCommand(
    SqlServerOutboxSchema.UpgradeOrderedDispatchScript(options), connection, transaction);
await upgrade.ExecuteNonQueryAsync();
await transaction.CommitAsync();
```

## Find a missing message

Use `SqlServerMessageLookup.FindAsync` to see what the database knows about one message ID. It changes no rows and does
not read message bodies.

```csharp
using Relayer.Outbox.SqlServer;

var lookup = new SqlServerMessageLookup(connectionString, options);
var location = await lookup.FindAsync(messageId, cancellationToken);
Console.WriteLine(location.State);

foreach (var receipt in location.InboxReceipts)
{
    Console.WriteLine($"{receipt.Consumer}: {receipt.ProcessedAt:O}");
}
```

The [`dotnet relayer` tool](postgres-schema.md#print-sql) runs the same lookup:

```bash
export RELAYER_SQLSERVER_CONNECTION_STRING='Server=localhost;Database=app;User ID=app;Password=...'
dotnet relayer message locate --provider sqlserver --id 01900000-0000-7000-8000-000000000001 --schema messaging --prefix orders_
```

The result contains the state, destination, due time, claim, attempts, last error, failure time, lane details and
inbox receipts. The state is `pending`, `scheduled`, `claimed`, `parked`, `dead`, `sent` or `not present`. These have the same
meaning as in the [PostgreSQL lookup](postgres-store.md#find-a-missing-message), which also explains how to look up one
destination of a message that was sent to several.

`sent` needs [sent-message history](#sent-message-history). Set `RetainSentMessages = true` on the lookup options, or pass
`--sent-history` to the tool. The result then has the destination and `SentAt` (the tool prints `Sent:`). It means that the
broker accepted the message and the worker completed the row, not that a consumer processed the message. If the history
table is missing, the lookup fails and says how to create it. When an application reuses a message ID, a current outbox or
dead row comes first, then the latest send.

`not present` means that the message was never committed, that the [failure classifier](#failed-sends) discarded it, or that
it was sent and has no record: history is disabled, was not requested in this lookup, or has expired. Receipts are returned even when the outbox row is gone, until
[inbox retention](#recovery-poison-rows-and-retention) deletes them. Each lookup scans the inbox, because its key starts
with the consumer name.

A message that moves between the outbox and dead tables during the lookup is always found. How the lookup reads depends
on the database:

- **Snapshot isolation allowed:** it reads one snapshot and never waits for a worker. Lane details show the last
  committed lease. To allow it, run `ALTER DATABASE [app] SET ALLOW_SNAPSHOT_ISOLATION ON`. It is already on in Azure SQL
  Database.
- **Snapshot isolation not allowed:** it takes brief shared locks. If an ordered worker is sending the requested message,
  the lookup waits for that send, up to the connection string's `Command Timeout`. Sends of other messages do not delay it. Lane
  details can include a lease that its worker has not committed yet. If the message moves at the same moment, SQL Server
  can cancel the lookup to end a deadlock with the worker (error 1205). The worker continues, and the lookup runs again,
  up to four attempts in total. If the last attempt also deadlocks, `FindAsync` throws the `SqlException`.

The database principal needs `SELECT` on the outbox, dead, `ordered_leases` and inbox tables, and on `outbox_sent` when
you request sent history. Calls inside an ambient
`TransactionScope` are rejected. Results include destinations, consumer names, claim tokens and error text, so authorize
access before you expose them.

## Inspect, redrive and purge dead rows

A row that the [failure classifier](#failed-sends) dead-letters, or that exhausts `MaxDispatchAttempts`, is copied to `outbox_dead` with its error, attempt count and
failure time. An unordered row leaves the outbox. An ordered row stays there as `parked`, at its original
sequence, and later rows with the same key wait behind it. The copy and the change to the outbox row commit together.

Register a manager for the store, with the same connection string, schema and prefix as the workers:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Outbox.SqlServer;

services.AddRelayerSqlServerDeadLetters("orders", connectionString, options);

var manager = serviceProvider.GetRequiredKeyedService<IDeadLetterManager>("orders");
var page = await manager.PeekAsync("orders", maxMessages: 20);

foreach (var message in page.Messages)
{
    var details = message.Features.GetRequired<SqlServerDeadLetterDetails>();
    Console.WriteLine($"{message.MessageId} failed at {details.FailedAt:O}: {details.Record.LastError}");
}
```

Redrive one message by its `MessageId`, or omit the filter to redrive every row in the batch:

```csharp
await manager.RedriveAsync("orders", message => message.MessageId == selectedId, maxMessages: 1000);
```

A call reads at most 1000 rows from the lowest ID. To redrive a message on a later page, pass the cursor that you
used to read that page, with the same `maxMessages`:

```csharp
string? cursor = null;

while (true)
{
    var current = await manager.PeekAsync("orders", maxMessages: 1000, cursor);

    if (current.Messages.Any(message => message.MessageId == selectedId))
    {
        // The first page has no cursor.
        _ = cursor is null
            ? await manager.RedriveAsync("orders", message => message.MessageId == selectedId, maxMessages: 1000)
            : await manager.RedriveFromAsync("orders", cursor, message => message.MessageId == selectedId, maxMessages: 1000);
        break;
    }

    if (current.NextCursor is null)
    {
        break;
    }

    cursor = current.NextCursor;
}
```

- `PeekAsync` changes nothing. Pass `NextCursor` to read the next page. `SqlServerDeadLetterDetails` holds the
  original `OutboxRecord` and the `FailedAt` time.
- `RedriveAsync` makes rows pending again with zero attempts and no error. It never sends; your existing workers do.
  An ordered row keeps its original sequence, so it is sent before later rows with its key.
- `PurgeAsync` permanently deletes dead rows and their parked rows, which releases later rows with the same key.

Each call reads 1–1000 rows (default 20), and the bound counts the rows read, not the matches. `RedriveAsync` and
`PurgeAsync` start at the lowest ID. `RedriveFromAsync` starts after its cursor and leaves the earlier rows unchanged.
An invalid cursor throws `ArgumentException`. A purge has no filter and no cursor, so inspect the first rows before you call it.

To manage dead rows over HTTP, map the [shared management endpoints](../transports/service-bus.md#outbox-dead-letters-over-http).
An HTTP request reads at most 100 rows.

Redrive and purge run in one transaction. A filter exception or database error rolls back the whole batch.
All three calls skip rows that another transaction has locked, so concurrent calls never process a row twice
and do not wait for a recovery pass. To see rows that a page skipped, peek again without a cursor.
Calls inside an ambient `TransactionScope` are rejected.

An ordered dead row needs its original parked row. If that row is missing or no longer parked, redrive fails with
the row ID and rolls back the batch. Restore the row at its original sequence, or purge the dead row to discard it.

When the stored headers or destination are malformed, `Record.Message` is empty. The message ID, `Body` and
`LastError` remain available. Redriving such a row only makes it fail again; repair it first or purge it.

The manager's database principal must be able to read and change both the outbox and dead tables.

### Rows parked by earlier versions

Earlier versions of the ordered worker parked rows without copying them to `outbox_dead`. Before you
upgrade, make sure that table exists ([rerun the schema script](#recovery-poison-rows-and-retention)) and grant
the ordered worker's principal `SELECT`, `INSERT` and `UPDATE` permissions on it. Without them, the worker cannot
park a failed row, and its lane makes no progress.

After every worker runs the new version, run this once so the manager can find rows that were already parked.
Replace the table names if you changed the schema or prefix:

```sql
INSERT INTO [dbo].[relayer_outbox_dead] (id, lane, ordering_key, transport, destination, message_type, headers, body,
    created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
SELECT id, lane, ordering_key, transport, destination, message_type, headers, body,
    created_at, deliver_at, attempts, last_error, tenant_id, SYSUTCDATETIME()
FROM [dbo].[relayer_outbox] AS parked
WHERE status = 'parked' AND NOT EXISTS (SELECT 1 FROM [dbo].[relayer_outbox_dead] AS dead WHERE dead.id = parked.id);
```

## Reads and fenced outcomes

Reads return at most the destination buffer length, selecting one lane or unordered rows with a null lane.
They include only pending rows that are due and have no live claim. Counts apply the same eligibility
rules across all lanes. A schedule becomes due and a claim expires exactly at the supplied time.
Parked rows stay excluded. Body and header buffers are reused after their high-water mark; finish using
borrowed rows before the next read and clear caller-owned destination slots when finished.

Claiming uses one conditional SQL `UPDATE`. Renewal never shortens an expiry. Renewal, completion and
failure recording require the current fencing token and a live claim. Completion deletes the row.
Failure increments attempts, stores the error and releases the claim atomically. At `MaxDispatchAttempts`,
failure recording also writes a dead record and removes the unordered row or parks the ordered row.
Repeating a failed attempt with its released token cannot increment attempts again. Row claims alone
do not establish ordering.

Operations use native autocommit so mutations are durable before returning. An ambient `TransactionScope`
is rejected before opening a connection. Database errors and cancellation propagate instead of becoming
an empty backlog. A cancelled or failed operation may already have committed, so callers must tolerate
at-least-once delivery. No custom retry loop or connection pool is installed.

## Performance coverage

`SqlServerOutboxReadBenchmarks` measures real database reads at 1 and 64 rows with `[MemoryDiagnoser]`.
Set `RELAYER_SQLSERVER_BENCHMARK_CONNECTION` to an isolated database with schema permissions and run:

```shell
dotnet run -c Release --project benchmarks/Relayer.Benchmarks -- --filter '*SqlServerOutboxReadBenchmarks*'
```

`SqlServerConsumerBenchmarks` compares native inbox transactions with the consume pipeline, including
scoped enlistment, UUID parsing, the native inbox insert and commit. It covers fresh and duplicate identities
with `[MemoryDiagnoser]`; select it with the same connection variable and `--filter`.

`SqlServerOutboxBufferBenchmarks` attributes reusable copy/header/lane work at 256 and 4096 bytes without database I/O.
`SqlServerOutboxCommitBenchmarks` covers unordered and ordered bulk commits at 1, 64 and 7,000 rows,
with and without an `AFTER INSERT` row-count trigger. It compares raw `SqlBulkCopy` from a `DataTable`,
raw streaming copy from a `DataTableReader`, and Relayer's buffered commit with the same 1 KiB bodies
and headers. Ordered Relayer commits additionally reserve native sequence ranges; raw copies use the
table's sequence default. Use unordered cases to isolate bulk-copy cost.
`SqlServerOrderedDispatchBenchmarks` measures complete owned-lane batches, including SQL reads, reusable decoding and fenced outcomes; `OrderedDispatchBenchmarks` isolates managed preparation.
`SqlServerOutboxDispatchBenchmarks` compares reusable envelope buffers with commit-to-worker ownership
transfer and destination grouping at 1 and 64 rows, excluding database I/O and native allocations.
Use the same connection variable and select either class with `--filter`. Each commit invocation truncates
its previous batch in the same transaction to keep table size stable without measuring per-row deletion.
Iteration cleanup verifies the persisted row count and the trigger's batch size outside the measurement.
For the large-batch investigation alone, use `--filter '*SqlServerOutboxCommitBenchmarks*Rows: 7000*Ordered: False*'`.
Compare both raw paths before attributing streaming or server costs to Relayer; timings on emulated
SQL Server images are diagnostic, not production capacity estimates.

The database benchmarks create and remove their own tables. Results include SqlClient's allocations and I/O;
they are diagnostic and do not establish the direct-send/receive throughput budget. Relayer reuses
UUID buffers, header entries, payload buffers and boxed parameter values; native SqlClient commands,
parameters, readers and decoded strings remain driver allocations.
