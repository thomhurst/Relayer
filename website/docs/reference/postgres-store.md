---
title: PostgreSQL durable store
description: "Register PostgreSQL outbox reads, atomic claims, fenced outcomes and backlog health queries."
---

See the [database integration support matrix](outbox-stores.md#database-integration-support) for EF Core and ADO.NET inbox/outbox availability.

`Relayer.Outbox.PostgreSql` implements `IOutboxStore` over the [shared PostgreSQL schema](postgres-schema.md).
It supplies durable reads, atomic claims, renewal, completion, failure persistence and eligible backlog counts.
[EF Core transaction enlistment](ef-core-outbox.md) and [ADO.NET/Dapper transactions](postgres-outbox.md)
supply atomic enqueue. [Unordered direct dispatch](direct-dispatch.md) can send due rows immediately after
either writer commits when configured with a dispatch-store name. [Ordered dispatch with lane leases](ordered-dispatch.md)
is available through separate registration. [Leased recovery and cleanup](postgres-maintenance.md) are available separately.
Inbox deduplication is available for [EF Core](ef-core-inbox.md) and [ADO.NET/Dapper](postgres-outbox.md#atomic-consumer-inbox) consumers.

## Registration

Apply the schema with your normal deployment tooling first. Keep the schema and prefix identical in deployment
and store registration. The data source belongs to your application; dispose it after its users stop.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Relayer;
using Relayer.HealthChecks;
using Relayer.Outbox.PostgreSql;

await using var dataSource = NpgsqlDataSource.Create(connectionString);
services.AddRelayerPostgreSqlOutboxStore("orders", dataSource, new PostgreSqlOutboxOptions
{
    Schema = "messaging",
    TablePrefix = "orders_"
});
services.AddRelayerOutboxHealthProvider("orders");
services.AddRelayerHealthChecks(new RelayerHealthCheckOptions { OutboxNames = ["orders"] });
```

Resolve `IOutboxStore` with `GetRequiredKeyedService<IOutboxStore>("orders")` inside a DI scope. Names are explicit
and case-sensitive. Each scope has its own store. The registration snapshots schema/prefix, validates identifiers,
and does not take ownership of the data source. Health registration requires the optional `Relayer.HealthChecks` package.
Registration does not create tables, enable `IOutboxEnlistment`, or start workers.

To inspect a registration, for example to assert in a test that the store and your EF Core contexts share one
data source, resolve `GetRequiredKeyedService<PostgreSqlOutboxStoreDescriptor>("orders")`. It exposes the store
`Name`, `DataSource`, `Schema` and `TablePrefix`, and changes no behavior.

## Reads and mutations

The store follows the [core contract](outbox-stores.md):

- Reads select one lane, or unordered rows with a null lane, in ascending PostgreSQL UUID order. They honor the
  buffer length and exclusive ID cursor. Body, header bytes, duplicate header names and their order are preserved.
- Reads and counts include due schedules and expired claims exactly at the supplied UTC instant. They exclude
  future schedules, parked rows and live claims. Counts span every lane. Dead rows reside in a separate table.
- Claiming uses one conditional `UPDATE`. A competing claim succeeds only after the prior claim expires.
- Renewal uses the greater of the existing and requested expiry. Renewal, completion and failure recording require
  the current token and an unexpired claim. Expired or replaced owners return false without mutation.
- Failure recording increments attempts, saves the error and releases the claim atomically. Repeating it with the
  released token returns false. Completion deletes only the currently claimed row.

Use UTC instants consistently. PostgreSQL timestamps have microsecond precision. Await each operation before
starting another on the same store, and finish using borrowed rows before another read. Database errors and
cancellation propagate; they never become an empty backlog. A cancelled mutation might already have committed.
The store does not establish native broker delivery guarantees or ordered lane ownership.

## Complete inside a native transaction

Application-owned workers can complete a claimed row in the same `NpgsqlTransaction` as their database work:

```csharp
var store = new PostgreSqlOutboxStore(dataSource, storeOptions);
await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
// Execute business commands with this connection and transaction.
if (!await store.CompleteAsync(claim, transaction, cancellationToken))
{
    await transaction.RollbackAsync(cancellationToken);
    throw new InvalidOperationException("The outbox claim was lost; business work was rolled back.");
}
await transaction.CommitAsync(cancellationToken);
```

The transaction selects the database; the store's configured schema and prefix select the table within it.
The store never commits, rolls back, disposes or retains your transaction. A successful deletion is provisional
until commit; rollback restores the row together with the business changes. A missing row, replaced token or
expired claim returns `false`: **roll back the whole business transaction**. Expiry uses the database wall clock
at deletion, including time spent handling the message. Keep your claim valid for the work's duration.
Errors and cancellation require the same rollback/disposal discipline as other native commands; an uncertain
commit still requires application recovery. Ordered workers also need the existing lane ownership protocol.

This primitive also backs the [durable local transport](../transports/postgresql-local.md), which supplies named registration and consume-pipeline integration.

## Header storage

The `headers` column contains the provider's versioned binary format, shared with its EF Core transactional writer.
The codec is shared internally with the [MySQL store](mysql-store.md); corruption errors use provider-neutral
outbox header messages. The binary format is unchanged.
It starts with little-endian 32-bit version `1` and a header count. Each entry contains a length-prefixed UTF-8 name
and a length-prefixed value. Values retain their bytes, including empty or malformed UTF-8 values. Duplicate names
and ordering survive storage. Corrupt lengths, unsupported versions and trailing bytes fail explicitly.

Do not populate this column with JSON or empty bytes. EF Core interceptors and PostgreSQL outbox transactions
write compatible rows through the shared codec and batch writer.
`OutboxRecord.InsertSequence` exposes the database-assigned `seq` value on PostgreSQL reads,
including unordered rows. It has ordering meaning only for sequential transactions on the same
ordering key, source table and tenant. Public store reads preserve the persisted headers;
[ordered dispatch](ordered-dispatch.md#guard-a-projection-against-stale-delivery) adds the sequence
header when sending ordered rows.

The store does not generate identities, serialize messages, or rewrite envelopes during reads.

## Sent-message history

`RetainSentMessages` opts dispatchers into retaining sent IDs, destinations and completion times.
When enabled, workers validate that the schema-qualified `outbox_sent` table exists before
starting dispatch. If it is missing, startup fails with an instruction to rerun
`PostgreSqlOutboxSchema.CreateScript` for the configured schema and table prefix.
New tenant catalog entries are validated before their first dispatch turn.

Retention runs only in the [maintenance worker](postgres-maintenance.md#sent-message-history)
or tenant catalog cleanup. Direct or ordered dispatch alone does not expire history:
keep maintenance running with `RetainSentMessages = true` and a positive `SentRetention`,
or the history table grows without a bound.

## Poison rows and key release

Retryable native send failures stay pending indefinitely. Each failed send releases its claim and
persists `deliver_at` with exponential backoff: 1, 2, 4, 8 seconds, up to 5 minutes. Native client
retries run first; recovery, direct and ordered dispatch share the persisted deadline. A retrying
ordered head holds its lane until due, preserving send order. Failed-send diagnostics saturate at
30 attempts so an extended outage cannot overflow the counter.

Native send failures use the registered `IFailureClassifier`, resolved in a fresh DI scope after
native client retries finish. `Retry` persists backoff, `DeadLetter` immediately takes the fenced
poison transition, and `Discard` deletes the fenced row without a dead copy or a `sent` record. The classifier receives
the original ID, stable message type, headers, attempt and scoped services; native receive/settlement
features are unavailable because this is an outgoing send. Tenant rows restore their tenant context
in that scope. Local-handler failures retain the consume pipeline's classification.

The ordered worker logs the error of every failed native send, whichever action the classifier returns.
For a discarded message, that log entry is the only record of the failure.

When a batch of unordered messages fails, the worker logs the batch error and sends each message again on its own.
If such a single send also fails and the classifier returns `Discard`, the worker logs that error with the message ID,
because no row keeps it. For `Retry` and `DeadLetter` the row keeps the error, so an outage does not add a log entry per message.

If the classifier throws, cannot be created or returns an undefined `FailureAction`, the worker logs an
error and `DefaultFailureClassifier` decides on the original send failure instead. The row still records
the attempt, the send error and the next retry time, and messages already sent in the same ordered batch
stay completed. Cancellation during shutdown still stops the worker.

Register typed native exception rules to distinguish permanent broker rejections from outages.
For example, with Azure Service Bus:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer;

services.AddSingleton<IFailureClassifier>(new FailureClassifierBuilder()
    .On<Azure.Messaging.ServiceBus.ServiceBusException>(FailureAction.DeadLetter,
        static (error, _) => !error.IsTransient)
    .Build());
```

This reuses the native client's transient signal; PostgreSQL does not depend on broker client packages.
Unmatched exceptions fall back to `DefaultFailureClassifier`: contract failures dead-letter and other
errors retry. Unclassified permanent rejections therefore still require operator repair; there is no
automatic attempt or age ceiling for `Retry`. Configure permanent rules for your native clients and
monitor pending rows. A retrying ordered head blocks later rows with its key until it succeeds or is
classified permanent.

Confirmed native batch successes (including SQS/SNS response entries) complete without another send.
After a native batch fails, dispatch tries each unconfirmed row once through native `SendAsync` while its claim
remains live, then completes or classifies that row independently. This prevents one rejected row
from repeatedly backing off healthy neighbours. A partially successful batch can produce duplicate
sends during isolation, consistent with at-least-once delivery. Cancellation stops isolation; expired
claims remain for recovery. Successful batches retain the existing batch send and completion path. Each unconfirmed row receives at most one single send per failed batch, bounded by `BatchSize`; only that row’s single-send failure is classified. A `Retry` no longer assigns its outcome to remaining rows. Expired or replaced claims cannot be updated and remain eligible for recovery under the existing fencing rules.

Local-handler failures classified as `Retry`, ordered preparation errors (missing transport, key or ordering capability) and explicit low-level
`RecordFailureAsync` calls retain the positive `MaxDispatchAttempts` budget (default **10**).
Configure that limit consistently on store and worker options; classified retryable native sends never exhaust it. Local-handler retries dead-letter at the limit and park their ordered key, unless the local consumer sets its own [retry schedule](../transports/postgresql-local.md#retry-schedule-per-consumer).
Broker success followed by database completion failure does not consume an attempt.

One fenced statement persists the final error and attempt count and copies the original identity,
body, headers, transport, destination, tenant and schedule into `relayer_outbox_dead` atomically.
Unordered rows leave the pending table. An ordered row remains as a `parked` barrier at its original
insert sequence: later rows with its key wait while unrelated keys continue. A rollback rolls back
the attempt, dead copy and barrier together.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Outbox.PostgreSql;

services.AddRelayerPostgreSqlDeadLetters("orders", dataSource, storeOptions);
var manager = serviceProvider.GetRequiredKeyedService<IDeadLetterManager>("orders");
var page = await manager.PeekAsync("orders", maxMessages: 20);
if (page.Messages.Count == 0)
{
    Console.WriteLine("No dead letters on this page.");
}
else
{
    var selected = page.Messages[0];
    var details = selected.Features.GetRequired<PostgreSqlDeadLetterDetails>();
    Console.WriteLine($"{selected.MessageId} failed at {details.FailedAt:O}");
}
```

When you decide to redrive a message, use its `MessageId` as `selectedId`.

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

Use the same application-owned data source, schema and prefix as the workers. `List()` exposes the
configured store as one source. Peek is non-destructive and pages by an opaque cursor.
`PostgreSqlDeadLetterDetails` exposes the owned original `OutboxRecord` and `FailedAt` timestamp.
Redrive restores pending rows for existing workers, resets attempts and clears the previous error;
it never sends directly. Ordered redrive preserves the original sequence before later same-key rows.
`PurgeAsync` permanently discards dead rows and their barriers, releasing later same-key rows without
replaying the failed row. Calls scan at most the requested batch (1–1000 rows); filtered redrive can
change fewer rows. The bound counts scanned rows, not matches. `RedriveAsync` and `PurgeAsync` start at the
lowest ID, so repeating the same filtered call does not advance past unmatched rows. `RedriveFromAsync` starts
after its cursor and leaves the earlier rows unchanged. An invalid cursor throws `ArgumentException`.
Concurrent management calls skip locked dead rows. Filter errors and database failures roll back the entire batch.

To manage dead rows over HTTP, map the [shared management endpoints](../transports/service-bus.md#outbox-dead-letters-over-http).
An HTTP request reads at most 100 rows.

An ordered dead row must still have its original parked row. A missing or changed barrier indicates
inconsistent durable state; redrive fails with the row ID and rolls back every change in that batch.
It never invents a new sequence or silently skips the inconsistency. Restore the original durable row
at its original sequence before retrying, or explicitly purge the dead row if it should be discarded.
A bounded purge also starts at the lowest ID and can discard earlier rows, so inspect that prefix first.

Dead retention excludes rows with an active parked barrier, retaining their inspection and redrive data
until explicit redrive or purge. Unordered dead rows remain subject to configured retention.
`relayer.outbox.dead_lettered` increments after a poison transition commits. A crash around commit
can lose a measurement; durable management queries remain the source of truth.
For alerts that stay raised until rows are redriven or purged, use the
[`relayer.outbox.dead.depth` and `relayer.outbox.parked.depth` gauges](../guides/telemetry.md#outbox-depth-gauges)
that maintenance refreshes.

## Find a missing message

Use `PostgreSqlMessageLookup.FindAsync` to inspect durable metadata without changing rows.
Each call matches the supplied UUID against both the outbox row ID and the inbox message ID.
All fan-out destinations share the original CloudEvents `id`. Each later outbox
route has its own row ID. Use the row ID (the `MessageId` returned by dead-letter
`PeekAsync`) to locate a particular route. Use the original CloudEvents UUID to find
consumer inbox receipts. For example, a dead later route can appear in one lookup
while the inbox receipt appears in a separate lookup by the original UUID.

```csharp
var lookup = new PostgreSqlMessageLookup(dataSource, new PostgreSqlOutboxOptions
{
    Schema = "public",
    TablePrefix = "relayer_"
});
var location = await lookup.FindAsync(messageId, cancellationToken);
Console.WriteLine(location.State);
foreach (var receipt in location.InboxReceipts)
    Console.WriteLine($"{receipt.Consumer}: {receipt.ProcessedAt:O}");
```

The `dotnet-relayer` tool provides the same lookup. PostgreSQL is its default `--provider`; for the others, see
[SQL Server](sqlserver-store.md#find-a-missing-message) and [MySQL](mysql-store.md#find-a-missing-message). Pass the row ID or CloudEvents UUID to `--id`.

```bash
export RELAYER_POSTGRES_CONNECTION_STRING='Host=localhost;Database=app;Username=app;Password=...'
dotnet relayer message locate --id 01900000-0000-7000-8000-000000000001
```

Sent history is opt-in for lookup too: set `RetainSentMessages = true` on the lookup options
or pass `--sent-history` to the tool. Deploy the history table first by rerunning
`PostgreSqlOutboxSchema.CreateScript`; an enabled lookup reports an actionable error if it is missing.
Default lookups continue to work with older schemas and do not query sent history.

Optional `--schema` and `--prefix` select the writer's tables. Supply a value after
each option that takes one. If the next argument is another lookup flag such as
`--sent-history`, the tool reports the missing value before checking database
settings. Credentials stay in the environment. Failures return exit code 1.
A successful lookup returns 0 even when the ID is absent. Authorize access to the database and schema before exposing the API:
results include destinations, consumer names, claim tokens and error text.

The state is `pending`, `scheduled`, `claimed`, `parked`, `dead`, `sent`, or `not present`.
A live claim takes precedence over scheduling. An expired claim is pending or
scheduled, with its old claim metadata still visible. Parked rows take precedence
over their dead-table copy; later rows of that ordered key also report `parked`. Scheduled rows include the due time, claimed rows the
claim token and expiry, and dead rows the error and failure time. Active rows also
include attempts and last error.

Ordered rows include the lane, recorded lease owner and expiry, and count of all
earlier active rows in that lane, including scheduled and parked rows. Dead rows
have no insertion sequence and report an unknown (`null`) earlier-row count. This count shows
backlog rather than predicting delivery: other keys can still proceed past a
parked key. An expired lease is historical evidence, not proof of a live worker.

For example, a `scheduled` result with a future due time is waiting for that time;
a `parked` result needs poison-key recovery. Inbox receipts identify consumers that
committed a durable inbox entry. Receipts are returned even without an outbox row
and remain subject to inbox retention.

With [sent-history retention](postgres-maintenance.md#sent-message-history) enabled, `sent`
reports the destination and `SentAt` (the CLI prints `Sent:`). This records fenced database
completion after native acceptance, not consumer processing. A message that the failure classifier
[discarded](#poison-rows-and-key-release) after a failed send is not recorded, so it reports `not present`. Live and dead rows take
precedence if an application reuses an ID. Inbox receipts remain independent.

`not present` includes never committed, discarded after a failed send, history disabled, and history expired. Absence
proves neither delivery nor non-delivery. The lookup observes this PostgreSQL store, not the broker. It
uses a read-only, repeatable-read snapshot, never claims or releases rows, and
never reads message bodies. It adds no work to dispatch.
