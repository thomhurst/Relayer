---
title: MySQL durable store
description: "MySQL atomic consumer inbox, transactional enqueue, commit-triggered dispatch, Dapper integration and fenced claims."
---

See the [database integration support matrix](outbox-stores.md#database-integration-support) for EF Core and ADO.NET inbox/outbox availability.

`Relayer.Outbox.MySql` implements the [durable store contract](outbox-stores.md) using
MySqlConnector and MySQL 8.4+ InnoDB. It supplies bounded reads, atomic claims, renewal,
completion, failure persistence, leased recovery, bounded retention and eligible backlog counts. Scoped ADO.NET transactions
commit business writes and buffered sends together. To send through a `DbContext`, add
`Relayer.Outbox.MySql.EntityFrameworkCore`; see [EF Core on MySQL](ef-core-outbox.md#mysql) and the [EF Core consumer inbox](ef-core-inbox.md#mysql). An optional hosted worker dispatches due unordered messages after commit.

## Deployment and registration

Apply the schema with your application deployment tooling. The connection must select an
existing database; Relayer does not create databases or upgrade existing table definitions.
Keep the prefix identical in deployment and registration. Prefixes allow at most 52 BMP characters,
reserving space for the table suffix and MySQL's generated CHECK constraint names. NUL and
supplementary Unicode characters are rejected; embedded backticks are quoted safely.

```csharp
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using Relayer;
using Relayer.Outbox.MySql;

await using var dataSource = new MySqlDataSource(connectionString);
var options = new MySqlOutboxOptions { TablePrefix = "orders_" };
await using (var command = dataSource.CreateCommand(MySqlOutboxSchema.CreateScript(options)))
{
    await command.ExecuteNonQueryAsync();
}
services.AddRelayerMySqlOutboxStore("orders", dataSource, options);
```

To review the SQL or run it in your own deployment, print the same script with the
[`dotnet relayer` tool](postgres-schema.md#print-sql):

```shell
dotnet relayer db script --provider mysql --prefix orders_
```

The default prefix is `relayer_`. The command rejects `--schema`: the script creates the tables in the database
that your connection selects.

Resolve `IOutboxStore` with `GetRequiredKeyedService<IOutboxStore>("orders")` inside a DI scope.
Each scope owns and disposes its store's cached commands. Your application owns the data source;
dispose it after all scopes finish. Registration rejects duplicate names and invalid identifiers.
An optional [outbox health provider](../guides/health-checks.md) can use this keyed store.

Native connection settings pass through unchanged. `UseAffectedRows` must be `false` (the
MySqlConnector default): ownership renewal must report a matching live row even when its expiry
does not change. Construction and registration reject `UseAffectedRows=true` with an actionable
error. `GuidFormat` and `DateTimeKind` do not change Relayer's stored representation.

## Reads and fencing

Reads select unordered rows or one lane, honor the caller's buffer length and exclusive ID
cursor, and return ascending UUIDv7 IDs. UUIDs use network-order `BINARY(16)` bytes, without the
time-field swap used by some UUIDv1 integrations. Payload bytes, duplicate headers, header order,
ordering keys and tenant IDs survive reads.

Eligibility means pending, due at the supplied UTC instant, and without a live claim. Counts
span all lanes. A conditional InnoDB update claims one eligible row atomically. Renewal never
shortens expiry; renewal, completion and failure require the matching token and a live claim.
Failure increments attempts and releases the claim. At `MaxDispatchAttempts` (default `10`), an InnoDB transaction copies the raw row to dead storage and either deletes the unordered row or parks the ordered row in place. Keep this limit identical across stores and workers. Repeated or stale mutations return `false`.

Dates use UTC `DATETIME(6)` values with microsecond precision. Await each operation before the
next operation on the same store. Finish using borrowed rows before another read. Database
errors and cancellation propagate; they never become a zero backlog. A cancelled mutation may
already have committed.

Store operations require native autocommit and reject an ambient `TransactionScope` before
opening a connection, including reads and counts. MySqlConnector's default `AutoEnlist=true`
would otherwise enlist the connection and defer durability until the caller's transaction commits.
Call the store outside the ambient transaction; native connection settings remain unchanged.

The `headers` column uses the same versioned binary codec as the PostgreSQL store: little-endian
32-bit version `1` and count, followed by length-prefixed UTF-8 names and byte values. Empty values,
duplicate names and arbitrary value bytes are preserved. Invalid versions, lengths or trailing bytes
fail explicitly. Empty headers require the encoded version and zero count, not an empty BLOB.

## Transactional enqueue with ADO.NET or Dapper

Register one scoped outbox integration, separately from the named read/claim store:

```csharp
using Relayer.Outbox.MySql;

services.AddRelayerMySqlOutbox(new MySqlOutboxOptions
{
    TablePrefix = "orders_",
    Lanes = 64
});
```

Resolve `MySqlOutbox` and `ISender` from the same scope. Configure the message's route with
`SendTransactionRequirement.Outbox` as described in the [send guide](../guides/sending.md).
Begin a transaction, use its `Connection` for business commands, and commit through the
returned `DbTransaction`:

```csharp
using Dapper;
using System.Data.Common;

await using DbTransaction transaction = await outbox.BeginTransactionAsync(dataSource,
    cancellationToken: ct);
await transaction.Connection!.ExecuteAsync(new CommandDefinition(
    "INSERT INTO orders (id) VALUES (@Id)", new { Id = orderId },
    transaction: transaction, cancellationToken: ct));
await sender.SendAsync(new OrderPlaced(orderId), ct);
await transaction.CommitAsync(ct);
```

`BeginTransactionAsync` also accepts an already open `MySqlConnection` and an isolation level.
The application retains ownership of that connection. The data-source overload owns and
disposes only the connection it opens. Neither overload disposes the data source. Use one
transaction at a time per scope; overlapping operations are unsupported. Configuration can
also bind through `AddRelayerMySqlOutbox(configurationSection)`, with immutable Options
snapshots per scope, reload for new scopes, and startup validation.
Relayer's validation runs alongside application validators in either registration order.

Successive configuration registrations combine their sections. A later section overrides keys it supplies.
Reloading a contributing section refreshes the options monitor. A new scope reads the combined settings and resolves
fresh validator dependencies, while an existing scope keeps its resolved snapshot.

Enqueue takes an owned copy of the original UUIDv7 identity, stable message type, payload,
headers, ordering key and tenant metadata. At commit, Relayer uses MySqlConnector's native
`MySqlBatch` inside the same transaction. Native batching controls packet construction and
execution; it does not promise a single round trip on MySQL. `MySqlBulkCopy` is not required,
so neither `AllowLoadLocalInfile` nor server local-infile settings need changing. Cached
buffers and parameter views are reused after warm-up. Dates and UUIDs use the representation
described above, regardless of native `DateTimeKind` and `GuidFormat` settings.

At commit, Relayer rounds scheduled delivery deadlines up to the next UTC microsecond when
needed so the stored deadline is never earlier than requested. Exact microseconds are preserved,
and an unscheduled message stores `NULL`. A deadline later than `9999-12-31T23:59:59.999999Z`
throws `ArgumentOutOfRangeException` at commit and rolls back the transaction.

Both synchronous and asynchronous commit, rollback and disposal are supported. An insert
failure or cancellation before commit rolls back the entire transaction, including earlier
successful inserts in the batch. Disposing the transaction or scope without committing
discards buffered sends and rolls back business writes. If MySQL has already ended the transaction,
for example because of a deadlock that your code caught, a commit with buffered messages throws
`InvalidOperationException` and stores none of them. As with the native client, loss of
connection or cancellation during COMMIT can leave the outcome unknown; retry the complete
unit with application idempotency rather than assuming it failed.

Use InnoDB for every participating business table. Do not issue transaction-control SQL,
DDL, `LOCK TABLES`, or other statements that implicitly commit through business commands.
MySQL's native implicit commits and nontransactional tables cannot be rolled back by Relayer.
Complete the transaction only through the returned wrapper. Use its `Connection` for Dapper;
assigning the wrapper to a command created directly on a native connection is unsupported.
Savepoints and `CommandBehavior.CloseConnection` are rejected because their effects would
not match the buffered sends. Disposing the borrowed connection view has no effect; dispose
the transaction instead. Ambient `TransactionScope` is rejected before beginning a unit.

Ordering keys use the shared stable lane hash. All writers and ordered workers must
agree on `Lanes` (default `64`); changing it requires draining or migrating existing rows.
When `DispatchStoreName` matches a locally registered ordered worker's name, a mismatch
in lane counts fails host startup. If writer configuration reloads, new writer scopes also
reject lane counts that differ from the running worker. Configure matching counts explicitly
for unnamed writers or writers and workers running in separate hosts.
Registering this integration alone does not send persisted rows to a broker.

### Scheduled sends

Set `DeliverAt` on a send to store the message now and deliver it later:

```csharp
await sender.SendAsync(new PaymentReminder(orderId),
    options => options.DeliverAt = DateTimeOffset.UtcNow.AddDays(1));
```

A hosted worker delivers the message after that time. Register the worker that matches the send:

- Without an ordering key: `AddRelayerMySqlMaintenance`.
- With an ordering key: `AddRelayerMySqlOrderedDispatch`.

The worker must use the outbox's server, port, database and table prefix. Ordered dispatch also needs the same lane
count. Relayer compares the server name, port and database name when the transaction begins, so use the same spelling in both
connection strings. Credentials and pool settings can differ. Direct dispatch does not deliver future messages.

Without a matching worker in the same service provider, the send fails before it is stored, and the error names the
registration to add. In a writer-only process, use a transport with native scheduling through `SendWithoutOutboxAsync`,
or send from the process that hosts the workers.

MySQL's clock decides when a message is due. Maintenance delivers it on the next sweep, and never earlier than
`RecoveryDelay` after the send (30 seconds by default). Ordered dispatch delivers it on the next poll. A scheduled
message at the head of a lane holds back the later messages in that lane.

## Atomic consumer inbox

Register `AddRelayerMySqlOutbox` and configure the consumer boundary before any other
middleware. Deduplication is opt-in with `inbox: true`:

```csharp
using Relayer.Outbox.MySql;

services.AddRelayerMySqlOutbox(options);

// In consumer.ConfigurePipeline:
pipeline.MySql(dataSource, "orders", inbox: true);
```

The boundary opens an InnoDB transaction from the application-owned data source. A handler
injects the scoped `MySqlOutbox` and `ISender`, uses `outbox.CurrentTransaction.Connection`
for ADO.NET or Dapper business commands, and sends outgoing messages through `ISender`.
Return from the handler without committing or disposing the transaction. Relayer commits
business writes, the inbox key and buffered outgoing rows together before native broker
settlement and after requesting a complete outcome. Scope disposal happens before settlement;
it cannot change an outcome that has already committed. Handler calls to commit or roll back
are rejected. Disposing the transaction prematurely rolls back and fails the attempt.

`MySqlOutboxSchema.CreateScript` also creates the prefixed `inbox` table. Apply its script
when upgrading an existing installation; it does not alter existing tables. Identity is the
stable consumer name plus the original nonempty UUIDv7 message ID. Consumer names are exact
UTF-8 bytes (case and trailing spaces matter), at most 768 bytes; use the same name on every
replica and restart. Identity bytes ignore the application's `GuidFormat` setting.

The native unique key serializes concurrent duplicate deliveries. `INSERT IGNORE` skips a
committed key; a competing rollback lets the waiting insert succeed. Validated bounded inputs
fit the inbox schema, so ignored duplicate inserts are the expected no-op. A duplicate skips
the handler, commits its read-only outcome, and records `relayer.inbox.duplicates`. This works
with either native `UseAffectedRows` setting. Inbox commands and UUID scratch buffers are reused
across delivery scopes by a provider-owned pool, separated by table prefix so configuration
reloads do not retarget existing scopes. The pool retains the observed concurrency high-water
mark until provider disposal. Retaining inbox keys retains deduplication;
application-owned deletion deliberately ends that protection.

Handler errors, cancellation before commit, outbox insert errors, and retry or dead-letter
requests roll back the complete unit before the existing failure pipeline runs. A lost
acknowledgement after commit redelivers the same key without repeating business work. A lost
COMMIT response still propagates as an unknown outcome; redeliver the original identity to
resolve it through the inbox. There is no separate native retry loop or commit-verification
connection. Configure ordinary consumer failure handling for complete-attempt retries.

Pass an optional native `IsolationLevel` to `MySql`. InnoDB lock timeouts, deadlocks and other
native errors propagate to the ordinary failure policy. The same InnoDB, implicit-commit,
ambient-transaction and command-connection restrictions as transactional enqueue apply.

Do not catch a deadlock in the handler and continue. MySQL has already rolled back the complete
transaction, including the inbox row. Relayer checks the transaction before the commit, so the
delivery fails and follows the failure policy. When the handler sent no messages, this check needs
one more round trip to the database. It cannot detect a deadlock in a session with `autocommit=0`.
A handler that commits implicitly, for example with DDL, also fails its delivery, although MySQL has
kept the work.

The boundary supports ADO.NET/Dapper handlers for single messages and [batches](#batch-handlers), with optional unordered commit
dispatch. For EF Core handlers, use the [EF Core consumer inbox](ef-core-inbox.md#mysql). [Saga persistence](../guides/sagas.md#mysql)
also needs EF Core. [Maintenance](#recovery-poison-rows-and-retention) deletes old inbox rows. With `inbox: false` it still owns the atomic business/outbox
transaction, but every redelivery runs the handler.

### Batch handlers

The same boundary works on a consumer with a [batch handler](../guides/handlers.md#batch-handlers). One transaction then
surrounds each handler call:

```csharp
kafka.Consume("orders", consumer =>
{
    consumer.Options.Group = "billing";
    consumer.Batch(100, TimeSpan.Zero);
    consumer.ConfigurePipeline(pipeline => pipeline.MySql(dataSource, "billing", inbox: true));
    consumer.Handler<CreateInvoices>();
});

public sealed class CreateInvoices(MySqlOutbox outbox, ISender sender) : IBatchHandler<OrderPlaced>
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
  Relayer records IDs in a fixed order, so that overlapping batches do not deadlock on them. One case remains: when a
  transaction rolls back while several batches wait for its messages, MySQL can end one of the waiting transactions. Your
  own statements can also deadlock. The batch that MySQL ended follows the failure policy.
- **Different messages.** Batches without a common message do not wait for each other in the inbox.
- **Caught deadlocks.** Do not catch a deadlock in the handler and continue. As for [single messages](#atomic-consumer-inbox),
  Relayer detects it before the commit. The whole batch then fails and follows the failure policy.
- **Circuit breaker.** On a transport whose batch handlers support a [circuit breaker](../guides/failure-handling.md), it
  counts every message that rolled back as a failure, so one bad message can count for its whole batch. If the circuit
  opens, those messages return to the queue, stream or subscription without a dead-letter copy. Messages that were already handled still complete.
  A Kafka circuit breaker holds the rolled-back messages instead, and tries them again after the break.
- **Other middleware.** The boundary must be the only middleware of a batch consumer, including global middleware.

## Commit-triggered unordered dispatch

Register a named worker and select it on the scoped outbox. Register the application's named
transports before starting the host; they perform the actual broker sends.

```csharp
using Relayer.Outbox.MySql;

var options = new MySqlOutboxOptions
{
    TablePrefix = "orders_",
    DispatchStoreName = "orders"
};
services.AddRelayerMySqlOutbox(options);
services.AddRelayerMySqlDirectDispatch("orders", dataSource, options,
    new MySqlDirectDispatchOptions
    {
        QueueCapacity = 256,
        BatchSize = 100,
        ClaimDuration = TimeSpan.FromSeconds(30)
    });
```

The worker registration includes the named `IOutboxStore`; do not also register the same store
name separately. `AddRelayerMySqlDirectDispatch` also accepts an `IConfiguration` section for
its immutable dispatch options, read once at registration; configuration reload does not change
running workers. Set limits through this overload or the explicit options object. The application
owns the data source and disposes it after
workers stop. Its connection string must specify `Database`; writer and worker must use the
same server, port, database spelling and table prefix. Server aliases such as `localhost` and
`127.0.0.1` must also match exactly. Mismatches fail before beginning a transaction.

Synchronous and asynchronous commits transfer owned buffers to a bounded queue only after the
native transaction succeeds. Scope disposal and later transactions cannot overwrite in-flight
payloads. Rollback and abandoned scopes never notify the worker. The worker groups by native
transport and destination and respects both `BatchSize` and each endpoint's native batch limit.
It uses native `SendAsync`/`SendBatchAsync`, preserving message identity, bytes and headers.

Each due unordered row receives a fresh expiring claim token through native conditional updates.
Direct dispatch requires `autocommit=1` on every session from its data source. The worker checks
the setting at startup. A dispatch claim, completion or retry update on a later session with
autocommit disabled fails with a configuration error. Check the server default and any
connection-opened callback on the dispatch data source.
Claim and completion commands use `MySqlBatch`, including native `ROW_COUNT()` results for exact
per-command outcomes. A successful broker send deletes only rows whose token still matches and
whose claim has not expired. After the native client finishes its own send retries, the
[failure classifier](#failed-sends) decides what happens to a message that the broker did not accept.
By default the worker records the error and a durable exponential retry deadline in `deliver_at`: 1 second,
2 seconds, 4 seconds, up to 5 minutes. The diagnostic attempt count saturates at 30. Retried sends do
not exhaust `MaxDispatchAttempts`. A completion error after a successful
send leaves attempts unchanged. An expired or interrupted
send may be delivered again: this is at-least-once delivery, not an atomic broker/database commit.

Direct dispatch and recovery claim each batch in one transaction and complete it in another, so a batch waits
for two durable commits instead of two for each message. If the completion fails after the send, every row of the batch
stays in the table, and maintenance sends all of its messages again after their claims expire. Make handlers
idempotent, or use the [inbox](#atomic-consumer-inbox). A smaller `BatchSize` limits how many messages one failure can repeat.

Size `ClaimDuration` for the slowest expected database and broker operation. Direct dispatch accepts
1 microsecond through 1,000,000 days at registration. MySQL stores claim expiry as `DATETIME(6)`.
Direct dispatch uses the client UTC timestamp at MySQL's microsecond precision. It rounds fractional
claim durations up to the next whole microsecond and preserves whole-microsecond durations.

Queue overflow or a stopped worker attempts to log an error. Rows remain durable and the commit
returns successfully even if the logging provider throws. Graceful shutdown drains accepted work until the
host's shutdown deadline. Cancellation leaves unfinished rows durable. Ordered rows and future-due rows are not
queued. Register maintenance below to recover missed notifications, failures and crashes.

## Ordered dispatch

Register the native named transports and an ordered worker alongside the transactional writer:

```csharp
using Relayer.Outbox.MySql;

const string tablePrefix = "orders_";
services.AddRelayerMySqlOutbox(new MySqlOutboxOptions { TablePrefix = tablePrefix, Lanes = 64 });
services.AddRelayerMySqlOrderedDispatch("orders", dataSource,
    new MySqlOrderedDispatchOptions
    {
        TablePrefix = tablePrefix,
        Lanes = 64,
        LeaseDuration = TimeSpan.FromSeconds(30),
        PollInterval = TimeSpan.FromSeconds(1),
        BatchSize = 100,
        MaxDispatchAttempts = 10
    });
```

The worker waits for the .NET host to finish startup before joining a lane group or dispatching rows.
This gives hosted transports time to initialize even when services start concurrently.

The `IConfiguration` overload reads the section once during registration. Set all values before
calling `AddRelayerMySqlOrderedDispatch`. Later configuration changes do not update the worker.
Use the same database, prefix and lane count on every writer and worker. The application owns
the data source and disposes it after workers stop. Destinations must support native ordering
by key; invalid routing records a durable failure without sending.

Native `AUTO_INCREMENT` assigns each row a `seq`. The existing `MySqlBatch` flush inserts rows
in send order. Ordered reads follow insertion sequence among visible rows, including when a
later sequential commit has a smaller UUID. Concurrent transactions have no defined commit
order. UUIDs remain stable message and claim identities. The worker replaces producer copies
of `relayer.outbox.sequence` with the database sequence in decimal. Compare it only within one
key, source table and tenant. Gaps are normal; never reset the sequence. Ordinary store read
cursors remain UUID-based.

The worker sends its heartbeat and reads live members in one round trip. A single read-only query
checks the first unblocked row in each assigned lane. A delayed or claimed head keeps later rows waiting.

Database-time membership shares lanes fairly. Conditional InnoDB updates renew ownership;
the native lease-row lock remains held through sequential broker sends and database completion.
Membership, lane and message-claim deadlines round `LeaseDuration` up to a whole microsecond.
A rival cannot steal an in-flight send. Expired ownership transfers after the transaction releases
its lock. Idle scans do not renew lane leases. Hosted batches stop admitting sends after a quarter
lease and request cancellation after half a lease; native completion is awaited before releasing
ownership, including shutdown. Size leases for expected send and database latency.

A future-due or live-claimed head blocks later rows. Database due checks remove `deliver_at`
from the native send. Failed sends follow the same [failure classifier](#failed-sends) as direct dispatch,
and the successful prefix commits. A retried send persists its attempt, error and retry deadline, and never
parks its row. Until its deadline, a retrying head stalls its lane, including other keys. `DeadLetter` parks
the row at once, and `Discard` deletes it and continues with the next row. Preparation failures such as missing transports,
unsupported ordering and malformed rows retain the poison budget. At `MaxDispatchAttempts`,
the worker parks the original row and preserves its sequence. The parked row blocks later rows
for that exact key. After committing a park, the worker scans again immediately for other ready keys.
Malformed headers and empty required routing fields also consume attempts and park the original raw row.
The same transaction copies the row to the `dead` table, where you can
[inspect, redrive or purge it](#inspect-redrive-and-purge-dead-rows).

Use the manager instead of your own SQL to make a parked row pending again. If your tooling does it and leaves the
dead copy, redrive fails for that row while it is pending. If the row parks again, its copy is replaced
with the latest contents, error, attempt count and failure time.

Completion requires the same token and an unexpired claim. An expired deadline, connection loss or
uncertain completion rolls back the batch; broker sends can be duplicated. Delivery remains
at least once. A normal shutdown cancels the send in progress, commits the messages that the broker
already accepted and leaves the interrupted message ready for the next worker. Shutdown releases this member's leases after outstanding sends finish; crashes
leave leases to expire. Ordered rows are polled after restart. Register the separate maintenance
worker below for unordered recovery and retention. This registration also enables ordered
[scheduled sends](#scheduled-sends).

### Upgrade existing tables

Stop **all writers and workers**, back up the database and apply
`MySqlOutboxSchema.UpgradeOrderedScript(options)` exactly once before restarting. It assigns
existing rows their former UUID order because historical insertion order is unavailable, then
enables native identity assignment and creates leases. UUIDs and payloads remain intact.
MySQL DDL commits implicitly: this multi-step upgrade is neither transactional nor idempotent.
After any failure, finish or restore the backup before restarting. Fresh databases use
`CreateScript`, which does not alter existing tables.

## Recovery, poison rows and retention

Apply `MySqlOutboxSchema.CreateScript(options)` during upgrade: it creates missing `dead`, `sent` and `leases`
tables without altering existing definitions. Register maintenance with the same application-owned
data source, prefix and attempt limit as other stores and dispatchers:

```csharp
using Relayer.Outbox.MySql;

services.AddRelayerMySqlMaintenance("orders", dataSource, new MySqlMaintenanceOptions
{
    TablePrefix = "orders_",
    MaxDispatchAttempts = 10,
    BatchSize = 100,
    RecoveryDelay = TimeSpan.FromSeconds(30),
    SweepInterval = TimeSpan.FromSeconds(5),
    ClaimDuration = TimeSpan.FromSeconds(30),
    LeaseDuration = TimeSpan.FromSeconds(30),
    CleanupInterval = TimeSpan.FromMinutes(1),
    CleanupBatchLimit = 10,
    DeadRetention = TimeSpan.FromDays(30),
    InboxRetention = TimeSpan.FromDays(7)
});
```

The overload taking an `IConfiguration` section snapshots immutable named options through the
Options pattern. `SweepInterval` and `CleanupInterval` must each be greater than zero and at most
4,294,967,294 ms. `ClaimDuration` must be greater than zero and at most 1,000,000 days. Recovery
rounds fractional microseconds up to the next whole microsecond and adds the duration to the MySQL UTC clock.
Use `infinite` in configuration or `null` in code to retain dead rows or inbox records indefinitely.
`RecoveryDelay`, `DeadRetention`, and `InboxRetention` use the MySQL UTC clock. If subtracting
the configured age would give a cutoff before January 1, 1000 UTC, that operation matches zero rows.
Invalid settings and duplicate names fail before connecting. Workers do not create tables.
Keep the data source alive until workers stop. Each pass uses one connection for admission, scans,
and dispatch mutations. Multiple workers can share a pool. Size it for the number of passes
and other database operations you want to run concurrently. Each maintenance pass requires
`autocommit=1`. If a session disables it, the pass fails before taking admission or modifying rows.
Check the server default and any connection-opened callbacks on the data source.

Separate database-time `sweeper` and `cleanup` leases elect leaders across instances. Native
`GET_LOCK(..., 0)` admission avoids waiting behind a connected pass even after its idle lease
expires. Named locks are explicitly released before returning pooled sessions. Release uses a three-second
native command timeout (plus the configured MySqlConnector cancellation timeout); a release failure
is logged without replacing the original pass error or cancellation. Broken sessions are discarded
by MySqlConnector. A crashed process
releases its session lock; rivals recover after leadership and row claims expire. Graceful
shutdown releases this worker's leases. The lease release timeout uses `LeaseDuration` rounded up
to a whole millisecond. Use one writable MySQL primary: named locks are local to that server and
are unsuitable for independent multi-primary writers.

Each pass refreshes its leadership lease on acquisition. An empty pass that takes less than a quarter
of `LeaseDuration` keeps that deadline. All other passes renew at completion.

Nonempty recovery passes continue immediately, releasing named-lock admission between bounded batches
(default `BatchSize`: 100). `SweepInterval` (five seconds by default) is the idle delay after exhausting
the fixed scan, losing admission, or a pass error. Failed rows are attempted at most once per scan;
locked, scheduled and otherwise ineligible rows do not cause a retry loop. Cleanup is checked between batches.

Hosted maintenance waits for the application to finish starting before claiming rows.
By then, hosted transports have finished starting, regardless of registration order.

Each bounded recovery pass selects due, old-enough **unordered** pending rows without live claims.
MySQL UTC time controls due checks, claim expiry, fenced mutations and durable retry deadlines
during recovery.
A fixed upper UUID boundary ensures failed, scheduled and previously claimed rows are revisited
while new rows keep arriving. Ordered lanes and parked barriers stay untouched. The existing
direct dispatcher performs native sends and fenced completion; there is no second sender.
Failed sends follow the [failure classifier](#failed-sends); retried ones use the durable backoff above and
remain pending regardless of `MaxDispatchAttempts`. A failed completion after a successful send does not consume attempts.
Expired claims and an unknown broker outcome can duplicate delivery, as with direct dispatch.

Malformed headers or empty routing fields are copied **raw** to dead storage under a live claim,
with an actionable `last_error` and error log; valid rows continue in the same pass. An unregistered
transport or invalid destination consumes recovery attempts and eventually reaches dead storage.
Direct notifications leave invalid routes unclaimed for recovery to inspect.
Malformed ordered rows retain their persisted attempt count, so parking at the configured retry
limit records the outbox poison counter once.

Unordered recovery records `relayer.outbox.dead_lettered` and decrements
`relayer.outbox.pending` only after the fenced transaction commits a poison deletion.
This includes invalid transport destinations, malformed-row quarantine and sends that the classifier
dead-letters. A discarded message only decrements `relayer.outbox.pending`. Retries, stale claims and
rolled-back transitions do not change these counters. Maintenance also refreshes the
[`relayer.outbox.dead.depth` and `relayer.outbox.parked.depth` gauges](../guides/telemetry.md#outbox-depth-gauges)
for alerts that stay raised until dead or parked rows are handled.

### Failed sends

When a send fails after the native client's own retries, direct dispatch, recovery and ordered dispatch ask the
registered `IFailureClassifier` what to do:

| Action | Unordered message | Ordered message |
| --- | --- | --- |
| `Retry` | Stays pending with the durable backoff above | The same, and its lane waits |
| `DeadLetter` | Moves to the `dead` table | Is parked and copied to the `dead` table. Later messages with its key wait until you [redrive or purge it](#inspect-redrive-and-purge-dead-rows) |
| `Discard` | Is deleted without a dead copy or a `sent` record | The same, and the next message is sent |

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

The same registration also classifies handler failures of consumers that have no classifier of their own, so check that its
rules suit failed sends too.

The classifier is resolved in a new DI scope for each failure. It receives the message ID, stable type, headers and
attempt, and the scope's `TenantContext` has the message's tenant. If the classifier throws, cannot be created or returns
an undefined action, the worker logs an error and `DefaultFailureClassifier` decides on the original send failure. If the
claim expires before the decision is stored, the message stays pending and can be sent again.

The ordered worker calls the classifier while it holds the lane, and recovery while it holds its lease. Keep it fast.

After a batch fails, direct and recovery
dispatch try each unconfirmed row once with native `SendAsync` while its original claim remains live.
Confirmed native successes (including SQS/SNS response entries) complete without being resent. Only
failed single sends are classified; healthy neighbours complete independently. There are at
most `BatchSize` single sends per failed batch. Cancellation stops isolation and no new send starts
after known claim expiry. Uncertain acceptance can duplicate delivery, consistent with at-least-once semantics.
Pending rows with persistent errors are not dead rows: add a classifier rule, fix the broker configuration, or repair their routing or payload
with your own SQL. `MaxDispatchAttempts` governs explicit `RecordFailureAsync` calls and preparation failures,
including prior diagnostic send attempts: a preparation error after a long outage may exhaust that
budget immediately. Reset `attempts` when repairing such a row. Clearing `deliver_at` makes a repaired
row eligible immediately; otherwise its persisted deadline survives process restarts and worker changes.

Dead rows expire from their failure time and inbox records from their processing time.
Pending and parked outbox rows never expire; dead payloads referenced by parked rows are protected.
Cleanup visits each enabled table in rounds, deleting at most `BatchSize` rows per statement and
at most `CleanupBatchLimit` batches per table per turn (default 10, range 1–100). A table stops for
that turn when a delete removes fewer than `BatchSize` rows. Each batch commits and releases its
connection and native admission lock before the next batch rechecks leadership. Cancellation or
lease loss stops further admission; already committed batches remain deleted. The first table
rotates between turns so a busy table cannot repeatedly prevent other tables from making progress.

Idle cleanup follows `CleanupInterval` independently of `SweepInterval`. A failed cleanup waits for
`CleanupInterval` before retrying. Recovery continues from its current scan position.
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

MySQL Event Scheduler executes scheduled SQL but cannot call application transports. It is
neither enabled nor required; recovery uses bounded application passes.

### Sent-message history

By default the worker deletes a row after the broker accepts its message, and nothing records that it was sent. To keep a
small record of each sent message, set `RetainSentMessages = true` on the `MySqlOutboxOptions` passed to direct dispatch
and to every durable store, and on `MySqlOrderedDispatchOptions` and `MySqlMaintenanceOptions`:

```csharp
using Relayer.Outbox.MySql;

services.AddRelayerMySqlDirectDispatch("orders", dataSource,
    new MySqlOutboxOptions { TablePrefix = "orders_", RetainSentMessages = true });
services.AddRelayerMySqlMaintenance("orders", dataSource,
    new MySqlMaintenanceOptions
    {
        TablePrefix = "orders_",
        RetainSentMessages = true,
        SentRetention = TimeSpan.FromDays(7)
    });
```

With `UseMySqlOutbox<TContext>`, set it on the ordered dispatch and maintenance options; direct dispatch then uses it
too. Registration fails when workers in one application use different values for the same server, port, database and
table prefix. Relayer cannot compare workers in separate processes, or ordered workers whose connection string does not
name the database. Configure those identically yourself.

Rerun the [schema script](#deployment-and-registration) before you enable the option on an existing database, or call
`CreateRelayerMySqlSchema` from a new [EF Core migration](ef-core-outbox.md#mysql-migration). The script adds the `sent`
table, which holds only the message ID, destination and `sent_at`, the MySQL UTC time of completion.

The worker records the message and deletes its row in one transaction, so a worker that lost its claim records nothing,
and a failure keeps the row and adds no record. A message that is sent again after a failure has one record. If your
application reuses a message ID, the record describes the latest send.

Every worker's database user needs `INSERT` and `UPDATE` on the `sent` table, and the maintenance user also needs
`SELECT` and `DELETE`. The server needs row-based binary logging, which is the MySQL default. Each worker checks this when it
starts by running the insert without any rows. A missing table or permission therefore fails startup instead of failing
after a message was sent.

Maintenance deletes records older than `SentRetention` (seven days by default, and always positive) with the batch limits
described above. Keep maintenance running with `RetainSentMessages` enabled while records exist. If you disable the
option, existing records stay until you delete them.

When the option is disabled, workers run the same SQL as before and do not need the table. When it is enabled, each
message adds one metadata row and one index entry. A direct or recovery batch of one message also adds two round trips to
begin and commit a transaction. Larger batches already use one. `MySqlOutboxCompletionBenchmarks` compares both settings.
[Message lookup](#find-a-missing-message) can report these records.

## Find a missing message

Use `MySqlMessageLookup.FindAsync` to see what the database knows about one message ID. It changes no rows and does not
read message bodies.

```csharp
using Relayer.Outbox.MySql;

var lookup = new MySqlMessageLookup(dataSource, options);
var location = await lookup.FindAsync(messageId, cancellationToken);
Console.WriteLine(location.State);

foreach (var receipt in location.InboxReceipts)
{
    Console.WriteLine($"{receipt.Consumer}: {receipt.ProcessedAt:O}");
}
```

The [`dotnet relayer` tool](postgres-schema.md#print-sql) runs the same lookup:

```bash
export RELAYER_MYSQL_CONNECTION_STRING='Server=localhost;Database=app;User ID=app;Password=...'
dotnet relayer message locate --provider mysql --id 01900000-0000-7000-8000-000000000001 --prefix orders_
```

The result contains the state, destination, due time, claim, attempts, last error, failure time, lane details and
inbox receipts. The state is `pending`, `scheduled`, `claimed`, `parked`, `dead`, `sent` or `not present`. These have the same
meaning as in the [PostgreSQL lookup](postgres-store.md#find-a-missing-message), which also explains how to look up one
destination of a message that was sent to several.

`sent` needs [sent-message history](#sent-message-history). Set `RetainSentMessages = true` on the lookup options, or pass
`--sent-history` to the tool. The result then has the destination and `SentAt` (the tool prints `Sent:`). It means that the
broker accepted the message and the worker completed the row, not that a consumer processed the message. If the `sent`
table is missing, the lookup fails and says how to create it. When an application reuses a message ID, a current outbox or
dead row comes first.

`not present` means that the message was never committed, or that it was sent and has no record: history is disabled, was
not requested in this lookup, or has expired. Receipts are returned even when the outbox row is gone, until
[inbox retention](#recovery-poison-rows-and-retention) deletes them. Each lookup scans the inbox, because its key starts
with the consumer name.

The lookup reads one consistent snapshot in a read-only transaction. It never waits for a worker, and a message that
moves between the `outbox`, `dead` and `sent` tables during the lookup is always found. The tool rejects `--schema`: select the
database in the connection string.

The database user needs `SELECT` on the `outbox`, `dead`, `leases` and `inbox` tables, and on `sent` when you request sent
history. Calls inside an ambient
`TransactionScope` are rejected. Results include destinations, consumer names, claim tokens and error text, so authorize
access before you expose them.

## Inspect, redrive and purge dead rows

A row that exhausts `MaxDispatchAttempts` is copied to the `dead` table with its error, attempt count and
failure time. An unordered row leaves the outbox. An ordered row stays there as `parked`, at its original
sequence, and later rows with the same key wait behind it. The copy and the change to the outbox row commit together.

Register a manager for the store, with the same data source and prefix as the workers:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Outbox.MySql;

services.AddRelayerMySqlDeadLetters("orders", dataSource, options);

var manager = serviceProvider.GetRequiredKeyedService<IDeadLetterManager>("orders");
var page = await manager.PeekAsync("orders", maxMessages: 20);

foreach (var message in page.Messages)
{
    var details = message.Features.GetRequired<MySqlDeadLetterDetails>();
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

- `PeekAsync` changes nothing. Pass `NextCursor` to read the next page. `MySqlDeadLetterDetails` holds the
  original `OutboxRecord` and the `FailedAt` time.
- `RedriveAsync` makes rows pending again with zero attempts and no error. It never sends. The ordered worker sends
  ordered rows, and [maintenance](#recovery-poison-rows-and-retention) sends unordered rows. An ordered row keeps its
  original sequence, so it is sent before later rows with its key.
- `PurgeAsync` permanently deletes dead rows and their parked rows, which releases later rows with the same key.

Each call reads 1–1000 rows (default 20), and the bound counts the rows read, not the matches. `RedriveAsync` and
`PurgeAsync` start at the lowest ID. `RedriveFromAsync` starts after its cursor and leaves the earlier rows unchanged.
An invalid cursor throws `ArgumentException`. A purge has no filter and no cursor, so inspect the first rows before you call it.

To manage dead rows over HTTP, map the [shared management endpoints](../transports/service-bus.md#outbox-dead-letters-over-http).
An HTTP request reads at most 100 rows.

Redrive and purge run in one transaction. A filter exception or database error rolls back the whole batch.
They skip rows that another transaction has locked, so concurrent calls never process a row twice. Peek reads
the last committed rows and does not wait for locks. Calls inside an ambient `TransactionScope` are rejected.

An ordered dead row needs its original parked row. If that row is missing or no longer parked, redrive fails with
the row ID and rolls back the batch. Restore the row at its original sequence, or purge the dead row to discard it.

When the stored headers or destination are malformed, `Record.Message` is empty. The message ID, `Body` and
`LastError` remain available. Redriving such a row only makes it fail again; repair it first or purge it.

The manager's database user needs `SELECT` and `DELETE` on the `dead` table, and `SELECT`, `INSERT`, `UPDATE` and
`DELETE` on the `outbox` table.

### Rows parked by earlier versions

Earlier versions of the ordered worker parked rows without copying them to the `dead` table. Before you
upgrade, make sure that table exists ([rerun the schema script](#recovery-poison-rows-and-retention)) and grant
the ordered worker's user `SELECT`, `INSERT` and `DELETE` on it. Without them, the worker cannot
park a failed row, and its lane makes no progress.

After every worker runs the new version, run this once so the manager can find rows that were already parked.
Replace the table names if you changed the prefix:

```sql
INSERT INTO relayer_dead (id, lane, ordering_key, transport, destination, message_type, headers, body,
    created_at, deliver_at, attempts, last_error, tenant_id, failed_at)
SELECT id, lane, ordering_key, transport, destination, message_type, headers, body,
    created_at, deliver_at, attempts, last_error, tenant_id, UTC_TIMESTAMP(6)
FROM relayer_outbox AS parked
WHERE status = 'parked' AND NOT EXISTS (SELECT 1 FROM relayer_dead AS dead WHERE dead.id = parked.id);
```
