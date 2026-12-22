---
title: Durable outbox store contract
description: "Durable row reads, fenced claims, memory ownership and optional health integration for outbox provider authors."
---

The core package defines `IOutboxStore`, `OutboxRecord`, `OutboxReadRequest` and `OutboxClaim` for database
integration authors. These contracts, the optional health adapter and [PostgreSQL schema scripts](postgres-schema.md)
are implemented, together with [PostgreSQL durable reads and fenced claims](postgres-store.md)
and [EF Core transaction enlistment for PostgreSQL, SQL Server and MySQL](ef-core-outbox.md).
[SQL Server](sqlserver-store.md) and [MySQL](mysql-store.md) each provide a separate durable outbox package.
Both support ADO.NET/Dapper enlistment, atomic consumer inbox, commit-triggered unordered dispatch,
ordered dispatch with database-sequenced lanes and fenced leases, leased recovery, poison-row handling
and bounded dead/inbox retention. Their provider pages describe explicit schema upgrades and integration
boundaries. [SQL Server](ef-core-outbox.md#sql-server) and [MySQL](ef-core-outbox.md#mysql) also support EF Core writers and consumers.
[Unordered PostgreSQL direct dispatch](direct-dispatch.md) is available after commit for both EF Core
and ADO.NET/Dapper writers configured with a dispatch-store name.
[Ordered PostgreSQL dispatch and lane leases](ordered-dispatch.md) are implemented separately.
[Leased recovery and cleanup](postgres-maintenance.md) are available separately.
Inbox deduplication for [EF Core](ef-core-inbox.md) and [ADO.NET/Dapper](postgres-outbox.md#atomic-consumer-inbox)
consumers is implemented separately from the read/claim store contract.

## Relational database integration support {#database-integration-support}

| Database | EF Core outbox | EF Core inbox boundary | ADO.NET/Dapper outbox | ADO.NET/Dapper inbox boundary |
| --- | --- | --- | --- | --- |
| PostgreSQL | Implemented | Implemented | Implemented | Implemented |
| SQL Server | Implemented | Implemented | Implemented | Implemented |
| MySQL | Implemented | Implemented | Implemented | Implemented |

PostgreSQL EF integration uses `Relayer.Outbox.PostgreSql.EntityFrameworkCore` and the native Npgsql EF
provider. SQL Server EF integration uses `Relayer.Outbox.SqlServer.EntityFrameworkCore` and
`Microsoft.EntityFrameworkCore.SqlServer`. MySQL EF integration uses `Relayer.Outbox.MySql.EntityFrameworkCore` and an EF
provider that uses MySqlConnector. Their provider-neutral coordination dependency, `Relayer.Outbox.EntityFrameworkCore`, supplies
no database commands or provider registration on its own. The PostgreSQL ADO.NET integration uses
`Relayer.Outbox.PostgreSql`; SQL Server uses `Relayer.Outbox.SqlServer`, and MySQL uses
`Relayer.Outbox.MySql`. An inbox table in a schema script does not by itself provide a consumer boundary.
Planned combinations are unavailable; EF integration for another provider requires its own implementation.

## MongoDB (planned)

The planned MongoDB outbox and inbox will use native MongoDB driver sessions and transactions to commit
application changes, outbox writes and inbox deduplication together. Follow
[the MongoDB outbox tracking issue](https://github.com/thomhurst/Relayer/issues/42) for status.

## Register a named store

Use normal keyed DI with an explicit, case-sensitive name. This example assumes an application-supplied
`OrdersOutboxStore` that implements `IOutboxStore`; Relayer does not ship that type:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.HealthChecks;
using Relayer.Transports;

services.AddKeyedScoped<IOutboxStore, OrdersOutboxStore>("orders-store");
services.AddRelayerOutboxHealthProvider("orders-store");
services.AddRelayerHealthChecks(new RelayerHealthCheckOptions
{
    OutboxNames = ["orders-store"]
});
```

The optional `Relayer.HealthChecks` package adapts the store's pending count to health thresholds. The core
does not depend on health abstractions. Register stores separately from scoped `IOutboxEnlistment` services:
enlistment writes through the application's native transaction, while `IOutboxStore` serves dispatch and health.
Neither registration enables a background dispatcher.

The SQL integrations register one unkeyed `IOutboxEnlistment` for `ISender`.
An application can register a separate keyed `IOutboxEnlistment` alongside it and resolve that service by key.

The send pipeline calls `IOutboxEnlistment.EnlistAsync(OutboxRecord, CancellationToken)` with the original
identity, wire type and creation time. The enlistment takes owned copies of borrowed payload memory before
returning and persists buffered rows before transaction commit. These metadata fields remain available in raw
envelope mode and with custom header names. New records have no dispatch attempts, error or caller-supplied lane.

## Rows and bounded reads

An `OutboxRecord` contains the original UUIDv7 ID, named transport, stable wire message type including version,
serialized `OutgoingMessage`, creation time, optional lane, attempt count, last error and optional tenant ID.
Never substitute a CLR type name or generate a new envelope when reading a row. Preserve native header names
and values, the CloudEvents identity and creation context, body, ordering key and delivery time. Reject native
callbacks before transactional writes; callbacks cannot be persisted.

`ReadPendingAsync(request, destination, cancellationToken)` fills caller-owned `Memory<OutboxRecord>` and returns
the number of rows written. A zero-length buffer returns zero. `OutboxReadRequest` selects one nonnegative lane,
or null for unordered rows, a fixed time instant and an optional exclusive `AfterId`. Results use ascending UUIDv7
ID order. A cursor bounds a scan; a later sweep must start without a cursor to revisit rows that become eligible.

Rows are eligible when they are pending, not parked or dead, their `DeliverAt` is null or at most the query time,
and they have no live claim. A claim expires when its expiry is at most the query time. Compare timestamps as
UTC instants. Reads do not claim rows, so the dispatcher must claim again before sending. A read or claim does
not establish ordering: ordered dispatch also needs a lane lease protocol, such as the [PostgreSQL worker](ordered-dispatch.md).

Providers may reuse payload buffers. Borrowed body, headers and ordering-key memory remain valid until the
next read on that store instance or its disposal. Finish all sends before another read. Callers own the row slots
and clear the slots after use. Store instances need not support concurrent calls.

## Claims and outcomes

`OutboxClaim` combines the message ID with a new nonempty fencing token for one attempt. Never reuse a token.
`TryClaimAsync` checks current eligibility atomically and stores the token and expiry. The expiry must be later
than the supplied current time. An absent or ineligible row returns false without mutation.

`RenewClaimAsync` extends a matching live claim without shortening its expiry. `CompleteAsync` deletes a sent
row. `RecordFailureAsync` increments attempts, persists the error and releases the claim in one operation.
Repeating a failure operation with the released token must not increment attempts again. All three operations
require a matching token and a claim that is still live at the supplied time; otherwise they return false without
mutation. Empty IDs/tokens, invalid claim expiry and null error text are invalid arguments.

Providers can also apply a poison policy in the same operation. The PostgreSQL, SQL Server and MySQL stores
do this when the incremented attempt count reaches the store's configured `MaxDispatchAttempts` (default 10). They write a dead record
and either remove the unordered row from the outbox or park the ordered row in place, blocking later
dispatch for its key. A return value of `true` confirms the failure was recorded. The row may already be
parked or removed, so a custom dispatcher must use normal eligibility checks before retrying.

See the store options and poison policies for [PostgreSQL](postgres-store.md#poison-rows-and-key-release),
[SQL Server](sqlserver-store.md#recovery-poison-rows-and-retention) and [MySQL](mysql-store.md#reads-and-fencing).

All mutations are atomic and durable before completion. Observe cancellation and propagate database errors.
Cancellation or an error can occur after a database commit; callers must tolerate that uncertainty and
at-least-once delivery. An expired dispatcher cannot update a row reclaimed with a newer token. Fencing database
updates does not undo a broker send, so duplicate delivery after a crash or lost claim remains possible.

## Eligible backlog

`GetPendingCountAsync(now, cancellationToken)` uses the same eligibility rules across all lanes without an ID
filter. Count rows, not keys or lanes. Include schedules exactly at `now` and expired claims; exclude future
schedules, live claims and parked/dead rows. Return zero only after a successful query finds no eligible rows.
Return null for an unavailable count and propagate query errors rather than returning zero.

The `GetPendingCountAsync(now, countLimit, cancellationToken)` overload is intended for health probes.
It uses the same eligibility rules and counts at most the positive `countLimit` in PostgreSQL, SQL Server
and MySQL native SQL. A result at or above the limit is a lower bound. Custom implementations retain a
default exact-count fallback; override it to bound database work. The overload without a limit remains exact.

The [health adapter](../guides/health-checks.md) forwards the query time and cancellation token without changing
the result. Provider implementations must verify these predicates and threshold inputs against real database
fixtures; the core adapter's unit tests do not establish database correctness.

## Shared provider tests

Repository integration tests share `tests/Shared/OutboxStoreContractTests.cs`. Link that source into a provider's
TUnit test project, derive a concrete class from `OutboxStoreContractTests`, and add `[InheritsTests]` so TUnit
discovers the inherited cases. Implement `CreateFixtureAsync` with a real database deployment; the PostgreSQL
example is `tests/Relayer.Outbox.PostgreSql.Tests/SharedStoreContractTests.cs`.

Each fixture supplies independent store instances against the same database, native row seeding and async
cleanup. Keep database setup and seeding in the provider fixture. The inherited cases call only `IOutboxStore`
and check bounded UUIDv7 scans, lane and schedule eligibility, backlog counts, competing claims, renewal,
failure recording, exact-expiry recovery, stale-owner fencing, completion, invalid inputs and cancellation.
Read, count and claim eligibility also run at one UTC instant expressed with a nonzero offset.

### Recovery and retention

Link `tests/Shared/OutboxMaintenanceContractTests.cs` and derive a concrete `[InheritsTests]` class from
`OutboxMaintenanceContractTests` to reuse the maintenance cases. The PostgreSQL adapter is
`tests/Relayer.Outbox.PostgreSql.Tests/SharedMaintenanceContractTests.cs`. This test fixture is separate from
`IOutboxStore`: each provider supplies its own native maintenance worker, lease protocol and database setup.

The fixture seeds original message IDs in `ce_id` headers with body bytes `7, 8, 9`, creates independent workers
against the same database, and reports durable row counts and attempt counts. Configure recovery with a one-hour
minimum row age, a caller-selected batch size, 30-day dead-row retention and seven-day inbox retention. Either
retention can be disabled independently. Expose one bounded sweep, one bounded cleanup and explicit lease
release through the worker adapter. A sweep reports rows attempted, including failed sends; cleanup reports
rows deleted across the two retention collections.

The shared cases verify age, schedule, claim, lane and parked-row eligibility, failure isolation, cursor wrap
under continuing arrivals, bounded cleanup, idle lease exclusion and handoff, disabled retention, and preservation
of pending, parked and recent rows. Seed explicit timestamps and implement `MakeDueAndExpireClaims` by changing
durable eligibility; do not wait for wall-clock expiry. Keep real native transactions, claims and leases in the
worker. Release worker resources before disposing the database fixture, including after failed assertions.

### Inbox transaction boundaries

For inbox transaction boundaries, also link `tests/Shared/InboxContractTests.cs`, derive from
`InboxContractTests` and add `[InheritsTests]`. The PostgreSQL adapters live in
`tests/Relayer.Outbox.PostgreSql.Tests`: `InboxTests.cs` for EF Core and `AdoNetInboxTests.cs` for ADO.NET. Each fixture creates independent consumer hosts against
one database and reads committed business, inbox and outbox counts through a separate native connection.
Each consumer uses the real consume pipeline, exposes its instrumentation and invocation/send counts, and
supports hooks after business writes and before native settlement. The adapter must verify that the handler
hook runs inside its native transaction.

The shared inbox cases cover atomic commit before settlement, duplicate suppression and telemetry, identity
scoped by consumer, concurrent commit/rollback, handler failure, cancellation, retry/dead-letter rollback and
redelivery after acknowledgement loss. The contention hook must observe a native lock wait or transaction
conflict before releasing the first handler; elapsed time alone is not evidence of contention. Tests release
and drain concurrent deliveries before disposing their hosts and database.

These cases supplement provider-specific tests. Borrowed-memory ownership, native transaction retries,
configuration, scope disposal, ordered workers, connected-owner fencing and process-crash recovery need
additional native integration tests. Passing the shared cases alone does not establish those guarantees.
The shared store, direct-dispatch, ordered-dispatch, maintenance and inbox suites run against real
PostgreSQL, SQL Server and MySQL databases. MongoDB support remains planned.

### Ordered dispatch contracts

Link `tests/Shared/OutboxOrderedDispatchContractTests.cs` into a provider's TUnit test project, derive from
`OutboxOrderedDispatchContractTests`, and add `[InheritsTests]`. The PostgreSQL adapter is
`tests/Relayer.Outbox.PostgreSql.Tests/SharedOrderedDispatchContractTests.cs`.

The fixture supplies the real ordered worker, native row seeding, routing changes, explicit head eligibility
changes and durable row snapshots in ascending UUID order. Seed each row with its original ID in a `ce_id`
header, body bytes `7, 8, 9`, the requested ordering key, transport `events`, destination `orders`, and a due
delivery time. Configure a single lane with room for at least three rows per batch. One dispatch call returns
the number of successfully sent and durably completed rows. The inherited cases check failed-head retry,
original identity and payload preservation, successful-prefix durability after preparation failures,
scheduled/live-claimed/parked heads, unrelated-key progress and unsupported native ordering. Some cases stop the hosted
worker during the second send of a batch, count the remaining lease rows, and restart it. Change durable
eligibility directly; do not wait for a schedule or claim to expire. Invoke the existing worker rather than
reimplementing dispatch in the adapter.

Keep membership fairness, connected-owner fencing, native locking, crash/rebalance, hosted lifecycle,
lease-budget and capability-cache tests in the provider suite. These shared cases do not establish those
provider-specific guarantees. MongoDB ordered dispatch and its adapter remain planned, gated by native
persistence and inbox support; these tests do not enable a MongoDB provider.

### Commit-triggered unordered dispatch

Link `tests/Shared/OutboxDirectDispatchContractTests.cs`, derive from `OutboxDirectDispatchContractTests`, and
add `[InheritsTests]`. The PostgreSQL adapter is
`tests/Relayer.Outbox.PostgreSql.Tests/SharedDirectDispatchContractTests.cs`. The fixture starts the real
commit-triggered dispatcher with the requested batch and queue limits. Each application session owns one
scope and can begin, save, commit or roll back multiple native transactions. `SaveAsync` runs application
persistence inside that transaction; a provider that writes immediately can use a completed task. Its native
commit hook must persist enlisted rows before commit and queue dispatch only after commit succeeds. Committed row
snapshots come from a separate native connection and include IDs, attempts, errors and claim state.

The inherited cases cover dispatch only after durable commit, rollback, borrowed payload and duplicate/binary
header ownership across buffer reuse and scope disposal, native destination/batch limits, future and ordered
row exclusion, send failure, partial batch failure and queue overflow. They also check these behaviors:

- When the transport rejects one row of a batch, only that row records a failed attempt. The other rows are sent and completed.
- Cancellation during a single send stops the remaining sends without recording a failed attempt on any row.
- `WaitForIdleAsync` on the [test harness](../guides/testing.md) waits until committed rows are sent, and a row that failed and
  awaits a retry keeps the harness busy.

`RecoverAsync` passes the given rows to the store's recovery dispatcher, and `Instrumentation` returns the instance through
which the outbox and dispatcher report committed and settled rows. The recording transport exposes explicit
entry/release signals so tests can hold a native send while committing later work. It advertises batch limits
of two messages, or one for destination `single`, and rejects native scheduling. Due rows must reach it without
`DeliverAt`. `StopAsync` drains queued work with a bounded deadline. Fixture disposal must release blocked sends,
stop the worker and dispose application services before removing its database, including after an assertion fails.

Reuse the provider's native transaction and commit hook; do not emulate dispatch in the adapter. Keep synchronous
EF interception, implicit-commit buffer reuse, SQL statement batching, native contention, completion-failure injection, shutdown and logging
tests in the provider suite. MongoDB commit-triggered dispatch and its adapter remain planned; passing these
PostgreSQL cases does not establish MongoDB support or resolve its strict Native AOT release gate.

### Graceful worker shutdown

Link `tests/Shared/OutboxShutdownContractTests.cs`, derive from `OutboxShutdownContractTests`, and add
`[InheritsTests]`. PostgreSQL implements the direct, ordered and maintenance cases in
`tests/Relayer.Outbox.PostgreSql.Tests/SharedShutdownContractTests.cs`; other stores should adopt each case
when the corresponding worker ships.

Each case starts and stops a real Generic Host with a native send in flight. The direct worker drains a
claimed batch; ordered and maintenance workers cancel the send and join its completion before releasing
leases. Explicit entry, shutdown and release signals establish that stop waits for native work, without
using elapsed time as evidence. Future work stays durable. After stop, the fixture checks row identities,
payloads, attempts, errors, paired claim fields, dead rows, owned lease release and preservation of a foreign
lease. The PostgreSQL fixture observes native lease-table transaction locks while sends are blocked.

Capture logs separately for each host, including the maintenance worker's internal dispatcher and native
database commands. Error/Critical logs and warning-level shutdown cancellation fail the contract. Close the
sender after workers stop, assert no send after closure, and dispose the host-owned data source only after
its worker task completes. PostgreSQL also verifies that its worker connections are gone after disposal;
its independent observer connection remains available for durable-state checks. Keep logging capture active
through host disposal. These cases cover cooperative graceful shutdown; they do not replace process-crash
recovery tests or establish behavior after a shutdown deadline expires.

### Custom dispatcher operations

`ReadPendingAsync` and `RenewClaimAsync` remain supported extension points for custom dispatchers and store implementations. The shared store conformance tests exercise both through `IOutboxStore`. Bundled database dispatchers instead use provider-specific atomic claim operations; their implementation does not make the portable read/claim contract obsolete. A custom dispatcher must preserve the claim fencing and ordered lane lease rules above.
