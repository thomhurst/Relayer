---
title: EF Core transaction enlistment
description: "Persist outgoing messages atomically with PostgreSQL, SQL Server or MySQL business changes using EF Core interceptors."
---

Relayer supports PostgreSQL, SQL Server and MySQL. This page describes PostgreSQL first. Transactions, retries
and several contexts work the same way on the other databases; see [SQL Server](#sql-server) and
[MySQL](#mysql) for their packages, registration and differences.

Reference `Relayer.Outbox.PostgreSql.EntityFrameworkCore` for the Npgsql EF Core integration.
It depends on `Relayer.Outbox.EntityFrameworkCore` for provider-neutral transaction coordination and on
`Relayer.Outbox.PostgreSql` for native PostgreSQL persistence and dispatch. The neutral package has no
Npgsql or PostgreSQL package dependency; installing it alone does not configure a database provider.

Use EF Core and the Npgsql provider version 10 on .NET 10 or version 11 on .NET 11.
The Npgsql 11 provider targets PostgreSQL 16 by default. If your application connects to an older
PostgreSQL server, set its version with `SetPostgresVersion` in your `UseNpgsql` options.
With the default execution strategy, provider 11 also exposes transient failures without the outer
`InvalidOperationException`. Serialization failures and deadlocks during `SaveChanges` now surface as
`DbUpdateConcurrencyException`. See the [Npgsql EF Core 11 release notes](https://www.npgsql.org/efcore/release-notes/11.0.html#breaking-changes).

The provider split moves registration and migration extensions into the PostgreSQL EF package.
`EntityFrameworkCoreOutboxOptions` and the transaction coordinator belong to the neutral
`Relayer.Outbox.EntityFrameworkCore` package. Registration extensions (`AddRelayerOutbox`,
`AddRelayerEntityFrameworkCoreOutbox`, `UsePostgreSqlOutbox`) and PostgreSQL migration extensions
belong to `Relayer.Outbox.PostgreSql.EntityFrameworkCore`. Both use the
`Relayer.Outbox.EntityFrameworkCore` namespace.

Existing `using Relayer.Outbox.EntityFrameworkCore;` declarations and method call sites remain valid;
update the package/project reference and rebuild. Unsupported providers fail while configuring options
when already known, or when EF initializes completed options if configured later, before database I/O.
See the [database integration support matrix](outbox-stores.md#database-integration-support).
It buffers serialized sends, copies borrowed memory before each send completes, and writes one batched
PostgreSQL `INSERT` immediately before commit. The insert uses the same connection and transaction as
the business data. No `SaveChanges` override or outbox entity mapping is required.

`UsePostgreSqlOutbox<TContext>` registers enlistment, [unordered direct dispatch](direct-dispatch.md),
[ordered dispatch and lane leases](ordered-dispatch.md), and [leased recovery and cleanup](postgres-maintenance.md)
together. It also registers the keyed [PostgreSQL durable store](postgres-store.md) for reads, claims and backlog health queries.
[Outbox tracing and metrics](../guides/telemetry.md#outbox-tracing-and-metrics) cover enqueue and dispatch.
The [EF Core consumer boundary](ef-core-inbox.md) supplies transactional inbox deduplication and
enables it automatically for its selected outbox context.

## Registration

Create the [PostgreSQL schema](postgres-schema.md) first. Register ordinary scoped DbContexts with
the same scoped service provider used by `ISender`. The outbox dispatcher resolves its logger when EF
creates the context. The Generic Host registers logging automatically. For a standalone
`ServiceCollection`, call `services.AddLogging()` before building the provider.

```csharp
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Outbox.EntityFrameworkCore;

// The application owns dataSource and keeps it alive until the host stops.
services.AddDbContext<OrdersDbContext>(options => options.UseNpgsql(dataSource));
services.AddRelayer(relayer =>
{
    relayer.UsePostgreSqlOutbox<OrdersDbContext>(dataSource);
    // Register message types, transports, routes and consumers here.
});
```

Register the context with EF Core's scoped `AddDbContext` and configure `UseNpgsql` with the same data
source. The combined registration adds scoped interceptors in either registration order.
`AddDbContext<TService, TContext>` keeps both service types bound to the same context in a scope. The default store name is `default`; use the optional `EntityFrameworkCoreOutboxOptions`
argument to set `DispatchStoreName`, schema, table prefix, lanes, ordered lease duration and dispatch attempt limit.
These store settings flow to the workers automatically. Stop the host before disposing the data source.

To tune the workers, pass `PostgreSqlDirectDispatchOptions`, `PostgreSqlOrderedDispatchOptions` or
`PostgreSqlMaintenanceOptions`. Workers you don't configure use their defaults. For example, a shorter
`RecoveryDelay` retries failed local-handler rows sooner:

```csharp
relayer.UsePostgreSqlOutbox<OrdersDbContext>(dataSource,
    maintenance: new() { RecoveryDelay = TimeSpan.FromSeconds(5) },
    orderedDispatch: new() { PollInterval = TimeSpan.FromMilliseconds(250) });
```

Leave schema, table prefix, lanes, the ordered lease duration and the attempt limit unset on the worker
options; they come from `EntityFrameworkCoreOutboxOptions`, and a different value fails at registration.
`RetainSentMessages` must match on the ordered dispatch and maintenance options, and it then applies to
direct dispatch as well.

Several contexts can share one store. Use the same imports as in the first registration example.
Call `UsePostgreSqlOutbox` once per context with the same data source
and options; the later calls only enlist their context, so the host runs one direct dispatcher, one ordered
lane set and one maintenance worker for the store:

```csharp
services.AddRelayer(relayer =>
{
    relayer.UsePostgreSqlOutbox<OrdersDbContext>(dataSource);
    relayer.UsePostgreSqlOutbox<BillingDbContext>(dataSource);
});
```

A second registration for the same `DispatchStoreName` with a different data source, schema, table prefix,
lane count, lease duration, attempt limit or worker options instance fails at registration; pass the same
worker options instances to every call for a store. To keep contexts in separate stores, give
each one a distinct `DispatchStoreName` and separate store tables; each store then runs its own workers.
The first composed registration supplies default capability settings before a context is selected, unless
the application registered configuration-bound defaults. A selected context always uses its own settings.
Named options and scoped snapshots each get their own instance, so configuring a named option
preserves the default settings.

Context pooling, concurrent use of one service scope and ambient
`TransactionScope` enlistment are not supported.

`AddDbContextPool` and `AddPooledDbContextFactory` reuse options and interceptors across application
scopes. Relayer's interceptors must share the current `ISender` scope's outbox coordinator so sends,
context selection and shared transactions have the same owner. Resetting a pooled context cannot
rebind those interceptors to the next scope. With DI scope validation enabled, pooled registration may
therefore fail while resolving scoped services from the root provider; otherwise Relayer rejects the
root-bound interceptors during the options callback, including when an unpooled context has already
initialized EF's shared internal service provider. Manually configuring outbox options also requires
an application scope's provider. Use `AddDbContext` for both outbox and EF consumer
contexts. Npgsql connection pooling is independent and remains supported.

Application-owned scoped factories can select PostgreSQL stores for manually initiated units.
With `AddRelayerTenancy`, a single-message `EntityFrameworkCore<TContext>` consumer can also resolve
its PostgreSQL DbContext in the delivery scope after the application authorizes the incoming tenant.
This setup requires no fallback tenant at startup. Follow the
[tenant-store consumer setup](tenant-stores.md#consumer-and-dispatch-boundary) to configure the scoped
factory. `Saga<TContext, TState>` (or `SqlServerSaga` or `MySqlSaga`) still resolves a DbContext at startup to validate its state model,
so its factory must work without a tenant in scope.

### Individual registrations

For separate writer/worker deployments or worker-specific tuning, the individual registrations remain available.
Use the same imports as in the [combined registration example](#registration).
Enlistment alone persists rows without starting any dispatch workers:

```csharp
services.AddRelayerEntityFrameworkCoreOutbox();
services.AddDbContext<OrdersDbContext>((provider, options) =>
    options.UseNpgsql(dataSource).AddRelayerOutbox(provider));
```

`DbContextOptions.HasRelayerOutbox()` returns whether `AddRelayerOutbox` configured those options, so a test can
assert that a context participates in the outbox.

Add direct dispatch with matching maintenance for commit-triggered sends and durable recovery; add ordered
dispatch when needed. A host with direct dispatch and no matching maintenance fails startup before workers
start. Maintenance must use the same `NpgsqlDataSource` instance, schema and table prefix; worker names can differ.
For application-authorized tenant stores, keep the scoped factory registrations described in
[native tenant store selection](tenant-stores.md).

The defaults are schema `public`, table prefix `relayer_`, and 32 lanes. Set immutable options per context:

```csharp
options.UseNpgsql(connectionString).AddRelayerOutbox(provider,
    new EntityFrameworkCoreOutboxOptions
    {
        Schema = "messaging",
        TablePrefix = "orders_",
        Lanes = 32
    });
```

Alternatively, `services.AddRelayerEntityFrameworkCoreOutbox(configuration.GetSection("Outbox"))`
binds immutable defaults through the Options pattern. Repeated registrations apply sections in order.
Later non-null values override earlier values for the same key. A reload of any registered section
refreshes the monitored defaults. `IOptionsSnapshot<EntityFrameworkCoreOutboxOptions>` keeps a scope's
settings stable. New scopes resolve current settings and fresh transient validator dependencies.
Relayer's validation runs alongside application validators in either registration order. Invalid identifiers,
nonpositive lane counts and malformed numeric values fail validation. A per-context options argument
overrides those defaults. Always match the deployed schema and prefix. Drain the outbox before changing lanes.
With individual registrations, `LeaseDuration` and `MaxDispatchAttempts` do not affect enlistment. Configure ordered worker deadlines
through `PostgreSqlOrderedDispatchOptions`; direct dispatch uses `PostgreSqlDirectDispatchOptions.ClaimDuration`.
The separately registered dispatchers implement [poison-row handling and key release](postgres-store.md#poison-rows-and-key-release);
configure their attempt limits independently of enlistment.

## Save without an explicit transaction

Select the context before sending, so Relayer knows which future save owns the messages:

```csharp
using Relayer.Outbox.EntityFrameworkCore;

using var outbox = db.EnlistRelayerOutbox();
db.Orders.Add(order);
await outbox.EnqueueAsync(new OrderPlaced(order.Id), cancellationToken);
await db.SaveChangesAsync(cancellationToken);
```

`EnqueueAsync` uses the configured routes and send middleware. Each selection targets its own context, including when another context is selected in the same scope. Await each send before saving or disposing the selection.

If a save fails during EF change detection, EF can skip its failure callbacks. Disposing the final
selection for the context rolls back the transaction Relayer opened and discards its messages. A later
save also cleans up an unfinished transaction before saving. Before retrying business changes and
enqueuing their messages, dispose the failed selection, clear or repair the tracked changes, and start a
new selection.

`SaveChangesAsync` creates an owned transaction when rows are buffered, even for a single business
command or an outbox-only save. It commits business changes and outgoing rows together. Synchronous
`SaveChanges` works too. Disposing the selection before saving discards unsaved messages. A second save
within the selection starts a new unit. Disposing the selection never commits anything.

Relayer runs its save callbacks after the other EF Core save interceptors. If the final interceptor
result suppresses the save, Relayer discards its pending sends without opening a transaction for
them. An outbox-only save still commits when EF lets the save run. The outbox requires EF to manage
its internal service provider, so configure the context without `UseInternalServiceProvider`.

## Explicit transactions

Starting an EF transaction activates automatic enlistment when it is the scope's only active context:

```csharp
await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
await sender.SendAsync(new OrderPlaced(order.Id), cancellationToken);
db.Orders.Add(order);
await db.SaveChangesAsync(cancellationToken);
await transaction.CommitAsync(cancellationToken);
```

Sends made after the final save still join the same batch at commit. Several saves do not cause several
outbox inserts. With the outbox registered, both `SendAsync` and `SendViaOutboxAsync` require an active
transaction or context selection; otherwise they throw before sending. `SendWithoutOutboxAsync` deliberately
bypasses enlistment. See [Upgrade outbox sends](../migration/outbox-sends.md) for migration from direct fallback.

Commit through EF's `IDbContextTransaction`, including the wrapper returned by `UseTransactionAsync`.
Calling `Commit` directly on the underlying `DbTransaction` bypasses EF interceptors and is unsupported.
Use EF's rollback and disposal APIs too. Cancellation or insertion failure prevents commit. Disposing or
rolling back a transaction discards its buffered rows. Native callbacks cannot be persisted and fail before buffering.

Relayer runs its transaction callbacks after the other EF Core transaction interceptors. If the final
interceptor result suppresses commit while the transaction has buffered outbox messages, Relayer throws
before writing the outbox batch. Roll back or dispose the transaction, then retry the whole unit with
an interceptor configuration that allows EF Core to commit. This also applies when Relayer opens the
transaction for `SaveChanges` or `SaveChangesAsync`. When the transaction has no buffered
messages, EF Core honors suppression and Relayer skips outbox commit telemetry and dispatch.

EF's automatic savepoints let a failed save recover inside an explicit transaction when the native
rollback succeeds. Each context retains sends covered by its last successful `SaveChanges` (including
an empty save). Sends buffered since that save, including sends made before the failed save starts,
are discarded. Before the first successful save, the retained boundary is empty. For example, send A
and save successfully, send B and catch a failed save, then send C and save successfully: commit writes
A and C. Clear or repair EF's tracked changes before continuing; Relayer only resets its send buffer.
Each context sharing a transaction has its own send/save boundary. Sends after the final successful
save still join commit normally. A suppressed save discards that context's sends since its last
successful save. It leaves the explicit transaction open, and earlier successful saves remain
eligible to commit.

Recovery requires a confirmed native automatic savepoint rollback during the failed or canceled save,
or a save that fails while EF creates its automatic savepoint. EF creates that savepoint before any save
command, so a save called with an already-canceled token sends nothing and the unit continues from the
last successful save. With `AutoSavepointsEnabled = false`, a failed rollback, or cancellation that
prevents rollback, Relayer invalidates the unit. Manual savepoint rollback remains unsupported.
After an unrecovered failed save, failed commit, or manual savepoint rollback, roll back the complete explicit transaction
and dispose its EF wrapper before retrying the whole unit. If PostgreSQL has already aborted the transaction
during commit (for example after a serialization failure), Relayer discards the failed unit immediately.
Dispose the wrapper before starting a new transaction. Relayer rejects commit of an invalidated unit
while the native transaction is still active.

You can reuse the same DbContext after that transaction ends: clear its change tracker with
`db.ChangeTracker.Clear()`, reload the business state, start a new EF transaction, and repeat all business
changes and sends. EF may already have accepted tracked changes before commit fails, so retrying a save
with the old tracked entities is insufficient. Relayer discards the ended transaction's buffered sends and
resets its failure and transaction ownership state; the new transaction selects the context automatically.
Dispose any `EnlistRelayerOutbox()` selections from the failed attempt too, since selections are lexical
scopes and are restored only when disposed. A fresh DbContext is an alternative to resetting tracked state.
For an implicit save, insertion failure also rolls back business data even if EF has already accepted tracked
changes. Configure EF execution strategies around the whole explicit transaction, rather than retrying a
final save alone.

### Retrying execution strategies

For message consumers, the [EF Core consumer boundary](ef-core-inbox.md#ef-core-connection-retries)
applies the strategy to the complete handler automatically. It verifies an unknown commit against
the transaction that inserted the inbox row. The following manual pattern is for units of work
outside that consumer boundary.

When the provider uses `EnableRetryOnFailure()`, an implicit save with buffered messages fails before opening
a transaction, with a Relayer error explaining the required explicit transaction. Wrap the entire unit
in EF's execution strategy. Creating a fresh DI scope and DbContext on each attempt avoids carrying
tracked state between attempts:

```csharp
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer;

await strategyContext.Database.CreateExecutionStrategy().ExecuteAsync(async attemptToken =>
{
    await using var scope = serviceScopeFactory.CreateAsyncScope();
    var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
    var sender = scope.ServiceProvider.GetRequiredService<ISender>();
    await using var transaction = await db.Database.BeginTransactionAsync(attemptToken);
    db.Orders.Add(new Order { Id = orderId });
    await sender.SendAsync(new OrderPlaced(orderId), attemptToken);
    await db.SaveChangesAsync(attemptToken);
    await transaction.CommitAsync(attemptToken);
}, cancellationToken);
```

Pass the caller's cancellation token to `ExecuteAsync` so EF can cancel the delay between
attempts. Pass the token supplied to the delegate to the operations within each attempt.

Synchronous `Execute`, `SaveChanges` and transaction methods follow the same pattern. Do not carry
tracked entities or buffered messages from a failed attempt into the next attempt. A connection failure
during commit can leave the outcome unknown; retries still require application-level idempotency.

## SQL Server

Reference `Relayer.Outbox.SqlServer.EntityFrameworkCore`. It depends on `Relayer.Outbox.EntityFrameworkCore` for
transaction coordination and on [`Relayer.Outbox.SqlServer`](sqlserver-store.md) for storage and dispatch.
Use `Microsoft.EntityFrameworkCore.SqlServer` version 10 on .NET 10 or version 11 on .NET 11.
[SQL Server's Native AOT and trimming restriction](sqlserver-store.md) applies to this package too.

Deploy the schema with a [migration](#sql-server-migration) or your own tooling, then register the context and the store with the same connection string:

```csharp
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Outbox.EntityFrameworkCore;

services.AddDbContext<OrdersDbContext>(options => options.UseSqlServer(connectionString));
services.AddRelayer(relayer =>
{
    relayer.UseSqlServerOutbox<OrdersDbContext>(connectionString);
    // Register message types, transports, routes and consumers here.
});
```

`UseSqlServerOutbox<TContext>` registers enlistment,
[unordered direct dispatch](sqlserver-store.md#commit-triggered-unordered-dispatch),
[ordered dispatch](sqlserver-store.md#ordered-dispatch) and
[recovery and retention](sqlserver-store.md#recovery-poison-rows-and-retention) together. Select the context and
send exactly as shown in [Save without an explicit transaction](#save-without-an-explicit-transaction) and
[Explicit transactions](#explicit-transactions). At commit, Relayer writes all buffered messages with one native
`SqlBulkCopy` on the same transaction as the business changes.

Pass `EntityFrameworkCoreOutboxOptions` to set the store name, schema, table prefix, lanes, ordered lease duration
and attempt limit. Without a `Schema`, the tables are in `dbo`. `SqlServerDirectDispatchOptions`,
`SqlServerOrderedDispatchOptions` and `SqlServerMaintenanceOptions` tune the workers; leave their store settings
unset. Failed sends follow the registered `IFailureClassifier`; without one, they are retried until the broker accepts them.
See [failed sends](sqlserver-store.md#failed-sends). If you override it with `RetrySendFailure`, set the same delegate on the
ordered dispatch and maintenance options. Direct dispatch then uses it too. `RetainSentMessages` works the same way; see
[sent-message history](sqlserver-store.md#sent-message-history). Call `UseSqlServerOutbox` once per context to share one store between several contexts.

For separate writer and worker deployments, use the individual registrations. Enlistment alone stores messages
without starting a worker:

```csharp
services.AddRelayerSqlServerEntityFrameworkCoreOutbox();
services.AddDbContext<OrdersDbContext>((provider, options) =>
    options.UseSqlServer(connectionString).AddRelayerSqlServerOutbox(provider));
```

`AddRelayerSqlServerEntityFrameworkCoreOutbox` also accepts an `IConfiguration` section. Add the
[SQL Server workers](sqlserver-store.md#commit-triggered-unordered-dispatch) to the hosts that dispatch, and set
`DispatchStoreName` on the context options to wake them after commit.

The SQL Server integration differs from PostgreSQL in these ways:

- The context and the workers must use the same server and database. The worker connection string must name the
  database (`Initial Catalog`). When a worker is registered, Relayer compares the `Data Source` text and the
  database name before it writes the messages. A mismatch fails the commit and rolls back the business changes.
- EF Core does not create savepoints when the connection string enables `MultipleActiveResultSets`. A failed save in
  an explicit transaction then requires a rollback of the complete transaction.
- `SqlBulkCopy` has its own [30-second timeout](sqlserver-store.md#adonet-and-dapper-transactions). The EF Core command
  timeout does not change it.
- Message consumers register the [EF Core consumer inbox](ef-core-inbox.md#sql-server) with
  `SqlServerEntityFrameworkCore`. [Sagas](../guides/sagas.md#sql-server) use
  `SqlServerSaga`.

### SQL Server migration

Call `CreateRelayerSqlServerSchema` from a migration that your application owns. It runs the same idempotent script as
`SqlServerOutboxSchema.CreateScript`:

```csharp
using Microsoft.EntityFrameworkCore.Migrations;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.SqlServer;

public partial class AddRelayerOutbox : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateRelayerSqlServerSchema(new SqlServerOutboxOptions
        {
            Schema = "messaging",
            TablePrefix = "orders_"
        });
    }
}
```

Use the schema and table prefix from your `EntityFrameworkCoreOutboxOptions`. The tables stay outside the EF model, so
EF Core does not generate changes for them. There is no automatic `Down` operation, because it would delete undelivered messages.

## MySQL

Reference `Relayer.Outbox.MySql.EntityFrameworkCore`. It depends on `Relayer.Outbox.EntityFrameworkCore` for
transaction coordination and on [`Relayer.Outbox.MySql`](mysql-store.md) for storage and dispatch. It requires MySQL 8.4 or later.

You choose the EF Core provider. It must use the MySqlConnector driver:

| Provider package | EF Core versions | Driver | Support |
| --- | --- | --- | --- |
| `Microting.EntityFrameworkCore.MySql`, a fork of Pomelo | 10 and 11 | MySqlConnector | Tested. Use version 10 on .NET 10 or version 11 on .NET 11 |
| `Pomelo.EntityFrameworkCore.MySql` | 9 | MySqlConnector | Not supported, because Relayer requires EF Core 10 or later |
| `MySql.EntityFrameworkCore` | 10 | MySql.Data | Not supported, because of the driver |

Deploy the schema with a [migration](#mysql-migration) or your own tooling. Then register the context and the store with
the same data source:

```csharp
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using Relayer;
using Relayer.Outbox.EntityFrameworkCore;

// The EF Core provider requires Allow User Variables on a data source.
await using var dataSource = new MySqlDataSource(
    "Server=localhost;Database=orders;User ID=app;Password=...;Allow User Variables=true");
var serverVersion = new MySqlServerVersion(new Version(8, 4, 0));

services.AddDbContext<OrdersDbContext>(options => options.UseMySql(dataSource, serverVersion));
services.AddRelayer(relayer =>
{
    relayer.UseMySqlOutbox<OrdersDbContext>(dataSource);
    // Register message types, transports, routes and consumers here.
});
```

Your application owns the data source. Stop the host before you dispose it.

`UseMySqlOutbox<TContext>` registers enlistment,
[unordered direct dispatch](mysql-store.md#commit-triggered-unordered-dispatch),
[ordered dispatch](mysql-store.md#ordered-dispatch) and
[recovery and retention](mysql-store.md#recovery-poison-rows-and-retention) together. Select the context and
send exactly as shown in [Save without an explicit transaction](#save-without-an-explicit-transaction) and
[Explicit transactions](#explicit-transactions). At commit, Relayer writes all buffered messages with one
`MySqlBatch` on the same transaction as the business changes.

Pass `EntityFrameworkCoreOutboxOptions` to set the store name, table prefix, lanes, ordered lease duration and attempt
limit. `MySqlDirectDispatchOptions`, `MySqlOrderedDispatchOptions` and `MySqlMaintenanceOptions` tune the workers; leave
their store settings unset. `RetainSentMessages` must match on the ordered dispatch and maintenance options, and it then
applies to direct dispatch too; see [sent-message history](mysql-store.md#sent-message-history). Call `UseMySqlOutbox` once per context to share one store between several contexts.

For separate writer and worker deployments, use the individual registrations. Enlistment alone stores messages
without starting a worker:

```csharp
services.AddRelayerMySqlEntityFrameworkCoreOutbox();
services.AddDbContext<OrdersDbContext>((provider, options) =>
    options.UseMySql(connectionString, serverVersion).AddRelayerMySqlOutbox(provider));
```

`AddRelayerMySqlEntityFrameworkCoreOutbox` also accepts an `IConfiguration` section. Add the
[MySQL workers](mysql-store.md#commit-triggered-unordered-dispatch) to the hosts that dispatch, and set
`DispatchStoreName` on the context options to wake them after commit.

The MySQL integration differs from PostgreSQL in these ways:

- MySQL has no schema inside a database. A `Schema` value fails; the connection selects the database, and `TablePrefix`
  separates stores.
- `EntityFrameworkCoreOutboxOptions.Lanes` defaults to 32, but `MySqlOutboxOptions.Lanes` and
  `MySqlOrderedDispatchOptions.Lanes` default to 64. `UseMySqlOutbox` applies the EF Core value to its workers. Set the
  same value yourself when you register workers separately or also write to the store with ADO.NET.
- The context and the workers must use the same server, port and database. When a worker is registered, Relayer compares
  them before it writes the messages. A mismatch fails the commit and rolls back the business changes.
- After a deadlock, MySQL rolls back the complete transaction, not only the failed statement. A later commit then fails
  if the deadlock was in `SaveChanges` or the unit has buffered messages. Without messages, a commit after a deadlock in
  raw SQL succeeds and stores nothing, except in a Relayer consumer, where the delivery fails. Roll back and retry the
  complete unit, as [Retrying execution strategies](#retrying-execution-strategies) shows.
- Message consumers register the [EF Core consumer inbox](ef-core-inbox.md#mysql) with `MySqlEntityFrameworkCore`.
  [Sagas](../guides/sagas.md#mysql) use `MySqlSaga`.

### MySQL migration

Call `CreateRelayerMySqlSchema` from a migration that your application owns. It runs the same idempotent script as
`MySqlOutboxSchema.CreateScript`:

```csharp
using Microsoft.EntityFrameworkCore.Migrations;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.MySql;

public partial class AddRelayerOutbox : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateRelayerMySqlSchema(new MySqlOutboxOptions
        {
            TablePrefix = "orders_"
        });
    }
}
```

Use the table prefix from your `EntityFrameworkCoreOutboxOptions`. The tables stay outside the EF model, so EF Core does
not generate changes for them. MySQL commits each `CREATE TABLE` at once, so a migration that fails later keeps the tables
that it created; you can run it again. There is no automatic `Down` operation, because it would delete undelivered messages.

## PostgreSQL Serializable isolation

Explicit EF transactions can request `IsolationLevel.Serializable` through EF's native
`BeginTransactionAsync` overload. The PostgreSQL ADO.NET outbox accepts the same native isolation
level. Relayer's enqueue uses a batched `INSERT`; it does not query pending outbox rows inside the
business transaction. Dispatch claims, sends, deletes and retention run on separate connections.

The real-PostgreSQL `SerializableIsolationTests` regression runs 16 concurrent writers for 32 batches
(512 attempts per arm). Every writer updates its own existing business row and the Relayer arm adds
one outgoing row with a UUIDv7 identity. All transactions establish their snapshots before any writer
proceeds, and successful writes stay uncommitted while direct dispatch, recovery sweeps and inbox
retention operate on the same tables. The control runs the same business work and maintenance
without Relayer's transactional statements. A transaction-start counter rejects replay, so retries
cannot hide failed attempts.

Measured with PostgreSQL 18.6 (`postgres:18-alpine`), EF Core 10.0.14 and Npgsql/provider 10.0.3:

| Transaction path | Control `40001` / `40P01` | Relayer `40001` / `40P01` | Relayer commits |
| --- | --- | --- | --- |
| EF Core enqueue | 0 / 0 | 0 / 0 | 512 / 512 |
| ADO.NET enqueue | 0 / 0 | 0 / 0 | 512 / 512 |
| EF consumer inbox plus enqueue, distinct inbox keys | 0 / 0 | 0 / 0 | 512 / 512 |

The test also verifies durable business updates, exact sends, inbox keys, a drained outbox and actual
retention deletions. A separate control deliberately creates a dependency cycle between business
rows and asserts that the counter observes serialization failures rather than masking retries.

This result covers independent indexed business-row updates and unordered outgoing messages; it
does not guarantee conflict-free execution for every schema, query plan or workload. Shared index
pages alone did not add failures in this workload. PostgreSQL Serializable can still abort a unit
when application reads and writes create dependencies, including reads of the outbox in the business
transaction. On `40001` (serialization failure) or `40P01` (deadlock), retry the **whole transaction**
with a fresh scope and DbContext, never only the outbox insert or commit. See
[PostgreSQL's isolation documentation](https://www.postgresql.org/docs/18/transaction-iso.html#XACT-SERIALIZABLE)
and the [consumer inbox limits](ef-core-inbox.md#postgresql-serializable-isolation).

## Several DbContexts

Each context owns its own messages. Saving another context does not consume that buffer. When two
contexts have active transactions, wrap each send group in `context.EnlistRelayerOutbox()` to select
the owner; ambiguous automatic sends fail. Nested selections restore the previous owner when disposed
in reverse creation order. Dispose selections before their contexts.

Contexts may share a native connection and transaction with EF's `UseTransactionAsync`. Configure them
with the same scoped provider, schema, prefix and lane count. Select each owner while sending and
commit through EF. Relayer combines their rows into one insert for that native transaction.
Disposing a joined context or its borrowed transaction wrapper leaves its buffered messages attached
to the live native transaction. Automatic sends then select the remaining active context. Commit or
rollback through the owner ends the entire shared unit. Complete that transaction before reusing a
detached context for another unit; Relayer rejects reuse that could discard its pending messages.

## Stored representation

`IOutboxEnlistment.EnlistAsync(OutboxRecord, CancellationToken)` receives the original UUIDv7 ID,
stable wire type and creation time directly from the send pipeline. This also works with raw envelopes
and custom native header names; Relayer does not infer identity by scanning headers.
The serialized body, all headers, ordering key and delivery time survive buffer reuse. New sends have
zero attempts and no dispatch error; callers cannot supply a lane. Tenant ID is populated and validated against the scoped application-authorized
[tenant binding](tenant-stores.md#durable-tenant-binding). Fixed stores without tenancy retain optional
caller-supplied metadata.
[Native scoped store selection](tenant-stores.md) also supports incoming single-message EF consumers
when tenancy is registered.

Header codec version 1 uses little-endian Int32 version and count, followed by name/value pairs, each
with an Int32 byte length and UTF-8 bytes. Header order and duplicate names are preserved. Ordered rows
use FNV-1a over the UTF-8 ordering key, modulo the configured lane count; unordered rows have a null lane.
The PostgreSQL writer passes reusable column lists to one `unnest` insert, with a fixed parameter count for large batches.
The SQL Server writer streams the same rows to one `SqlBulkCopy`.

The enlistment pipeline uses no reflection or runtime code generation. EF Core and its provider still
require their own supported compiled-model/query setup for Native AOT; the database transaction tests
run under the JIT and do not establish end-to-end EF Native AOT support.

### Declared scheduling requirements

A send with `DeliverAt` stores the message now and delivers it after that time. It needs a hosted worker for the selected context's store: maintenance for unordered sends, or ordered dispatch for sends with an ordering key. `UsePostgreSqlOutbox` and `UseSqlServerOutbox` register both. Without a matching worker, the send fails when you enqueue it, and the error names the registration to add.

For `SendRouteOptions.RequiredDeliveryDelay` fallback, register matching workers for [PostgreSQL](postgres-maintenance.md) or [SQL Server](sqlserver-store.md#scheduled-sends). Keep the global `EntityFrameworkCoreOutboxOptions` used by startup validation consistent with the participating DbContext's schema, prefix and lane count. A scheduled send requires a worker for the selected DbContext's server, database, schema and table prefix. PostgreSQL also compares the port. An ordered send also requires a worker with the same lane count. Relayer checks the writer when you enqueue the send and checks the committing connection before writing the buffered rows. Direct commit dispatch alone cannot deliver future schedules. See [send requirements](../guides/sending.md) for native limits and transaction guarantees.

If an EF Core connection interceptor supplies the writer connection for scheduled sends, return an `NpgsqlConnection` or `SqlConnection` so Relayer can identify the database.

Resolving a sender without a DbContext
does not generate database SQL. Configuration reload updates defaults for newly resolved scopes;
an existing enlistment keeps its defaults. A selected DbContext always uses its own validated store settings.
