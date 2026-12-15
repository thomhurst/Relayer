---
title: PostgreSQL schema and scripts
description: "Create the shared outbox, dead outbox, inbox and lease tables with SQL or an application-owned EF Core migration."
---

Relayer implements PostgreSQL schema creation in `Relayer.Outbox.PostgreSql`, plus an EF Core migration
extension in `Relayer.Outbox.PostgreSql.EntityFrameworkCore`. Schema creation does **not** enable durable sending,
transaction enlistment, dispatch, lease acquisition, poison-row handling or inbox deduplication by itself.
Register [EF Core transaction enlistment](ef-core-outbox.md) or the
[ADO.NET/Dapper writer](postgres-outbox.md) separately to persist outgoing rows.
[Ordered dispatch and lease acquisition](ordered-dispatch.md) and [unordered direct dispatch](direct-dispatch.md)
are implemented separately. [Leased recovery and cleanup](postgres-maintenance.md) are also available.
The separately registered dispatchers implement [poison-row handling and key release](postgres-store.md#poison-rows-and-key-release).
The [EF Core](ef-core-inbox.md) and [ADO.NET/Dapper](postgres-outbox.md#atomic-consumer-inbox) consumer inboxes implement deduplication using the inbox table.
[SQL Server schema tooling](sqlserver-store.md) and [MySQL schema tooling](mysql-store.md) are implemented separately.

## Print SQL

From a repository checkout, run:

```shell
dotnet run -c Release --framework net10.0 --project src/Relayer.Cli -- db script --provider postgres --schema messaging --prefix orders_
```

The `Relayer.Cli` tool package installs the `dotnet-relayer` command, which exposes the same command as `dotnet relayer db script --provider postgres`
after installation (`dotnet tool install Relayer.Cli`). To build and install it locally instead:

```shell
dotnet pack src/Relayer.Cli -c Release -o .artifacts/packages
dotnet tool install Relayer.Cli --tool-path .artifacts/tools --source .artifacts/packages --version VERSION_FROM_PACK
```

Replace `VERSION_FROM_PACK` with the exact version in the `Relayer.Cli.<version>.nupkg` filename printed by
`dotnet pack`, including any prerelease suffix.

Run `.artifacts/tools/dotnet-relayer db script --provider postgres` to print SQL. The installed tool on `PATH`
also supports `dotnet relayer db script --provider postgres`. SQL goes to stdout. Each option requires a
value, and another script option flag cannot serve as that value. Invalid options and unknown providers
produce stderr and a nonzero exit code without emitting SQL. Apply the output with your normal
PostgreSQL deployment tooling. Use a transaction if the deployment must be atomic.

The same command prints the [SQL Server script](sqlserver-store.md#deployment-and-registration) with
`--provider sqlserver` and the [MySQL script](mysql-store.md#deployment-and-registration) with `--provider mysql`.

For code that manages database deployment directly:

```csharp
using Relayer.Outbox.PostgreSql;

var sql = PostgreSqlOutboxSchema.CreateScript(new PostgreSqlOutboxOptions
{
    Schema = "messaging",
    TablePrefix = "orders_"
});
```

The defaults are schema `public` and prefix `relayer_`. An empty prefix is allowed. Schema, table and index
names are quoted as PostgreSQL identifiers, including embedded quotes, punctuation and Unicode. Each generated
identifier must fit PostgreSQL's 63 UTF-8 byte limit; invalid names fail before SQL is returned. All deployment
and [store registrations](postgres-store.md) must use the same schema and prefix.

## Tables and constraints

- `relayer_outbox` preserves the original UUID, transport, destination, stable message type, serialized headers
  and body, creation time, optional ordering key, lane, delivery time and tenant ID. `seq bigint GENERATED ALWAYS AS IDENTITY`
  records database insertion order for ordered dispatch; the UUID remains the primary key. Attempts default to zero;
  `last_error` stores the failure's exception type and message, and its innermost exception's ([format](direct-dispatch.md#failures-and-current-boundaries)). Status defaults to `pending` and permits `pending` or `parked`.
- `relayer_outbox_dead` preserves the message and attempt/error data with a required `failed_at` timestamp.
  Dead rows live in this table, outside the eligible backlog.
- `relayer_outbox_sent` contains only `id`, `destination` and `sent_at` for opt-in diagnostic history.
  Its `(sent_at, id)` index supports bounded leased cleanup; it never contains bodies or headers.
- `relayer_inbox` uses `(consumer, message_id)` as its primary key and stores `processed_at`.
- `relayer_leases` uses `name` as its primary key and stores `owner` and `expires_at`.

Lane numbers use PostgreSQL `integer` to match the nonnegative `int` contract. Attempts cannot be negative.
Message IDs and claim tokens cannot be empty UUIDs. A claim token and its expiry must both be null or both be
present. The [PostgreSQL store](postgres-store.md) enforces conditional, live-token updates; columns and constraints alone
do not implement [fencing](outbox-stores.md#claims-and-outcomes).

The outbox has a partial `(lane, ordering_key, seq)` index for parked-key barriers, a partial `(lane, seq)` index for `status = 'pending'` and a partial `deliver_at` index for non-null
schedules. The pending sequence index covers ordered rows (`lane IS NOT NULL`); a separate partial `id` index
covers unordered pending rows (`lane IS NULL`) for recovery without changing UUID scan cursors.
Retention cleanup reads dead rows in `(failed_at, id)` order and inbox rows in
`(processed_at, consumer, message_id)` order. The `dead_retention_idx` and `inbox_processed_idx` indexes
match these orders. On an existing store, rerun the creation script to add the missing dead-row index.
If the inbox index covers only `processed_at`, replace it in your own migration using the new definition
and your configured prefix.

Creation uses `IF NOT EXISTS` for schemas, tables and indexes. Running the script again preserves existing data.
It creates missing objects; it does **not** repair incompatible tables or upgrade an older schema. Review existing
definitions before adopting tables with the same names. Future schema changes require explicit migrations.

## EF Core migration path

Use a PostgreSQL application migration with the Npgsql EF Core provider. Reference
`Relayer.Outbox.PostgreSql.EntityFrameworkCore` and add this call to its `Up` method:

```csharp
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.PostgreSql;

protected override void Up(MigrationBuilder migrationBuilder)
{
    migrationBuilder.CreateRelayerPostgreSqlSchema(new PostgreSqlOutboxOptions
    {
        Schema = "messaging",
        TablePrefix = "orders_"
    });
}
```

The extension adds the same SQL as the CLI to the migration and lets EF own the transaction and migration
history. It rejects other providers. Relayer tables stay outside the application's EF model snapshot, so
no entity mapping, `DbSet`, `EnsureCreated` call or transaction interceptor is required. Keep schema evolution
in explicit SQL migration operations. There is no automatic destructive `Down`: choose a retention policy
before writing a rollback that drops durable messages. Back up durable data before a schema change.

The extension generates the creation SQL from the installed Relayer version each time EF runs or scripts the
migration. To freeze that SQL for a new migration, generate it with the CLI and commit the reviewed SQL as
an application-owned `migrationBuilder.Sql(...)` operation. After a Relayer upgrade, verify the migration
history both on an empty database and on a database provisioned by the previous version.

## Upgrade existing tables to insert-sequence ordering

Schema creation does not add `seq` to an older table. Stop all application writers and dispatchers before
upgrading, and run the following SQL from an application-owned EF migration or deployment transaction:

```csharp
migrationBuilder.Sql(PostgreSqlOutboxSchema.CreateInsertSequenceMigrationScript(
    new PostgreSqlOutboxOptions { Schema = "messaging", TablePrefix = "orders_" }));
```

Use the same schema and prefix as the existing store. Run the script in one transaction. It takes an exclusive
lock on the outbox and checks for `seq bigint GENERATED ALWAYS AS IDENTITY`. If the column already has that
definition, the script returns without changing rows, the sequence or indexes. This lets a fresh EF migration
history replay an initial `CreateRelayerPostgreSqlSchema` call followed by the sequence upgrade.

For a pre-sequence table, the script adds and backfills `seq`, sets `NOT NULL`, and starts the identity sequence
above the backfilled range. It rebuilds both ordered indexes on `(lane, seq)` and `(lane, ordering_key, seq)`
and preserves unordered recovery with a partial UUID index. Existing rows keep their previous UUID order.
New rows follow insertion order independently of host clocks.
Restart only upgraded workers after the migration commits. Keep the identity sequence's default cache
of one and do not reset it. Unordered direct dispatch and maintenance retain their existing UUID cursors.

## Eligible backlog predicate

A provider's count query across all lanes uses an explicit UTC instant:

```sql
SELECT count(*)
FROM "public"."relayer_outbox"
WHERE status = 'pending'
  AND (deliver_at IS NULL OR deliver_at <= @now)
  AND (claim_expires_at IS NULL OR claim_expires_at <= @now);
```

Schedules and expired claims exactly at `@now` are included. Future schedules, live claims, parked rows and
rows in the dead table are excluded. The real PostgreSQL tests seed these cases, then verify the health
integration at counts 9, 10, 19 and 20 with thresholds 10 and 20. This fixture validates the schema and predicate;
the [PostgreSQL store](postgres-store.md) implements this predicate in its backlog and claim queries.
[Unordered direct dispatch](direct-dispatch.md) uses these claims after commits from EF Core and
ADO.NET/Dapper writers configured with a dispatch-store name. [Ordered lane dispatch](ordered-dispatch.md)
uses separate lane leases. [Leased recovery and cleanup](postgres-maintenance.md) provide unordered
recovery and bounded retention.
