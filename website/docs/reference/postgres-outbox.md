---
title: PostgreSQL transactions and Dapper
description: "Commit business changes, buffered messages and the inbox record atomically with ADO.NET or Dapper on PostgreSQL."
---

`Relayer.Outbox.PostgreSql` registers a scoped `PostgreSqlOutbox` and `IOutboxEnlistment`.
Messages sent in its active transaction are copied into owned buffers. `Commit` or `CommitAsync` writes
all messages in one PostgreSQL insert, then commits the native transaction containing your business changes.
No broker send occurs inside the transaction. Use the [named writer registration](#named-direct-dispatch)
to notify the direct-dispatch worker after commit.
[Ordered PostgreSQL dispatch and lane leases](ordered-dispatch.md) are available through separate registration.
To handle each message once, use the [atomic consumer inbox](#atomic-consumer-inbox).
Use [EF Core enlistment](ef-core-outbox.md) instead when EF owns the transaction.

## Registration

Deploy the [shared schema](postgres-schema.md) first. Keep schema, prefix and lane count identical across
writers and readers of the same tables. Changing the lane count requires draining existing rows first.

```csharp
using Relayer.Outbox.PostgreSql;

services.AddRelayerPostgreSqlOutbox(new PostgreSqlOutboxOptions
{
    Schema = "messaging",
    TablePrefix = "orders_",
    Lanes = 32
});
```

Resolve `PostgreSqlOutbox` and `ISender` from the same DI scope. Only one `IOutboxEnlistment` integration can
own sends in a scope; do not register this alongside EF Core enlistment. Each scope supports one transaction
at a time and must not be used concurrently. Registration does not create tables, register a read store,
start workers or take ownership of a data source.

`PostgreSqlOutboxOptions` has init-only properties. For configuration binding and startup validation, pass an
`IConfiguration` section to `services.AddRelayerPostgreSqlOutbox(configuration.GetSection("Outbox"))`.
New scopes read updated configuration through `IOptionsSnapshot<PostgreSqlOutboxOptions>`.
Relayer's validation runs alongside application validators in either registration order.
`LeaseDuration` and `MaxDispatchAttempts` do not configure enqueue; enqueue uses schema, prefix and lanes. Configure dispatch and recovery through their separate worker options.
To expose durable reads and backlog health, register the [keyed store](postgres-store.md) separately.

Successive configuration registrations combine their sections. A later section overrides keys it supplies.
Reloading a contributing section refreshes the options monitor. A new scope reads the combined settings and resolves
fresh validator dependencies, while an existing scope keeps its resolved snapshot.

### Named direct dispatch

Register the [direct-dispatch and maintenance workers](direct-dispatch.md#registration), then pass the
case-sensitive direct-dispatch store name to the writer registration. Use this overload in place of
the unnamed overload above, which only enqueues rows.

```csharp
services.AddRelayerPostgreSqlOutbox("orders", new PostgreSqlOutboxOptions
{
    Schema = "messaging",
    TablePrefix = "orders_",
    Lanes = 32
});
```

Keep the writer and dispatcher schema and table prefix identical. Configure the writer and dispatcher
with matching Npgsql host, port and database settings. Separate data sources can use different
credentials or pooling settings. Set `Database` explicitly if the connection settings also omit
`Username`. A database target mismatch throws `InvalidOperationException` before Relayer opens a
writer connection or starts a transaction.

## ADO.NET and Dapper

```csharp
using Dapper;
using Npgsql;
using Relayer;
using Relayer.Outbox.PostgreSql;

// dataSource belongs to the application. outbox and sender belong to this DI scope.
await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
await using var transaction = await outbox.BeginTransactionAsync(connection,
    cancellationToken: cancellationToken);

await transaction.Connection!.ExecuteAsync(new CommandDefinition(
    "INSERT INTO orders (id) VALUES (@Id)", new { order.Id }, transaction,
    cancellationToken: cancellationToken));
await sender.SendAsync(new OrderPlaced(order.Id), cancellationToken: cancellationToken);
await transaction.CommitAsync(cancellationToken);
```

The result is a `DbTransaction` subclass. **Use `transaction.Connection` for business commands.** Npgsql's
`NpgsqlCommand.Transaction` accepts only a native `NpgsqlTransaction`; assigning this wrapper to a command
created from the original `NpgsqlConnection` fails. The returned connection view creates commands that unwrap
the transaction for Npgsql. It supports ordinary ADO.NET commands and Dapper's synchronous and asynchronous
commands, scalar results and readers, including PostgreSQL array parameters such as `WHERE id = ANY(@Ids)`.
Dapper is an application dependency, not a Relayer package dependency. `DbCommand.Connection` returns the
underlying `NpgsqlConnection` so Dapper retains native provider detection. This does not change command
creation: use `transaction.Connection` to create commands that can accept the wrapper transaction. Keep
connection and transaction lifecycle operations on the outbox wrapper even when inspecting a command's native connection.

You can also let the transaction own its opened connection:

```csharp
await using var transaction = await outbox.BeginTransactionAsync(dataSource,
    cancellationToken: cancellationToken);
// Use transaction.Connection for the business commands, then send and commit as above.
```

The connection overload requires an already open connection and leaves it open after completion.
The data source overload closes its opened connection on commit, rollback, failure or disposal, without
disposing the application-owned data source. Disposing the borrowed connection view does not dispose the native
connection. Both overloads accept an optional native `IsolationLevel` unchanged.

## Atomic consumer inbox

Let Relayer own the transaction around a message handler. Your changes, the inbox record and outgoing
messages then commit together, and a repeated delivery skips the handler. Deploy the
[schema](postgres-schema.md), which includes the inbox table, and [register the outbox](#registration). Then add the
boundary to the consumer before any other middleware:

```csharp
using Relayer.Outbox.PostgreSql;

kafka.Consume("orders", consumer =>
{
    consumer.Options.Group = "billing";
    consumer.ConfigurePipeline(pipeline =>
        pipeline.PostgreSql(dataSource, "orders.billing", inbox: true));
    consumer.Handler<OrderPlacedHandler>();
});
```

In the handler, run your commands on the connection of the current transaction:

```csharp
using Dapper;
using Relayer;
using Relayer.Outbox.PostgreSql;

public sealed class OrderPlacedHandler(PostgreSqlOutbox outbox, ISender sender) : IHandler<OrderPlaced>
{
    public async ValueTask HandleAsync(OrderPlaced message, MessageContext context, CancellationToken cancellationToken)
    {
        await outbox.CurrentTransaction!.Connection!.ExecuteAsync(new CommandDefinition(
            "INSERT INTO invoices (order_id) VALUES (@OrderId)", new { message.OrderId },
            cancellationToken: cancellationToken));
        await sender.SendAsync(new InvoiceCreated(message.OrderId), cancellationToken: cancellationToken);
    }
}
```

- **Data source.** It stays application-owned, and its Npgsql configuration is used unchanged. It must target the
  database that has the Relayer tables.
- **Identity.** A message is identified by the consumer name and its original UUIDv7 message ID. Use the same
  name on every replica and after every restart. Names are case-sensitive, and different consumers can process the same message.
- **Completion.** Return from the handler to commit. Calling `Commit` or `Rollback` on the transaction throws, and
  disposing it fails the delivery. An exception, cancellation, or a retry or dead-letter request rolls everything back
  before the [failure policy](../guides/failure-handling.md) runs.
- **Duplicates.** A concurrent duplicate waits for the first delivery. It skips the handler after a commit and runs it
  after a rollback. Each skipped duplicate records `relayer.inbox.duplicates`.
- **Swallowed SQL errors.** PostgreSQL discards a transaction after any failed statement, even if the handler catches
  the exception. Relayer then fails the delivery with error `25P02` instead of completing the message. To continue after an
  expected error, use `ON CONFLICT`, or run `SAVEPOINT` before the statement and `ROLLBACK TO SAVEPOINT` after the error.
  Messages that you send between the two are not removed by that rollback.
- **Without an inbox.** Omit `inbox: true` to get one transaction for your changes and outgoing messages. Every redelivery
  then runs the handler.

Pass an `isolationLevel` to change the native default. With Repeatable Read or Serializable, PostgreSQL reports a
conflict (`40001`) for some concurrent duplicates and application changes. The boundary does not retry conflicts itself;
configure retries in the failure policy, which reruns the whole handler in a new transaction. If the connection fails during
commit, the outcome is unknown. Redelivery is safe, because the inbox record shows whether the commit succeeded.

Deleting inbox records ends their
protection, so set [inbox retention](postgres-maintenance.md) longer than your redelivery window. With
[tenancy](tenant-stores.md), each delivery uses the schema and prefix of its tenant's outbox options in the one
database of this data source.

### Batch handlers

The same boundary works on a consumer with a [batch handler](../guides/handlers.md#batch-handlers). One transaction then
surrounds each handler call:

```csharp
kafka.Consume("orders", consumer =>
{
    consumer.Options.Group = "billing";
    consumer.Batch(100, TimeSpan.Zero);
    consumer.ConfigurePipeline(pipeline => pipeline.PostgreSql(dataSource, "billing", inbox: true));
    consumer.Handler<CreateInvoices>();
});

public sealed class CreateInvoices(PostgreSqlOutbox outbox, ISender sender) : IBatchHandler<OrderPlaced>
{
    public async ValueTask<BatchResult> HandleAsync(Batch<OrderPlaced> batch, CancellationToken cancellationToken)
    {
        var orderIds = batch.Items.Select(item => item.Message.OrderId).ToArray();
        await outbox.CurrentTransaction!.Connection!.ExecuteAsync(new CommandDefinition(
            "INSERT INTO invoices (order_id) SELECT unnest(@orderIds)", new { orderIds },
            cancellationToken: cancellationToken));

        foreach (var item in batch)
        {
            await sender.SendAsync(new InvoiceCreated(item.Message.OrderId), cancellationToken: cancellationToken);
        }

        return BatchResult.Success;
    }
}
```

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
  Relayer records IDs in a fixed order, so overlapping batches do not deadlock on them. Your own statements can still
  deadlock. PostgreSQL then ends one transaction, and that batch follows the failure policy.
- **Circuit breaker.** On [Service Bus](../guides/failure-handling.md#service-bus), [Amazon SQS](../guides/failure-handling.md#amazon-sqs),
  [RabbitMQ](../guides/failure-handling.md#rabbitmq), [Google Pub/Sub](../guides/failure-handling.md#google-pubsub) and [NATS JetStream](../guides/failure-handling.md#nats-jetstream),
  a circuit breaker counts every message that rolled back as a failure, so one bad message can count for its whole batch.
  If the circuit opens, those messages return to the queue, subscription or stream without a dead-letter copy. Messages that were already handled still complete.
  A [Kafka](../guides/failure-handling.md#consumer-circuit-breaking) circuit breaker counts in the same way, but holds those
  messages and tries them again after the break.
- **Other middleware.** The boundary must be the only middleware of a batch consumer, including global middleware.

## Durability and recovery

- With the outbox registered, `SendAsync` enlists while this transaction is active and throws outside it.
  `SendViaOutboxAsync` requires an active transaction; `SendWithoutOutboxAsync` deliberately bypasses the outbox.
- Serialized bodies, header names, duplicate headers, header bytes and ordering keys are copied before
  `EnlistAsync` completes. The original UUIDv7 ID, stable wire type, creation time, tenant and delivery deadline persist.
  Ordered rows use the shared FNV-1a lane calculation; unordered rows have a null lane. Large transactions
  use a fixed number of array parameters rather than one parameter set per message.
- PostgreSQL stores `DeliverAt` at microsecond precision. Relayer rounds fractional microseconds up so
  the stored deadline is at or after the requested instant. Exact microseconds and null deadlines are
  preserved. A `DeliverAt` later than `9999-12-31T23:59:59.999999Z` fails the write with an
  `ArgumentOutOfRangeException` when the outbox flushes during commit.
- Rollback, disposal of an uncommitted transaction and scope disposal discard the buffer and roll back business
  work. A failed or cancelled commit ends the unit; never retry `Commit` on that wrapper. Start a new transaction
  and retry the whole business unit. The scope can be reused after completion; disposal of an older wrapper
  cannot discard the next transaction's rows.
- A lost connection or cancellation during native commit can leave the outcome unknown. Inspect durable business
  state using an application idempotency key before retrying; no client can undo an acknowledged server commit.
- Native broker callbacks are rejected before persistence because delegates cannot survive storage.
  Headers and ordering remain available. Scheduled sends through `ISender` require a
  [maintenance worker](postgres-maintenance.md) for unordered rows or an
  [ordered dispatcher](ordered-dispatch.md) for ordered rows. The worker must use the writer's configured
  PostgreSQL host, port, database, schema and table prefix. Ordered dispatch also requires the same lane count.
  Separate data sources may use different credentials or pool settings when they target the same database.
  At startup Relayer checks the worker's schema, prefix and lanes. It checks the database when
  `BeginTransactionAsync` selects the writer connection. If no worker matches, `ISender` rejects
  `DeliverAt` before enlistment. Commit-only dispatch cannot deliver future rows. This database transaction
  does not enlist a broker's native transaction or change its delivery guarantees.

Commit, rollback and disposal must go through the returned transaction. Do not close the original connection,
issue SQL transaction-control commands, or obtain and complete a separate native transaction behind the wrapper.
Savepoints and nested transactions are unsupported and fail explicitly through the wrapper API: rolling back
business changes to a savepoint would also require rewinding the message buffer. `CommandBehavior.CloseConnection`
is rejected because it would close an active transaction. Use normal reader disposal and transaction disposal.

The buffers retain their peak capacity for reuse within the scope. Bound the size of business units to bound
memory usage. The default Npgsql data source includes array mappings; with `NpgsqlSlimDataSourceBuilder`, call
`EnableArrays()` before building the data source. Native AOT applications must use Npgsql's AOT-compatible
data source configuration and source-generated message serializers.

With `AddRelayerTenancy`, provide a scoped `PostgreSqlOutboxOptions.TenantBinding` from your authorized
native store factory. Relayer validates scope/header agreement and populates durable tenant metadata;
see [durable tenant binding](tenant-stores.md#durable-tenant-binding).

## Compare commit and RabbitMQ delivery

How soon can the caller return, and when can another application see the order? Download
`rabbitmq-outbox-<sha>` from a successful [transactional outbox run](https://github.com/thomhurst/Relayer/actions/workflows/rabbitmq-outbox.yml).
The measurements describe that revision and host. They are separate from the native regression gate and performance targets.

| Path | Transaction and dispatch | Native AOT |
| --- | --- | --- |
| Relayer at the run SHA | PostgreSQL named writer, direct dispatch with maintenance recovery, default exchange and tracked confirms | Untested |
| CAP 10.1.0 | [PostgreSQL transaction](https://github.com/dotnetcore/CAP/blob/601a52ac251dc971391b0c0da68b5897226563a5/src/DotNetCore.CAP.PostgreSql/ICapTransaction.PostgreSql.cs), sequential flush and topic exchange. [Publisher confirms](https://github.com/dotnetcore/CAP/blob/601a52ac251dc971391b0c0da68b5897226563a5/src/DotNetCore.CAP.RabbitMQ/IConnectionChannelPool.Default.cs) enabled without per-publish tracking | Untested |
| MassTransit 8.5.13 | EF Core [bus outbox](https://github.com/MassTransit/MassTransit/blob/74a143bdf21c491de30066ee6645a8c6f6097925/src/Persistence/MassTransit.EntityFrameworkCoreIntegration/EntityFrameworkCoreIntegration/BusOutboxDeliveryService.cs), one-second query delay, fanout exchange and publisher confirms | Untested |
| RabbitMQ.Client direct send | Excluded. A broker confirmation cannot enlist a send in the database transaction. | Outside workload |
| Wolverine, Brighter, Rebus | No verified configuration in this fixture. No inference about library support. | Untested |

Each fresh process uses Npgsql 10.0.4 and RabbitMQ.Client 7.3.0. One writer inserts a unique integer key
and enlists one message in the same read-committed transaction. PostgreSQL uses default synchronous commits
and fsync. The next transaction waits for both commit and receipt. There is no batching, injected failure
or application retry. RabbitMQ.Client automatic recovery is disabled on the verifier, Relayer and CAP connections.
Framework dispatch retry policies remain at their defaults. Compare only
healthy runs. These rows measure successful delivery, with different confirmation and recovery semantics
if a broker fails. The MassTransit row includes EF Core change tracking for outbox records.

A common auto-ack consumer checks every persistent delivery from a fresh durable classic queue against
the exact compact System.Text.Json bytes for orders 1 through 1,101 with customer `customer-1`.
An extra transaction for ID 0 rolls back before warmup. Missing, duplicate, unexpected or leftover messages
and mismatched committed keys fail the run. Verification covers the sample through shutdown, excluding later recovery.

### Reproduce the run

From the repository root with Docker, PowerShell and the repository SDK, use disposable services.
The database account needs permission to create and drop databases.

```powershell
$pg = docker run --rm -d --cpus 2 --memory 1g -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=comparison postgres@sha256:e3d24f6906d0760bf4da0dae872415391ededefad23fd471c47dc53b0ddf3c42
try {
    $mq = docker run --rm -d --cpus 2 --memory 1g -p 127.0.0.1:5672:5672 rabbitmq@sha256:b736d649308e1b3e1a116c3f36986b605ee3d03e88f10166be2900083d2e63f2
    $env:RELAYER_POSTGRES = 'Host=127.0.0.1;Database=postgres;Username=postgres;Password=comparison'
    $env:RELAYER_RABBITMQ_URI = 'amqp://guest:guest@127.0.0.1:5672'
    docker exec $mq rabbitmqctl await_startup --timeout 60
    if ($LASTEXITCODE) { throw 'RabbitMQ startup failed.' }
    docker exec $pg pg_isready -U postgres
    if ($LASTEXITCODE) { throw 'PostgreSQL startup failed.' }
    pwsh scripts/Compare-RabbitMqOutbox.ps1 -OutputDirectory (Join-Path ([IO.Path]::GetTempPath()) 'outbox')
} finally {
    if ($mq) { docker stop $mq }
    if ($pg) { docker stop $pg }
}
```

The workflow uses Ubuntu 24.04 with PostgreSQL 18.6 and RabbitMQ 4.1.4. Match the artifact's host,
package, database and broker inventories for repeat runs. Hosted CPU models and disk latency vary.
Each sender runs once in each position across three rounds.

- `samples.csv` measures cold startup through first commit and first delivery in milliseconds, including schema
  setup and host startup, excluding process launch, database creation and verifier setup.
- After 100 warmups, 1,000 transactions determine nearest-rank p50/p95/p99 in microseconds. Both clocks start
  before scope creation. Commit ends when the framework commit API returns, including any dispatch work it awaits.
  Delivery ends at consumer callback entry and can precede commit return. Do not subtract percentiles.
- Throughput includes disposal and verification. Allocated bytes per send, CPU seconds per million messages and
  final working set in bytes include verifier, runtime and background work in the client process. Short runs make CPU estimates noisy.
- `ranges.csv` reports minimum, median and maximum across three samples. Inspect variation before comparing rows.
