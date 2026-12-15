---
title: Migrate from CAP
description: "Move named CAP publications and subscriptions to typed routes with explicit database durability."
---

CAP's [messaging API](https://cap.dotnetcore.xyz/user-guide/en/cap/messaging/) uses named publications and subscriptions. Its [transaction model](https://cap.dotnetcore.xyz/user-guide/en/cap/transactions/) targets eventual consistency rather than a distributed ACID transaction. Preserve that boundary when moving to Relayer: commit business changes and an outgoing row locally, then dispatch to the broker.

## Map publication and subscription

| CAP | Relayer |
| --- | --- |
| `ICapPublisher.PublishAsync("orders.placed", message)` | `ISender.SendAsync(message, cancellationToken)` with `Send<OrderPlaced>(destination)` |
| `[CapSubscribe("orders.placed")]` method | Explicit `Consume(destination, consumer => consumer.Handler<OrderPlacedHandler>())` |
| Publication name and subscriber group | Stable `[Message("orders.placed", Version = 1)]` plus separately configured native destination/group |

The wire identity and broker destination are separate. A CAP publication name is not enough to configure Relayer's route or deserialize old records. Add concrete contracts through `AddMessageTypesFromThisAssembly()` and implement `IHandler<T>.HandleAsync`. Start from the runnable [Kafka EF outbox sample](../guides/samples.md), whose POST endpoint does:

```csharp
await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
db.Orders.Add(new Order { Id = id });
await sender.SendAsync(new OrderPlaced(id), cancellationToken);
await db.SaveChangesAsync(cancellationToken);
await transaction.CommitAsync(cancellationToken);
```

This is the sample's real call site: its PostgreSQL context has `AddRelayerOutbox` interceptors, and direct dispatch plus maintenance use the same database. With an outbox registered, ordinary `SendAsync` throws outside an active transaction or explicit context selection. `SendViaOutboxAsync` additionally requires an outbox registration; use `SendWithoutOutboxAsync` only for intentional direct sends. See [EF transaction enlistment](../reference/ef-core-outbox.md) for setup and failure semantics.

## Check storage and subscriber behavior

Relayer's EF Core outbox supports [PostgreSQL](../reference/ef-core-outbox.md), [SQL Server](../reference/ef-core-outbox.md#sql-server) and [MySQL](../reference/ef-core-outbox.md#mysql). Its EF Core inbox supports the same databases. On MySQL, the EF Core provider must use MySqlConnector, so an application that uses `MySql.EntityFrameworkCore` must change its provider. With ADO.NET or Dapper, [PostgreSQL](../reference/postgres-outbox.md#adonet-and-dapper), [SQL Server](../reference/sqlserver-store.md#adonet-and-dapper-transactions) and [MySQL](../reference/mysql-store.md#transactional-enqueue-with-adonet-or-dapper) can enqueue messages in the same transaction as business writes. Use fresh Relayer tables so Relayer can manage its own message identities, row ownership and retention.

For consumers that write to a database, register the inbox for your provider and data access API. With EF Core, use the [PostgreSQL](../reference/ef-core-inbox.md), [SQL Server](../reference/ef-core-inbox.md#sql-server) or [MySQL](../reference/ef-core-inbox.md#mysql) EF Core inbox. With ADO.NET or Dapper, use the [PostgreSQL inbox](../reference/postgres-outbox.md#atomic-consumer-inbox), [SQL Server inbox](../reference/sqlserver-store.md#atomic-consumer-inbox) or [MySQL inbox](../reference/mysql-store.md#atomic-consumer-inbox). Each inbox commits the receipt and business writes together. Transport settlement follows durable work. Inbox deduplication is scoped to the stored consumer/message identity; business operations must still tolerate duplicates from bridges or publishers that assign a new identity. Match native consumer groups or subscriptions explicitly; no attribute scanning or CAP subscriber group discovery occurs.

Configure [failure handling](../guides/failure-handling.md) rather than assuming CAP retry defaults. CAP callback names do not translate automatically; model an explicit response message or use the implemented [request/response](../guides/request-response.md) API after checking its timeout and routing constraints. CAP dashboard/storage history compatibility is unavailable. Scheduled delivery depends on the selected native transport or configured outbox fallback. [Kafka receive parallelism](../transports/kafka.md#parallelism-commits-and-rebalances) processes different keys concurrently while preserving offset order for records with the same key within a partition by default.

## Drain before switching

Finish CAP's pending published/received work and retries with the original system. If old producers must coexist, use a bridge that receives with CAP and sends the new typed Relayer contract to separate destinations. Reusing JSON bodies alone does not preserve headers, identity or subscription behavior. Test rollback, duplicate receipt, crash recovery and poison messages against the actual broker and database before switching producers. The [testing guide](../guides/testing.md) describes the harness and integration boundary.
