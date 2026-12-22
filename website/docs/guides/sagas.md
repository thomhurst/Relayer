---
title: Saga state transitions
description: "Explicit PostgreSQL, SQL Server or MySQL process state using the EF Core consumer inbox and outbox."
---

:::warning Preview
Sagas is preview and outside the first stable release compatibility promise. Using its API requires explicit compile-time opt-in by suppressing [RLYEXP001](../reference/diagnostics.md#rlyexp001) (for example, add `<NoWarn>$(NoWarn);RLYEXP001</NoWarn>` to your project).
:::


`Relayer.Sagas` supplies typed process execution. Install `Relayer.Sagas.EntityFrameworkCore` for
PostgreSQL, `Relayer.Sagas.SqlServer.EntityFrameworkCore` for SQL Server or
`Relayer.Sagas.MySql.EntityFrameworkCore` for MySQL to persist explicit process
managers inside the existing [EF Core consumer transaction](../reference/ef-core-inbox.md). The examples
use PostgreSQL; [SQL Server](#sql-server) and [MySQL](#mysql) list the differences. A process is an ordinary state
class and a generated `IHandler<T>` dispatcher. There is no scanning, independent transaction,
lock provider, second inbox or second outbox.

Register process handlers through the generated `Handler<T>()` API. This also registers their
typed execution services. The generic helper overload `Handler<THandler, TMessage>()` rejects
process handlers during configuration. Use the [test harness](testing.md) or a composed consumer
to invoke them with the delivery's service scope.

## Handler and state

```csharp
using Microsoft.EntityFrameworkCore;
using Relayer;
using Relayer.Sagas.EntityFrameworkCore;

#pragma warning disable RLYEXP001
public sealed class OrderState : EntityFrameworkCoreSagaData
{
    public int ItemsReceived { get; set; }
}

public sealed class OrderProcess(OrdersDbContext db, ISender sender)
    : EntityFrameworkCoreSaga<OrdersDbContext, OrderState, ItemReceived>(db)
{
    protected override ValueTask<OrderState?> LoadAsync(ItemReceived message, CancellationToken cancellationToken)
        => new(Database.Orders.SingleOrDefaultAsync(s => s.Id == message.OrderId, cancellationToken));

    // Only starting messages override Create. Missing state otherwise fails explicitly.
    protected override OrderState Create(ItemReceived message) => new() { Id = message.OrderId };

    protected override async ValueTask TransitionAsync(OrderState state, ItemReceived message,
        MessageContext context, CancellationToken cancellationToken)
    {
        state.ItemsReceived++;
        if (state.ItemsReceived == message.ExpectedItems)
        {
            state.IsCompleted = true;
            await sender.SendAsync(new OrderReady(state.Id), cancellationToken);
        }
    }
}
#pragma warning restore RLYEXP001

[Message("orders.item-received")]
public sealed record ItemReceived(Guid OrderId, int ExpectedItems);
[Message("orders.ready")]
public sealed record OrderReady(Guid OrderId);
```

The runtime loads tracked state, creates it when absent, skips completed state, invokes the
transition, and calls `SaveChangesAsync`. Retain completed rows as tombstones: deleting a row
allows a new starting message to recreate that process. Missing non-starting state throws
`InvalidOperationException` and enters the configured failure policy. Override `Create` only
for messages allowed to start a process. Multiple message handlers can use the same state type.

## Explicit registration

Configure the native EF model without a Relayer model builder:

```csharp
using Microsoft.EntityFrameworkCore;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<OrderState> Orders => Set<OrderState>();

#pragma warning disable RLYEXP001
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var state = modelBuilder.Entity<OrderState>();
        state.HasKey(s => s.Id);
        state.Property(s => s.Id).ValueGeneratedNever();
        state.Property(s => s.Version).IsRowVersion();
    }
#pragma warning restore RLYEXP001
}
```

Npgsql maps the `uint` row version to PostgreSQL's native `xmin` column. EF checks that version
when saving updates. Use application-owned migrations for the state table and the existing
[PostgreSQL schema](../reference/postgres-schema.md) for inbox and outbox tables.

For the registration below, also reference `Relayer.Kafka`.

```csharp
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Kafka;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Sagas.EntityFrameworkCore;

services.AddRelayerEntityFrameworkCoreOutbox();
services.AddDbContext<OrdersDbContext>((services, options) => options
    .UseNpgsql(connectionString)
    .AddRelayerOutbox(services));
services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.Kafka("events", kafka =>
    {
        kafka.Options.Configure(o => o.BootstrapServers.Add("localhost:9092"));
        kafka.Send<OrderReady>("orders.ready");
        kafka.Consume("orders.item-received", consumer =>
        {
            consumer.Options.Group = "order-process";
#pragma warning disable RLYEXP001
            consumer.Saga<OrdersDbContext, OrderState>("orders.process");
#pragma warning restore RLYEXP001
            consumer.Handler<OrderProcess>();
        });
    });
});
```

The `Relayer.Sagas.EntityFrameworkCore` package is PostgreSQL-only and transitively references
`Relayer.Outbox.PostgreSql.EntityFrameworkCore`, which owns the outbox registration extensions.
Import their namespace, `Relayer.Outbox.EntityFrameworkCore`, for outbox registration.

`Saga<TContext,TState>` is the first middleware, replaces the ordinary `EntityFrameworkCore<TContext>` declaration, and
validates the state key, native row version and selected outbox at composition. Use one state type
per process consumer; that consumer can handle several message types for the same state.

Use the same scoped context for process state, other business changes and `ISender`. Only the
consumer boundary commits. Errors, cancellation and retry/dead-letter requests roll back state,
inbox identity and outgoing messages together. Native acknowledgement occurs after commit.
Redelivery of the same UUIDv7 message ID skips the transition through the existing inbox.

## SQL Server

Install `Relayer.Sagas.SqlServer.EntityFrameworkCore`. It does not reference Npgsql. Handlers derive from the
same `EntityFrameworkCoreSaga` class, so the process code above does not change. Three things differ:

| | PostgreSQL | SQL Server |
| --- | --- | --- |
| State base class | `EntityFrameworkCoreSagaData` | `SqlServerSagaData` |
| `Version` | `uint`, mapped to `xmin` | `byte[]`, mapped to `rowversion` |
| Consumer registration | `Saga<TContext, TState>` | `SqlServerSaga<TContext, TState>` |

Derive the state from `SqlServerSagaData`:

```csharp
using Relayer.Sagas.EntityFrameworkCore;

#pragma warning disable RLYEXP001
public sealed class OrderState : SqlServerSagaData
{
    public int ItemsReceived { get; set; }
}
#pragma warning restore RLYEXP001
```

Keep the model configuration from [Explicit registration](#explicit-registration). With `UseSqlServer`,
`IsRowVersion()` maps `Version` to a `rowversion` column, and an EF Core migration creates it. Create the
[SQL Server schema](../reference/sqlserver-store.md) for the inbox and outbox tables, then register:

```csharp
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer;
using Relayer.Kafka;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Sagas.EntityFrameworkCore;

services.AddRelayerSqlServerEntityFrameworkCoreOutbox();
services.AddDbContext<OrdersDbContext>((services, options) => options
    .UseSqlServer(connectionString, sql => sql.EnableRetryOnFailure())
    .AddRelayerSqlServerOutbox(services));
services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.Kafka("events", kafka =>
    {
        kafka.Options.Configure(o => o.BootstrapServers.Add("localhost:9092"));
        kafka.Send<OrderReady>("orders.ready");
        kafka.Consume("orders.item-received", consumer =>
        {
            consumer.Options.Group = "order-process";
#pragma warning disable RLYEXP001
            consumer.SqlServerSaga<OrdersDbContext, OrderState>("orders.process");
#pragma warning restore RLYEXP001
            consumer.Handler<OrderProcess>();
        });
    });
});
```

`SqlServerSaga` replaces the `SqlServerEntityFrameworkCore<TContext>` declaration. It fails at startup when the
context does not use `UseSqlServer` with `AddRelayerSqlServerOutbox`, when `Id` is not the only key with
`ValueGeneratedNever()`, or when `Version` is not mapped as a `rowversion` column. These checks read the EF Core
model, not the deployed table. One application can reference both saga packages.

[Durable process timeouts](saga-timeouts.md#registration-and-delivery) need the SQL Server maintenance worker. The [trimming and Native AOT restriction](../reference/sqlserver-store.md) of the SQL Server packages applies.

## MySQL

Install `Relayer.Sagas.MySql.EntityFrameworkCore` and an
[EF Core provider that uses MySqlConnector](../reference/ef-core-outbox.md#mysql). Handlers derive from the same
`EntityFrameworkCoreSaga` class, so the process code above does not change. Four things differ from PostgreSQL:

| | PostgreSQL | MySQL |
| --- | --- | --- |
| State base class | `EntityFrameworkCoreSagaData` | `MySqlSagaData` |
| `Version` | `uint`, mapped to `xmin` | `long`, which each saga save increases by one |
| Model configuration | `IsRowVersion()` | `IsConcurrencyToken()` |
| Consumer registration | `Saga<TContext, TState>` | `MySqlSaga<TContext, TState>` |

MySQL does not generate row versions, so use `IsConcurrencyToken()`:

```csharp
using Microsoft.EntityFrameworkCore;
using Relayer.Sagas.EntityFrameworkCore;

#pragma warning disable RLYEXP001
public sealed class OrderState : MySqlSagaData
{
    public int ItemsReceived { get; set; }
}

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<OrderState> Orders => Set<OrderState>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var state = modelBuilder.Entity<OrderState>();
        state.HasKey(s => s.Id);
        state.Property(s => s.Id).ValueGeneratedNever();
        state.Property(s => s.Version).IsConcurrencyToken();
    }
}
#pragma warning restore RLYEXP001
```

An EF Core migration creates `Version` as a `bigint` column. The saga increases it also when the handler only sends
messages. When you change the row in any other way, such as with a manual SQL statement, increase `Version` in the same
update. Otherwise a saga that runs at the same time can overwrite your change.

Create the [MySQL schema](../reference/mysql-store.md#deployment-and-registration) for the inbox and outbox tables,
then register:

```csharp
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using Relayer;
using Relayer.Kafka;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Sagas.EntityFrameworkCore;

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
        kafka.Send<OrderReady>("orders.ready");
        kafka.Consume("orders.item-received", consumer =>
        {
            consumer.Options.Group = "order-process";
#pragma warning disable RLYEXP001
            consumer.MySqlSaga<OrdersDbContext, OrderState>("orders.process");
#pragma warning restore RLYEXP001
            consumer.Handler<OrderProcess>();
        });
    });
});
```

`MySqlSaga` replaces the `MySqlEntityFrameworkCore<TContext>` declaration. It fails at startup when the context does
not use MySqlConnector and the MySQL outbox, when `Id` is not the only key with `ValueGeneratedNever()`, or when
`Version` is not a concurrency token or uses `IsRowVersion()`. These checks read the EF Core model, not the deployed
table. One application can reference the saga packages of several databases.

`UseMySqlOutbox` also registers the worker that [durable process timeouts](saga-timeouts.md#registration-and-delivery)
need. Do not catch a deadlock in a transition. The delivery then fails, as the [MySQL consumer rules](../reference/ef-core-inbox.md#mysql) explain.

## Concurrency and retries

Configure the existing `FailurePipeline` with a bounded retry policy. Both
`DbUpdateConcurrencyException` on updates and the database's unique-key errors on concurrent creation
must be classified as `FailureAction.Retry` (the default classifier already does this). Do not
catch these errors inside the transition. Each retry reloads state and executes the whole transition
in a fresh delivery scope. EF's `EnableRetryOnFailure` is also supported: the
[consumer boundary](../reference/ef-core-inbox.md#ef-core-connection-retries) applies the native
strategy to the complete transition in a fresh scope for transient connection faults. Exhausted retries use
the consumer's existing redelivery/dead-letter policy. External HTTP or native broker calls are
outside this database transaction; send through `ISender` to enlist outgoing work.

State queries remain explicit application code. The provider-independent `Saga<TState,TMessage>`
runtime and generated dispatch support Native AOT without reflection or runtime dispatch generation.
The EF integration inherits EF Core's own trimming and Native AOT restrictions; the runtime does
not make the provider AOT-compatible. EF applications need their provider's supported compiled
model and precompiled-query setup. Native AOT smoke coverage exercises typed execution separately
from EF persistence; PostgreSQL, SQL Server and MySQL integration tests cover the transaction and concurrency behavior.

Use the existing [process diagram API](saga-diagrams.md) for declarations and export. Diagram
`SagaState` metadata and persisted `SagaData` are separate: diagrams do not generate or enforce
application transitions. [Durable process timeouts](saga-timeouts.md) use ordinary typed messages
and existing transactional scheduled sends.
