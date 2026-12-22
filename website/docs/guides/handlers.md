---
title: Handlers
description: "Write single-message and batch handlers, register them explicitly or with source-generated registration, and use the message context."
---

## Single-message handlers

A handler implements `IHandler<TMessage>`. By default it is scoped and resolved from a fresh DI scope for every message, so it can inject scoped services:

```csharp
public sealed class OrderPlacedHandler(AppDbContext db, ISender sender) : IHandler<OrderPlaced>
{
    public async ValueTask HandleAsync(OrderPlaced message, MessageContext context, CancellationToken ct)
    {
        db.Invoices.Add(Invoice.For(message));
        await sender.SendAsync(new ChargeCard(message.OrderId, message.Total), ct);
        await db.SaveChangesAsync(ct);
    }
}
```

A handler with no scoped dependencies can be registered as a singleton before `AddRelayer` with `services.AddSingleton<OrderPlacedHandler>()`. When every handler on a consumer that uses the failure pipeline is a singleton, Relayer opens a delivery's DI scope only if something reads `context.Services`, which avoids the scope's allocations for handlers that never need it. A scope that does open behaves as usual: it is fresh for each attempt, and its sends stay buffered until the attempt succeeds. Tenant propagation always keeps one scope per attempt.

`MessageContext` gives you the message ID, the stable `MessageType`, lazily read `Headers`, the delivery `Attempt` (starting at 1), the scoped `Services`, the `CancellationToken` and the `Features` collection that exposes the native message. The context is borrowed for the duration of the call; do not keep a reference to it.

## Consume middleware

Attach `IConsumeMiddleware` to a fluent consumer with `Use<T>()`, or register it on every declared
consumer with `relayer.UseConsumeMiddleware<T>()` inside `AddRelayer`:

```csharp
relayer.UseConsumeMiddleware<AuditMiddleware>();
relayer.InMemory("local", transport => transport.Consume("orders", consumer =>
{
    consumer.Use<ValidationMiddleware>();
    consumer.Handler<OrderPlacedHandler>();
}));
```

Consumer middleware runs first in declaration order, then global middleware in registration order,
regardless of where the transport was declared. The first middleware is outermost. Return or await
`next(context)` before completing; do not retain the borrowed context or run handling in the background.
Middleware instances registered this way are DI-owned singletons, must support concurrent calls,
and cannot capture scoped dependencies. Resolve delivery services through `context.Services`.

Attach the [EF Core inbox](../reference/ef-core-inbox.md) or [saga boundary](sagas.md) first on the
consumer, so it surrounds local and global middleware. Existing pipeline extensions can also be
attached through `consumer.ConfigurePipeline(pipeline => ...)`, for example ADO.NET transaction
and inbox boundaries. Callbacks run once during transport startup; the native transport still owns
receive, failure handling and settlement. Invalid transaction ordering fails at composition.
Single-message middleware is unsupported for batch handlers and fails at composition too. The one exception is the
ADO.NET and Dapper boundary for [PostgreSQL](../reference/postgres-outbox.md#batch-handlers),
[SQL Server](../reference/sqlserver-store.md#batch-handlers) and [MySQL](../reference/mysql-store.md#batch-handlers), and the
[EF Core boundary for PostgreSQL](../reference/ef-core-inbox.md#batch-handlers).
Consumer registrations freeze when the consumer callback returns; global registrations freeze when
`AddRelayer` returns.

## Batch handlers

Use `IBatchHandler<TMessage>` to handle several messages in one call. Among the built-in
transports, [Kafka](../transports/kafka.md#batch-handlers),
[Amazon SQS standard queues](../transports/amazon-sqs.md#batch-handlers),
[NATS JetStream](../transports/nats.md#batch-handlers),
[RabbitMQ queues](../transports/rabbitmq.md#batch-handlers),
[Google Pub/Sub](../transports/google-pubsub.md#batch-handlers),
[Azure Service Bus](../transports/service-bus.md#batch-handlers) without sessions and the
[in-memory transport](../transports/in-memory.md#batch-handlers) support it, so you can
[test a batch handler](testing.md#test-a-batch-handler) without a broker. The others dispatch one
message per handler call, including when the broker client fetches deliveries
in batches, and reject `Batch` at startup. For a custom transport, the
[adapter authoring example](../transports/consume-pipeline.md#batch-consumers)
shows how to wire up `BuildBatch`, `BatchReceiveExecutor`, and `ProcessBatchAsync`.

Each message in a batch can succeed or fail independently. Without buffered
direct sends, only failed items enter the failure pipeline:

```csharp
public sealed class AuditHandler(AuditStore store) : IBatchHandler<AuditEvent>
{
    public async ValueTask<BatchResult> HandleAsync(Batch<AuditEvent> batch, CancellationToken ct)
    {
        foreach (var item in batch)
        {
            try { await store.WriteAsync(item.Message, ct); }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
            catch (Exception error) { item.Fail(error); }
        }
        return BatchResult.Success; // items marked with Fail enter the failure pipeline
    }
}
```

Iterate directly over `batch` to avoid allocating an iterator. For indexed access, use `batch.Items[i]`.

Call `item.Fail(error)` on the delivered item, even when iterating a reordered or
filtered collection. Return `BatchResult.Success` to succeed every unmarked item,
or `BatchResult.Failure(error)` to fail every delivered item. A repeated `Fail`
call on the same item replaces its exception. Null exceptions are rejected.
The index-keyed `BatchResult.PartialFailure` API has been replaced by item marking.
Default or manually constructed items cannot report failures, so test failure handling
through the in-memory transport. Retained item
copies reject `Fail` after the handler returns, including during pooled reuse;
complete all item work before returning from the handler.

Configure the consumer with `.Batch(maxSize, maxWait)`. `TimeSpan.Zero` processes the
messages that are ready without waiting for more. Kafka and Amazon SQS support only that value. NATS JetStream also
supports waits of at least one second. RabbitMQ, Google Pub/Sub and the in-memory transport support any wait that is not negative.
Azure Service Bus supports any wait shorter than the native lock renewal.
The core composes generated batch dispatch in one fresh scope per batch attempt.
Normally only failed items are retried; an exception from the handler fails every item in
that invocation. Success waits for asynchronous scope disposal and durable work
before the adapter receives settlement decisions.

Direct sends from the scoped `ISender` are buffered until the entire attempt
succeeds. A partial failure with buffered sends discards those sends and fails
every item in the attempt because sends cannot be attributed to individual items.
The normal retry, redelivery and dead-letter policy handles every item, including
otherwise successful items, so poison messages cannot stall the batch indefinitely.
Use explicit per-message
durable outbox transactions when partial success also produces messages. Do not
retain the borrowed batch or its item contexts after handler completion.

To write a batch to a database and skip messages that were already handled, add the transaction and inbox boundary for
[EF Core on PostgreSQL](../reference/ef-core-inbox.md#batch-handlers), or for ADO.NET and Dapper on
[PostgreSQL](../reference/postgres-outbox.md#batch-handlers),
[SQL Server](../reference/sqlserver-store.md#batch-handlers) or [MySQL](../reference/mysql-store.md#batch-handlers). It commits your changes, the inbox
records and the outgoing messages of one handler call together. One failed item then rolls back the whole batch.
The EF Core inboxes on SQL Server and MySQL do not support batch handlers.

Cancellation of any active delivery or the batch call cancels an in-flight
buffered-send flush, including when the batch-call token is omitted. The batch
cannot complete successfully after cancellation. Sends already accepted by the
broker can repeat on redelivery; cancellation does not undo them.

## Registration without scanning

For a single handler with default consumer settings, call `local.Consume<OrderPlacedHandler>("orders")`.
Use the configuration callback when the endpoint needs native options, middleware or several handlers.

Relayer never scans assemblies at runtime. Register handlers inside `AddRelayer`:

```csharp
services.AddRelayer(relayer => relayer.Kafka("events", kafka =>
    kafka.Consume("orders", consumer =>
    {
        consumer.Options.Group = "orders-handler";
        consumer.Handler<OrderPlacedHandler>();
    })));
```

`consumer.Handler<THandler>()` selects the handler for that consumer, registers its generated descriptors, and adds a scoped DI service by default. No separate builder registration or assembly-wide handler registration is needed. The generator supports inherited contracts, explicit interface implementations, and handlers with several message or batch contracts. Explicit `Handler<ClosedHandler<OrderPlaced>>()` supports closed generic handlers and handlers in referenced assemblies. Repeated registration is idempotent. Each assembly gets its own generated `Handler<THandler>()` and `AddMessageTypesFromThisAssembly()`, hidden from other assemblies even through `InternalsVisibleTo`, so a library and its test project can both register handlers.

Generated dispatch preserves nullable reference annotations in message contracts such as `IBatchHandler<Envelope<string?>>`. To register that message identity manually, call `MessageTypes.Add<Envelope<string?>>("messages")`.

Register an instance, factory or custom lifetime under the concrete, unkeyed handler type before calling `AddRelayer`. For example, `services.AddSingleton<OrderPlacedHandler>(handler)` makes dispatch use that instance. An `IHandler<OrderPlaced>` registration is independent of the concrete registration that dispatch resolves.

Both generated and typed handler registration also respect an unkeyed open generic registration for the concrete handler. For example, `services.AddSingleton(typeof(AuditHandler<>))` gives each closed handler type its own singleton. An explicit closed registration still takes precedence in Microsoft DI. With Native AOT, use a closed registration for handlers with value-type arguments.

Marking a handler with warning-level `[Obsolete]` leaves its generated descriptor available without emitting the standard obsolete warnings (`CS0612` and `CS0618`). Selecting that handler with `Handler<THandler>()` in your code still reports the warning.

Use a C# `extern alias` to register a handler from an alias-only reference or to distinguish handlers with the same qualified name from different assemblies. Relayer includes the aliases needed by generated dispatch, including when a reference also lists `global`.

```csharp
extern alias BrokerReference;
using Relayer;
using OrderHandler = BrokerReference::Broker.OrderHandler;

public static class OrderConsumer
{
    public static void Configure(IConsumerBuilder consumer)
    {
        consumer.Handler<OrderHandler>();
    }
}
```

### Registering from a generic helper

The generated `Handler<THandler>()` only knows the handlers named in its own compilation, so it cannot register a handler that is a type parameter. A shared helper names the message as well, with `Handler<THandler, TMessage>()`:

```csharp
using System.Diagnostics.CodeAnalysis;
using Relayer;

namespace MyApp.Messaging;

public static class ConsumerBuilderExtensions
{
    public static void LocalQueue<TMessage,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IConsumerBuilder consumer)
        where THandler : class, IHandler<TMessage>
    {
        consumer.Handler<THandler, TMessage>();
    }
}
```

Reference the shared library and import its namespace in the module that configures the consumer:

```csharp
using MyApp.Messaging;

kafka.Consume("orders", consumer =>
{
    consumer.Options.Group = "orders-handler";
    consumer.LocalQueue<OrderPlaced, OrderPlacedHandler>();
});
```

It selects the handler for that one `IHandler<TMessage>` contract on this consumer, even when other consumers register its other contracts, and registers it as a scoped service. Dispatch is typed and reflection-free, the same as the generated path, and registering the same handler both ways is idempotent. The typed overload rejects tombstone and saga handlers during configuration. Register them with the generated `Handler<THandler>()`, which also registers the saga execution service. The `DynamicallyAccessedMembers` annotation keeps the handler's constructor under trimming and Native AOT.

Use `Handler<THandler, TMessage>()` directly when you want to select one contract from a concrete handler, including when its other contracts use private nested message types. Generated `Handler<THandler>()` and `Consume<THandler>()` require all contracts to be accessible to generated code. [RLYH001](../reference/diagnostics.md#rlyh001) reports inaccessible contracts at calls that select a concrete handler. Analyzer [RLY003](../reference/diagnostics.md#rly003) warns about a non-public handler that is never registered, and [RLY004](../reference/diagnostics.md#rly004) about a consumer with no handler.

## Dispatch

Dispatch is source-generated. When the pipeline is composed at startup, it selects each handler's generated descriptor once. For every message, the descriptor resolves the handler with typed DI resolution and calls it through its exact interface. There is no type lookup, reflection or delegate allocation per message.
