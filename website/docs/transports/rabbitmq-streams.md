---
title: RabbitMQ Streams
description: "Confirmed sends, consumers that resume from broker-stored offsets, and topology for streams and super streams."
---

`Relayer.RabbitMQ.Streams` sends to and receives from RabbitMQ streams and super streams through `RabbitMQ.Stream.Client` 1.13.0. Sends wait for the broker's confirmation. Consumers store their position on the broker and continue from it after a restart.

Streams are logs, not queues. Use the [RabbitMQ AMQP transport](rabbitmq.md) for queues, per-message acknowledgement and native dead-lettering. The two packages are independent and can run in one application.

## Send and receive

Enable the broker's `rabbitmq_stream` plugin and expose its stream protocol port, normally 5552.

```csharp
using System.Net;
using Microsoft.Extensions.Options;
using RabbitMQ.Stream.Client;
using Relayer;
using Relayer.RabbitMQ.Streams;
using Relayer.Transports;

services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.RabbitMQStreams("events", streams =>
    {
        streams.TopologyMode = TopologyMode.Provision;
        streams.Options.Configure(options =>
        {
            options.Configuration = new StreamSystemConfig
            {
                Endpoints = [new DnsEndPoint("localhost", 5552)],
                UserName = "app",
                Password = "configured-secret",
            };
            options.Streams.Add(new("orders")
            {
                Configuration = new StreamSpec("orders")
                {
                    MaxAge = TimeSpan.FromDays(7),
                },
            });
            options.Streams.Add(new("orders.dead-letter")
            {
                Configuration = new StreamSpec("orders.dead-letter"),
            });
        });

        streams.Send<OrderPlaced>("orders");
        streams.Consume("orders", consumer =>
        {
            consumer.Options.Reference = "billing";
            consumer.Handler<BillOrder>();
        });
    });
});
```

`Reference` is the name under which the broker stores the consumer's offsets. It is required. Keep it stable between deployments, and give each application that reads the stream its own reference.

A route or consumer takes the name of a stream or a super stream. Relayer asks the broker which one it is at startup, and startup fails if the name does not exist.

`RabbitMQ.Stream.Client` also has types named `Message` and `MessageContext`. Keep handlers in files that do not import that namespace, or qualify the type.

## Sending

A send completes when the broker confirms the message. The native producer batches, limits messages in flight, routes to partitions and reconnects. Adjust it for every destination with `ConfigureProducer`:

```csharp
options.ConfigureProducer = config => config with
{
    MaxInFlight = 5000,
    TimeoutMessageAfter = TimeSpan.FromSeconds(5),
};
```

Keep the supplied `ConfirmationHandler`. On a super stream, Relayer routes by the message's ordering key, so messages with one key stay in one partition and in order. Messages without a key are spread by message ID.

Envelope attributes use `cloudEvents:` application properties. Set other native properties for one send with `RabbitMQStreams`:

```csharp
await sender.SendAsync(order, options => options.RabbitMQStreams(native => native.Properties.Subject = "priority"));
```

A send that the broker does not confirm throws `RabbitMqStreamsPublishException` with the native status. Two cases need attention:

- **While the producer reconnects**, the native client drops messages and reports `ClientTimeoutError` after `TimeoutMessageAfter` (10 seconds by default). The message may or may not be stored. Use the [outbox](../guides/outbox.md) when a send must survive an outage.
- **A message larger than the broker's frame size** is also reported as `ClientTimeoutError`.

Cancelling a send stops waiting for the confirmation. The broker can still store the message.

If someone deletes a stream while the application runs, its native producer closes and later sends throw `AlreadyClosedException` until the application restarts.

Streams have no scheduled delivery and no tombstones. Use the outbox to schedule sends.

## Receiving

A new reference starts at the first message in the stream. Change the start, or any other native setting, with `ConfigureConsumer`:

```csharp
consumer.Options.ConfigureConsumer = config =>
{
    config.OffsetSpec = new OffsetTypeNext();
    return config;
};
```

`OffsetSpec` applies only until the reference has a stored offset. Leave `MessageHandler`, `SubscriptionListener` and `ConsumerUpdateListener` unset; Relayer rejects them at startup.

Startup also rejects `OffsetTypeLast`. The broker does not report which messages it selects, so a reconnection before the first one arrives could skip them. Use `OffsetTypeTimestamp` to start with recent messages.

With `OffsetTypeNext`, a reconnection before the first message resumes from the time the consumer started. Keep the host and broker clocks synchronized, or messages published just after the start can be skipped.

In a handler, `context.RabbitMQStreams()` returns the native message with its stream, offset and timestamp. It is valid until the handler completes.

### Stored offsets

A stream has no acknowledgement for each message. Relayer stores the offset of the last completed message:

- every `CheckpointInterval` (5 seconds by default), and
- on a graceful stop, after the running handlers finish. Relayer reads this final offset back to confirm it.

After a crash, the broker delivers again every message completed since the last stored offset. Make handlers idempotent or use the [inbox](../reference/ef-core-inbox.md). A shorter interval replays less and sends more requests to the broker.

When only the connection drops, Relayer resumes from its position in memory, so completed messages are not repeated.

### Concurrency

The native client delivers one message at a time from each partition.

| Source | `Concurrency` |
|---|---|
| Stream | Must be 1, the default |
| Super stream | Must be at least the number of partitions |

Startup fails for other values, because the client cannot limit its own callbacks. To process more messages in parallel, use a super stream with more partitions. Relayer reads the partitions at startup, so restart the application after adding one.

### One instance for each reference

Run one application instance for each reference. Every instance receives every message, and two instances with the same reference overwrite each other's offset. Native single active consumers, which let instances share a stream, are not supported yet ([#2187](https://github.com/thomhurst/Relayer/issues/2187)). Startup rejects `IsSingleActiveConsumer`.

Two consumers in one application also need different references when their sources share a partition. For example, startup rejects the same reference on the super stream `orders` and its partition `orders-0`.

### Failures

`RetryDelays` retries in the process while the partition waits. Relayer then sends a copy to the dead-letter stream, waits for its confirmation and continues. The copy keeps the body, the native properties and the application properties, and adds the [failure metadata](../guides/failure-handling.md).

The dead-letter stream is `{source}.dead-letter` unless you set `DeadLetterEndpoint`. It must exist when the application starts and share no partition with the source. For example, startup rejects `orders-0` as the dead-letter stream of the super stream `orders`, because the consumer would receive its own copies. `RedeliveryDelays` is rejected, because a stream cannot deliver one message again.

If the copy is not confirmed, the consumer stops and the host reports the failure. The stored offset stays before the failed message, so a restart delivers it again. A consumer also stops when its stream is deleted or when a chunk fails its checksum. The native client skips a message that it cannot parse and logs an error.

### Shutdown

On a graceful stop, Relayer refuses new messages, closes the native consumers, waits for running handlers on every partition and stores their offsets. Producers and the connection close last, so other hosted services can still send while they stop. If the host's shutdown timeout expires first, Relayer cancels the handlers and does not store the final offset. Those messages are delivered again.

A handler that ignores cancellation can still be running after its stop deadline. If you then start the consumers again through `IConsumerControl`, the start waits for that handler, so messages never overlap or run out of order. Cancel the start's token to stop waiting.

Cancelling a consumer start stops every consumer on the transport and cancels its handlers without storing the final offsets. Their unfinished messages, and any completed since the last stored offset, are delivered again after the next start.

Set `options.AutoStartConsumers = false` and use the keyed `IConsumerControl` to start consumers yourself.

## Connection

`Configuration` is the native `StreamSystemConfig` instance, passed unchanged. Native authentication, TLS, endpoint resolution, connection pools and locator recovery remain native behavior. DI resolution does not connect. Startup creates the owned system and checks native server properties. Shutdown and disposal close only that named system; externally created systems remain caller-owned and cannot be supplied to this registration.

With application logging configured, the native client logs failed connection attempts, including the endpoint and exception, under the `RabbitMQ.Stream.Client.StreamSystem` category.

Set `StreamSystemConfig.AddressResolver` when clients cannot reach the host names that the brokers advertise, for example with containers or a load balancer.

Native operations do not accept a `CancellationToken`. Startup and topology check cancellation around native calls and let in-flight calls finish according to native connection and RPC timeouts. Set native timeouts for the deployment. Relayer never abandons a pending connection task.

## Topology modes

`None` performs no topology requests. Host startup still opens its native system. `Validate`, the default, uses native `StreamExists` without creating a producer, consumer or probe message. Name-only declarations check existence:

```csharp
options.Streams.Add(new("orders"));
```

The stream protocol does not expose retention/configuration readback through this client. In `Validate` mode, a declaration with `Configuration` reports that configuration equivalence cannot be checked and fails startup, even when the stream exists. Use a name-only declaration when existence is the intended assertion.

`Provision` passes each supplied `StreamSpec` unchanged to native `CreateStream`. Its name must match the declaration. The broker enforces native argument equivalence for existing streams; conflicts appear in the topology report. Relayer continues with unrelated declarations and never calls update, delete or purge operations. Name-only declarations still check existence and do not create missing streams.

### Super streams

Add a native `PartitionsSuperStreamSpec` or `BindingsSuperStreamSpec` to provision a super stream on RabbitMQ 3.13 or later:

```csharp
options.SuperStreams.Add(new("events")
{
    Configuration = new PartitionsSuperStreamSpec("events", 3)
    {
        MaxAge = TimeSpan.FromDays(7),
    },
});
```

`Provision` forwards the specification unchanged to native `CreateSuperStream`. If the name already exists, RabbitMQ can return success without comparing the requested partition count, binding keys or settings. Relayer verifies that native partition lookup returns at least one stream. Manage changes and verify existing settings externally.

In `Provision`, name-only stream checks run after super-stream provisioning. You can declare a partition as a name-only stream and provision its super stream in the same startup. If the native client rejects a super-stream specification, the topology report names the declaration and includes the native validation error. Provisioning continues with the other declarations.

A name-only declaration (`options.SuperStreams.Add(new("events"))`) checks for native partitions in either `Validate` or `Provision`. In `Validate`, a declaration with `Configuration` fails because the native API cannot verify configuration equivalence. An ordinary exchange without stream partitions fails both modes.

## Delivery guarantees and limits

| Feature | Support |
|---|---|
| Delivery | At least once |
| Ordering | By key on a super stream; whole stream otherwise |
| Scheduling, redelivery, native dead-lettering, transactions | Not available in streams |
| Batch handlers | Not supported |
| Replay | Set `OffsetSpec` with a new `Reference` |
| Producer deduplication (`DeduplicatingProducer`) | Not supported |
| Single active consumer | Not supported ([#2187](https://github.com/thomhurst/Relayer/issues/2187)) |

The transport passes the [conformance suite](conformance.md) on a real broker for both streams and super streams, including reconnection, sends during an outage and graceful shutdown.

:::warning Closing a connection can corrupt shared buffers

In `RabbitMQ.Stream.Client` 1.13.0 and 1.14.0, closing a connection rarely returns one buffer to `ArrayPool<byte>.Shared` twice. Two later users of that pool, in any library in the process, can then overwrite each other's data. Relayer stops a consumer whose chunk fails its checksum, but it cannot detect a message that was corrupted before it was sent. Track the fix in [client issue #514](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/issues/514).

:::

## Telemetry

Relayer records send, process and `store_offset` spans. Process spans carry `relayer.rabbitmq.stream.offset`. The native client's own meter reports connections, chunks and bytes; see [native client telemetry](../guides/telemetry.md).

## Native AOT

The package works with Native AOT and trimming. Publishing reports warning IL2072 for `StreamCompressionCodecs` in the native client ([client issue #515](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/issues/515)). Relayer preserves the codecs that the warning refers to, so reading compressed batches works.

## Performance

`RabbitMqStreamsSendBenchmarks` and `RabbitMqStreamsReceiveBenchmarks` compare the transport with the native client on a real broker. In a local diagnostic run on .NET 10, receiving was not slower than the native client and allocated the same. Sending with 64 messages in flight took the same time and allocated less. The full sender is slower with about 1,000 messages in flight, because Relayer's core reuses the state of 64 sends at a time ([#2188](https://github.com/thomhurst/Relayer/issues/2188)).
