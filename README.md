# Relayer

**Add retries and tracing to one .NET consumer.** Keep your producer, broker, HTTP stack, mediator and database. Relayer uses the broker’s native client for I/O, ordering and settlement.

> Relayer is pre-1.0. The [proposed compatibility boundary](https://relayer.tomlonghurst.dev/docs/contributing/releases#proposed-10-compatibility-checklist) excludes preview features including sagas and PostgreSQL durable local transport.

## Start with an existing Kafka topic

A native Dekaf producer writes `{"OrderId":"A-1001"}` to `orders` with CloudEvents type `orders.placed;v=1`. Add a read-only audit group alongside billing. The new group tracks its own offsets. In the Relayer consumer, configure Dekaf directly and read its original record in the handler.

```csharp
// Inside kafka.Options.Configure
options.ConfigureConsumer = native => native.WithAutoOffsetReset(AutoOffsetReset.Earliest);

// Inside AuditOrder.HandleAsync
var record = context.Kafka().ConsumeResult;
Console.WriteLine($"{message.OrderId} at {record.Partition}/{record.Offset}");
```

[Run the native producer and Relayer consumer](https://relayer.tomlonghurst.dev/docs/intro#try-one-kafka-consumer) with Relayer.Kafka 0.6.0 and Dekaf 1.35.0. The example retries once before dead-lettering and shows how to collect traces. For producers without CloudEvents headers, see [existing JSON producers](https://relayer.tomlonghurst.dev/docs/transports/envelopes#existing-json-producers).

## Decide what to adopt

- Keep the native SDK if you already handle failures and want direct control over polling and commits. See [what makes Relayer different](https://relayer.tomlonghurst.dev/docs/intro#what-makes-relayer-different) and the [latest benchmarks](https://relayer.tomlonghurst.dev/docs/benchmarks).
- Call your existing service from a handler. Add an outbox when an outgoing message and a database change must commit together. An inbox can deduplicate deliveries. See [what survives a failure](https://relayer.tomlonghurst.dev/docs/guides/reliability).
- Our targets are at most 5% throughput overhead versus the native client on receive and direct send with default JSON and no outbox, and zero steady-state allocations in Relayer’s own pipeline. See [Kafka benchmark scope and limitations](https://relayer.tomlonghurst.dev/docs/transports/kafka#performance-validation).

## Supported brokers

| Broker | Native client |
|---|---|
| Apache Kafka | [Dekaf](https://github.com/thomhurst/Dekaf) |
| Azure Service Bus | `Azure.Messaging.ServiceBus` |
| Amazon SQS and SNS | `AWSSDK.SQS`, `AWSSDK.SimpleNotificationService` |
| RabbitMQ | `RabbitMQ.Client` |
| NATS JetStream | `NATS.Client.JetStream` |
| Google Cloud Pub/Sub | `Google.Cloud.PubSub.V1` |
| In-memory | Built in, for tests and local development |

Outbox stores: PostgreSQL, SQL Server and MySQL. RabbitMQ Streams and Apache Pulsar are planned. See [transports](https://relayer.tomlonghurst.dev/docs/transports) for the status of each.

## Try it

Relayer targets .NET 10 and later. Add the core package and the transport for your broker:

```shell
dotnet add package Relayer
dotnet add package Relayer.Kafka
```

Or run a sample from the repository, which needs the .NET 11 SDK and the .NET 10 runtime. This one runs without a broker:

```shell
git clone https://github.com/thomhurst/Relayer.git
cd Relayer
dotnet run -c Release --project samples/ModularMonolith
```

More in [`samples/`](https://github.com/thomhurst/Relayer/tree/main/samples): Kafka with an EF Core outbox, an Azure Service Bus web API and an Aspire app host.

## Documentation

- [Getting started](https://relayer.tomlonghurst.dev/docs/getting-started): a message, a handler and a route, step by step
- [Guides and reference](https://relayer.tomlonghurst.dev/): the full documentation site
- Migrating from [MassTransit](https://relayer.tomlonghurst.dev/docs/migration/masstransit), [Rebus](https://relayer.tomlonghurst.dev/docs/migration/rebus) or [CAP](https://relayer.tomlonghurst.dev/docs/migration/cap)
- [Design](https://github.com/thomhurst/Relayer/blob/main/docs/design.md) and [decision record](https://github.com/thomhurst/Relayer/blob/main/docs/decisions.md): how Relayer works, and why

## Contributing

```shell
dotnet build -c Release
dotnet test -c Release --project tests/Relayer.Tests --treenode-filter "/*/*/ClassName/*"
```

See the contributing guides for [testing](https://relayer.tomlonghurst.dev/docs/contributing/testing), [performance](https://relayer.tomlonghurst.dev/docs/contributing/performance) and [documentation](https://relayer.tomlonghurst.dev/docs/contributing/documentation).

## License

MIT
