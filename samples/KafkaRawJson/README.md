# Existing JSON producers on Kafka

Run from the repository root. Use the SDK in global.json and a local development broker. For a disposable broker, start Kafka and wait for startup before creating the topics.

```sh
docker run -d --rm --name raw-orders -p 127.0.0.1:9092:9092 apache/kafka:4.0.2
docker exec raw-orders /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic legacy-orders --partitions 1 --replication-factor 1
docker exec raw-orders /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic legacy-orders.dead-letter --partitions 1 --replication-factor 1
dotnet run --project samples/KafkaRawJson -- produce
dotnet run --project samples/KafkaRawJson
```

Set `KAFKA_BOOTSTRAP` to use another broker with those topics. To run in isolation, set `KAFKA_RAW_TOPIC` for both commands and `KAFKA_RAW_GROUP` for the consumer. Create the chosen topic and its `.dead-letter` topic first. The native producer sends two JSON records without CloudEvents. The consumer reads from the earliest offset for a new group. Look for `orders.placed;v=1 123` and `orders.placed;v=2 123 GBP` with the same correlation and trace parent. Stop the consumer with Ctrl+C. Run `docker stop raw-orders` to discard the disposable broker and its data.

See the [migration guide](../../website/docs/transports/envelopes.md#existing-json-producers) before switching a production group.
