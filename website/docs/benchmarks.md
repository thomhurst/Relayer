---
title: Benchmarks
description: Latest measured results for Relayer, the native clients and other .NET messaging libraries.
---

import ConfirmedSend from './benchmarks/_confirmed-send.md';
import Nats from './benchmarks/_nats.md';
import Outbox from './benchmarks/_rabbitmq-outbox.md';
import Performance from './benchmarks/_performance.md';
import Receive from './benchmarks/_rabbitmq-receive.md';

Benchmark workflows update these results after each run on `main`. They run on shared GitHub-hosted machines, so hardware and noise vary between runs. Compare rows within one table, not between tables or dates, and check the spread before you interpret a small difference.

## Compared with other libraries

These workloads use RabbitMQ with one message in flight. They do not predict throughput with concurrent handlers, higher prefetch or batching. Rows are not ranked. The libraries differ in routing, metadata and recovery, so read the method before you compare them.

### Confirmed sends

One sender publishes persistent messages and waits for each broker confirmation. See the [method and exclusions](./transports/rabbitmq.md#compare-confirmed-direct-sends).

<ConfirmedSend />

### Receive

One consumer drains a queue with prefetch 1 and acknowledges each message. See the [method and exclusions](./transports/rabbitmq.md#compare-receive-throughput).

<Receive />

### Transactional outbox

One writer commits a PostgreSQL row and a message together, then waits for delivery through RabbitMQ. MassTransit polls its outbox with a one-second query delay in this setup. See the [method and exclusions](./reference/postgres-outbox.md#compare-commit-and-rabbitmq-delivery).

<Outbox />

## Relayer pipeline

The nightly [regression gate](./contributing/performance.md) measures these in-memory cases. Lower is better. They track Relayer against its own earlier commits and do not measure its overhead over a native client.

<Performance />

## NATS and the native client

These cases run Relayer and the native NATS client in the same build against a JetStream server.

<Nats />

## Kafka

Kafka comparisons with raw Dekaf run locally and are not published here. See [Kafka performance validation](./transports/kafka.md#performance-validation).
