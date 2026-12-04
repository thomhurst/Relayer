using System.Diagnostics;
using Dekaf;
using Dekaf.Admin;
using Dekaf.Consumer;
using Dekaf.Serialization;
using Microsoft.Extensions.Options;
using Relayer.Transports;

namespace Relayer.Kafka.Tests;

[ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
public class KafkaRecordSendTests(KafkaHeaderSnapshotBroker broker)
{
    private const string Parent = "00-1234567890abcdef1234567890abcdef-0123456789abcdef-01";

    [Test]
    public async Task Serialized_send_without_a_Relayer_listener_carries_the_request_context()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await broker.Started;
        var topic = TestContext.Current!.Isolation.GetIsolatedName("ambient").ToLowerInvariant();
        await using var admin = new AdminClientBuilder().WithBootstrapServers(broker.Bootstrap).Build();
        await admin.CreateTopicsAsync([new() { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }], cancellationToken: token);

        try
        {
            var producer = await new ProducerBuilder<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>()
                .WithBootstrapServers(broker.Bootstrap).WithKeySerializer(new KafkaKeySerializer())
                .WithValueSerializer(new KafkaValueSerializer()).BuildAsync(token);
            using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
            // Other broker tests install process-wide listeners. Detach this instance from all of them.
            tracing.Source.Dispose();
            await using var transport = new KafkaProducerTransport("records", producer, [topic], tracing);
            using var request = new Activity("request").SetIdFormat(ActivityIdFormat.W3C).Start();
            request.TraceStateString = "tenant=original";
            await transport.SendAsync(new(topic, "value"u8.ToArray()), token);

            await using var consumer = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(broker.Bootstrap)
                .WithGroupId(topic).WithAutoOffsetReset(AutoOffsetReset.Earliest).Build();
            consumer.Assign(new TopicPartition(topic, 0));
            await consumer.InitializeAsync(token);
            var record = await consumer.ConsumeOneAsync(TimeSpan.FromSeconds(30), token);
            await Assert.That(record.HasValue).IsTrue();
            var headers = record!.Value.Headers!;
            await Assert.That(headers.Single(h => h.Key == "traceparent").GetValueAsString()).IsEqualTo(request.Id);
            await Assert.That(headers.Single(h => h.Key == "tracestate").GetValueAsString()).IsEqualTo(request.TraceStateString);
        }
        finally
        {
            await admin.DeleteTopicsAsync([topic], cancellationToken: token);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Replay_and_tombstones_preserve_creation_headers_with_native_tracing(bool batch)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await broker.Started.WaitAsync(token);
        var topic = TestContext.Current!.Isolation.GetIsolatedName("trace").ToLowerInvariant();
        await using var admin = new AdminClientBuilder().WithBootstrapServers(broker.Bootstrap).Build();
        await admin.CreateTopicsAsync([new() { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }], cancellationToken: token);

        try
        {
            var producer = await new ProducerBuilder<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>()
                .WithBootstrapServers(broker.Bootstrap).WithKeySerializer(new KafkaKeySerializer())
                .WithValueSerializer(new KafkaValueSerializer()).BuildAsync(token);
            using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
            int nativeSends = 0;
            using var listener = new ActivityListener
            {
                ShouldListenTo = source => ReferenceEquals(source, tracing.Source) || source.Name == "Dekaf",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    if (activity.Source.Name == "Dekaf" && activity.Kind == ActivityKind.Producer &&
                        Equals(activity.GetTagItem("messaging.destination.name"), topic))
                    {
                        Interlocked.Increment(ref nativeSends);
                    }
                },
            };
            ActivitySource.AddActivityListener(listener);
            await using var transport = new KafkaProducerTransport("records", producer, [topic], tracing);
            KeyValuePair<string, WireString>[] headers = [new("traceparent", new(Parent)), new("tracestate", new("tenant=original"))];
            var traced = new BufferedOutboxMessage();
            var untraced = new BufferedOutboxMessage();
            byte[] body = "value"u8.ToArray();
            traced.Copy(new(Guid.CreateVersion7(), "records", "test;v=1", new(topic, body, headers), DateTimeOffset.UtcNow), 1);
            untraced.Copy(new(Guid.CreateVersion7(), "records", "test;v=1", new(topic, body), DateTimeOffset.UtcNow), 1);
            OutgoingMessage[] messages = [untraced.ToMessage(), traced.ToMessage(), new(topic, default, headers, new("key"), isTombstone: true)];

            if (batch)
            {
                await transport.SendBatchAsync(messages, token);
            }
            else
            {
                foreach (var message in messages)
                {
                    await transport.SendAsync(message, token);
                }
            }

            await using var reader = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(broker.Bootstrap)
                .WithAutoOffsetReset(AutoOffsetReset.Earliest).Build();
            reader.Assign(new TopicPartition(topic, 0));
            await reader.InitializeAsync(token);

            for (int i = 0; i < messages.Length; i++)
            {
                var record = (await reader.ConsumeOneAsync(TimeSpan.FromSeconds(30), token))!.Value;
                var actual = record.Headers ?? new Headers();
                await Assert.That(actual.Where(h => h.Key == "traceparent").Select(h => h.GetValueAsString()).SingleOrDefault()).IsEqualTo(i == 0 ? null : Parent);
                await Assert.That(actual.Where(h => h.Key == "tracestate").Select(h => h.GetValueAsString()).SingleOrDefault()).IsEqualTo(i == 0 ? null : "tenant=original");
                await Assert.That(record.Value is null).IsEqualTo(messages[i].IsTombstone);
            }

            await Assert.That(Volatile.Read(ref nativeSends)).IsEqualTo(messages.Length);
        }
        finally
        {
            await admin.DeleteTopicsAsync([topic], cancellationToken: token);
        }
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Native_partition_timestamp_and_headers_round_trip(bool batch, bool tombstone)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await broker.Started;
        var topic = TestContext.Current!.Isolation.GetIsolatedName("records").ToLowerInvariant();
        await using var admin = new AdminClientBuilder().WithBootstrapServers(broker.Bootstrap).Build();
        await admin.CreateTopicsAsync([new() { Name = topic, NumPartitions = 3, ReplicationFactor = 1 }], cancellationToken: token);

        try
        {
            var producer = await new ProducerBuilder<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>()
                .WithBootstrapServers(broker.Bootstrap).WithKeySerializer(new KafkaKeySerializer())
                .WithValueSerializer(new KafkaValueSerializer()).BuildAsync(token);
            using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
            using var listener = new ActivityListener
            {
                ShouldListenTo = source => ReferenceEquals(source, tracing.Source) || source.Name == "Dekaf",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
            };
            ActivitySource.AddActivityListener(listener);
            await using var transport = new KafkaProducerTransport("records", producer, [topic], tracing);
            var timestamp = DateTimeOffset.UtcNow.AddMinutes(-10);
            timestamp = DateTimeOffset.FromUnixTimeMilliseconds(timestamp.ToUnixTimeMilliseconds());
            var options = new SendOptions().Kafka(static h => h.Add("native", "yes"))
                .KafkaRecord(record => record with { Partition = 2, Timestamp = timestamp });
            KeyValuePair<string, WireString>[] headers = [new("x-route", new("east")), new("x-route", new("west")), new("traceparent", new(Parent))];
            var message = new OutgoingMessage(topic, "value"u8.ToArray(), headers, new("key"), options: options, isTombstone: tombstone);

            if (batch)
            {
                await transport.SendBatchAsync(new[] { message, message }, token);
            }
            else
            {
                await transport.SendAsync(message, token);
            }

            await using var consumer = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(broker.Bootstrap)
                .WithGroupId(topic).WithAutoOffsetReset(AutoOffsetReset.Earliest)
                .WithOffsetCommitMode(OffsetCommitMode.Manual).Build();
            consumer.Assign(new TopicPartition(topic, 2));
            await consumer.InitializeAsync(token);
            var count = 0;

            await foreach (var records in consumer.ConsumeBatchAsync(token))
            {
                foreach (var record in records)
                {
                    await Assert.That(record.Partition).IsEqualTo(2);
                    await Assert.That(record.Timestamp).IsEqualTo(timestamp);
                    await Assert.That(record.Headers!.Single(header => header.Key == "native").GetValueAsString()).IsEqualTo("yes");
                    var routes = record.Headers!.Where(header => header.Key == "x-route").Select(header => header.GetValueAsString()).ToArray();
                    await Assert.That(routes.SequenceEqual(["east", "west"])).IsTrue();
                    await Assert.That(record.Value is null).IsEqualTo(tombstone);

                    await Assert.That(record.Headers!.Single(header => header.Key == "traceparent").GetValueAsString()).IsEqualTo(Parent);

                    if (!tombstone)
                    {
                        await Assert.That(System.Text.Encoding.UTF8.GetString(record.Value!)).IsEqualTo("value");
                    }

                    count++;
                }

                if (count == (batch ? 2 : 1))
                {
                    break;
                }
            }
        }
        finally
        {
            await admin.DeleteTopicsAsync([topic], cancellationToken: token);
        }
    }
}
