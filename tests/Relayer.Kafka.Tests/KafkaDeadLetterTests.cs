using System.Buffers;
using System.Diagnostics;
using System.Text;
using Dekaf;
using Dekaf.Admin;
using Dekaf.Consumer;
using Dekaf.Protocol.Messages;
using Dekaf.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Kafka.Tests;

public class KafkaDeadLetterTests
{
    private static string Topic()
    {
        return TestContext.Current!.Isolation.GetIsolatedName("deadletter").ToLowerInvariant();
    }

    [Test]
    public async Task Named_registration_lists_only_configured_topics_and_validates_requests_before_IO()
    {
        await using var provider = Provider("unused:9092", "orders");
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("events");
        await Assert.That(manager.List().Single()).IsEqualTo(new DeadLetterSource("orders.dead-letter", "orders"));
        await Assert.That(async () => await manager.PeekAsync("missing")).Throws<ArgumentException>();
        await Assert.That(async () => await manager.RedriveAsync("orders.dead-letter", maxMessages: 101)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.PurgeAsync("orders.dead-letter", 0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.PeekAsync("orders.dead-letter", cursor: "other:0:0")).Throws<ArgumentException>();
        await Assert.That(async () => await manager.PeekAsync("orders.dead-letter", cursor: "orders.dead-letter:-1:0")).Throws<ArgumentException>();
    }

    [Test]
    public async Task Ambiguous_shared_dead_letter_topic_is_rejected()
    {
        var services = new ServiceCollection();
        services.AddRelayer(r => r.Kafka("events", kafka =>
        {
            kafka.Consume("one", c =>
            {
                c.Failures(new()
                {
                    DeadLetterEndpoint = "shared"
                });
                c.Handler<TombstoneValueHandler>();
            });
            kafka.Consume("two", c =>
            {
                c.Failures(new()
                {
                    DeadLetterEndpoint = "shared"
                });
                c.Handler<TombstoneValueHandler>();
            });
        }));
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetRequiredKeyedService<IDeadLetterManager>("events"))
            .Throws<InvalidOperationException>().WithMessageContaining("multiple redrive destinations");
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Peek_redrive_progress_filter_and_prefix_purge_use_native_records(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, Topic(), token);
        var source = fixture.Destination + ".dead-letter";
        await using var provider = Provider(fixture.Bootstrap, fixture.Destination);
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("events");
        await using var producer = new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).Build();
        await producer.InitializeAsync(token);
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Dekaf",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);
        const string Parent = "00-1234567890abcdef1234567890abcdef-0123456789abcdef-01";
        var headers = new Headers().Add(new Header("duplicate", new byte[] { 1 })).Add(new Header("duplicate", (byte[]?)null))
            .Add("ce_id", "original").Add("traceparent", Parent);
        await producer.ProduceAsync(new()
        {
            Topic = source,
            Key = [0, 255],
            Value = null!,
            Headers = headers,
            PreserveTraceHeaders = true,
        }, token);
        await producer.ProduceAsync(new()
        {
            Topic = source,
            Value = [],
            Headers = new Headers().Add("ce_id", "empty").Add("duplicate", "first").Add(new Header("duplicate", (byte[]?)null)),
            PreserveTraceHeaders = true,
        }, token);
        await producer.ForTopic(source).ProduceAsync("last"u8.ToArray(), "last"u8.ToArray(), new Headers(), token);
        var first = await manager.PeekAsync(source, 1, cancellationToken: token);
        var tombstone = first.Messages.Single();
        await Assert.That(tombstone.HasByteBody).IsTrue();
        await Assert.That(tombstone.Body.IsEmpty).IsTrue();
        var native = tombstone.Features.GetRequired<KafkaDeadLetterFeature>().Record;
        await Assert.That(native.Value).IsNull();
        await Assert.That(native.Key!).IsEquivalentTo(new byte[] { 0, 255 }, CollectionOrdering.Matching);
        await Assert.That(native.Headers[1].IsValueNull).IsTrue();
        var second = await manager.PeekAsync(source, 1, first.NextCursor, token);
        var emptyMessage = second.Messages.Single();
        await Assert.That(emptyMessage.HasByteBody).IsTrue();
        await Assert.That(emptyMessage.Body.IsEmpty).IsTrue();
        await Assert.That(emptyMessage.Features.GetRequired<KafkaDeadLetterFeature>().Record.Value.Length).IsEqualTo(0);
        await Assert.That((await manager.PeekAsync(source, 1, cancellationToken: token)).Messages.Single().MessageId).IsEqualTo(first.Messages[0].MessageId);

        await Assert.That(first.Messages[0].MessageId).IsEqualTo($"{source}:0:0");
        string? selectedId = second.Messages.Single().MessageId;
        await Assert.That(selectedId).IsEqualTo($"{source}:0:1");

        // A filter cannot acknowledge past an unmatched record in the same partition.
        await Assert.That(await manager.RedriveAsync(source, message => message.MessageId == selectedId, 3, token)).IsEqualTo(0);
        await Assert.That(await manager.RedriveAsync(source, maxMessages: 1, cancellationToken: token)).IsEqualTo(1);
        // New manager instances resume the broker's durable redrive group offset.
        await using var resumedProvider = Provider(fixture.Bootstrap, fixture.Destination);
        var resumed = resumedProvider.GetRequiredKeyedService<IDeadLetterManager>("events");
        await Assert.That(await resumed.RedriveAsync(source, message => message.MessageId == selectedId, 3, token)).IsEqualTo(1);
        await using var reader = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest).WithPartitionEof().Build();
        reader.Assign(new TopicPartition(fixture.Destination, 0));
        await reader.InitializeAsync(token);
        var deleted = (await reader.ConsumeOneAsync(TimeSpan.FromSeconds(10), token))!.Value;
        await Assert.That(deleted.Value).IsNull();
        await Assert.That(deleted.Key!).IsEquivalentTo(native.Key!, CollectionOrdering.Matching);
        await Assert.That(deleted.Headers[0].Key).IsEqualTo("duplicate");
        await Assert.That(deleted.Headers[1].IsValueNull).IsTrue();
        await Assert.That(deleted.Headers.Single(header => header.Key == "traceparent").GetValueAsString()).IsEqualTo(Parent);
        await Assert.That(Encoding.UTF8.GetString(deleted.Headers[2].Value.Span)).IsEqualTo("original");

        var empty = (await reader.ConsumeOneAsync(TimeSpan.FromSeconds(10), token))!.Value;
        await Assert.That(empty.Value.Length).IsEqualTo(0);
        await Assert.That(empty.IsKeyNull).IsTrue();
        var emptyHeaders = empty.Headers.ToArray();
        await Assert.That(emptyHeaders.Length).IsEqualTo(3);
        await Assert.That(emptyHeaders[0].Key).IsEqualTo("ce_id");
        await Assert.That(emptyHeaders[0].GetValueAsString()).IsEqualTo("empty");
        await Assert.That(emptyHeaders[1].GetValueAsString()).IsEqualTo("first");
        await Assert.That(emptyHeaders[2].Key).IsEqualTo("duplicate");
        await Assert.That(emptyHeaders[2].IsValueNull).IsTrue();

        var end = await reader.ConsumeOneAsync(TimeSpan.FromSeconds(10), token);
        await Assert.That(end!.Value.IsPartitionEof).IsTrue();

        // Redrive advances a group, not retention: originals still peek until native deletion.
        await Assert.That((await manager.PeekAsync(source, 3, cancellationToken: token)).Messages.Count).IsEqualTo(3);
        await Assert.That(await manager.PurgeAsync(source, 2, token)).IsEqualTo(2);
        var remaining = await manager.PeekAsync(source, 3, cancellationToken: token);
        await Assert.That(remaining.Messages.Count).IsEqualTo(1);
        await Assert.That(remaining.Messages[0].HasByteBody).IsTrue();
        await Assert.That(remaining.Messages[0].Body.ToArray()).IsEquivalentTo("last"u8.ToArray(), CollectionOrdering.Matching);
        await Assert.That(remaining.Messages[0].Features.GetRequired<KafkaDeadLetterFeature>().Record.Offset).IsEqualTo(2L);
        await Assert.That(await resumed.RedriveAsync(source, maxMessages: 3, cancellationToken: token)).IsEqualTo(1);
        await Assert.That(await resumed.RedriveAsync(source, maxMessages: 3, cancellationToken: token)).IsEqualTo(0);
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Redrive_callback_cannot_forward_another_topic_or_skip_the_first_dead_letter(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, Topic(), token);
        await using var archive = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, fixture.Destination + ".archive", token);
        var source = fixture.Destination + ".dead-letter";
        await using var provider = Provider(fixture.Bootstrap, fixture.Destination,
            configureConsumer: native => native.SubscribeTo(archive.Destination));
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("events");
        await using var producer = await new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).BuildAsync(token);
        await producer.ProduceAsync(archive.Destination, null!, new byte[] { 1 }, token);

        await Assert.That(await manager.RedriveAsync(source, maxMessages: 1, cancellationToken: token)).IsEqualTo(0);

        await producer.ProduceAsync(source, null!, new byte[] { 2 }, token);
        await Assert.That(await manager.RedriveAsync(source, maxMessages: 1, cancellationToken: token)).IsEqualTo(1);
        await using var reader = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest).WithPartitionEof().Build();
        reader.Assign(new TopicPartition(fixture.Destination, 0));
        await reader.InitializeAsync(token);

        var forwarded = await reader.ConsumeOneAsync(TimeSpan.FromSeconds(10), token);
        await Assert.That(forwarded!.Value.Value).IsEquivalentTo(new byte[] { 2 });
        var end = await reader.ConsumeOneAsync(TimeSpan.FromSeconds(10), token);
        await Assert.That(end!.Value.IsPartitionEof).IsTrue();
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Management_reads_committed_records_unless_isolation_is_overridden(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, Topic(), token);
        var source = fixture.Destination + ".dead-letter";

        await using var producer = await new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithTransactionalId(fixture.Destination).BuildAsync(token);
        await producer.InitTransactionsAsync(token);

        await using (var aborted = producer.BeginTransaction())
        {
            await aborted.ProduceAsync(new()
            {
                Topic = source,
                Partition = 0,
                Value = [12]
            }, token);
            await aborted.AbortAsync(token);
        }

        await using (var committed = producer.BeginTransaction())
        {
            await committed.ProduceAsync(new()
            {
                Topic = source,
                Partition = 0,
                Value = [21]
            }, token);
            await committed.CommitAsync(token);
        }

        await using var provider = Provider(fixture.Bootstrap, fixture.Destination);
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("events");
        var page = await manager.PeekAsync(source, 2, cancellationToken: token);
        await Assert.That(page.Messages.Count).IsEqualTo(1);
        await Assert.That(page.Messages[0].Features.GetRequired<KafkaDeadLetterFeature>().Record.Value[0])
            .IsEqualTo((byte)21);

        await using var uncommittedProvider = Provider(fixture.Bootstrap, fixture.Destination, isolation: IsolationLevel.ReadUncommitted);
        var uncommitted = uncommittedProvider.GetRequiredKeyedService<IDeadLetterManager>("events");
        var uncommittedPage = await uncommitted.PeekAsync(source, 1, cancellationToken: token);
        await Assert.That(uncommittedPage.Messages.Single().Features.GetRequired<KafkaDeadLetterFeature>().Record.Value[0])
            .IsEqualTo((byte)12);

        await Assert.That(await manager.RedriveAsync(source, maxMessages: 2, cancellationToken: token)).IsEqualTo(1);
        await using var reader = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest).WithIsolationLevel(IsolationLevel.ReadCommitted).Build();
        reader.Assign(new TopicPartition(fixture.Destination, 0));
        await reader.InitializeAsync(token);
        var redriven = await reader.ConsumeOneAsync(TimeSpan.FromSeconds(10), token);
        await Assert.That(redriven!.Value.Value[0]).IsEqualTo((byte)21);

        await Assert.That(await manager.PurgeAsync(source, 2, token)).IsEqualTo(1);
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Filter_failure_and_cancellation_leave_original_available_for_redrive(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, Topic(), token);
        var source = fixture.Destination + ".dead-letter";
        await using var producer = new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).Build();
        await producer.InitializeAsync(token);
        await producer.ProduceAsync(source, "key"u8.ToArray(), "body"u8.ToArray(), token);
        await using var provider = Provider(fixture.Bootstrap, fixture.Destination);
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("events");
        await Assert.That(async () => await manager.RedriveAsync(source, _ => throw new InvalidOperationException("filter"), cancellationToken: token))
            .Throws<InvalidOperationException>().WithMessageContaining("filter");
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        await Assert.That(async () => await manager.RedriveAsync(source, cancellationToken: canceled.Token)).Throws<OperationCanceledException>();
        await Assert.That(await manager.RedriveAsync(source, cancellationToken: token)).IsEqualTo(1);
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Multi_partition_peek_and_purge_skip_empty_prefixes_and_remain_bounded(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, Topic(), token);
        var source = fixture.Destination + ".dead-letter";
        await using var admin = new AdminClientBuilder().WithBootstrapServers(fixture.Bootstrap).Build();
        await admin.CreatePartitionsAsync(new Dictionary<string, int> { [source] = 3 }, token);
        await using var producer = new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).Build();
        await producer.InitializeAsync(token);

        var startMs = DateTimeOffset.UtcNow.AddMinutes(-1).ToUnixTimeSeconds() * 1000;

        for (var partition = 1; partition <= 2; partition++)
        {
            await producer.ProduceAsync(new Dekaf.Producer.ProducerMessage<byte[], byte[]>
            {
                Topic = source,
                Partition = partition,
                Key = [],
                Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(startMs + partition),
                Value = [(byte)partition]
            }, token);
        }

        await using var provider = Provider(fixture.Bootstrap, fixture.Destination);
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("events");
        string? cursor = null;
        var records = new List<DeadLetterMessage>();

        do
        {
            var page = await manager.PeekAsync(source, 1, cursor, token);
            records.AddRange(page.Messages);
            cursor = page.NextCursor;
        } while (cursor is not null);

        await Assert.That(records.Count).IsEqualTo(2);
        await Assert.That(records[0].MessageId).IsEqualTo($"{source}:1:0");
        await Assert.That(records[1].MessageId).IsEqualTo($"{source}:2:0");

        // EOF events must not consume the record limit and starve nonempty partitions.
        await Assert.That(await manager.RedriveAsync(source, maxMessages: 1, cancellationToken: token)).IsEqualTo(1);
        await Assert.That(await manager.RedriveAsync(source, maxMessages: 1, cancellationToken: token)).IsEqualTo(1);

        var first = records[0].Features.GetRequired<KafkaDeadLetterFeature>().Record;
        var second = records[1].Features.GetRequired<KafkaDeadLetterFeature>().Record;
        await Assert.That(first.IsKeyNull).IsFalse();
        await Assert.That(first.Key!.Length).IsEqualTo(0);
        await Assert.That(first.TimestampMs).IsEqualTo(startMs + 1);
        await Assert.That(second.TimestampMs).IsEqualTo(startMs + 2);

        // The callback's ordinary group must not make purge skip a retained prefix.
        await admin.AlterConsumerGroupOffsetsAsync(OrdinaryGroup(fixture.Destination), [new(source, 1, 1)], token);
        await Assert.That(await manager.PurgeAsync(source, 1, token)).IsEqualTo(1);
        var retainedFirst = await manager.PeekAsync(source, 1, source + ":1:0", token);
        await Assert.That(retainedFirst.Messages.Count).IsEqualTo(0);
        await Assert.That(await manager.PurgeAsync(source, 1, token)).IsEqualTo(1);
        await Assert.That(await manager.PurgeAsync(source, 1, token)).IsEqualTo(0);
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Native_send_failure_does_not_commit_redrive_progress(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, Topic(), token);
        var source = fixture.Destination + ".dead-letter";
        await using var producer = new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).Build();
        await producer.InitializeAsync(token);
        await producer.ProduceAsync(source, null!, "body"u8.ToArray(), token);
        await using var failing = Provider(fixture.Bootstrap, fixture.Destination, failSend: true);
        await Assert.That(async () => await failing.GetRequiredKeyedService<IDeadLetterManager>("events")
            .RedriveAsync(source, cancellationToken: token)).Throws<InvalidOperationException>().WithMessageContaining("send failed");
        await using var provider = Provider(fixture.Bootstrap, fixture.Destination);
        await Assert.That(await provider.GetRequiredKeyedService<IDeadLetterManager>("events")
            .RedriveAsync(source, cancellationToken: token)).IsEqualTo(1);
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Redrive_does_not_commit_a_message_whose_partition_moved_to_another_consumer(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, Topic(), token);
        var source = fixture.Destination + ".dead-letter";
        await using var producer = await new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).BuildAsync(token);
        await producer.ProduceAsync(source, null!, "body"u8.ToArray(), token);
        // A filter that outlasts this interval makes Dekaf leave the group, so the only partition moves to the competitor.
        await using var slow = Provider(fixture.Bootstrap, fixture.Destination,
            configureConsumer: native => native.WithMaxPollInterval(TimeSpan.FromSeconds(1)));

        await using (var competitor = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithGroupId($"relayer.deadletters.6.events.{source}").WithOffsetCommitMode(OffsetCommitMode.Manual)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest).Build())
        {
            competitor.Subscribe(source);
            string? movedId = null;

            // The filter runs between the read and the copy, and it is synchronous, so it has to block. The competitor
            // can read the message only once it owns the partition, so its read proves the move.
            await Assert.That(async () => await slow.GetRequiredKeyedService<IDeadLetterManager>("events").RedriveAsync(source, _ =>
            {
                var moved = Task.Run(async () =>
                {
                    await competitor.InitializeAsync(token);
                    return await competitor.ConsumeOneAsync(Timeout.InfiniteTimeSpan, token);
                }, token).GetAwaiter().GetResult();
                movedId = $"{moved!.Value.Topic}:{moved.Value.Partition}:{moved.Value.Offset}";
                return true;
            }, cancellationToken: token)).Throws<InvalidOperationException>().WithMessageContaining("assignment changed");
            await Assert.That(movedId).IsEqualTo($"{source}:0:0");
        }

        // The competitor commits nothing, so a later redrive returns the message only if the failed one did not commit it.
        await using var provider = Provider(fixture.Bootstrap, fixture.Destination);
        string? redrivenId = null;
        await Assert.That(await provider.GetRequiredKeyedService<IDeadLetterManager>("events").RedriveAsync(source, message =>
        {
            redrivenId = message.MessageId;
            return true;
        }, cancellationToken: token)).IsEqualTo(1);
        await Assert.That(redrivenId).IsEqualTo($"{source}:0:0");
    }

    [Test]
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public async Task Slow_native_fetch_does_not_end_peek_or_purge_before_a_record_arrives(KafkaHeaderSnapshotBroker broker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, broker.Bootstrap, Topic(), token);
        var source = fixture.Destination + ".dead-letter";
        await using var producer = new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).Build();
        await producer.InitializeAsync(token);
        await producer.ProduceAsync(source, null!, "body"u8.ToArray(), token);
        // Native broker long polling holds this small response beyond the former one-second deadline.
        await using var provider = Provider(fixture.Bootstrap, fixture.Destination, slowFetch: true);
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("events");
        await Assert.That((await manager.PeekAsync(source, 1, cancellationToken: token)).Messages.Count).IsEqualTo(1);
        await Assert.That(await manager.PurgeAsync(source, 1, token)).IsEqualTo(1);
        await Assert.That(await manager.PurgeAsync(source, 1, token)).IsEqualTo(0);
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        await Assert.That(async () => await manager.PeekAsync(source, cancellationToken: canceled.Token)).Throws<OperationCanceledException>();
        await Assert.That(async () => await manager.PurgeAsync(source, cancellationToken: canceled.Token)).Throws<OperationCanceledException>();
    }

    private sealed class FailingSerializer : ISerializer<(ReadOnlyMemory<byte> Body, Headers Headers)?>
    {
        public void Serialize<TWriter>((ReadOnlyMemory<byte> Body, Headers Headers)? value, ref TWriter destination,
            SerializationContext context) where TWriter : IBufferWriter<byte>, allows ref struct
        {
            throw new InvalidOperationException("send failed");
        }
    }

    private static string OrdinaryGroup(string destination)
    {
        return destination + "-ordinary";
    }

    private static ServiceProvider Provider(string bootstrap, string destination, bool failSend = false, bool slowFetch = false,
        IsolationLevel? isolation = null, Action<ConsumerBuilder<byte[], byte[]>>? configureConsumer = null)
    {
        var services = new ServiceCollection();
        var group = OrdinaryGroup(destination);
        services.AddRelayer(r => r.Kafka("events", kafka =>
        {
            kafka.Options.Configure(o =>
            {
                o.BootstrapServers.Add(bootstrap);
                o.ConfigureConsumer = native =>
                {
                    native.WithGroupId(group);

                    if (isolation is { } level)
                    {
                        native.WithIsolationLevel(level);
                    }

                    if (slowFetch)
                    {
                        native.WithFetchMinBytes(1_000_000).WithFetchMaxWait(TimeSpan.FromSeconds(3));
                    }

                    configureConsumer?.Invoke(native);
                };

                if (failSend)
                {
                    o.ConfigureProducer = native => native.WithValueSerializer(new FailingSerializer());
                }
            });
            kafka.Consume(destination, c =>
            {
                c.Options.Group = group;
                c.Handler<TombstoneValueHandler>();
            });
        }));
        return services.BuildServiceProvider();
    }
}
