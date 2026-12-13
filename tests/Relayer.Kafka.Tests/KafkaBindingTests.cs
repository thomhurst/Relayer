using System.Diagnostics;
using Dekaf;
using Dekaf.Consumer;
using Dekaf.Serialization;
using Microsoft.Extensions.Options;
using Relayer.Transports;

namespace Relayer.Kafka.Tests;

public class KafkaBindingTests
{
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    public async Task Native_attributes_distinguish_null_keys_and_tombstones(bool nullKey, bool tombstone)
    {
        var incoming = Record(nullKey, tombstone);
        using var activity = new Activity("binding").Start();
        KafkaMessageBinding.EnrichActivity(activity, incoming);
        await Assert.That(activity.GetTagItem("messaging.kafka.offset")).IsEqualTo(42L);
        await Assert.That(activity.GetTagItem("messaging.kafka.message.key")).IsEqualTo(nullKey ? null : "customer");
        await Assert.That(activity.GetTagItem("messaging.kafka.message.tombstone")).IsEqualTo(tombstone ? true : null);
        await Assert.That(KafkaMessageBinding.GetDeliveryCount(incoming)).IsNull();
        await Assert.That(KafkaMessageBinding.GetPartitionId(incoming)).IsEqualTo("0");
    }

    [Test]
    public async Task Caller_owned_header_binding_reuses_storage_without_allocating()
    {
        // The public native constructor uses caller-owned headers; live fetch batches
        // materialize native snapshots, covered by KafkaHeaderAllocationBenchmarks.
        var incoming = Record(false, false);

        for (var i = 0; i < 1000; i++)
        {
            Read(incoming);
        }

        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            Read(incoming);
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
        await Assert.That(KafkaMessageBinding.GetBody(incoming).First.Equals(incoming.Result.Value.AsMemory())).IsTrue();
    }

    [Test]
    public async Task Copies_share_headers_but_replacing_the_record_refreshes_the_view()
    {
        var incoming = Record(false, false);
        var copy = incoming with
        {
            PartitionId = "1"
        };
        await Assert.That(ReferenceEquals(copy.Headers, incoming.Headers)).IsTrue();
        var replacement = new KafkaDelivery(incoming.Result, incoming.PartitionId);
        await Assert.That(replacement).IsEqualTo(incoming);
        await Assert.That(replacement.GetHashCode()).IsEqualTo(incoming.GetHashCode());
        var different = Record(true, true);
        copy = incoming with
        {
            Result = different.Result
        };
        await Assert.That(ReferenceEquals(copy.Headers, different.Headers)).IsTrue();
        await Assert.That(KafkaMessageBinding.IsTombstone(copy)).IsTrue();
        var (record, partition) = incoming;
        await Assert.That(record).IsEqualTo(incoming.Result);
        await Assert.That(partition).IsEqualTo("0");
        await Assert.That(default(KafkaDelivery).Headers.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments(0, "0")]
    [Arguments(255, "255")]
    [Arguments(256, "256")]
    [Arguments(1024, "1024")]
    public async Task Processor_checks_durable_completion_before_returning(int partition, string expected)
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var pending = new TaskCompletionSource<Disposition>(TaskCreationOptions.RunContinuationsAsynchronously);
        var result = new ValueTask<Disposition>(Disposition.Complete);
        string? observed = null;
        await using var consumer = new KafkaConsumer(
            () => new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers("localhost:9092").WithGroupId("unused").Build(),
            (delivery, _) =>
            {
                observed = delivery.PartitionId;
                return result;
            }, tracing, new()
            {
                System = "kafka",
                Destination = "orders"
            }, KafkaProcessing.Defaults(1), 1);
        var record = Record(false, false, partition).Result;
        var completed = consumer.Processor(null!, record, default);
        bool synchronous = completed.IsCompletedSuccessfully;
        await completed;
        await Assert.That(synchronous).IsTrue();
        await Assert.That(observed).IsEqualTo(expected);

        result = new(Disposition.Redeliver(TimeSpan.Zero));
        await Assert.That(async () => await consumer.Processor(null!, record, default)).Throws<InvalidOperationException>();

        result = new(pending.Task);
        var processing = consumer.Processor(null!, record, default);
        bool waiting = !processing.IsCompleted;
        pending.SetResult(Disposition.SettledByHandler);
        await processing;
        await Assert.That(waiting).IsTrue();
    }

    private static void Read(KafkaDelivery incoming)
    {
        _ = KafkaMessageBinding.GetBody(incoming);
        _ = KafkaMessageBinding.GetPartitionId(incoming);
        _ = KafkaMessageBinding.TryGetHeader(incoming, "ce_id", out _);
    }

    private static KafkaDelivery Record(bool nullKey, bool tombstone, int partition = 0)
    {
        return new(new ConsumeResult<byte[], byte[]>(
                "orders", partition, 42, "customer"u8.ToArray(), nullKey, "{}"u8.ToArray(), tombstone,
                new Headers().Add("ce_id", "id"), 0, TimestampType.CreateTime, null, Serializers.ByteArray, Serializers.ByteArray), "0");
    }
}
