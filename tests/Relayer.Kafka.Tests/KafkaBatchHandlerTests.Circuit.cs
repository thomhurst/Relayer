using System.Diagnostics.Metrics;
using System.Text;
using System.Threading.Channels;
using Dekaf;
using Dekaf.Consumer;
using Dekaf.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Relayer.Kafka.Tests;

public partial class KafkaBatchHandlerTests
{
    // One failed message opens the circuit.
    private static readonly ConsumerCircuitOptions s_firstFailure = new() { FailureRatio = 0.5, MinimumThroughput = 1 };

    // A stop that waited for a held batch would outlast every test.
    private static readonly PartitionedProcessingOptions s_longStop = new()
    {
        Ordering = PartitionedProcessingOrder.Key,
        MaxConcurrentHandlersPerPartition = 4,
        StopTimeout = TimeSpan.FromMinutes(30),
    };

    [Test]
    public async Task Open_circuit_holds_every_batch_until_one_attempt_succeeds()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-circuit", 1, token);
        using var states = new CircuitStates(topics.Input);
        var clock = new KafkaReceiveTests.CircuitClock();
        var control = new KafkaBatchControl { Fails = _ => true };
        using var host = BuildHost(topics, control, concurrency: 4, circuit: s_firstFailure, clock: clock);
        await host.StartAsync(token);
        await ProduceAsync(topics.Input, token, Record(0, 0));
        await states.WaitAsync(1, token);
        // The other keys have their own lanes, whose batches the open circuit rejects.
        await ProduceAsync(topics.Input, token, Enumerable.Range(1, 39).Select(i => Record(i % 4, i)).ToArray());

        clock.Recover();
        await states.WaitAsync(2, token);
        await states.WaitAsync(1, token);
        // One batch opened the circuit and one tested recovery. Each used its in-process retry.
        await Assert.That(control.Batches.Count).IsEqualTo(4);
        await Assert.That(control.Handled).IsEmpty();
        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsNull();

        control.Fails = null;
        clock.Recover();
        await states.WaitAsync(0, token);
        await WaitAsync(() => control.Handled.Count >= 40, token);
        await host.StopAsync(token);

        await Assert.That(control.Handled.Count).IsEqualTo(40);

        foreach (var key in control.Handled.GroupBy(item => item.Key))
        {
            await Assert.That(key.Select(item => item.Number)).IsEquivalentTo(
                Enumerable.Range(0, 10).Select(i => (i * 4) + key.Key), TUnit.Assertions.Enums.CollectionOrdering.Matching);
        }

        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsEqualTo(40L);
        await Assert.That(await ReadAsync(topics.DeadLetter, token)).IsEmpty();
    }

    [Test]
    public async Task Held_batch_passes_only_its_unfinished_records_to_the_next_attempt()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-circuit-partial", 1, token);
        using var states = new CircuitStates(topics.Input);
        var clock = new KafkaReceiveTests.CircuitClock();
        var control = new KafkaBatchControl { Fails = number => number % 2 != 0 };
        // Five of ten messages reach the ratio only if the circuit counts each message once.
        using var host = BuildHost(topics, control, clock: clock,
            circuit: new()
            {
                FailureRatio = 0.5,
                MinimumThroughput = 10
            });
        await host.StartAsync(token);
        var receiver = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers[0];
        // Dekaf decides how many ready records form a batch, so this test passes one batch to the consumer itself.
        // Record 8 has invalid JSON, which is a permanent failure.
        var records = Enumerable.Range(0, 10).Select(i => Native(i, i == 8 ? "{" : $"{{\"Key\":0,\"Number\":{i}}}")).ToArray();
        var held = receiver.ProcessBatchWithCircuitAsync(records, "0", token, token).AsTask();
        await states.WaitAsync(1, token);
        await Assert.That(held.IsCompleted).IsFalse();

        control.Fails = static number => number == 5;
        clock.Recover();
        await states.WaitAsync(2, token);
        await states.WaitAsync(1, token);
        await Assert.That(held.IsCompleted).IsFalse();

        control.Fails = null;
        clock.Recover();
        await held.WaitAsync(token);
        await states.WaitAsync(0, token);

        await Assert.That(control.Batches.Select(batch => string.Join(',', batch.Select(item => item.Number)))).IsEquivalentTo(
            ["0,1,2,3,4,5,6,7,9", "1,3,5,7,9", "1,3,5,7,9", "5", "5"], TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(control.Handled.Select(item => item.Number)).IsEquivalentTo([0, 1, 2, 3, 4, 5, 6, 7, 9]);
        await Assert.That((await ReadAsync(topics.DeadLetter, token)).Select(record => record.Id)).IsEquivalentTo(["input-8"]);

        // The pooled bookkeeping starts again with a whole batch.
        await receiver.ProcessBatchWithCircuitAsync(records[..3], "0", token, token);
        await Assert.That(control.Batches.Last().Select(item => item.Number)).IsEquivalentTo([0, 1, 2]);
        await host.StopAsync(token);

        ConsumeResult<byte[], byte[]> Native(int number, string body)
        {
            return new(topics.Input, 0, number, new byte[] { 0 }, false, Encoding.UTF8.GetBytes(body), false,
                new Headers().Add("ce_id", "input-" + number).Add("ce_type", TypeName + ";v=1"),
                0, TimestampType.CreateTime, null, Serializers.ByteArray, Serializers.ByteArray);
        }
    }

    [Test]
    public async Task Stop_releases_held_batches_at_once_and_the_next_run_delivers_them_again()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-circuit-stop", 1, token);
        await ProduceAsync(topics.Input, token, Enumerable.Range(0, 20).Select(i => Record(i % 4, i)).ToArray());
        using var states = new CircuitStates(topics.Input);
        var failing = new KafkaBatchControl { Fails = _ => true };

        using (var host = BuildHost(topics, failing, concurrency: 4, processing: s_longStop, circuit: s_firstFailure,
            clock: new KafkaReceiveTests.CircuitClock()))
        {
            await host.StartAsync(token);
            await states.WaitAsync(1, token);
            var receiver = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers[0];
            await receiver.StopAsync(token);
            await Assert.That(receiver.Completion.IsCompletedSuccessfully).IsTrue();
            await host.StopAsync(token);
        }

        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsNull();
        var recovered = new KafkaBatchControl();
        using var next = BuildHost(topics, recovered, concurrency: 4, circuit: s_firstFailure);
        await next.StartAsync(token);
        await WaitAsync(() => recovered.Handled.Count == 20, token);
        await next.StopAsync(token);
        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsEqualTo(20L);
        await Assert.That(await ReadAsync(topics.DeadLetter, token)).IsEmpty();
    }

    [Test]
    public async Task Seek_releases_a_held_batch_and_the_replay_waits_for_recovery()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-circuit-seek", 1, token);
        await ProduceAsync(topics.Input, token, Enumerable.Range(0, 10).Select(i => Record(0, i)).ToArray());
        using var states = new CircuitStates(topics.Input);
        var clock = new KafkaReceiveTests.CircuitClock();
        var control = new KafkaBatchControl { Fails = _ => true };
        using var host = BuildHost(topics, control, processing: s_longStop, circuit: s_firstFailure, clock: clock);
        await host.StartAsync(token);
        await states.WaitAsync(1, token);
        await host.Services.GetRequiredKeyedService<IKafkaConsumerControl>("events")
            .SeekAsync(topics.Input, new TopicPartitionOffset(topics.Input, 0, 0), token);
        await Assert.That(control.Batches.Count).IsEqualTo(2);

        control.Fails = null;
        clock.Recover();
        await WaitAsync(() => control.Handled.Count >= 10, token);
        await host.StopAsync(token);
        await Assert.That(control.Handled.Select(item => item.Number)).IsEquivalentTo(
            Enumerable.Range(0, 10), TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsEqualTo(10L);
    }

    [Test]
    public async Task Revoke_moves_a_held_batch_to_the_new_owner_without_stopping_the_consumer()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-circuit-revoke", 2, token);
        await ProduceAsync(topics.Input, token, Enumerable.Range(0, 20).Select(i => Record(i % 2, i) with { Partition = i % 2 }).ToArray());
        using var states = new CircuitStates(topics.Input);
        var failing = new KafkaBatchControl { Fails = _ => true };
        using var held = BuildHost(topics, failing, concurrency: 4, processing: s_longStop, circuit: s_firstFailure,
            clock: new KafkaReceiveTests.CircuitClock());
        await held.StartAsync(token);
        await states.WaitAsync(1, token);
        var receiver = held.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers[0];

        // The second member gets one of the two partitions. The first keeps the batches of the other one.
        var owner = new KafkaBatchControl();
        using var second = BuildHost(topics, owner, concurrency: 4);
        await second.StartAsync(token);
        await WaitAsync(() => owner.Handled.Count == 10, token);
        await Assert.That(owner.Handled.Select(item => item.Key).Distinct().Count()).IsEqualTo(1);
        await Assert.That(receiver.Completion.IsCompleted).IsFalse();
        await Assert.That(failing.Handled).IsEmpty();

        await held.StopAsync(token);
        await Assert.That(receiver.Completion.IsCompletedSuccessfully).IsTrue();
        await WaitAsync(() => owner.Handled.Count == 20, token);
        await second.StopAsync(token);

        foreach (var key in owner.Handled.GroupBy(item => item.Key))
        {
            await Assert.That(key.Select(item => item.Number)).IsEquivalentTo(
                Enumerable.Range(0, 10).Select(i => (i * 2) + key.Key), TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(await CommittedAsync(topics.Input, key.Key, token)).IsEqualTo(10L);
        }

        await Assert.That(await ReadAsync(topics.DeadLetter, token)).IsEmpty();
    }

    // Reads the circuit transitions of one topic from Relayer's own metric.
    private sealed class CircuitStates : IDisposable
    {
        private readonly Channel<int> _states = Channel.CreateUnbounded<int>();
        private readonly MeterListener _listener = new();

        internal CircuitStates(string topic)
        {
            _listener.InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Meter.Name == "Relayer" && instrument.Name == "relayer.circuit.state")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<int>((_, state, tags, _) =>
            {
                foreach (var tag in tags)
                {
                    if (tag.Key == "messaging.destination.name" && Equals(tag.Value, topic))
                    {
                        _states.Writer.TryWrite(state);
                    }
                }
            });
            _listener.Start();
        }

        internal async Task WaitAsync(int expected, CancellationToken token)
        {
            while (await _states.Reader.ReadAsync(token) != expected)
            {
            }
        }

        public void Dispose()
        {
            _listener.Dispose();
        }
    }
}
