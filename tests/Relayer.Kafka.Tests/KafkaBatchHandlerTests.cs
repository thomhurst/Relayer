using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json.Serialization;
using Dekaf;
using Dekaf.Admin;
using Dekaf.Consumer;
using Dekaf.Protocol.Messages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Relayer.Transports;

namespace Relayer.Kafka.Tests;

// Application batch handlers over Dekaf's RunPartitionedBatchesAsync and the core batch pipeline.
[ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
public partial class KafkaBatchHandlerTests(KafkaHeaderSnapshotBroker broker)
{
    private const string TypeName = "tests.kafka.batch.input";

    [Test]
    public async Task Each_batch_holds_one_key_in_offset_order()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-keys", 1, token);
        const int Keys = 4, PerKey = 25;
        await ProduceAsync(topics.Input, token, Enumerable.Range(0, Keys * PerKey).Select(i => Record(i % Keys, i)).ToArray());
        // Records for a key accumulate only while its handler is busy.
        var control = new KafkaBatchControl { Delay = TimeSpan.FromMilliseconds(20) };
        using var host = BuildHost(topics, control, concurrency: 2);
        await host.StartAsync(token);
        await WaitAsync(() => control.Handled.Count == Keys * PerKey, token);
        await host.StopAsync(token);

        var batches = control.Batches.ToArray();
        await Assert.That(batches.Max(batch => batch.Length)).IsGreaterThan(1);
        await Assert.That(batches.Max(batch => batch.Length)).IsLessThanOrEqualTo(10);
        await Assert.That(batches.All(batch => batch.Select(item => item.Key).Distinct().Count() == 1)).IsTrue();

        foreach (var key in control.Handled.GroupBy(item => item.Key))
        {
            await Assert.That(key.Select(item => item.Number)).IsEquivalentTo(
                Enumerable.Range(0, PerKey).Select(i => (i * Keys) + key.Key), TUnit.Assertions.Enums.CollectionOrdering.Matching);
        }

        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsEqualTo((long)Keys * PerKey);
    }

    [Test]
    public async Task Partition_ordering_batches_different_keys_together()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-partition", 1, token);
        await ProduceAsync(topics.Input, token, Enumerable.Range(0, 50).Select(i => Record(i, i)).ToArray());
        var control = new KafkaBatchControl();
        using var host = BuildHost(topics, control, processing: new()
        {
            Ordering = PartitionedProcessingOrder.Partition
        });
        await host.StartAsync(token);
        await WaitAsync(() => control.Handled.Count == 50, token);
        await host.StopAsync(token);
        await Assert.That(control.Batches.Max(batch => batch.Length)).IsGreaterThan(1);
        await Assert.That(control.Handled.Select(item => item.Number)).IsEquivalentTo(
            Enumerable.Range(0, 50), TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsEqualTo(50L);
    }

    [Test]
    public async Task Failed_items_retry_or_dead_letter_without_failing_the_rest_of_the_batch()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-failures", 1, token);
        // Offset 3 recovers on its retry, 5 never does, 6 has an unknown type, 7 no body and 8 invalid JSON.
        await ProduceAsync(topics.Input, token, Enumerable.Range(0, 10).Select(i => i switch
        {
            6 => Record(0, i) with { Type = "tests.kafka.batch.unknown;v=1" },
            7 => Record(0, i) with { Body = null },
            8 => Record(0, i) with { Body = "{"u8.ToArray() },
            _ => Record(0, i),
        }).ToArray());
        var attempts = new ConcurrentDictionary<int, int>();
        var control = new KafkaBatchControl
        {
            Fails = number => attempts.AddOrUpdate(number, 1, static (_, count) => count + 1) == 1 ? number is 3 or 5 : number == 5,
        };
        // End-of-partition markers must not reach the handler or the dead-letter topic.
        using var host = BuildHost(topics, control, configureConsumer: native => native.WithPartitionEof());
        long deadLettered = 0;
        long consumed = 0;
        long retries = 0;
        long durations = 0;
        var instruments = host.Services.GetRequiredService<RelayerInstrumentation>();
        using var listener = new MeterListener();
        listener.SetMeasurementEventCallback<long>((instrument, count, _, _) =>
        {
            if (instrument == instruments.DeadLettered)
            {
                Interlocked.Add(ref deadLettered, count);
            }
            else if (instrument == instruments.Consumed)
            {
                Interlocked.Add(ref consumed, count);
            }
            else
            {
                Interlocked.Add(ref retries, count);
            }
        });
        listener.SetMeasurementEventCallback<double>((_, _, _, _) => Interlocked.Increment(ref durations));
        listener.EnableMeasurementEvents(instruments.DeadLettered);
        listener.EnableMeasurementEvents(instruments.Consumed);
        listener.EnableMeasurementEvents(instruments.Retries);
        listener.EnableMeasurementEvents(instruments.ProcessDuration);
        listener.Start();
        await host.StartAsync(token);
        await WaitAsync(() => control.Handled.Count == 6 && Interlocked.Read(ref deadLettered) == 4, token);
        await host.StopAsync(token);

        await Assert.That(control.Handled.Select(item => item.Number)).IsEquivalentTo([0, 1, 2, 3, 4, 9]);
        await Assert.That(attempts[3]).IsEqualTo(2);
        await Assert.That(attempts[5]).IsEqualTo(2);
        await Assert.That(attempts.Where(pair => pair.Key is not (3 or 5)).All(pair => pair.Value == 1)).IsTrue();
        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsEqualTo(10L);
        await Assert.That((await ReadAsync(topics.DeadLetter, token)).Select(record => record.Id))
            .IsEquivalentTo(["input-5", "input-6", "input-7", "input-8"]);
        await Assert.That(Interlocked.Read(ref deadLettered)).IsEqualTo(4);
        await Assert.That(Interlocked.Read(ref consumed)).IsEqualTo(10);
        await Assert.That(Interlocked.Read(ref retries)).IsEqualTo(2);
        // Dekaf decides how many batches the ten records form.
        await Assert.That(Interlocked.Read(ref durations)).IsBetween(1, 10);
    }

    [Test]
    public async Task A_batch_whose_failure_copy_cannot_be_written_is_replayed_and_never_committed()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-replay", 1, token);
        await ProduceAsync(topics.Input, token, Enumerable.Range(0, 10).Select(i => Record(0, i)).ToArray());
        var failing = new KafkaBatchControl { Fails = number => number == 5 };

        using (var host = BuildHost(topics, failing, missingDeadLetter: true))
        {
            await host.StartAsync(token);
            var receiver = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers[0];

            try
            {
                await receiver.Completion.WaitAsync(token);
            }
            catch (Exception) when (!token.IsCancellationRequested)
            {
            }

            await Assert.That(receiver.Completion.IsCompletedSuccessfully).IsFalse();
        }

        var committed = await CommittedAsync(topics.Input, 0, token) ?? 0;
        await Assert.That(committed).IsLessThanOrEqualTo(5L);
        var recovered = new KafkaBatchControl();

        using (var host = BuildHost(topics, recovered))
        {
            await host.StartAsync(token);
            await WaitAsync(() => recovered.Handled.Count == 10 - committed, token);
            await host.StopAsync(token);
        }

        await Assert.That(recovered.Handled.Select(item => item.Number)).IsEquivalentTo(
            Enumerable.Range((int)committed, 10 - (int)committed), TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsEqualTo(10L);
    }

    [Test]
    public async Task Shutdown_past_the_drain_limit_leaves_the_running_batch_uncommitted()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-stop", 1, token);
        await ProduceAsync(topics.Input, token, Record(0, 0));
        var stuck = new KafkaBatchControl { Block = new(TaskCreationOptions.RunContinuationsAsynchronously) };
        var stopTimeout = TimeSpan.FromMilliseconds(200);

        using (var host = BuildHost(topics, stuck, processing: new()
        {
            StopTimeout = stopTimeout
        }))
        {
            await host.StartAsync(token);
            await stuck.Block.Task.WaitAsync(token);
            var receiver = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers[0];
            await KafkaShutdownAssertions.ObserveForcedStopAsync(receiver.StopAsync(token), new TopicPartition(topics.Input, 0), stopTimeout);
        }

        await Assert.That(stuck.Handled).IsEmpty();
        await Assert.That(await CommittedAsync(topics.Input, 0, token) is null or 0).IsTrue();
        var recovered = new KafkaBatchControl();

        using (var host = BuildHost(topics, recovered))
        {
            await host.StartAsync(token);
            await WaitAsync(() => recovered.Handled.Count == 1, token);
            await host.StopAsync(token);
        }

        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsEqualTo(1L);
    }

    [Test]
    public async Task Rebalance_under_load_loses_no_record_and_keeps_key_order()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        const int Partitions = 4, Keys = 8, Records = 400;
        await using var topics = await TopicsAsync("batch-rebalance", Partitions, token);
        await ProduceAsync(topics.Input, token, Enumerable.Range(0, Records).Select(i => Record(i % Keys, i) with { Partition = i % Partitions }).ToArray());
        var firstControl = new KafkaBatchControl { Delay = TimeSpan.FromMilliseconds(20) };
        var secondControl = new KafkaBatchControl();
        using var first = BuildHost(topics, firstControl, concurrency: 4);
        using var second = BuildHost(topics, secondControl, concurrency: 4);
        await first.StartAsync(token);
        await WaitAsync(() => !firstControl.Handled.IsEmpty, token);
        // Keep producing until the second member owns a partition, so the rebalance always happens under load.
        await second.StartAsync(token);
        var produced = Records;

        while (secondControl.Handled.IsEmpty)
        {
            await ProduceAsync(topics.Input, token, Enumerable.Range(produced, Keys).Select(i => Record(i % Keys, i) with { Partition = i % Partitions }).ToArray());
            produced += Keys;
            await Task.Delay(50, token);
        }

        await WaitAsync(() => firstControl.Handled.Concat(secondControl.Handled).Select(item => item.Number).Distinct().Count() == produced, token);
        await first.StopAsync(token);
        await second.StopAsync(token);

        foreach (var control in new[] { firstControl, secondControl })
        {
            foreach (var key in control.Handled.GroupBy(item => item.Key))
            {
                var numbers = key.Select(item => item.Number).ToArray();
                await Assert.That(numbers).IsEquivalentTo(numbers.Order().ToArray(), TUnit.Assertions.Enums.CollectionOrdering.Matching);
            }
        }

        var committed = 0L;

        for (var partition = 0; partition < Partitions; partition++)
        {
            committed += await CommittedAsync(topics.Input, partition, token) ?? 0;
        }

        await Assert.That(committed).IsEqualTo((long)produced);
    }

    [Test]
    public async Task Exactly_once_batches_commit_sends_and_dead_letters_with_the_consumed_offsets()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var topics = await TopicsAsync("batch-eos", 1, token);
        // The unreadable record leaves the batch before the handler runs, so the others can still send.
        await ProduceAsync(topics.Input, token, Enumerable.Range(0, 10)
            .Select(i => i == 4 ? Record(0, i) with { Body = "{"u8.ToArray() } : Record(0, i)).ToArray());
        var control = new KafkaBatchControl { Send = true };
        using var host = BuildHost(topics, control, processing: new()
        {
            Ordering = PartitionedProcessingOrder.Key,
            CommitPolicy = PartitionCommitPolicy.CommitCompletedInTransaction,
            CommitInterval = TimeSpan.FromMinutes(5),
        });
        await host.StartAsync(token);

        while ((await ReadAsync(topics.Output, token, IsolationLevel.ReadUncommitted)).Count != 9 ||
            (await ReadAsync(topics.DeadLetter, token, IsolationLevel.ReadUncommitted)).Count != 1)
        {
            await Task.Delay(50, token);
        }

        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsNull();
        await Assert.That(await ReadAsync(topics.Output, token)).IsEmpty();
        await Assert.That(await ReadAsync(topics.DeadLetter, token)).IsEmpty();
        await host.StopAsync(token);
        await Assert.That(await CommittedAsync(topics.Input, 0, token)).IsEqualTo(10L);
        await Assert.That((await ReadAsync(topics.Output, token)).Select(record => record.Body!)).IsEquivalentTo(
            Enumerable.Range(0, 10).Where(i => i != 4).Select(i => $"{{\"Number\":{i}}}"));
        await Assert.That((await ReadAsync(topics.DeadLetter, token)).Select(record => record.Id)).IsEquivalentTo(["input-4"]);
    }

    private IHost BuildHost(Topics topics, KafkaBatchControl control, int concurrency = 1, PartitionedProcessingOptions? processing = null,
        bool missingDeadLetter = false, Action<ConsumerBuilder<byte[], byte[]>>? configureConsumer = null,
        ConsumerCircuitOptions? circuit = null, KafkaReceiveTests.CircuitClock? clock = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();

        if (clock is not null)
        {
            builder.Services.AddSingleton<TimeProvider>(clock);
        }

        builder.Services.Configure<HostOptions>(options => options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore);
        builder.Services.AddSingleton(control);
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(KafkaBatchJson.Default);
            relayer.Kafka("events", kafka =>
            {
                kafka.TopologyMode = TopologyMode.None;
                kafka.Options.Configure(options =>
                {
                    options.BootstrapServers.Add(broker.Bootstrap);
                    options.ConfigureConsumer = native =>
                    {
                        native.WithAutoOffsetReset(AutoOffsetReset.Earliest);
                        configureConsumer?.Invoke(native);
                    };
                    options.ConfigureProducer = native => native.WithAllowAutoCreateTopics(false);
                });
                kafka.Send<KafkaBatchOutput>(topics.Output);
                kafka.Consume(topics.Input, consumer =>
                {
                    consumer.Options.Group = topics.Input;
                    consumer.Options.Processing = processing;
                    consumer.Options.CircuitBreaker = circuit;
                    consumer.Concurrency(concurrency).Batch(10, TimeSpan.Zero);
                    consumer.Failures(new()
                    {
                        RetryDelays = [TimeSpan.Zero],
                        Jitter = 0,
                        DeadLetterEndpoint = missingDeadLetter ? topics.Input + ".missing" : topics.DeadLetter,
                        CopyTimeout = missingDeadLetter ? TimeSpan.FromSeconds(2) : new FailureOptions().CopyTimeout,
                    });
                    consumer.Handler<KafkaBatchHandler>();
                });
            });
        });
        return builder.Build();
    }

    private static async Task WaitAsync(Func<bool> condition, CancellationToken token)
    {
        while (!condition())
        {
            await Task.Delay(20, token);
        }
    }

    private static InputRecord Record(int key, int number)
    {
        return new((byte)key, number, TypeName + ";v=1", Encoding.UTF8.GetBytes($"{{\"Key\":{key},\"Number\":{number}}}"), 0);
    }

    private async Task ProduceAsync(string topic, CancellationToken token, params InputRecord[] records)
    {
        await using var producer = await new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(broker.Bootstrap).BuildAsync(token);

        foreach (var record in records)
        {
            await producer.ProduceAsync(new()
            {
                Topic = topic,
                Partition = record.Partition,
                Key = [record.Key],
                Value = record.Body!,
                Headers = new Dekaf.Serialization.Headers().Add("ce_id", "input-" + record.Number).Add("ce_type", record.Type),
            }, token);
        }
    }

    private async Task<List<(string Id, string? Body)>> ReadAsync(string topic, CancellationToken token,
        IsolationLevel isolation = IsolationLevel.ReadCommitted)
    {
        await using var reader = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(broker.Bootstrap)
            .WithIsolationLevel(isolation).WithAutoOffsetReset(AutoOffsetReset.Earliest)
            .WithOffsetCommitMode(OffsetCommitMode.Manual).WithPartitionEof().Build();
        reader.Assign(new TopicPartition(topic, 0));
        await reader.InitializeAsync(token);
        var records = new List<(string, string?)>();

        await foreach (var record in reader.ConsumeAsync(token))
        {
            if (record.IsPartitionEof)
            {
                break;
            }

            records.Add((record.TryGetHeader("ce_id", out var id) ? Encoding.UTF8.GetString(id.Value.Span) : "",
                record.Value is null ? null : Encoding.UTF8.GetString(record.Value)));
        }

        return records;
    }

    private async Task<long?> CommittedAsync(string topic, int partition, CancellationToken token)
    {
        await using var reader = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(broker.Bootstrap).WithGroupId(topic)
            .WithOffsetCommitMode(OffsetCommitMode.Manual).WithAutoOffsetStore(false).Build();
        await reader.InitializeAsync(token);
        var offset = await reader.GetCommittedOffsetAsync(new(topic, partition), token);
        return offset is null or < 0 ? null : offset;
    }

    private async Task<Topics> TopicsAsync(string name, int partitions, CancellationToken token)
    {
        await broker.Started.WaitAsync(token);
        var input = TestContext.Current!.Isolation.GetIsolatedName(name).ToLowerInvariant();
        var admin = new AdminClientBuilder().WithBootstrapServers(broker.Bootstrap).Build();
        var topics = new Topics(input, admin);
        await admin.CreateTopicsAsync([new() { Name = topics.Input, NumPartitions = partitions, ReplicationFactor = 1 },
            new() { Name = topics.Output, NumPartitions = 1, ReplicationFactor = 1 },
            new() { Name = topics.DeadLetter, NumPartitions = 1, ReplicationFactor = 1 }], cancellationToken: token);
        return topics;
    }

    private readonly record struct InputRecord(byte Key, int Number, string Type, byte[]? Body, int Partition);

    private sealed class Topics(string input, IAdminClient admin) : IAsyncDisposable
    {
        internal string Input
        {
            get;
        } = input;

        internal string Output
        {
            get;
        } = input + ".output";

        internal string DeadLetter
        {
            get;
        } = input + ".dead-letter";

        public async ValueTask DisposeAsync()
        {
            try
            {
                await admin.DeleteTopicsAsync([Input, Output, DeadLetter]);
            }
            finally
            {
                await admin.DisposeAsync();
            }
        }
    }
}

[Message("tests.kafka.batch.input")]
public sealed record KafkaBatchInput(int Key, int Number);

[Message("tests.kafka.batch.output")]
public sealed record KafkaBatchOutput(int Number);

public sealed class KafkaBatchControl
{
    internal Func<int, bool>? Fails
    {
        get; set;
    }

    internal TaskCompletionSource? Block
    {
        get; init;
    }

    internal TimeSpan Delay
    {
        get; init;
    }

    internal bool Send
    {
        get; init;
    }

    internal ConcurrentQueue<KafkaBatchInput[]> Batches
    {
        get;
    } = new();

    internal ConcurrentQueue<KafkaBatchInput> Handled
    {
        get;
    } = new();
}

public sealed class KafkaBatchHandler(KafkaBatchControl control, ISender sender) : IBatchHandler<KafkaBatchInput>
{
    public async ValueTask<BatchResult> HandleAsync(Batch<KafkaBatchInput> batch, CancellationToken cancellationToken)
    {
        control.Batches.Enqueue(batch.Items.Select(item => item.Message).ToArray());

        if (control.Block is { } entered)
        {
            entered.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }

        if (control.Delay > TimeSpan.Zero)
        {
            await Task.Delay(control.Delay, cancellationToken);
        }

        foreach (var item in batch)
        {
            if (control.Fails?.Invoke(item.Message.Number) == true)
            {
                item.Fail(new InvalidOperationException("poison record"));
                continue;
            }

            if (control.Send)
            {
                await sender.SendAsync(new KafkaBatchOutput(item.Message.Number), cancellationToken);
            }

            control.Handled.Enqueue(item.Message);
        }

        return BatchResult.Success;
    }
}

[JsonSerializable(typeof(KafkaBatchInput))]
[JsonSerializable(typeof(KafkaBatchOutput))]
internal partial class KafkaBatchJson : JsonSerializerContext;
