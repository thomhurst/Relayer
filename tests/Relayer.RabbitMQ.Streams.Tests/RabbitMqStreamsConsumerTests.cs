using System.Buffers;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.RabbitMQ.Streams.Tests;

public class RabbitMqStreamsConsumerTests
{
    private const string Reference = "worker";

    [Test]
    public async Task Stop_waits_for_running_handlers_on_every_partition_and_restart_resumes_after_them()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 2, deadline.Token);
        var started = Channel.CreateUnbounded<string>();
        var release = new TaskCompletionSource();
        var handled = Channel.CreateUnbounded<(string Stream, int Value)>();
        stream.Consume(async (delivery, _) =>
        {
            started.Writer.TryWrite(delivery.Stream);
            await release.Task;
            handled.Writer.TryWrite((delivery.Stream, int.Parse(Text(delivery))));
            return Disposition.Complete;
        });
        await stream.Transport.StartAsync(deadline.Token);

        // Enough keys to reach both partitions, with several messages queued behind each running handler.
        for (var i = 0; i < 40; i++)
        {
            await stream.SendAsync(i.ToString(), deadline.Token, key: "key-" + i);
        }

        var running = new HashSet<string>
        {
            await started.Reader.ReadAsync(deadline.Token),
            await started.Reader.ReadAsync(deadline.Token)
        };
        await Assert.That(running.Count).IsEqualTo(2);
        var stopping = stream.Transport.StopConsumersAsync(deadline.Token);
        await Assert.That(stopping.IsCompleted).IsFalse();
        release.SetResult();
        await stopping;
        await Assert.That(handled.Reader.Count).IsEqualTo(2);

        await stream.Transport.StartConsumersAsync(deadline.Token);
        var order = new List<(string Stream, int Value)>();

        while (order.Count < 40)
        {
            order.Add(await handled.Reader.ReadAsync(deadline.Token));
        }

        await stream.Transport.StopConsumersAsync(deadline.Token);
        await Assert.That(handled.Reader.Count).IsEqualTo(0);
        // Every message ran exactly once and each partition kept its order.
        await Assert.That(order.Select(item => item.Value).Order().ToArray()).IsEquivalentTo(Enumerable.Range(0, 40).ToArray(), CollectionOrdering.Matching);

        foreach (var partition in order.GroupBy(item => item.Stream))
        {
            await Assert.That(partition.Select(item => item.Value)).IsInOrder();
        }
    }

    [Test]
    public async Task Failure_refuses_later_messages_keeps_the_stored_offset_and_restart_replays_the_failed_message()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        var fail = true;
        var received = Channel.CreateUnbounded<string>();
        stream.Consume((delivery, _) =>
        {
            received.Writer.TryWrite(Text(delivery));
            return fail && Text(delivery) == "1" ? throw new InvalidOperationException("handler failure") : new(Disposition.Complete);
        });
        await stream.Transport.StartAsync(deadline.Token);

        for (var i = 0; i < 5; i++)
        {
            await stream.SendAsync(i.ToString(), deadline.Token);
        }

        var error = await Assert.That(async () => await stream.Transport.Consumers[0].Completion.WaitAsync(deadline.Token)).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).IsEqualTo("handler failure");
        await stream.Transport.StopConsumersAsync(deadline.Token);
        await Assert.That(received.Reader.Count).IsEqualTo(2);
        await Assert.That(await stream.StoredOffsetAsync(Reference)).IsEqualTo(0UL);

        fail = false;
        await stream.Transport.StartConsumersAsync(deadline.Token);
        var order = new List<string>();

        while (order.Count < 6)
        {
            order.Add(await received.Reader.ReadAsync(deadline.Token));
        }

        await stream.Transport.StopConsumersAsync(deadline.Token);
        await Assert.That(order).IsEquivalentTo(new[] { "0", "1", "1", "2", "3", "4" }, CollectionOrdering.Matching);
    }

    [Test]
    public async Task Redelivery_request_stops_the_consumer_because_a_stream_cannot_settle_it()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        stream.Consume((_, _) => new(Disposition.Redeliver(TimeSpan.Zero)));
        await stream.Transport.StartAsync(deadline.Token);
        await stream.SendAsync("0", deadline.Token);
        await Assert.That(async () => await stream.Transport.Consumers[0].Completion.WaitAsync(deadline.Token)).Throws<InvalidOperationException>();
        await stream.Transport.StopConsumersAsync(deadline.Token);
        await Assert.That(await stream.StoredOffsetAsync(Reference)).IsNull();
    }

    [Test]
    public async Task Expired_stop_cancels_the_handler_and_leaves_its_message_for_the_next_run()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        var received = Channel.CreateUnbounded<string>();
        var block = true;
        stream.Consume(async (delivery, token) =>
        {
            received.Writer.TryWrite(Text(delivery));

            if (block)
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
            }

            return Disposition.Complete;
        });
        await stream.Transport.StartAsync(deadline.Token);
        await stream.SendAsync("0", deadline.Token);
        await received.Reader.ReadAsync(deadline.Token);
        using var expired = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        await Assert.That(async () => await stream.Transport.StopConsumersAsync(expired.Token)).Throws<OperationCanceledException>();
        await Assert.That(await stream.StoredOffsetAsync(Reference)).IsNull();

        block = false;
        await stream.Transport.StartConsumersAsync(deadline.Token);
        await Assert.That(await received.Reader.ReadAsync(deadline.Token)).IsEqualTo("0");
        await stream.Transport.StopConsumersAsync(deadline.Token);
        await Assert.That(await stream.StoredOffsetAsync(Reference)).IsEqualTo(0UL);
    }

    [Test]
    public async Task Restart_waits_for_a_handler_that_outlasts_an_expired_stop()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        var received = Channel.CreateUnbounded<string>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        stream.Consume(async (delivery, _) =>
        {
            received.Writer.TryWrite(Text(delivery));
            // Ignores cancellation, as a handler can.
            await release.Task;
            return Disposition.Complete;
        });

        try
        {
            await stream.Transport.StartAsync(deadline.Token);
            await stream.SendAsync("0", deadline.Token);
            await stream.SendAsync("1", deadline.Token);
            await Assert.That(await received.Reader.ReadAsync(deadline.Token)).IsEqualTo("0");
            using var expired = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
            await Assert.That(async () => await stream.Transport.StopConsumersAsync(expired.Token)).Throws<OperationCanceledException>();

            using var impatient = new CancellationTokenSource(TimeSpan.FromMilliseconds(500));
            await Assert.That(async () => await stream.Transport.StartConsumersAsync(impatient.Token)).Throws<OperationCanceledException>();
            await Assert.That(stream.Transport.Consumers[0].IsRunning).IsFalse();

            // A cancelled start must not forget the handler.
            var restarting = stream.Transport.StartConsumersAsync(deadline.Token);
            await Assert.That(restarting.IsCompleted).IsFalse();
            await Assert.That(received.Reader.Count).IsEqualTo(0);
            release.TrySetResult();
            await restarting;
            await Assert.That(await received.Reader.ReadAsync(deadline.Token)).IsEqualTo("0");
            await Assert.That(await received.Reader.ReadAsync(deadline.Token)).IsEqualTo("1");
            await stream.Transport.StopConsumersAsync(deadline.Token);
            await Assert.That(received.Reader.Count).IsEqualTo(0);
            await Assert.That(await stream.StoredOffsetAsync(Reference)).IsEqualTo(1UL);
        }
        finally
        {
            // Disposal waits for the handler, so a failed assertion must not leave it blocked.
            release.TrySetResult();
        }
    }

    [Test]
    public async Task Start_cancelled_during_native_creation_stops_the_new_consumer()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        using var starting = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token);
        var received = Channel.CreateUnbounded<string>();
        stream.Consume((delivery, _) =>
        {
            received.Writer.TryWrite(Text(delivery));
            return new(Disposition.Complete);
        }, options => options.ConfigureConsumer = config =>
        {
            config.StatusChanged += status =>
            {
                // The client reports Open before Create returns.
                if (status.To == ReliableEntityStatus.Open)
                {
                    starting.Cancel();
                }
            };
            return config;
        });
        await stream.Transport.InitializeAsync(deadline.Token);
        await Assert.That(async () => await stream.Transport.StartConsumersAsync(starting.Token)).Throws<OperationCanceledException>();
        var consumer = stream.Transport.Consumers[0];
        await Assert.That(consumer.IsRunning).IsFalse();
        await consumer.NativeClose.WaitAsync(deadline.Token);

        await stream.SendAsync("0", deadline.Token);
        await Assert.That(received.Reader.Count).IsEqualTo(0);
        await stream.Transport.StartConsumersAsync(deadline.Token);
        await Assert.That(await received.Reader.ReadAsync(deadline.Token)).IsEqualTo("0");
        await stream.Transport.StopConsumersAsync(deadline.Token);
        await Assert.That(received.Reader.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Cancelled_start_cancels_handlers_of_consumers_that_already_started()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        using var starting = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token);
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        // Ends the handler if the start never cancels it, so a regression fails instead of blocking disposal.
        using var fallback = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        stream.Consume(async (_, token) =>
        {
            running.TrySetResult();
            using var ended = CancellationTokenSource.CreateLinkedTokenSource(token, fallback.Token);
            await Task.Delay(Timeout.InfiniteTimeSpan, ended.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            cancelled.TrySetResult(token.IsCancellationRequested);

            return Disposition.Complete;
        });
        stream.Consume((_, _) => new(Disposition.Complete), options =>
        {
            options.Reference = "second";
            options.ConfigureConsumer = config =>
            {
                // The callback is synchronous, so it holds the second start until the first consumer's handler runs.
                running.Task.Wait(deadline.Token);
                starting.Cancel();
                return config;
            };
        });
        await stream.Transport.InitializeAsync(deadline.Token);
        await stream.SendAsync("0", deadline.Token);
        await Assert.That(async () => await stream.Transport.StartConsumersAsync(starting.Token).WaitAsync(deadline.Token)).Throws<OperationCanceledException>();
        await Assert.That(await cancelled.Task.WaitAsync(deadline.Token)).IsTrue();
        await Assert.That(stream.Transport.Consumers.Any(consumer => consumer.IsRunning)).IsFalse();
    }

    [Test]
    public async Task Completed_offsets_are_stored_while_the_consumer_runs()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        stream.Consume((_, _) => new(Disposition.Complete), options => options.CheckpointInterval = TimeSpan.FromMilliseconds(50));
        await stream.Transport.StartAsync(deadline.Token);
        await stream.SendAsync("0", deadline.Token);

        while (await stream.StoredOffsetAsync(Reference) is null)
        {
            await Task.Delay(20, deadline.Token);
        }

        await Assert.That(await stream.StoredOffsetAsync(Reference)).IsEqualTo(0UL);
    }

    [Test]
    public async Task Native_recovery_neither_repeats_nor_skips_the_message_in_the_handler()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        // Closing connections affects the whole server, so this test owns its broker.
        await using var broker = await TopologyTests.Broker.StartAsync(deadline.Token);
        var recovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token, broker);
        var received = Channel.CreateUnbounded<string>();
        var release = new TaskCompletionSource();
        stream.Consume(async (delivery, _) =>
        {
            received.Writer.TryWrite(Text(delivery));

            if (Text(delivery) == "1")
            {
                await release.Task;
            }

            return Disposition.Complete;
        }, options => options.ConfigureConsumer = config =>
        {
            config.StatusChanged += status =>
            {
                if (status is { From: ReliableEntityStatus.Initialization or ReliableEntityStatus.Reconnection, To: ReliableEntityStatus.Open } && received.Reader.Count >= 2)
                {
                    recovered.TrySetResult();
                }
            };
            return config;
        });
        await stream.Transport.StartAsync(deadline.Token);

        for (var i = 0; i < 4; i++)
        {
            await stream.SendAsync(i.ToString(), deadline.Token);
        }

        while (received.Reader.Count < 2)
        {
            await Task.Delay(10, deadline.Token);
        }

        await broker.CommandAsync(["rabbitmqctl", "close_all_connections", "--global", "--per-connection-delay", "0", "recovery test"], deadline.Token);
        await recovered.Task.WaitAsync(deadline.Token);
        release.SetResult();
        var order = new List<string>();

        while (order.Count < 4)
        {
            order.Add(await received.Reader.ReadAsync(deadline.Token));
        }

        await stream.Transport.StopConsumersAsync(deadline.Token);
        await Assert.That(order).IsEquivalentTo(new[] { "0", "1", "2", "3" }, CollectionOrdering.Matching);
        await Assert.That(received.Reader.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments(0, 2, "one message at a time")]
    [Arguments(3, 2, "Set Concurrency(3)")]
    public async Task Concurrency_that_the_native_client_cannot_honour_fails_start(int partitions, int concurrency, string expected)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions, deadline.Token);
        stream.Consume((_, _) => new(Disposition.Complete), concurrency: concurrency);
        var error = await Assert.That(async () => await stream.Transport.StartAsync(deadline.Token)).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains(expected);
    }

    [Test]
    [Arguments(0, "MessageHandler")]
    [Arguments(1, "SubscriptionListener")]
    [Arguments(2, "IsSingleActiveConsumer")]
    [Arguments(3, "ConsumerCredits")]
    [Arguments(4, "keep the supplied stream")]
    [Arguments(5, "return a configuration")]
    [Arguments(6, "OffsetTypeLast")]
    public async Task Native_configuration_that_would_break_delivery_fails_start(int scenario, string expected)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        stream.Consume((_, _) => new(Disposition.Complete), options => options.ConfigureConsumer = config =>
        {
            switch (scenario)
            {
                case 0:
                    config.MessageHandler = (_, _, _, _) => Task.CompletedTask;
                    break;
                case 1:
                    config.SubscriptionListener = _ => Task.CompletedTask;
                    break;
                case 2:
                    config.IsSingleActiveConsumer = true;
                    break;
                case 3:
                    config.FlowControl = new()
                    {
                        Strategy = ConsumerFlowStrategy.ConsumerCredits
                    };
                    break;
                case 4:
                    return new ConsumerConfig(config.StreamSystem, "another");
                case 6:
                    config.OffsetSpec = new OffsetTypeLast();
                    break;
                default:
                    return null!;
            }

            return config;
        });
        var error = await Assert.That(async () => await stream.Transport.StartAsync(deadline.Token)).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains(expected);
    }

    [Test]
    public async Task Native_offset_specification_applies_to_a_reference_without_a_stored_offset()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        var received = Channel.CreateUnbounded<string>();
        stream.Consume((delivery, _) =>
        {
            received.Writer.TryWrite(Text(delivery));
            return new(Disposition.Complete);
        }, options => options.ConfigureConsumer = config =>
        {
            config.OffsetSpec = new OffsetTypeOffset(2);
            return config;
        });
        await stream.Transport.InitializeAsync(deadline.Token);

        for (var i = 0; i < 4; i++)
        {
            await stream.SendAsync(i.ToString(), deadline.Token);
        }

        await stream.Transport.StartConsumersAsync(deadline.Token);
        await Assert.That(await received.Reader.ReadAsync(deadline.Token)).IsEqualTo("2");
        await Assert.That(await received.Reader.ReadAsync(deadline.Token)).IsEqualTo("3");
        await stream.Transport.StopConsumersAsync(deadline.Token);
    }

    [Test]
    public async Task Compressed_native_batches_are_delivered_once_in_order()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        var received = Channel.CreateUnbounded<string>();
        stream.Consume((delivery, _) =>
        {
            received.Writer.TryWrite(Text(delivery));
            return new(Disposition.Complete);
        });
        await using var system = await StreamSystem.Create(stream.Broker.Configuration());
        var producer = await Producer.Create(new(system, stream.Name));

        for (var batch = 0; batch < 2; batch++)
        {
            await producer.Send(Enumerable.Range(batch * 10, 10).Select(i => new Message(System.Text.Encoding.UTF8.GetBytes(i.ToString()))).ToList(), CompressionType.Gzip);
        }

        await stream.Transport.StartAsync(deadline.Token);
        var order = new List<string>();

        while (order.Count < 20)
        {
            order.Add(await received.Reader.ReadAsync(deadline.Token));
        }

        await producer.Close();
        await stream.Transport.StopConsumersAsync(deadline.Token);
        await Assert.That(order).IsEquivalentTo(Enumerable.Range(0, 20).Select(i => i.ToString()).ToArray(), CollectionOrdering.Matching);
        await Assert.That(received.Reader.Count).IsEqualTo(0);
        await Assert.That(await stream.StoredOffsetAsync(Reference)).IsEqualTo(19UL);
    }

    [Test]
    public async Task Deleted_stream_stops_the_consumer_with_an_error()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions: 0, deadline.Token);
        stream.Consume((_, _) => new(Disposition.Complete));
        await stream.Transport.StartAsync(deadline.Token);
        await using var system = await StreamSystem.Create(stream.Broker.Configuration());
        await system.DeleteStream(stream.Name);
        var error = await Assert.That(async () => await stream.Transport.Consumers[0].Completion.WaitAsync(deadline.Token)).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains(stream.Name).And.Contains("closed");
    }

    private static string Text(RabbitMqStreamDelivery delivery)
    {
        return System.Text.Encoding.UTF8.GetString(delivery.Message.Data.Contents.ToArray());
    }
}

/// <summary>One isolated stream or super stream with a started-on-demand adapter.</summary>
internal sealed class TestStream : IAsyncDisposable
{
    private readonly ServiceProvider _provider;
    private readonly int _partitions;

    internal string Name
    {
        get;
    } = TestContext.Current!.Isolation.GetIsolatedName("stream_" + Guid.NewGuid().ToString("N")[..8]);

    internal TopologyTests.Broker Broker
    {
        get;
    }

    internal RabbitMqStreamsTransport Transport
    {
        get;
    }

    private TestStream(TopologyTests.Broker broker, int partitions, Action<RabbitMqStreamsOptions>? configure)
    {
        Broker = broker;
        _partitions = partitions;
        var services = new ServiceCollection();
        services.AddLogging(builder => builder.AddSimpleConsole().SetMinimumLevel(LogLevel.Debug));
        services.AddRelayer(builder => builder.RabbitMQStreams("streams", transport =>
        {
            transport.Options.Configure(options =>
            {
                options.Configuration = broker.Configuration();

                if (partitions == 0)
                {
                    options.Streams.Add(new(Name)
                    {
                        Configuration = new(Name)
                    });
                }
                else
                {
                    options.SuperStreams.Add(new(Name)
                    {
                        Configuration = new PartitionsSuperStreamSpec(Name, partitions)
                    });
                }

                configure?.Invoke(options);
            });
            transport.Send<ConfigurationTests.Sample>(Name);
        }));
        _provider = services.BuildServiceProvider();
        Transport = (RabbitMqStreamsTransport)_provider.GetRequiredService<ITransport>();
    }

    internal static async Task<TestStream> CreateAsync(int partitions, CancellationToken token, TopologyTests.Broker? broker = null,
        Action<RabbitMqStreamsOptions>? configure = null)
    {
        var stream = new TestStream(broker ?? await RabbitMqStreamsTestBroker.Current.WaitAsync(token), partitions, configure);
        await Assert.That((await stream.Transport.ApplyTopologyAsync(TopologyMode.Provision, token)).Differences.Count).IsEqualTo(0);
        return stream;
    }

    internal void Consume(Func<RabbitMqStreamDelivery, CancellationToken, ValueTask<Disposition>> receive,
        Action<RabbitMqStreamsConsumerOptions>? configure = null, int? concurrency = null)
    {
        var options = new RabbitMqStreamsConsumerOptions
        {
            Reference = "worker"
        };
        configure?.Invoke(options);
        var declaration = new ConsumerDefinition<RabbitMqStreamsConsumerOptions>(Name, options, [], concurrency ?? Math.Max(1, _partitions), 1, TimeSpan.Zero);
        Transport.Consumers.Add(Transport.CreateConsumer(declaration, receive, logging: _provider.GetRequiredService<ILoggerFactory>()));
    }

    internal ValueTask SendAsync(string body, CancellationToken token, string? key = null)
    {
        return Transport.SendAsync(new(Name, System.Text.Encoding.UTF8.GetBytes(body), orderingKey: key is null ? null : new WireString(key)), token);
    }

    internal async Task<ulong?> StoredOffsetAsync(string reference)
    {
        await using var system = await StreamSystem.Create(Broker.Configuration());
        return await system.TryQueryOffset(reference, Name);
    }

    public ValueTask DisposeAsync()
    {
        return _provider.DisposeAsync();
    }
}
