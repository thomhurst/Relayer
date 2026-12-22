using System.Text;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Relayer.RabbitMQ;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Tests;

public class RabbitMqBatchHandlerTests
{
    // Longer than any test, so only a full batch or a stop ends the collection.
    private static readonly TimeSpan s_untilFull = TimeSpan.FromHours(1);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Full_batch_and_partial_batch_are_handled_in_queue_order(bool quorum)
    {
        await using var fixture = await Fixture.CreateAsync(quorum);
        await fixture.PublishAsync(1, 2, 3, 4, 5);
        using var host = await fixture.StartAsync(consumer => consumer.Batch(3, TimeSpan.FromMilliseconds(200)), prefetch: 3);

        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2, 3 }, CollectionOrdering.Matching);
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 4, 5 }, CollectionOrdering.Matching);

        await host.StopAsync(fixture.Token);
        await fixture.AssertQueuesAsync(source: 0, deadLetters: 0);
    }

    [Test]
    public async Task Zero_wait_handles_the_messages_that_are_ready()
    {
        await using var fixture = await Fixture.CreateAsync();
        using var host = await fixture.StartAsync(consumer => consumer.Batch(10, TimeSpan.Zero), prefetch: 10);

        await fixture.PublishAsync(1);
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1 });

        await host.StopAsync(fixture.Token);
        await fixture.AssertQueuesAsync(source: 0, deadLetters: 0);
    }

    [Test]
    public async Task Concurrent_batches_each_hold_consecutive_messages()
    {
        await using var fixture = await Fixture.CreateAsync();
        var bothRunning = new Barrier(2);
        fixture.Handle = (_, _) => new(Task.Run(() => bothRunning.SignalAndWait(fixture.Token)));
        await fixture.PublishAsync(1, 2, 3, 4);
        using var host = await fixture.StartAsync(consumer => consumer.Concurrency(2).Batch(2, s_untilFull), prefetch: 4);

        var batches = new[] { await fixture.NextAsync(), await fixture.NextAsync() }.OrderBy(static batch => batch[0]).ToArray();
        await Assert.That(batches[0]).IsEquivalentTo(new[] { 1, 2 }, CollectionOrdering.Matching);
        await Assert.That(batches[1]).IsEquivalentTo(new[] { 3, 4 }, CollectionOrdering.Matching);

        await host.StopAsync(fixture.Token);
        await fixture.AssertQueuesAsync(source: 0, deadLetters: 0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failed_item_is_retried_then_dead_lettered_without_failing_the_rest(bool quorum)
    {
        await using var fixture = await Fixture.CreateAsync(quorum);
        fixture.Handle = static (batch, _) =>
        {
            foreach (var item in batch)
            {
                if (item.Message.Value == 2)
                {
                    item.Fail(new TimeoutException("dependency unavailable"));
                }
            }

            return default;
        };
        using var host = await fixture.StartAsync(consumer => consumer.Batch(3, s_untilFull).Failures(new() { RetryDelays = [TimeSpan.Zero] }), prefetch: 3);
        using var metrics = new TelemetryTests.Capture(host.Services.GetRequiredService<RelayerInstrumentation>());
        await fixture.PublishAsync(1, 2, 3);

        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2, 3 }, CollectionOrdering.Matching);
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 2 });

        await host.StopAsync(fixture.Token);
        await fixture.AssertQueuesAsync(source: 0, deadLetters: 1);
        var dead = (await fixture.Channel.BasicGetAsync("orders.dead-letter", true, fixture.Token))!;
        await Assert.That(Encoding.UTF8.GetString(dead.Body.Span)).IsEqualTo("{\"Value\":2}");
        await Assert.That(Encoding.UTF8.GetString((byte[])dead.BasicProperties.Headers![FailureHeaders.Attempts]!)).IsEqualTo("2");
        await Assert.That(metrics.Total("relayer.dead_lettered")).IsEqualTo(1);
        await Assert.That(metrics.Total("messaging.client.consumed.messages")).IsEqualTo(3);
        await Assert.That(metrics.Total("relayer.retries")).IsEqualTo(1);
        await Assert.That(metrics.Values.Count(static value => value.Name == "messaging.process.duration")).IsEqualTo(1);
    }

    [Test]
    public async Task Failure_after_a_manual_acknowledgement_returns_only_the_other_messages()
    {
        await using var fixture = await Fixture.CreateAsync();
        var first = true;
        fixture.Handle = async (batch, token) =>
        {
            if (!first)
            {
                return;
            }

            first = false;
            var native = batch.Items[0].Context.Features.GetRequired<NativeMessage<RabbitMqDelivery>>();
            await native.Message.Channel.BasicAckAsync(native.Message.Message.DeliveryTag, false, token);
            native.Disposition = Disposition.SettledByHandler;
            throw new InvalidOperationException("Failure after a native acknowledgement.");
        };
        await fixture.PublishAsync(1, 2);
        using var host = await fixture.StartAsync(consumer => consumer.Batch(2, s_untilFull), prefetch: 2);
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2 }, CollectionOrdering.Matching);

        // A second settlement of message 1 would make the broker close the channel.
        await fixture.PublishAsync(3);
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 2, 3 });

        await host.StopAsync(fixture.Token);
        await Assert.That(fixture.Consumer(host).Completion.IsFaulted).IsFalse();
        await fixture.AssertQueuesAsync(source: 0, deadLetters: 0);
    }

    [Test]
    public async Task Failed_dead_letter_copy_returns_the_batch_and_keeps_the_consumer_running()
    {
        using var logs = new LogCapture();
        await using var fixture = await Fixture.CreateAsync(declareDeadLetter: false);
        fixture.Handle = static (batch, _) =>
        {
            batch.Items[0].Fail(new InvalidOperationException("poison"));
            return default;
        };
        await fixture.PublishAsync(1, 2);
        using var host = await fixture.StartAsync(consumer => consumer.Batch(2, s_untilFull).Failures(new() { RetryDelays = [] }), prefetch: 2, logs: logs);

        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2 }, CollectionOrdering.Matching);
        var entry = await logs.NextAsync("ProcessingFailed", fixture.Token);
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Exception).IsTypeOf<PublishReturnException>();
        await Assert.That(entry.Message).IsEqualTo("RabbitMQ processing failed for orders.");
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2 });
        await fixture.DeclareDeadLetterAsync();

        while ((await fixture.Channel.QueueDeclarePassiveAsync("orders.dead-letter", fixture.Token)).MessageCount == 0)
        {
            await Task.Delay(10, fixture.Token);
        }

        await host.StopAsync(fixture.Token);
        await Assert.That(fixture.Consumer(host).Completion.IsFaulted).IsFalse();
        await fixture.AssertQueuesAsync(source: 0, deadLetters: 1);
    }

    [Test]
    public async Task Connection_loss_while_a_batch_fills_drops_the_undeliverable_copies()
    {
        await using var fixture = await Fixture.CreateAsync();
        using var host = await fixture.StartAsync(consumer => consumer.Batch(3, s_untilFull), prefetch: 3, recoveryInterval: TimeSpan.FromMilliseconds(100));
        await fixture.PublishAsync(1, 2);
        await fixture.WaitForSourceAsync(ready: 0, consumers: 1);

        await fixture.CloseHostConnectionAsync(host);
        await fixture.WaitForSourceAsync(ready: 0, consumers: 1);
        await fixture.PublishAsync(3, 4, 5);
        var handled = new List<int>();

        // The copies from the lost connection still take up room in the batch that was filling.
        while (handled.Count < 4)
        {
            handled.AddRange(await fixture.NextAsync());
        }

        await host.StopAsync(fixture.Token);
        await Assert.That(handled).IsEquivalentTo(handled.Distinct());
        await Assert.That(fixture.Consumer(host).Completion.IsFaulted).IsFalse();
        await fixture.AssertQueuesAsync(source: (uint)(5 - handled.Count), deadLetters: 0);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task Connection_loss_while_a_batch_runs_delivers_it_again_and_keeps_the_consumer(bool finishBeforeRecovery, bool quorum)
    {
        await using var fixture = await Fixture.CreateAsync(quorum);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Handle = (_, _) => new(finish.Task);
        // A long interval leaves time to acknowledge on the closed channel.
        using var host = await fixture.StartAsync(consumer => consumer.Batch(2, s_untilFull), prefetch: 2,
            recoveryInterval: finishBeforeRecovery ? TimeSpan.FromSeconds(3) : TimeSpan.FromMilliseconds(100));
        await fixture.PublishAsync(1, 2);
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2 }, CollectionOrdering.Matching);

        await fixture.CloseHostConnectionAsync(host);

        if (!finishBeforeRecovery)
        {
            await fixture.WaitForSourceAsync(ready: 0, consumers: 1);
        }

        finish.SetResult();
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2 });

        await host.StopAsync(fixture.Token);
        await Assert.That(fixture.Consumer(host).Completion.IsFaulted).IsFalse();
        await fixture.AssertQueuesAsync(source: 0, deadLetters: 0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Channel_closed_by_the_broker_fails_the_consumer_while_a_batch_still_runs(bool partialBatch)
    {
        await using var fixture = await Fixture.CreateAsync();
        var running = new TaskCompletionSource<IChannel>(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Handle = async (batch, _) =>
        {
            running.TrySetResult(batch.Items[0].Context.RabbitMQ().Channel);
            await finish.Task;
        };
        // The second worker waits for a first message, or holds message 3 and waits for another.
        using var host = await fixture.StartAsync(consumer => consumer.Concurrency(2).Batch(2, s_untilFull), prefetch: 8);
        int[] values = partialBatch ? [1, 2, 3] : [1, 2];
        await fixture.PublishAsync(values);
        var channel = await running.Task.WaitAsync(fixture.Token);
        await fixture.WaitForSourceAsync(ready: 0, consumers: 1);

        try
        {
            // The broker closes the channel, but not the connection, for a delivery tag that it never sent.
            await channel.BasicAckAsync(ulong.MaxValue, false, fixture.Token);
            await fixture.WaitForSourceAsync(ready: (uint)values.Length, consumers: 0);

            // Neither worker can report the failure: one batch is still running and the other never fills.
            await RabbitMqChannelClosedTests.AssertChannelFailureAsync(fixture.Consumer(host), "unknown delivery tag", fixture.Token);
        }
        finally
        {
            finish.SetResult();
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Stop_finishes_the_running_batch_and_returns_messages_that_no_handler_received(bool quorum)
    {
        await using var fixture = await Fixture.CreateAsync(quorum);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Handle = (_, _) => new(finish.Task);
        // The second worker collects message 3 and waits for another.
        using var host = await fixture.StartAsync(consumer => consumer.Concurrency(2).Batch(2, s_untilFull), prefetch: 8);
        await fixture.PublishAsync(1, 2, 3);
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2 }, CollectionOrdering.Matching);
        await fixture.WaitForSourceAsync(ready: 0, consumers: 1);

        var stop = host.StopAsync(fixture.Token);

        // A quorum queue counts a cancelled consumer until its messages are settled.
        if (!quorum)
        {
            await fixture.WaitForSourceAsync(ready: 0, consumers: 0);
        }

        await Assert.That(stop.IsCompleted).IsFalse();
        finish.SetResult();
        await stop;

        await Assert.That(fixture.Batches.TryRead(out _)).IsFalse();
        await fixture.AssertQueuesAsync(source: 1, deadLetters: 0);
        await Assert.That(Encoding.UTF8.GetString((await fixture.Channel.BasicGetAsync("orders", true, fixture.Token))!.Body.Span)).IsEqualTo("{\"Value\":3}");
    }

    [Test]
    public async Task Stop_deadline_cancels_the_running_batch_and_the_broker_returns_it()
    {
        await using var fixture = await Fixture.CreateAsync();
        fixture.Handle = static (_, token) => new(Task.Delay(Timeout.InfiniteTimeSpan, token));
        using var host = await fixture.StartAsync(consumer => consumer.Batch(2, s_untilFull), prefetch: 3);
        await fixture.PublishAsync(1, 2, 3);
        await fixture.NextAsync();

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(fixture.Token);
        deadline.CancelAfter(TimeSpan.FromMilliseconds(200));
        await Assert.That(async () => await host.StopAsync(deadline.Token)).Throws<OperationCanceledException>();

        await fixture.WaitForSourceAsync(ready: 3, consumers: 0);
    }

    [Test]
    public async Task Consumer_restarts_through_its_control_and_receives_returned_messages()
    {
        await using var fixture = await Fixture.CreateAsync();
        using var host = await fixture.StartAsync(consumer => consumer.Batch(2, s_untilFull), prefetch: 2);
        await fixture.PublishAsync(1);
        await fixture.WaitForSourceAsync(ready: 0, consumers: 1);

        var control = host.Services.GetRequiredKeyedService<IConsumerControl>("rabbit");
        await control.StopAsync(fixture.Token);
        await fixture.WaitForSourceAsync(ready: 1, consumers: 0);
        await control.StartAsync(fixture.Token);
        await fixture.PublishAsync(2);

        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2 });
        await host.StopAsync(fixture.Token);
        await fixture.AssertQueuesAsync(source: 0, deadLetters: 0);
    }

    internal sealed class Fixture : IAsyncDisposable
    {
        private readonly CancellationTokenSource _timeout = new(TimeSpan.FromMinutes(2));
        private readonly RabbitMqBatchControl _control = new();
        private readonly RabbitMqTopologyTests.Broker _broker;
        private readonly IConnection _connection;

        private Fixture(RabbitMqTopologyTests.Broker broker, IConnection connection, IChannel channel)
        {
            _broker = broker;
            _connection = connection;
            Channel = channel;
        }

        internal IChannel Channel
        {
            get;
        }

        internal CancellationToken Token => _timeout.Token;

        private string HostUser => "batch-" + _broker.VirtualHost;

        internal ChannelReader<int[]> Batches => _control.Batches.Reader;

        internal Func<Batch<RabbitMqBatchPayload>, CancellationToken, ValueTask>? Handle
        {
            set
            {
                _control.Handle = value;
            }
        }

        internal static async Task<Fixture> CreateAsync(bool quorum = false, bool declareDeadLetter = true)
        {
            using var startup = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            var broker = await RabbitMqTopologyTests.Broker.StartAsync(startup.Token);
            var connection = await broker.Factory().CreateConnectionAsync("test", startup.Token);
            var channel = await connection.CreateChannelAsync(new(true, true), startup.Token);
            var fixture = new Fixture(broker, connection, channel);
            await channel.QueueDeclareAsync("orders", true, false, false,
                quorum ? new Dictionary<string, object?> { ["x-queue-type"] = "quorum" } : null, cancellationToken: startup.Token);

            if (declareDeadLetter)
            {
                await fixture.DeclareDeadLetterAsync();
            }

            return fixture;
        }

        internal Task DeclareDeadLetterAsync()
        {
            return Channel.QueueDeclareAsync("orders.dead-letter", true, false, false, cancellationToken: Token);
        }

        internal async Task<IHost> StartAsync(Action<ConsumerBuilder<RabbitMqConsumerOptions>> configure, ushort prefetch, TimeSpan? recoveryInterval = null,
            TimeProvider? clock = null, ILoggerProvider? logs = null)
        {
            var factory = _broker.Factory();

            if (recoveryInterval is { } interval)
            {
                // Its own user lets the test close only the host's connection.
                await _broker.CommandAsync(["rabbitmqctl", "add_user", HostUser, HostUser], Token);
                await _broker.CommandAsync(["rabbitmqctl", "set_permissions", "-p", _broker.VirtualHost, HostUser, ".*", ".*", ".*"], Token);
                factory.UserName = HostUser;
                factory.Password = HostUser;
                factory.NetworkRecoveryInterval = interval;
            }

            var host = new HostBuilder().ConfigureServices(services =>
            {
                services.AddSingleton(_control);

                if (clock is not null)
                {
                    services.AddSingleton(clock);
                }

                if (logs is not null)
                {
                    services.AddLogging(logging => logging.AddProvider(logs));
                }

                services.AddRelayer(builder =>
                {
                    builder.Infrastructure().MessageTypes.Add<RabbitMqBatchPayload>("rabbit.batch");
                    builder.UseJsonSerializer(RabbitMqBatchJson.Default);
                    builder.RabbitMQ("rabbit", rabbit =>
                    {
                        rabbit.TopologyMode = TopologyMode.None;
                        rabbit.Options.Configure(options => options.ConnectionFactory = factory);
                        rabbit.Consume("orders", consumer =>
                        {
                            consumer.Options.PrefetchCount = prefetch;
                            configure(consumer);
                            consumer.Handler<RabbitMqBatchHandler>();
                        });
                    });
                });
            }).Build();
            await host.StartAsync(Token);
            return host;
        }

        internal RabbitMqConsumer Consumer(IHost host)
        {
            return ((RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>()).Consumers.Single();
        }

        internal async Task PublishAsync(params int[] values)
        {
            foreach (var value in values)
            {
                var properties = new BasicProperties
                {
                    Persistent = true,
                    ContentType = "application/json",
                    Headers = new Dictionary<string, object?>
                    {
                        ["cloudEvents:id"] = "batch-" + value,
                        ["cloudEvents:type"] = "rabbit.batch;v=1",
                    },
                };
                await Channel.BasicPublishAsync("", "orders", true, properties, Encoding.UTF8.GetBytes($"{{\"Value\":{value}}}"), Token);
            }
        }

        internal Task<int[]> NextAsync()
        {
            return Batches.ReadAsync(Token).AsTask();
        }

        internal async Task CloseHostConnectionAsync(IHost host)
        {
            var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var connection = ((RabbitMqNativeTransport)host.Services.GetRequiredService<ITransport>()).Connection;
            connection.ConnectionShutdownAsync += (_, _) =>
            {
                lost.TrySetResult();
                return Task.CompletedTask;
            };
            await _broker.CommandAsync(["rabbitmqctl", "close_all_user_connections", HostUser, "test"], Token);
            await lost.Task.WaitAsync(Token);
        }

        internal async Task WaitForSourceAsync(uint ready, uint consumers)
        {
            while (await Channel.QueueDeclarePassiveAsync("orders", Token) is var queue && (queue.MessageCount != ready || queue.ConsumerCount != consumers))
            {
                await Task.Delay(10, Token);
            }
        }

        internal async Task AssertQueuesAsync(uint source, uint deadLetters)
        {
            await WaitForSourceAsync(source, consumers: 0);
            await Assert.That((await Channel.QueueDeclarePassiveAsync("orders.dead-letter", Token)).MessageCount).IsEqualTo(deadLetters);
        }

        public async ValueTask DisposeAsync()
        {
            await _connection.DisposeAsync();
            await _broker.DisposeAsync();
            _timeout.Dispose();
        }
    }
}

public sealed class RabbitMqBatchControl
{
    public Channel<int[]> Batches
    {
        get;
    } = Channel.CreateUnbounded<int[]>();

    public Func<Batch<RabbitMqBatchPayload>, CancellationToken, ValueTask>? Handle
    {
        get; set;
    }
}

[Message("rabbit.batch")]
public sealed record RabbitMqBatchPayload(int Value);

public sealed class RabbitMqBatchHandler(RabbitMqBatchControl control) : IBatchHandler<RabbitMqBatchPayload>
{
    public async ValueTask<BatchResult> HandleAsync(Batch<RabbitMqBatchPayload> batch, CancellationToken cancellationToken)
    {
        control.Batches.Writer.TryWrite(batch.Items.Select(static item => item.Message.Value).ToArray());

        if (control.Handle is { } handle)
        {
            await handle(batch, cancellationToken);
        }

        return BatchResult.Success;
    }
}

[JsonSerializable(typeof(RabbitMqBatchPayload))]
internal sealed partial class RabbitMqBatchJson : JsonSerializerContext;
