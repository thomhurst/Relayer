using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Relayer.AzureServiceBus;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Tests;

public class ServiceBusBatchHandlerTests
{
    // Longer than any test, so only a full batch or a stop ends the collection.
    private static readonly TimeSpan s_untilFull = TimeSpan.FromMinutes(4);

    [Test]
    public async Task Callbacks_stay_open_until_every_message_settles_and_completions_run_together()
    {
        await using var fixture = new Fixture(consumer => consumer.Batch(3, s_untilFull), calls: 3);
        await fixture.StartAsync();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // The third message completes the batch, so the first one must hold its completion before that.
        var messages = fixture.Emit([1, 2, 3], receiver => receiver.Settling = receiver.Value == 1 ? release.Task : Task.CompletedTask);

        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2, 3 }, CollectionOrdering.Matching);

        // The first completion is still waiting for the broker.
        await messages[1].Receiver.Operation.WaitAsync(fixture.Token);
        await messages[2].Receiver.Operation.WaitAsync(fixture.Token);
        await Assert.That(messages.Any(static message => message.Callback.IsCompleted)).IsFalse();

        release.SetResult();
        await fixture.AssertSettledAsync(messages, "complete", "complete", "complete");
    }

    [Test]
    public async Task Failed_completion_fails_only_the_callback_of_that_message()
    {
        await using var fixture = new Fixture(consumer => consumer.Batch(3, s_untilFull), calls: 3);
        await fixture.StartAsync();
        var failure = new ServiceBusException("lock lost", ServiceBusFailureReason.MessageLockLost);
        var messages = fixture.Emit([1, 2, 3], receiver => receiver.Settling = receiver.Value == 1 ? Task.FromException(failure) : Task.CompletedTask);

        await Assert.That(async () => await messages[0].Callback.WaitAsync(fixture.Token)).Throws<ServiceBusException>();
        await messages[1].Callback.WaitAsync(fixture.Token);
        await messages[2].Callback.WaitAsync(fixture.Token);

        // The worker continues with the next batch.
        await fixture.AssertSettledAsync(fixture.Emit(4, 5, 6), "complete", "complete", "complete");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Unsupported_amqp_body_dead_letters_only_its_own_message(bool sequence)
    {
        await using var fixture = new Fixture(consumer => consumer.Batch(3, s_untilFull), calls: 3);
        await fixture.StartAsync();
        using var metrics = new TelemetryTests.Capture(fixture.Provider.GetRequiredService<RelayerInstrumentation>());
        var messages = fixture.Emit([1, 2, 3], static _ =>
        {
        }, message =>
        {
            if (message.MessageId == "2")
            {
                message.GetRawAmqpMessage().Body = sequence ? AmqpMessageBody.FromSequence(new[] { new object[] { 42 } }) : AmqpMessageBody.FromValue("{\"Value\":2}");
            }
        });

        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 3 }, CollectionOrdering.Matching);
        await fixture.AssertSettledAsync(messages, "complete", "dead_letter", "complete");
        await Assert.That(metrics.Values.Count(static value => value.Name == "relayer.dead_lettered")).IsEqualTo(1);
        await Assert.That(metrics.Total("messaging.client.consumed.messages")).IsEqualTo(3);
        await Assert.That(metrics.Total("relayer.retries")).IsEqualTo(0);
        await Assert.That(metrics.Values.Count(static value => value.Name == "messaging.process.duration")).IsEqualTo(1);
    }

    [Test]
    public async Task Manual_completion_is_traced_and_survives_a_later_handler_failure()
    {
        await using var fixture = new Fixture(consumer => consumer.Batch(2, s_untilFull), calls: 2);
        var tracing = fixture.Provider.GetRequiredService<MessageTracing>();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        fixture.Handle = static async (batch, _) =>
        {
            await batch.Items[0].Context.ServiceBus().CompleteAsync();
            throw new InvalidOperationException("Failure after a native completion.");
        };
        await fixture.StartAsync();
        var messages = fixture.Emit(1, 2);

        // The native processor abandons a message whose callback fails.
        await Assert.That(async () => await messages[1].Callback.WaitAsync(fixture.Token)).Throws<InvalidOperationException>();
        await messages[0].Callback.WaitAsync(fixture.Token);
        await Assert.That(messages[0].Receiver.Operations.ToArray()).IsEquivalentTo(new[] { "complete" });
        await Assert.That(messages[1].Receiver.Operations.Count).IsEqualTo(0);
        await Assert.That(spans.Count(static span => Equals(span.GetTagItem("messaging.operation.type"), "settle"))).IsEqualTo(1);
    }

    [Test]
    public async Task Settle_spans_are_children_of_the_batch_span()
    {
        await using var fixture = new Fixture(consumer => consumer.Batch(2, s_untilFull), calls: 2);
        var tracing = fixture.Provider.GetRequiredService<MessageTracing>();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        await fixture.StartAsync();
        await fixture.AssertSettledAsync(fixture.Emit(1, 2), "complete", "complete");

        var process = spans.Single(static span => Equals(span.GetTagItem("messaging.operation.type"), "process"));
        var settlements = spans.Where(static span => Equals(span.GetTagItem("messaging.operation.type"), "settle")).ToArray();
        await Assert.That(settlements.Length).IsEqualTo(2);
        await Assert.That(settlements.All(span => span.ParentSpanId == process.SpanId)).IsTrue();
    }

    [Test]
    public async Task Stop_abandons_waiting_messages_at_once_and_finishes_the_running_batch()
    {
        await using var fixture = new Fixture(consumer => consumer.Concurrency(2).Batch(2, s_untilFull), calls: 4);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Handle = (_, _) => new(finish.Task);
        await fixture.StartAsync();
        var running = fixture.Emit(1, 2);
        await fixture.NextAsync();
        var waiting = fixture.Emit(3);
        fixture.Processor.Drain = Task.WhenAll([.. running.Select(static message => message.Callback), waiting[0].Callback]);

        var stop = fixture.StopAsync();
        await fixture.AssertSettledAsync(waiting, "abandon");
        // The native processor can still deliver a message that it had received before the stop.
        await fixture.AssertSettledAsync(fixture.Emit(4), "abandon");
        await Assert.That(stop.IsCompleted).IsFalse();

        finish.SetResult();
        await stop.WaitAsync(fixture.Token);
        await fixture.AssertSettledAsync(running, "complete", "complete");
        await Assert.That(fixture.Batches.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Stop_deadline_cancels_the_running_batch_without_settling_it()
    {
        await using var fixture = new Fixture(consumer => consumer.Batch(2, s_untilFull), calls: 2);
        fixture.Handle = static (_, token) => new(Task.Delay(Timeout.InfiniteTimeSpan, token));
        await fixture.StartAsync();
        var running = fixture.Emit(1, 2);
        await fixture.NextAsync();
        // The native stop waits for the callbacks and ignores cancelled ones.
        fixture.Processor.Drain = Task.WhenAll(running.Select(static message => message.Callback))
            .ContinueWith(static _ =>
            {
            }, TaskScheduler.Default);
        using var deadline = new CancellationTokenSource();

        var stop = fixture.StopAsync(deadline.Token);
        deadline.Cancel();

        await Assert.That(async () => await stop).Throws<OperationCanceledException>();

        foreach (var message in running)
        {
            await Assert.That(async () => await message.Callback.WaitAsync(fixture.Token)).Throws<OperationCanceledException>();
            await Assert.That(message.Receiver.Operations.Count).IsEqualTo(0);
        }
    }

    [Test]
    public async Task Consumer_receives_batches_again_after_a_restart()
    {
        await using var fixture = new Fixture(consumer => consumer.Batch(2, s_untilFull), calls: 2);
        await fixture.StartAsync();
        var control = fixture.Provider.GetRequiredKeyedService<IConsumerControl>("bus");
        await control.StopAsync(fixture.Token);
        await control.StartAsync(fixture.Token);

        await fixture.AssertSettledAsync(fixture.Emit(1, 2), "complete", "complete");
    }

    [Test]
    public async Task Liveness_reports_a_running_batch()
    {
        await using var fixture = new Fixture(consumer => consumer.Batch(2, s_untilFull), calls: 2);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Handle = (_, _) => new(finish.Task);
        fixture.Provider.GetRequiredKeyedService<ServiceBusSendTransport>("bus").EnableHealthTracking();
        await fixture.StartAsync();
        var consumer = fixture.Provider.GetRequiredKeyedService<ServiceBusSendTransport>("bus").Consumers.Single();
        await Assert.That(consumer.GetHealthState()!.Value.IsIdle).IsTrue();

        var messages = fixture.Emit(1, 2);
        await fixture.NextAsync();
        await Assert.That(consumer.GetHealthState()!.Value.IsIdle).IsFalse();

        finish.SetResult();
        await fixture.AssertSettledAsync(messages, "complete", "complete");
        await Assert.That(consumer.GetHealthState()!.Value.IsIdle).IsTrue();
    }

    [Test]
    [Arguments("calls", "set ProcessorOptions.MaxConcurrentCalls to 6")]
    [Arguments("sessions", "do not support sessions")]
    [Arguments("wait", "shorter than ProcessorOptions.MaxAutoLockRenewalDuration")]
    [Arguments("size", "is a batch handler. Add Batch(maxSize, maxWait)")]
    public async Task Unsupported_configuration_fails_at_startup_and_names_the_fix(string invalid, string expected)
    {
        await using var fixture = new Fixture(consumer =>
        {
            consumer.Concurrency(2);

            if (invalid != "size")
            {
                consumer.Batch(3, invalid == "wait" ? TimeSpan.FromMinutes(5) : TimeSpan.Zero);
            }

            if (invalid == "sessions")
            {
                consumer.Options.SessionProcessorOptions = new()
                {
                    AutoCompleteMessages = false,
                    MaxConcurrentSessions = 6
                };
            }
        }, calls: invalid == "calls" ? 5 : 6, sessions: invalid == "sessions");

        await Assert.That(async () => await fixture.StartAsync()).Throws<InvalidOperationException>().WithMessageContaining(expected);
        await Assert.That(fixture.Client.Processors.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments(0)]
    [Arguments(-1)]
    public async Task Lock_renewal_that_is_off_or_unlimited_accepts_any_wait(int renewalMilliseconds)
    {
        await using var fixture = new Fixture(consumer =>
        {
            consumer.Options.ProcessorOptions.MaxAutoLockRenewalDuration = TimeSpan.FromMilliseconds(renewalMilliseconds);
            consumer.Batch(2, TimeSpan.FromHours(1));
        }, calls: 2);

        await fixture.StartAsync();
        await fixture.AssertSettledAsync(fixture.Emit(1, 2), "complete", "complete");
    }

    [Test]
    public async Task Circuit_counts_each_message_once_after_the_whole_batch()
    {
        await using var fixture = CircuitFixture(throughput: 6);
        fixture.Handle = static (batch, _) =>
        {
            foreach (var item in batch)
            {
                if (item.Message.Value is 1 or 4 or 6)
                {
                    item.Fail(new TimeoutException("dependency unavailable"));
                }
            }

            return default;
        };
        await fixture.StartAsync();

        await fixture.AssertSettledAsync(fixture.Emit(1, 2, 3), "dead_letter", "complete", "complete");
        await Assert.That(fixture.Processor.Stops).IsEqualTo(0);

        // Three of six messages failed. The failures of this batch return only after the native receives have stopped.
        var held = fixture.HoldsCallbacksUntilStop();
        var messages = fixture.Emit(4, 5, 6);
        held.Callbacks.SetResult([messages[0].Callback, messages[2].Callback]);
        await fixture.AssertSettledAsync(messages, "abandon", "complete", "abandon");
        await Assert.That(await held.Result.Task.WaitAsync(fixture.Token)).IsTrue();
    }

    [Test]
    public async Task Pause_returns_waiting_messages_and_finishes_the_running_batch_before_recovery()
    {
        var clock = new ConsumerCircuitTests.Clock();
        await using var fixture = CircuitFixture(throughput: 3, clock, concurrency: 2);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Handle = (batch, _) => batch.Items[0].Message.Value == 1 ? new(finish.Task) : throw new TimeoutException("dependency unavailable");
        await fixture.StartAsync();
        var running = fixture.Emit(1, 2, 3);
        await fixture.NextAsync();
        fixture.Processor.Drain = Task.WhenAll(running.Select(static message => message.Callback));

        await fixture.AssertSettledAsync(fixture.Emit(4, 5, 6), "abandon", "abandon", "abandon");
        await fixture.NextAsync();
        // The native processor can still deliver a message that it had received before the stop.
        await fixture.AssertSettledAsync(fixture.Emit(7), "abandon");

        clock.Recovery.Fire();
        await Assert.That(fixture.Processor.Starts).IsEqualTo(1);
        await Assert.That(running.Any(static message => message.Callback.IsCompleted)).IsFalse();

        finish.SetResult();
        await fixture.AssertSettledAsync(running, "complete", "complete", "complete");
        await fixture.WaitForAsync(() => fixture.Processor.Starts == 2);
        await Assert.That(fixture.Processor.MaxConcurrentCalls).IsEqualTo(1);
    }

    [Test]
    public async Task Recovery_test_takes_one_message_and_success_restores_the_batch_size()
    {
        var clock = new ConsumerCircuitTests.Clock();
        await using var fixture = CircuitFixture(throughput: 3, clock);
        fixture.Handle = static (_, _) => throw new TimeoutException("dependency unavailable");
        await fixture.StartAsync();
        await fixture.AssertSettledAsync(fixture.Emit(1, 2, 3), "abandon", "abandon", "abandon");
        await fixture.NextAsync();

        for (var start = 2; start <= 3; start++)
        {
            var succeeds = start == 3;
            clock.Recovery.Fire();
            await fixture.WaitForAsync(() => fixture.Processor.Starts == start);
            await Assert.That(fixture.Processor.MaxConcurrentCalls).IsEqualTo(1);

            if (succeeds)
            {
                fixture.Handle = null;
            }

            // The batch wait is much longer than the test, so the message must not wait for others.
            await fixture.AssertSettledAsync(fixture.Emit(start), succeeds ? "complete" : "abandon");
            await Assert.That((await fixture.NextAsync()).Length).IsEqualTo(1);
        }

        await fixture.WaitForAsync(() => fixture.Processor.MaxConcurrentCalls == 3);
        await fixture.AssertSettledAsync(fixture.Emit(4, 5, 6), "complete", "complete", "complete");
        await Assert.That((await fixture.NextAsync()).Length).IsEqualTo(3);
        await Assert.That(fixture.Processor.Stops).IsEqualTo(2);
    }

    [Test]
    public async Task Failure_outside_the_pipeline_fails_the_callbacks_only_after_receives_stop()
    {
        await using var fixture = CircuitFixture(throughput: 3);
        fixture.Handle = static async (batch, _) =>
        {
            await batch.Items[0].Context.ServiceBus().CompleteAsync();
            throw new InvalidOperationException("Failure after a native completion.");
        };
        await fixture.StartAsync();
        var held = fixture.HoldsCallbacksUntilStop();
        var messages = fixture.Emit(1, 2, 3);
        held.Callbacks.SetResult([messages[1].Callback, messages[2].Callback]);

        // The native processor abandons the message of a failed callback.
        await Assert.That(async () => await messages[1].Callback.WaitAsync(fixture.Token)).Throws<InvalidOperationException>();
        await Assert.That(async () => await messages[2].Callback.WaitAsync(fixture.Token)).Throws<InvalidOperationException>();
        await messages[0].Callback.WaitAsync(fixture.Token);
        await Assert.That(await held.Result.Task.WaitAsync(fixture.Token)).IsTrue();
    }

    [Test]
    public async Task Failed_restart_returns_messages_instead_of_holding_them()
    {
        var clock = new ConsumerCircuitTests.Clock();
        var fixture = CircuitFixture(throughput: 3, clock);
        fixture.Handle = static (_, _) => throw new TimeoutException("dependency unavailable");
        await fixture.StartAsync();
        await fixture.AssertSettledAsync(fixture.Emit(1, 2, 3), "abandon", "abandon", "abandon");
        var restarting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Processor.StartWork = () =>
        {
            restarting.SetResult();
            return Task.FromException(new InvalidOperationException("restart failed"));
        };
        clock.Recovery.Fire();
        // A stop that comes before the restart prevents it, and then nothing fails.
        await restarting.Task.WaitAsync(fixture.Token);

        await Assert.That(async () => await fixture.StopAsync()).Throws<InvalidOperationException>();
        await fixture.AssertSettledAsync(fixture.Emit(4), "abandon");
        await Assert.That(async () => await fixture.DisposeAsync()).Throws<InvalidOperationException>();
    }

    private static Fixture CircuitFixture(int throughput, ConsumerCircuitTests.Clock? clock = null, int concurrency = 1)
    {
        return new(consumer =>
        {
            consumer.Concurrency(concurrency).Batch(3, s_untilFull).Failures(FailureOptions.None);
            consumer.Options.CircuitBreaker = new()
            {
                MinimumThroughput = throughput
            };
        }, calls: 3 * concurrency, time: clock ?? new());
    }

    private sealed record Message(ServiceBusBatchReceiver Receiver, Task Callback);

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly CancellationTokenSource _timeout = new(TimeSpan.FromMinutes(1));
        private readonly ServiceBusBatchControl _control = new();

        internal Fixture(Action<ConsumerBuilder<ServiceBusConsumerOptions>> configure, int calls, bool sessions = false, TimeProvider? time = null)
        {
            var services = new ServiceCollection();

            if (time is not null)
            {
                services.AddSingleton(time);
            }

            services.AddLogging();
            services.AddSingleton(_control);
            services.AddRelayer(builder =>
            {
                builder.Infrastructure().MessageTypes.Add<ServiceBusBatchPayload>("servicebus.batch");
                builder.UseJsonSerializer(ServiceBusBatchJson.Default);
                builder.ServiceBus("bus", bus =>
                {
                    bus.TopologyMode = TopologyMode.None;
                    bus.Options.Configure(options =>
                    {
                        options.Client = Client;
                        options.Queues.Add(new("orders")
                        {
                            RequiresSession = sessions
                        });
                    });
                    bus.Consume("orders", consumer =>
                    {
                        consumer.Options.ProcessorOptions.MaxConcurrentCalls = calls;
                        consumer.Handler<ServiceBusBatchHandler>();
                        configure(consumer);
                    });
                });
            });
            Provider = services.BuildServiceProvider();
        }

        internal ServiceBusReceiveTests.NativeClient Client
        {
            get;
        } = new();

        internal ServiceBusReceiveTests.NativeProcessor Processor => Client.Processors.Single();

        internal ServiceProvider Provider
        {
            get;
        }

        internal CancellationToken Token => _timeout.Token;

        internal ChannelReader<int[]> Batches => _control.Batches.Reader;

        internal Func<Batch<ServiceBusBatchPayload>, CancellationToken, ValueTask>? Handle
        {
            set
            {
                _control.Handle = value;
            }
        }

        internal Task StartAsync()
        {
            return ServiceBusReceiveTests.Start(Provider, Token);
        }

        internal Task StopAsync(CancellationToken token = default)
        {
            return ServiceBusReceiveTests.Stop(Provider, token);
        }

        // Delays the native stop, and reports whether every callback stayed open during the delay.
        internal (TaskCompletionSource<Task[]> Callbacks, TaskCompletionSource<bool> Result) HoldsCallbacksUntilStop()
        {
            var callbacks = new TaskCompletionSource<Task[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            var result = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            Processor.BeforeStop = () =>
            {
                var open = callbacks.Task.GetAwaiter().GetResult();
                result.TrySetResult(Task.WaitAny(open, TimeSpan.FromMilliseconds(200)) == -1);
            };
            return (callbacks, result);
        }

        internal async Task WaitForAsync(Func<bool> condition)
        {
            while (!condition())
            {
                await Task.Delay(5, Token);
            }
        }

        internal Task<int[]> NextAsync()
        {
            return Batches.ReadAsync(Token).AsTask();
        }

        internal Message[] Emit(params int[] values)
        {
            return Emit(values, static _ =>
            {
            });
        }

        internal Message[] Emit(int[] values, Action<ServiceBusBatchReceiver> configure, Action<ServiceBusReceivedMessage>? change = null)
        {
            return [
                .. values.Select(value =>
                {
                    var receiver = new ServiceBusBatchReceiver(value);
                    configure(receiver);
                    var message = ServiceBusModelFactory.ServiceBusReceivedMessage(new BinaryData($"{{\"Value\":{value}}}"),
                        messageId: value.ToString(System.Globalization.CultureInfo.InvariantCulture), deliveryCount: 1, enqueuedTime: DateTimeOffset.UtcNow,
                        properties: new Dictionary<string, object>
                        {
                            ["cloudEvents:id"] = "batch-" + value,
                            ["cloudEvents:type"] = "servicebus.batch;v=1",
                        });
                    change?.Invoke(message);
                    return new Message(receiver, Processor.Emit(new(message, receiver, "test", default)));
                })
            ];
        }

        internal async Task AssertSettledAsync(Message[] messages, params string[] operations)
        {
            await Task.WhenAll(messages.Select(static message => message.Callback)).WaitAsync(Token);
            await Assert.That(messages.Select(static message => message.Receiver.Operations.Single())).IsEquivalentTo(operations, CollectionOrdering.Matching);
        }

        public async ValueTask DisposeAsync()
        {
            await Provider.DisposeAsync();
            _timeout.Dispose();
        }
    }
}

internal sealed class ServiceBusBatchReceiver(int value) : ServiceBusReceiver
{
    private readonly TaskCompletionSource _operation = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal int Value => value;

    internal ConcurrentQueue<string> Operations
    {
        get;
    } = new();

    internal Task Operation => _operation.Task;

    internal Task Settling
    {
        get; set;
    } = Task.CompletedTask;

    private Task Record(string operation)
    {
        Operations.Enqueue(operation);
        _operation.TrySetResult();
        return Settling;
    }

    public override Task CompleteMessageAsync(ServiceBusReceivedMessage message, CancellationToken cancellationToken = default)
    {
        return Record("complete");
    }

    public override Task AbandonMessageAsync(ServiceBusReceivedMessage message, IDictionary<string, object>? propertiesToModify = null,
        CancellationToken cancellationToken = default)
    {
        return Record("abandon");
    }

    public override Task DeadLetterMessageAsync(ServiceBusReceivedMessage message, IDictionary<string, object>? propertiesToModify,
        string deadLetterReason, string? deadLetterErrorDescription = null, CancellationToken cancellationToken = default)
    {
        return Record("dead_letter");
    }

    public override ValueTask DisposeAsync()
    {
        return ValueTask.CompletedTask;
    }
}

public sealed class ServiceBusBatchControl
{
    public Channel<int[]> Batches
    {
        get;
    } = Channel.CreateUnbounded<int[]>();

    public Func<Batch<ServiceBusBatchPayload>, CancellationToken, ValueTask>? Handle
    {
        get; set;
    }
}

[Message("servicebus.batch")]
public sealed record ServiceBusBatchPayload(int Value);

public sealed class ServiceBusBatchHandler(ServiceBusBatchControl control) : IBatchHandler<ServiceBusBatchPayload>
{
    public async ValueTask<BatchResult> HandleAsync(Batch<ServiceBusBatchPayload> batch, CancellationToken cancellationToken)
    {
        control.Batches.Writer.TryWrite([.. batch.Items.Select(static item => item.Message.Value)]);

        if (control.Handle is { } handle)
        {
            await handle(batch, cancellationToken);
        }

        return BatchResult.Success;
    }
}

[JsonSerializable(typeof(ServiceBusBatchPayload))]
internal sealed partial class ServiceBusBatchJson : JsonSerializerContext;
