using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Threading.Channels;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.DependencyInjection;
using Relayer.AzureServiceBus;
using Relayer.Transports;

namespace Relayer.Tests;

public class ServiceBusBatchHandlerEmulatorTests
{
    // Longer than any test, so only a full batch or a stop ends the collection.
    private static readonly TimeSpan s_untilFull = TimeSpan.FromMinutes(4);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Full_batch_and_partial_batch_are_handled(bool subscription)
    {
        await using var fixture = await Fixture.CreateAsync(subscription);
        await fixture.SendAsync(1, 2, 3, 4, 5);
        await fixture.StartAsync(consumer => consumer.Batch(3, TimeSpan.FromSeconds(1)), calls: 3);

        var handled = new List<int>();
        var sizes = new List<int>();

        while (handled.Count < 5)
        {
            var batch = await fixture.NextAsync();
            handled.AddRange(batch);
            sizes.Add(batch.Length);
        }

        await fixture.StopAsync();
        await Assert.That(handled).IsEquivalentTo(new[] { 1, 2, 3, 4, 5 });
        await Assert.That(sizes[0]).IsEqualTo(3);
        await fixture.AssertRemainingAsync(source: [], deadLetters: []);
    }

    [Test]
    public async Task Zero_wait_handles_the_message_that_is_ready()
    {
        await using var fixture = await Fixture.CreateAsync();
        await fixture.StartAsync(consumer => consumer.Batch(10, TimeSpan.Zero), calls: 10);

        await fixture.SendAsync(1);
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1 });

        await fixture.StopAsync();
        await fixture.AssertRemainingAsync(source: [], deadLetters: []);
    }

    [Test]
    public async Task Failed_item_is_retried_then_dead_lettered_without_failing_the_rest()
    {
        await using var fixture = await Fixture.CreateAsync();
        fixture.Control.Handle = static (batch, _) =>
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
        await fixture.SendAsync(1, 2, 3);
        await fixture.StartAsync(consumer => consumer.Batch(3, s_untilFull).Failures(new() { RetryDelays = [TimeSpan.Zero] }), calls: 3);

        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2, 3 });
        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 2 });

        await fixture.StopAsync();
        await fixture.AssertRemainingAsync(source: [], deadLetters: [2]);
    }

    [Test]
    public async Task Handler_failure_after_a_native_completion_returns_only_the_other_message()
    {
        await using var fixture = await Fixture.CreateAsync();
        var completed = 0;
        fixture.Control.Handle = async (batch, _) =>
        {
            if (completed != 0)
            {
                return;
            }

            completed = batch.Items[0].Message.Value;
            await batch.Items[0].Context.ServiceBus().CompleteAsync();
            throw new InvalidOperationException("Failure after a native completion.");
        };
        await fixture.SendAsync(1, 2);
        await fixture.StartAsync(consumer => consumer.Batch(2, TimeSpan.FromSeconds(1)), calls: 2);

        // Both messages can arrive in separate batches, so wait for the message that was not completed.
        while (await fixture.NextAsync() is var batch && !(batch.Length == 1 && completed != 0 && batch[0] != completed))
        {
        }

        await fixture.StopAsync();
        await fixture.AssertRemainingAsync(source: [], deadLetters: []);
    }

    [Test]
    public async Task Locks_are_renewed_while_a_batch_fills_and_runs()
    {
        var lockDuration = TimeSpan.FromSeconds(5);
        await using var fixture = await Fixture.CreateAsync(lockDuration: lockDuration);
        var attempts = new List<int>();
        fixture.Control.Handle = async (batch, token) =>
        {
            attempts.AddRange(batch.Items.Select(static item => item.Context.ServiceBus().Message.DeliveryCount));
            await Task.Delay(lockDuration * 1.5, token);
        };
        await fixture.StartAsync(consumer => consumer.Batch(2, s_untilFull), calls: 2);
        await fixture.SendAsync(1);
        await Task.Delay(lockDuration * 1.5, fixture.Token);
        await fixture.SendAsync(2);

        await Assert.That(await fixture.NextAsync()).IsEquivalentTo(new[] { 1, 2 });
        await fixture.StopAsync();
        await Assert.That(attempts).IsEquivalentTo(new[] { 1, 1 });
        await fixture.AssertRemainingAsync(source: [], deadLetters: []);
    }

    [Test]
    public async Task Stop_finishes_the_running_batch_and_returns_the_waiting_message_at_once()
    {
        await using var fixture = await Fixture.CreateAsync();
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Control.Handle = (_, _) => new(finish.Task);
        await fixture.StartAsync(consumer => consumer.Concurrency(2).Batch(2, s_untilFull), calls: 4);
        await fixture.SendAsync(1, 2, 3);
        var running = await fixture.NextAsync();
        await using var receiver = fixture.CreateReceiver();

        var stop = fixture.StopAsync();

        // The running batch still holds the stop, but another receiver can already take the waiting message.
        var returned = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(30), fixture.Token);
        await Assert.That(returned).IsNotNull();
        await Assert.That(stop.IsCompleted).IsFalse();
        await Assert.That(running).DoesNotContain(returned!.Body.ToObjectFromJson(ServiceBusBatchJson.Default.ServiceBusBatchPayload)!.Value);
        await receiver.CompleteMessageAsync(returned, fixture.Token);

        finish.SetResult();
        await stop;
        await fixture.AssertRemainingAsync(source: [], deadLetters: []);
    }

    [Test]
    public async Task Open_circuit_returns_every_message_for_one_attempt_each()
    {
        await using var fixture = await Fixture.CreateAsync();
        var fail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Control.Handle = async (_, token) =>
        {
            await fail.Task.WaitAsync(token);
            throw new TimeoutException("dependency unavailable");
        };
        await fixture.StartAsync(static consumer =>
        {
            consumer.Concurrency(2).Batch(2, s_untilFull).Failures(FailureOptions.None);
            consumer.Options.CircuitBreaker = new()
            {
                MinimumThroughput = 2
            };
        }, calls: 4, new ConsumerCircuitTests.Clock());
        // One message waits for a batch, and one native callback has nothing to receive.
        await fixture.SendAsync(1, 2, 3);
        await fixture.NextAsync();
        // A message that the processor never received would keep its first attempt.
        await fixture.ProcessorReceivedAsync(3);
        fail.SetResult();

        // Another consumer can take every message long before a lock expires.
        await using var receiver = fixture.CreateReceiver();
        var attempts = new List<int>();

        while (attempts.Count < 3)
        {
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(30), fixture.Token);
            await Assert.That(message).IsNotNull();
            attempts.Add(message!.DeliveryCount);
            await receiver.CompleteMessageAsync(message, fixture.Token);
        }

        await fixture.StopAsync();
        await Assert.That(attempts).IsEquivalentTo(new[] { 2, 2, 2 });
        await fixture.AssertRemainingAsync(source: [], deadLetters: []);
    }

    [Test]
    public async Task One_message_tests_recovery_and_success_resumes_full_batches()
    {
        await using var fixture = await Fixture.CreateAsync();
        var clock = new ConsumerCircuitTests.Clock();
        var attempts = new ConcurrentDictionary<int, int>();
        var healthy = false;
        // A probe that finishes before the half-open state is recorded would replace that state with its own.
        var probeMayFinish = new SemaphoreSlim(0);
        var calls = 0;
        fixture.Control.Handle = async (batch, cancellationToken) =>
        {
            foreach (var item in batch)
            {
                attempts[item.Message.Value] = item.Context.ServiceBus().Message.DeliveryCount;
            }

            // The first call opens the circuit, and the next two are probes.
            if (Interlocked.Increment(ref calls) is 2 or 3)
            {
                await probeMayFinish.WaitAsync(cancellationToken);
            }

            if (!Volatile.Read(ref healthy))
            {
                throw new TimeoutException("dependency unavailable");
            }
        };
        await fixture.SendAsync(1, 2, 3);
        var states = await fixture.StartAsync(static consumer =>
        {
            consumer.Batch(3, s_untilFull).Failures(FailureOptions.None);
            consumer.Options.CircuitBreaker = new()
            {
                MinimumThroughput = 3
            };
        }, calls: 3, clock);
        await Assert.That(await states.ReadAsync(fixture.Token)).IsEqualTo(0);
        await Assert.That((await fixture.NextAsync()).Length).IsEqualTo(3);
        await Assert.That(await states.ReadAsync(fixture.Token)).IsEqualTo(1);

        clock.Recovery.Fire();
        await Assert.That(await states.ReadAsync(fixture.Token)).IsEqualTo(2);
        probeMayFinish.Release();
        await Assert.That((await fixture.NextAsync()).Length).IsEqualTo(1);
        await Assert.That(await states.ReadAsync(fixture.Token)).IsEqualTo(1);

        Volatile.Write(ref healthy, true);
        clock.Recovery.Fire();
        await Assert.That(await states.ReadAsync(fixture.Token)).IsEqualTo(2);
        probeMayFinish.Release();
        await Assert.That((await fixture.NextAsync()).Length).IsEqualTo(1);
        await Assert.That(await states.ReadAsync(fixture.Token)).IsEqualTo(0);

        // A message can still arrive alone just before the consumer resumes, so allow for more than one batch.
        await fixture.SendAsync(4, 5, 6, 7, 8, 9);

        while ((await fixture.NextAsync()).Length != 3)
        {
        }

        await fixture.StopAsync();
        // Opening the circuit used one attempt of each message, and the failed test used one attempt of one message.
        await Assert.That(new[] { 1, 2, 3 }.Select(value => attempts[value])).IsEquivalentTo(new[] { 2, 2, 3 });
        await Assert.That(await fixture.PeekAsync(SubQueue.DeadLetter)).IsEmpty();
    }

    [Test]
    public async Task Stop_during_the_pause_keeps_the_failed_messages_and_completes_the_others()
    {
        await using var fixture = await Fixture.CreateAsync();
        fixture.Control.Handle = static (batch, _) =>
        {
            foreach (var item in batch)
            {
                if (item.Message.Value != 2)
                {
                    item.Fail(new TimeoutException("dependency unavailable"));
                }
            }

            return default;
        };
        await fixture.SendAsync(1, 2, 3);
        var states = await fixture.StartAsync(static consumer =>
        {
            consumer.Batch(3, s_untilFull).Failures(FailureOptions.None);
            consumer.Options.CircuitBreaker = new()
            {
                MinimumThroughput = 3
            };
        }, calls: 3, new ConsumerCircuitTests.Clock());

        while (await states.ReadAsync(fixture.Token) != 1)
        {
        }

        await fixture.StopAsync();
        await fixture.AssertRemainingAsync(source: [1, 3], deadLetters: []);
    }

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly CancellationTokenSource _timeout = new(TimeSpan.FromMinutes(5));
        private readonly MeterListener _listener = new();
        private readonly ServiceBusAdministrationClient _administration;
        private readonly ObservedClient _client;
        private readonly string _name;
        private readonly bool _subscription;
        private ServiceProvider? _provider;

        private Fixture(ServiceBusStack stack, string name, bool subscription)
        {
            _administration = new(stack.AdministrationConnectionString);
            _client = new(stack.ConnectionString);
            _name = name;
            _subscription = subscription;
        }

        internal CancellationToken Token => _timeout.Token;

        internal ServiceBusBatchControl Control
        {
            get;
        } = new();

        internal static async Task<Fixture> CreateAsync(bool subscription = false, TimeSpan? lockDuration = null)
        {
            var stack = await SharedBrokers.ServiceBus.Value;
            var fixture = new Fixture(stack, TestContext.Current!.Isolation.GetIsolatedName("batch"), subscription);

            if (!subscription)
            {
                await stack.CreateQueueAsync(fixture._name, requiresSession: false, fixture.Token, lockDuration);
                return fixture;
            }

            await fixture._administration.CreateTopicAsync(new CreateTopicOptions(fixture._name)
            {
                DefaultMessageTimeToLive = TimeSpan.FromHours(1),
                MaxSizeInMegabytes = 100,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10)
            }, fixture.Token);
            await fixture._administration.CreateSubscriptionAsync(new CreateSubscriptionOptions(fixture._name, "audit")
            {
                DefaultMessageTimeToLive = TimeSpan.FromHours(1),
                LockDuration = TimeSpan.FromMinutes(1),
                MaxDeliveryCount = 10
            }, fixture.Token);
            return fixture;
        }

        // Returns the recorded states of the circuit breaker.
        internal async Task<ChannelReader<int>> StartAsync(Action<ConsumerBuilder<ServiceBusConsumerOptions>> configure, int calls, TimeProvider? time = null)
        {
            var services = new ServiceCollection();
            services.AddSingleton(Control);

            if (time is not null)
            {
                services.AddSingleton(time);
            }

            services.AddRelayer(builder =>
            {
                builder.Infrastructure().MessageTypes.Add<ServiceBusBatchPayload>("servicebus.batch");
                builder.UseJsonSerializer(ServiceBusBatchJson.Default);
                builder.ServiceBus("bus", bus =>
                {
                    bus.TopologyMode = TopologyMode.None;
                    bus.Options.Configure(options => options.Client = _client);
                    bus.Consume(_name, consumer =>
                    {
                        consumer.Options.Subscription = _subscription ? "audit" : null;
                        consumer.Options.ProcessorOptions.MaxConcurrentCalls = calls;
                        consumer.Handler<ServiceBusBatchHandler>();
                        configure(consumer);
                    });
                });
            });
            _provider = services.BuildServiceProvider();
            var metric = _provider.GetRequiredService<RelayerInstrumentation>().CircuitState;
            var states = Channel.CreateUnbounded<int>();
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument, metric))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<int>((_, state, _, _) => states.Writer.TryWrite(state));
            _listener.Start();
            await ServiceBusReceiveTests.Start(_provider, Token);
            return states.Reader;
        }

        internal Task StopAsync()
        {
            return ServiceBusReceiveTests.Stop(_provider!, Token);
        }

        // Waits until the processor has passed this many more messages to the consumer.
        internal async Task ProcessorReceivedAsync(int count)
        {
            for (var i = 0; i < count; i++)
            {
                await _client.Received.WaitAsync(Token);
            }
        }

        internal Task<int[]> NextAsync()
        {
            return Control.Batches.Reader.ReadAsync(Token).AsTask();
        }

        internal async Task SendAsync(params int[] values)
        {
            await using var sender = _client.CreateSender(_name);
            await sender.SendMessagesAsync(values.Select(static value =>
            {
                var message = new ServiceBusMessage(new BinaryData($"{{\"Value\":{value}}}")) { ContentType = "application/json" };
                message.ApplicationProperties["cloudEvents:id"] = "batch-" + value;
                message.ApplicationProperties["cloudEvents:type"] = "servicebus.batch;v=1";
                return message;
            }), Token);
        }

        internal ServiceBusReceiver CreateReceiver(SubQueue queue = SubQueue.None)
        {
            var options = new ServiceBusReceiverOptions { SubQueue = queue };
            return _subscription ? _client.CreateReceiver(_name, "audit", options) : _client.CreateReceiver(_name, options);
        }

        internal async Task AssertRemainingAsync(int[] source, int[] deadLetters)
        {
            await Assert.That(await PeekAsync(SubQueue.None)).IsEquivalentTo(source);
            await Assert.That(await PeekAsync(SubQueue.DeadLetter)).IsEquivalentTo(deadLetters);
        }

        internal async Task<int[]> PeekAsync(SubQueue queue)
        {
            await using var receiver = CreateReceiver(queue);
            var messages = await receiver.PeekMessagesAsync(10, cancellationToken: Token);
            return [.. messages.Select(static message => message.Body.ToObjectFromJson(ServiceBusBatchJson.Default.ServiceBusBatchPayload)!.Value)];
        }

        public async ValueTask DisposeAsync()
        {
            if (_provider is not null)
            {
                await _provider.DisposeAsync();
            }

            await _client.DisposeAsync();
            await (_subscription ? _administration.DeleteTopicAsync(_name) : _administration.DeleteQueueAsync(_name));
            _listener.Dispose();
            _timeout.Dispose();
        }
    }

    // Reports each message of a queue processor after the consumer has accepted it.
    private sealed class ObservedClient(string connectionString) : ServiceBusClient(connectionString)
    {
        internal SemaphoreSlim Received
        {
            get;
        } = new(0);

        public override ServiceBusProcessor CreateProcessor(string queueName, ServiceBusProcessorOptions options)
        {
            return new ObservedProcessor(this, queueName, options);
        }
    }

    private sealed class ObservedProcessor(ObservedClient client, string queueName, ServiceBusProcessorOptions options) : ServiceBusProcessor(client, queueName, options)
    {
        protected override Task OnProcessMessageAsync(ProcessMessageEventArgs args)
        {
            var handling = base.OnProcessMessageAsync(args);
            client.Received.Release();
            return handling;
        }
    }
}
