using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Relayer.AzureServiceBus;
using Relayer.Transports;

namespace Relayer.Tests;

public sealed class ServiceBusCircuitEmulatorTests
{
    [Test]
    public async Task Queue_and_session_probe_failures_and_retry_requests_reopen_the_circuit()
    {
        var isolation = TestContext.Current!.Isolation;
        var queueName = isolation.GetIsolatedName("circuit-queue");
        var sessionQueueName = isolation.GetIsolatedName("circuit-session");
        await using var broker = await ServiceBusReceiveBroker.StartAsync([queueName], [sessionQueueName]);
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(4));
        var token = deadline.Token;
        await using var client = new ServiceBusClient(broker.ConnectionString);

        foreach (var sessions in new[] { false, true })
        {
            var queue = sessions ? sessionQueueName : queueName;
            var clock = new ConsumerCircuitTests.Clock();
            var control = new Control();
            var services = new ServiceCollection();
            services.AddSingleton<TimeProvider>(clock);
            services.AddSingleton(control);
            services.AddRelayer(builder =>
            {
                builder.Infrastructure().MessageTypes.Add<Payload>("servicebus.circuit-emulator");
                builder.UseJsonSerializer(ServiceBusCircuitEmulatorJson.Default);
                builder.ServiceBus("circuit", bus =>
                {
                    bus.TopologyMode = TopologyMode.None;
                    bus.Options.Configure(options =>
                    {
                        options.Client = client;
                        options.Queues.Add(new(queue)
                        {
                            RequiresSession = sessions
                        });
                    });
                    bus.Consume(queue, consumer =>
                    {
                        consumer.Failures(FailureOptions.None);
                        consumer.Options.CircuitBreaker = new()
                        {
                            MinimumThroughput = 1,
                            FailureRatio = 1
                        };

                        if (sessions)
                        {
                            consumer.Options.SessionProcessorOptions = new()
                            {
                                AutoCompleteMessages = false,
                                MaxConcurrentSessions = 1
                            };
                        }

                        consumer.Handler<Handler>();
                    });
                });
            });
            await using var provider = services.BuildServiceProvider();
            var metric = provider.GetRequiredService<RelayerInstrumentation>().CircuitState;
            var states = Channel.CreateUnbounded<int>();
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, meterListener) =>
            {
                if (ReferenceEquals(instrument, metric))
                {
                    meterListener.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<int>((_, state, _, _) => states.Writer.TryWrite(state));
            listener.Start();
            await ServiceBusReceiveTests.Start(provider, token);
            await Assert.That(await states.Reader.ReadAsync(token)).IsEqualTo(0);
            await using var sender = client.CreateSender(queue);
            var message = new ServiceBusMessage("{\"Value\":42}") { SessionId = sessions ? "customer" : null };
            message.ApplicationProperties["cloudEvents:id"] = "circuit-original";
            message.ApplicationProperties["cloudEvents:type"] = "servicebus.circuit-emulator;v=1";
            await sender.SendMessageAsync(message, token);
            var first = await control.Deliveries.Reader.ReadAsync(token);
            await Assert.That(await states.Reader.ReadAsync(token)).IsEqualTo(1);
            clock.Recovery.Fire();
            await Assert.That(await states.Reader.ReadAsync(token)).IsEqualTo(2);
            control.ProbeMayFinish.Release();
            var failedProbe = await control.Deliveries.Reader.ReadAsync(token);
            await Assert.That(await states.Reader.ReadAsync(token)).IsEqualTo(1);
            clock.Recovery.Fire();
            await Assert.That(await states.Reader.ReadAsync(token)).IsEqualTo(2);
            control.ProbeMayFinish.Release();
            var retryingProbe = await control.Deliveries.Reader.ReadAsync(token);
            await Assert.That(await states.Reader.ReadAsync(token)).IsEqualTo(1);
            clock.Recovery.Fire();
            await Assert.That(await states.Reader.ReadAsync(token)).IsEqualTo(2);
            control.ProbeMayFinish.Release();
            var healthyProbe = await control.Deliveries.Reader.ReadAsync(token);
            await Assert.That(await states.Reader.ReadAsync(token)).IsEqualTo(0);
            await Assert.That(failedProbe > first).IsTrue();
            await Assert.That(retryingProbe > failedProbe).IsTrue();
            await Assert.That(healthyProbe > retryingProbe).IsTrue();
            await ServiceBusReceiveTests.Stop(provider, token);
            await using var deadLetters = client.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            await Assert.That(await deadLetters.PeekMessageAsync(cancellationToken: token)).IsNull();
        }
    }

    [Test]
    public async Task Failed_recovery_tests_use_one_attempt_of_one_message_with_concurrent_calls()
    {
        const int Concurrency = 4;
        var queue = TestContext.Current!.Isolation.GetIsolatedName("circuit-concurrent");
        await using var broker = await ServiceBusReceiveBroker.StartAsync([queue]);
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(4));
        var token = deadline.Token;
        await using var client = new ObservedClient(broker.ConnectionString);
        var clock = new ConsumerCircuitTests.Clock();
        var control = new ConcurrentControl();
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton(control);
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("servicebus.circuit-emulator");
            builder.UseJsonSerializer(ServiceBusCircuitEmulatorJson.Default);
            builder.ServiceBus("circuit", bus =>
            {
                bus.TopologyMode = TopologyMode.None;
                bus.Options.Configure(options =>
                {
                    options.Client = client;
                    options.Queues.Add(new(queue));
                });
                bus.Consume(queue, consumer =>
                {
                    consumer.Failures(FailureOptions.None);
                    consumer.Concurrency(Concurrency);
                    consumer.Options.ProcessorOptions.MaxConcurrentCalls = Concurrency;
                    consumer.Options.CircuitBreaker = new()
                    {
                        MinimumThroughput = 1
                    };
                    consumer.Handler<ConcurrentHandler>();
                });
            });
        });
        await using var provider = services.BuildServiceProvider();
        await using var sender = client.CreateSender(queue);

        // Messages 0 to 3 occupy every native call. Message 0 opens the circuit, and the others return only after the
        // receives are cancelled. No open receive request can then take a message that is sent during the pause.
        var blockersEntered = new SemaphoreSlim(0);
        var blockersMayFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        control.Handle = async (value, _) =>
        {
            blockersEntered.Release();
            await blockersMayFinish.Task.WaitAsync(token);

            if (value == 0)
            {
                throw new TimeoutException("dependency unavailable");
            }

            await client.StopRequested.Task.WaitAsync(token);
        };
        await SendAsync(0, 1, 2, 3);
        await ServiceBusReceiveTests.Start(provider, token);

        for (var i = 0; i < Concurrency; i++)
        {
            await blockersEntered.WaitAsync(token);
        }

        blockersMayFinish.SetResult();
        await client.Stops.Reader.ReadAsync(token);

        int[] observed = [4, 5, 6, 7];
        var failedTests = new ConcurrentDictionary<int, int>();
        control.Handle = (value, _) =>
        {
            failedTests.AddOrUpdate(value, 1, static (_, count) => count + 1);
            throw new TimeoutException("dependency unavailable");
        };
        await SendAsync(observed);

        for (var i = 1; i <= 2; i++)
        {
            clock.Recovery.Fire();
            // Completes when the processor has stopped after the failed test.
            await client.Stops.Reader.ReadAsync(token);
            await Assert.That(failedTests.Values.Sum()).IsEqualTo(i);
        }

        var attempts = new ConcurrentDictionary<int, int>();
        var allHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        control.Handle = (value, attempt) =>
        {
            attempts[value] = attempt;

            if (observed.All(attempts.ContainsKey))
            {
                allHandled.TrySetResult();
            }

            return default;
        };
        clock.Recovery.Fire();
        await allHandled.Task.WaitAsync(token);

        foreach (var value in observed)
        {
            await Assert.That(attempts[value]).IsEqualTo(1 + failedTests.GetValueOrDefault(value));
        }

        // Every native call is available again, although the processor did not restart.
        var running = 0;
        var allRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        control.Handle = async (value, _) =>
        {
            if (value >= 8 && Interlocked.Increment(ref running) == Concurrency)
            {
                allRunning.SetResult();
            }

            await allRunning.Task.WaitAsync(token);
        };
        await SendAsync(8, 9, 10, 11);
        await allRunning.Task.WaitAsync(token);
        await Assert.That(client.Stops.Reader.TryRead(out _)).IsFalse();
        await ServiceBusReceiveTests.Stop(provider, token);

        async Task SendAsync(params int[] values)
        {
            await sender.SendMessagesAsync(values.Select(static value =>
            {
                var message = new ServiceBusMessage($"{{\"Value\":{value}}}");
                message.ApplicationProperties["cloudEvents:id"] = "circuit-" + value;
                message.ApplicationProperties["cloudEvents:type"] = "servicebus.circuit-emulator;v=1";
                return message;
            }), token);
        }
    }

    // Reports when the processor has cancelled its receives, and when it has stopped.
    private sealed class ObservedClient(string connectionString) : ServiceBusClient(connectionString)
    {
        internal TaskCompletionSource StopRequested
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Channel<bool> Stops
        {
            get;
        } = Channel.CreateUnbounded<bool>();

        public override ServiceBusProcessor CreateProcessor(string queueName, ServiceBusProcessorOptions options)
        {
            return new ObservedProcessor(this, queueName, options);
        }
    }

    private sealed class ObservedProcessor(ObservedClient client, string queueName, ServiceBusProcessorOptions options) : ServiceBusProcessor(client, queueName, options)
    {
        public override async Task StopProcessingAsync(CancellationToken cancellationToken = default)
        {
            var stopping = base.StopProcessingAsync(cancellationToken);
            client.StopRequested.TrySetResult();
            await stopping;
            client.Stops.Writer.TryWrite(true);
        }
    }

    public sealed class ConcurrentControl
    {
        internal Func<int, int, ValueTask> Handle
        {
            get; set;
        } = static (_, _) => default;
    }

    public sealed class ConcurrentHandler(ConcurrentControl control) : IHandler<Payload>
    {
        public ValueTask HandleAsync(Payload message, MessageContext context, CancellationToken cancellationToken)
        {
            return control.Handle(message.Value, context.ServiceBus().Message.DeliveryCount);
        }
    }

    [Message("servicebus.circuit-emulator")]
    public sealed record Payload(int Value);

    public sealed class Control
    {
        internal Channel<int> Deliveries
        {
            get;
        } = Channel.CreateUnbounded<int>();
        internal int Calls;

        // A probe that finishes before the half-open state is recorded would replace that state with its own.
        internal SemaphoreSlim ProbeMayFinish
        {
            get;
        } = new(0);
    }

    public sealed class Handler(Control control) : IHandler<Payload>
    {
        public async ValueTask HandleAsync(Payload message, MessageContext context, CancellationToken cancellationToken)
        {
            var native = context.ServiceBus().Message;

            if (!Equals(native.ApplicationProperties["cloudEvents:id"], "circuit-original") || message.Value != 42)
            {
                throw new InvalidOperationException("Original message changed.");
            }

            control.Deliveries.Writer.TryWrite(native.DeliveryCount);
            var call = Interlocked.Increment(ref control.Calls);

            if (call > 1)
            {
                await control.ProbeMayFinish.WaitAsync(cancellationToken);
            }

            if (call <= 2)
            {
                throw new InvalidOperationException("dependency unavailable");
            }

            if (call == 3)
            {
                context.Features.GetRequired<ISettlementFeature>().Retry(TimeSpan.Zero);
            }
        }
    }
}

[JsonSerializable(typeof(ServiceBusCircuitEmulatorTests.Payload))]
internal partial class ServiceBusCircuitEmulatorJson : JsonSerializerContext;
