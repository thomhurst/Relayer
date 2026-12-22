using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Threading.Channels;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Relayer.AmazonSqs;
using Relayer.HealthChecks;
using Relayer.Pipeline;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Tests;

public sealed class SqsCircuitTests
{
    private static readonly ConsumerCircuitOptions s_firstFailureOpens = new()
    {
        MinimumThroughput = 1
    };

    [Test]
    public async Task Circuit_breaker_is_off_by_default_and_rejects_invalid_settings()
    {
        await Assert.That(new AmazonSqsConsumerOptions().CircuitBreaker).IsNull();
        using var client = new SqsReceiveTests.ReceiveClient();
        using var host = Host(client, new(), new(), circuit: new()
        {
            FailureRatio = 2
        });
        await Assert.That(() => host.StartAsync()).Throws<ArgumentOutOfRangeException>();
        await Assert.That(client.Polls).IsEqualTo(0);
    }

    [Test]
    public async Task Opening_cancels_pending_polls_and_one_worker_polls_for_one_message_after_the_break()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        var polls = new ConcurrentQueue<CancellationToken>();
        using var client = new SqsReceiveTests.ReceiveClient(polls.Enqueue);
        var clock = new ConsumerCircuitTests.Clock();
        var control = new Control
        {
            Failing = true
        };
        using var host = Host(client, control, clock, concurrency: 3, size: 10);
        await host.StartAsync(token);
        await WaitAsync(() => client.PollSizes.Count == 3, token);

        await client.Deliveries.Writer.WriteAsync(Message(1), token);
        await WaitAsync(() => client.Visibility.Count == 1, token);
        await Assert.That(polls.All(poll => poll.IsCancellationRequested)).IsTrue();
        await Assert.That(client.Visibility.Single()).IsEqualTo(0);

        control.Failing = false;
        clock.Recovery.Fire();
        await WaitAsync(() => client.PollSizes.Count == 4, token);
        await client.Deliveries.Writer.WriteAsync(Message(2), token);
        await WaitAsync(() => client.PollSizes.Count == 7, token);

        await Assert.That(client.PollSizes.ToArray()).IsEquivalentTo(new[] { 10, 10, 10, 1, 10, 10, 10 }, CollectionOrdering.Matching);
        await Assert.That(client.Deletes).IsEqualTo(1);
        await Assert.That(client.Sends).IsEqualTo(0);
        await host.StopAsync(token);
    }

    [Test]
    public async Task Only_the_probe_worker_polls_until_its_message_reaches_the_circuit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        using var client = new SqsReceiveTests.ReceiveClient();
        using var host = Host(client, new(), new());
        var pipeline = new ConsumePipelineBuilder(host.Services.GetRequiredService<IServiceScopeFactory>(),
                host.Services.GetRequiredService<MessageTypeRegistry>(), host.Services.GetMessageSerializer("sqs"),
                static (_, _, _) => default)
            .Handler(host.Services.GetRequiredService<HandlerRegistry>().Descriptors.Single())
            .Build();
        var telemetry = host.Services.GetRequiredService<RelayerInstrumentation>().CreateEndpoint(new()
        {
            System = "aws_sqs",
            Destination = "orders"
        });
        var received = Channel.CreateUnbounded<TaskCompletionSource>();
        var clock = new ConsumerCircuitTests.Clock();
        await using var consumer = new SqsConsumer(SqsReceiveTests.Declaration(2), client, "url", async (_, abort) =>
        {
            // Continuations run inline, so completing a delivery runs its worker up to its next poll or wait.
            var release = new TaskCompletionSource();
            using var registration = abort.Register(() => release.TrySetCanceled());
            received.Writer.TryWrite(release);
            await release.Task;
        }, clock);
        consumer.ConfigureCircuit(s_firstFailureOpens, pipeline, telemetry);
        await consumer.StartAsync(token);
        await client.Deliveries.Writer.WriteAsync(Message(1), token);
        var busy = await received.Reader.ReadAsync(token);
        await Assert.That(client.Polls).IsEqualTo(2);

        pipeline.CircuitChanged!(pipeline.Circuit!.Complete(false, true));
        clock.Recovery.Fire();
        await WaitAsync(() => client.Polls == 3, token);
        await client.Deliveries.Writer.WriteAsync(Message(2), token);
        var probe = await received.Reader.ReadAsync(token);

        // The probe message has not entered the circuit yet, so the other worker must wait.
        busy.SetResult();
        await Assert.That(client.Polls).IsEqualTo(3);

        // The message never entered the circuit, so the next poll is another probe.
        probe.SetResult();
        await WaitAsync(() => client.Polls == 4, token);
        await consumer.StopAsync(token);
        await Assert.That(client.Polls).IsEqualTo(4);
    }

    [Test]
    public async Task Successes_in_a_received_batch_count_before_a_later_failure()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        using var client = new SqsReceiveTests.ReceiveClient();
        var control = new Control
        {
            Handle = static (value, _) => value == 2 ? throw new TimeoutException("dependency unavailable") : default
        };
        await client.Deliveries.Writer.WriteAsync(Message(1), token);
        await client.Deliveries.Writer.WriteAsync(Message(2), token);
        using var host = Host(client, control, new(), size: 10, circuit: new()
        {
            MinimumThroughput = 1,
            FailureRatio = 0.6
        });
        await host.StartAsync(token);
        await client.NextPoll.Task.WaitAsync(token);

        // One failure in two messages stays below the ratio, so the failed message follows the normal dead-letter policy.
        await Assert.That(client.Sends).IsEqualTo(1);
        await Assert.That(client.Deletes).IsEqualTo(2);
        await Assert.That(client.Visibility.IsEmpty).IsTrue();
        await host.StopAsync(token);
    }

    [Test]
    public async Task Messages_received_before_the_circuit_opened_return_without_running()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        using var client = new SqsReceiveTests.ReceiveClient();
        var control = new Control
        {
            Failing = true
        };

        for (var value = 1; value <= 3; value++)
        {
            await client.Deliveries.Writer.WriteAsync(Message(value), token);
        }

        using var host = Host(client, control, new(), size: 10);
        await host.StartAsync(token);
        await WaitAsync(() => client.Visibility.Count == 3, token);
        await host.StopAsync(token);

        await Assert.That(control.Values.Reader.Count).IsEqualTo(1);
        await Assert.That(client.Visibility.All(static seconds => seconds == 0)).IsTrue();
        await Assert.That(client.Deletes).IsEqualTo(0);
        await Assert.That(client.Sends).IsEqualTo(0);
    }

    [Test]
    public async Task Consumer_stops_while_open_and_stays_paused_and_healthy_after_a_restart()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        using var client = new SqsReceiveTests.ReceiveClient();
        var clock = new ConsumerCircuitTests.Clock();
        var control = new Control
        {
            Failing = true
        };
        using var host = Host(client, control, clock, concurrency: 2);
        await host.StartAsync(token);
        await WaitAsync(() => client.Polls == 2, token);
        await client.Deliveries.Writer.WriteAsync(Message(1), token);
        await WaitAsync(() => client.Visibility.Count == 1, token);

        var consumers = host.Services.GetRequiredKeyedService<IConsumerControl>("sqs");
        await consumers.StopAsync(token);
        await consumers.StartAsync(token);
        await Assert.That(client.Polls).IsEqualTo(2);
        var health = await host.Services.GetRequiredService<HealthCheckService>()
            .CheckHealthAsync(static registration => registration.Name == "relayer.consumer", token);
        await Assert.That(health.Status).IsEqualTo(HealthStatus.Healthy);

        clock.Recovery.Fire();
        await WaitAsync(() => client.Polls == 3, token);
        await host.StopAsync(token);
        await Assert.That(client.Polls).IsEqualTo(3);
    }

    [Test]
    public async Task Probe_whose_handler_requests_a_retry_opens_the_circuit_again()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        using var client = new SqsReceiveTests.ReceiveClient();
        var clock = new ConsumerCircuitTests.Clock();
        var control = new Control
        {
            Handle = static (value, context) =>
            {
                if (value == 1)
                {
                    throw new TimeoutException("dependency unavailable");
                }

                context.Features.GetRequired<ISettlementFeature>().Retry(TimeSpan.Zero);
                return default;
            }
        };
        using var host = Host(client, control, clock);
        using var states = new CircuitStates(host);
        await host.StartAsync(token);
        await client.Deliveries.Writer.WriteAsync(Message(1), token);
        await WaitAsync(() => client.Visibility.Count == 1, token);
        clock.Recovery.Fire();
        await client.Deliveries.Writer.WriteAsync(Message(2), token);
        await WaitAsync(() => client.Visibility.Count == 2, token);
        await host.StopAsync(token);

        await Assert.That(states.Values.ToArray()).IsEquivalentTo(new[] { 0, 1, 2, 1 }, CollectionOrdering.Matching);
        await Assert.That(client.Polls).IsEqualTo(2);
        await Assert.That(client.Deletes).IsEqualTo(0);
    }

    [Test]
    public async Task Permanent_failures_dead_letter_without_opening_the_circuit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        using var client = new SqsReceiveTests.ReceiveClient();
        using var host = Host(client, new(), new());
        await host.StartAsync(token);
        await client.Deliveries.Writer.WriteAsync(SqsReceiveTests.Message("bad-json", 1), token);
        await client.NextPoll.Task.WaitAsync(token);
        await Assert.That(client.Sends).IsEqualTo(1);
        await Assert.That(client.Deletes).IsEqualTo(1);
        await host.StopAsync(token);
    }

    [Test]
    public async Task Failed_batch_pauses_every_worker_and_one_message_tests_recovery()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        var polls = new ConcurrentQueue<CancellationToken>();
        using var client = new SqsReceiveTests.ReceiveClient(polls.Enqueue);
        var clock = new ConsumerCircuitTests.Clock();
        var control = new Control
        {
            Failing = true
        };

        for (var value = 1; value <= 5; value++)
        {
            await client.Deliveries.Writer.WriteAsync(Message(value), token);
        }

        // Only the last failure of the batch reaches the minimum, and still no message is copied.
        using var host = Host(client, control, clock, concurrency: 2, size: 5, circuit: new()
        {
            MinimumThroughput = 5,
            FailureRatio = 1
        }, batch: true);
        using var states = new CircuitStates(host);
        await host.StartAsync(token);
        await WaitAsync(() => client.Visibility.Count == 5, token);
        await Assert.That(polls.All(poll => poll.IsCancellationRequested)).IsTrue();
        await Assert.That(client.Visibility.All(static seconds => seconds == 0)).IsTrue();
        var pollsBeforeBreak = client.Polls;

        // A failed probe returns only its own message.
        clock.Recovery.Fire();
        await client.Deliveries.Writer.WriteAsync(Message(6), token);
        await WaitAsync(() => client.Visibility.Count == 6, token);
        await Assert.That(client.Polls).IsEqualTo(pollsBeforeBreak + 1);

        control.Failing = false;
        clock.Recovery.Fire();
        await client.Deliveries.Writer.WriteAsync(Message(7), token);
        await WaitAsync(() => client.Polls == pollsBeforeBreak + 4, token);
        await host.StopAsync(token);

        await Assert.That(client.PollSizes.Skip(pollsBeforeBreak).ToArray()).IsEquivalentTo(new[] { 1, 1, 5, 5 }, CollectionOrdering.Matching);
        await Assert.That(states.Values.ToArray()).IsEquivalentTo(new[] { 0, 1, 2, 1, 2, 0 }, CollectionOrdering.Matching);
        await Assert.That(client.Deletes).IsEqualTo(1);
        await Assert.That(client.Sends).IsEqualTo(0);
    }

    [Test]
    public async Task Batch_that_opens_the_circuit_deletes_its_completed_messages()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        using var client = new SqsReceiveTests.ReceiveClient();
        var control = new Control
        {
            Handle = static (value, _) => value > 2 ? throw new TimeoutException("dependency unavailable") : default
        };

        for (var value = 1; value <= 5; value++)
        {
            await client.Deliveries.Writer.WriteAsync(Message(value), token);
        }

        using var host = Host(client, control, new(), size: 5, circuit: new()
        {
            MinimumThroughput = 5,
            FailureRatio = 0.6
        }, batch: true);
        await host.StartAsync(token);
        await WaitAsync(() => client.Deletes == 2, token);
        await host.StopAsync(token);

        await Assert.That(client.Visibility.ToArray()).IsEquivalentTo(new[] { 0, 0, 0 });
        await Assert.That(client.Deletes).IsEqualTo(2);
        await Assert.That(client.Sends).IsEqualTo(0);
        await Assert.That(client.Polls).IsEqualTo(1);
    }

    internal static IHost Host(AmazonSQSClient client, Control control, ConsumerCircuitTests.Clock clock, int concurrency = 1,
        int size = 1, ConsumerCircuitOptions? circuit = null, string source = "orders", string dead = "dead", TopologyMode topology = TopologyMode.None, bool batch = false)
    {
        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(control);
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddRelayerAmazonSqsHealthProviders("sqs");
        builder.Services.AddRelayerHealthChecks();
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AmazonSqs("sqs", sqs =>
            {
                sqs.TopologyMode = topology;
                sqs.Options.Configure(options =>
                {
                    options.SqsClient = client;
                    options.Queues.Add(Queue(source));
                    options.Queues.Add(Queue(dead));
                });
                sqs.Consume(source, consumer =>
                {
                    if (batch)
                    {
                        consumer.Handler<BatchHandler>();
                        consumer.Batch(size, TimeSpan.Zero);
                    }
                    else
                    {
                        consumer.Handler<Handler>();
                    }

                    consumer.Concurrency(concurrency);
                    consumer.Options.CircuitBreaker = circuit ?? s_firstFailureOpens;
                    consumer.Options.ConfigureReceive = request => request.MaxNumberOfMessages = size;
                    consumer.Failures(new()
                    {
                        RetryDelays = [],
                        RedeliveryDelays = [],
                        DeadLetterEndpoint = dead
                    });
                });
            });
        });
        return builder.Build();
    }

    internal static async Task WaitAsync(Func<bool> condition, CancellationToken token)
    {
        while (!condition())
        {
            await Task.Delay(10, token);
        }
    }

    private static CreateQueueRequest Queue(string name)
    {
        return new(name)
        {
            Attributes = name.EndsWith(".fifo", StringComparison.Ordinal) ? new()
            {
                ["FifoQueue"] = "true"
            } : []
        };
    }

    private static Message Message(int value)
    {
        return SqsReceiveTests.Message($$"""{"Value":{{value}}}""", 1);
    }

    internal sealed class Control
    {
        private volatile bool _failing;

        internal bool Failing
        {
            get
            {
                return _failing;
            }
            set
            {
                _failing = value;
            }
        }

        internal Func<int, MessageContext, ValueTask>? Handle
        {
            get; init;
        }

        internal Channel<int> Values
        {
            get;
        } = Channel.CreateUnbounded<int>();
    }

    internal sealed class Handler(Control control) : IHandler<SqsReceiveFlociTests.Payload>
    {
        public ValueTask HandleAsync(SqsReceiveFlociTests.Payload message, MessageContext context, CancellationToken cancellationToken)
        {
            control.Values.Writer.TryWrite(message.Value);

            if (control.Failing)
            {
                throw new TimeoutException("dependency unavailable");
            }

            return control.Handle?.Invoke(message.Value, context) ?? default;
        }
    }

    internal sealed class BatchHandler(Control control) : IBatchHandler<SqsReceiveFlociTests.Payload>
    {
        public async ValueTask<BatchResult> HandleAsync(Batch<SqsReceiveFlociTests.Payload> batch, CancellationToken cancellationToken)
        {
            foreach (var item in batch)
            {
                control.Values.Writer.TryWrite(item.Message.Value);

                try
                {
                    await (control.Handle?.Invoke(item.Message.Value, item.Context) ?? default);
                }
                catch (TimeoutException error)
                {
                    item.Fail(error);
                }
            }

            return control.Failing ? throw new TimeoutException("dependency unavailable") : BatchResult.Success;
        }
    }

    internal sealed class CircuitStates : IDisposable
    {
        private readonly MeterListener _listener;

        internal ConcurrentQueue<int> Values
        {
            get;
        } = new();

        internal CircuitStates(IHost host)
        {
            var instrumentation = host.Services.GetRequiredService<RelayerInstrumentation>();
            _listener = new()
            {
                InstrumentPublished = (instrument, listener) =>
                {
                    if (ReferenceEquals(instrument, instrumentation.CircuitState))
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                }
            };
            _listener.SetMeasurementEventCallback<int>((_, state, _, _) => Values.Enqueue(state));
            _listener.Start();
        }

        public void Dispose()
        {
            _listener.Dispose();
        }
    }
}
