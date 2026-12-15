using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NATS.Client.Core;
using NATS.Client.JetStream;
using TUnit.Assertions.Enums;

namespace Relayer.Nats.Tests;

public sealed class NatsCircuitTests
{
    [Test]
    public async Task Circuit_breaker_is_off_by_default_and_rejects_invalid_settings()
    {
        await Assert.That(new NatsConsumerOptions().CircuitBreaker).IsNull();
        using var fixture = new Fixture(new()
        {
            Url = "nats://does-not-exist.invalid:4222"
        });
        using var host = fixture.Host(circuit: new()
        {
            FailureRatio = 2
        });
        await Assert.That(() => host.StartAsync()).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    [Arguments(1, 1)]
    [Arguments(1, 10)]
    [Arguments(3, 1)]
    [Arguments(3, 10)]
    public async Task Open_circuit_keeps_messages_in_the_stream_until_a_probe_succeeds(int concurrency, int maxMsgs)
    {
        const int Count = 5;
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(concurrency, maxMsgs);
        fixture.Control.Failing = true;

        // One worker can have every message in its buffer when the first one fails. Several workers are idle instead.
        var first = concurrency == 1 ? Count : 1;
        await fixture.PublishAsync(1, first, token);
        await host.StartAsync(token);

        // The failure that opens the circuit.
        await Assert.That(await fixture.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await fixture.WaitForPauseAsync(2, token);
        await fixture.PublishAsync(first + 1, Count - first, token);

        for (var probe = 1; probe <= 2; probe++)
        {
            fixture.Clock.Recovery.Fire();
            await fixture.Control.Values.Reader.ReadAsync(token);
            await fixture.WaitForPauseAsync(2 + probe * 2, token);
            await Assert.That(fixture.Control.Values.Reader.TryRead(out _)).IsFalse();
        }

        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        var handled = new List<int>();

        while (handled.Count < Count)
        {
            handled.Add(await fixture.Control.Values.Reader.ReadAsync(token));
        }

        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        await Assert.That(handled).IsEquivalentTo(Enumerable.Range(1, Count));
        await Assert.That(fixture.Control.Values.Reader.TryRead(out _)).IsFalse();
        await Assert.That(fixture.States.Values.ToArray()).IsEquivalentTo(new[] { 0, 1, 2, 1, 2, 1, 2, 0 }, CollectionOrdering.Matching);
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    public async Task Only_one_worker_tests_recovery()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(concurrency: 3, maxMsgs: 10);
        fixture.Control.Failing = true;
        await host.StartAsync(token);
        await fixture.PublishAsync(1, 1, token);
        await fixture.Control.Values.Reader.ReadAsync(token);
        await fixture.WaitForPauseAsync(2, token);
        await fixture.PublishAsync(2, 4, token);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Control.Gate = release.Task;
        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        await fixture.Control.Values.Reader.ReadAsync(token);

        // The probe pulled one message and is still running, so no worker has asked the server for another.
        await fixture.WaitForNoPullsAsync(token);
        var info = await fixture.ConsumerAsync(token);
        await Assert.That(info.NumPending).IsEqualTo(4UL);
        await Assert.That(info.NumAckPending).IsEqualTo(1);
        await Assert.That(fixture.Control.Values.Reader.TryRead(out _)).IsFalse();

        release.SetResult();
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
        await Assert.That(fixture.Control.Values.Reader.Count).IsEqualTo(4);
        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(0L);
    }

    [Test]
    public async Task Consumer_stops_while_open_and_stays_paused_after_a_restart()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(concurrency: 2);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        fixture.Control.Failing = true;
        await fixture.PublishAsync(1, 1, token);
        await host.StartAsync(token);
        await fixture.Control.Values.Reader.ReadAsync(token);
        await fixture.WaitForPauseAsync(2, token);

        await transport.StopAsync(token);
        await Assert.That(transport.Consumers.Single().Completion.IsCompletedSuccessfully).IsTrue();
        await transport.StartAsync(token);
        await Assert.That((await fixture.ConsumerAsync(token)).NumWaiting).IsEqualTo(0);

        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        await Assert.That(await fixture.Control.Values.Reader.ReadAsync(token)).IsEqualTo(1);
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);
    }

    [Test]
    public async Task Consumer_stops_while_a_probe_waits_for_a_message()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host(concurrency: 3);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        fixture.Control.Failing = true;
        await fixture.PublishAsync(1, 1, token);
        await host.StartAsync(token);
        await fixture.Control.Values.Reader.ReadAsync(token);
        await fixture.WaitForPauseAsync(2, token);
        await fixture.PurgeAsync(token);

        fixture.Clock.Recovery.Fire();

        while ((await fixture.ConsumerAsync(token)).NumWaiting != 1)
        {
            await Task.Delay(10, token);
        }

        await host.StopAsync(token);
        await Assert.That(transport.Consumers.Single().Completion.IsCompletedSuccessfully).IsTrue();
        await Assert.That((await fixture.ConsumerAsync(token)).NumWaiting).IsEqualTo(0);
    }

    [Test]
    public async Task Open_circuit_survives_a_lost_connection_and_recovers_after_the_native_reconnect()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        // This test takes the server offline.
        await using var broker = await NatsTopologyTests.Broker.StartAsync(token);
        using var fixture = new Fixture(broker.Options());
        // The server forgets a returned message when it restarts, so AckWait then controls its redelivery.
        await using var native = await fixture.ProvisionAsync(token, TimeSpan.FromSeconds(2));
        using var host = fixture.Host(concurrency: 2);
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        fixture.Control.Failing = true;
        await fixture.PublishAsync(1, 1, token);
        await host.StartAsync(token);
        await fixture.Control.Values.Reader.ReadAsync(token);
        await fixture.WaitForPauseAsync(2, token);

        await fixture.PublishAsync(2, 1, token);

        var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.Connection!.ConnectionDisconnected += (_, _) =>
        {
            disconnected.TrySetResult();
            return default;
        };
        await broker.SetConnectedAsync(false, token);
        await disconnected.Task.WaitAsync(token);

        // The break ends during the outage, so the probe's native call has to wait for the reconnect.
        fixture.Control.Failing = false;
        fixture.Clock.Recovery.Fire();
        await broker.SetConnectedAsync(true, token);

        var handled = new HashSet<int>();

        while (handled.Count < 2)
        {
            handled.Add(await fixture.Control.Values.Reader.ReadAsync(token));
        }

        await fixture.WaitForAcknowledgedAsync(token);
        await Assert.That(transport.Consumers.Single().Completion.IsCompleted).IsFalse();
        await host.StopAsync(token);
    }

    [Test]
    public async Task Permanent_failures_dead_letter_without_opening_the_circuit()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        using var fixture = new Fixture(broker.Options());
        await using var native = await fixture.ProvisionAsync(token);
        using var host = fixture.Host();
        await fixture.PublishAsync("bad-json", token);
        await host.StartAsync(token);
        await fixture.WaitForAcknowledgedAsync(token);
        await host.StopAsync(token);

        await Assert.That(await fixture.DeadLettersAsync(token)).IsEqualTo(1L);
        await Assert.That(fixture.States.Values.ToArray()).IsEquivalentTo(new[] { 0 });
    }

    [Message("nats.circuit.work")]
    public sealed record Work(int Value);

    public sealed class Handler(Control control) : IHandler<Work>
    {
        public async ValueTask HandleAsync(Work message, MessageContext context, CancellationToken cancellationToken)
        {
            var gate = control.Gate;
            control.Values.Writer.TryWrite(message.Value);

            if (control.Failing)
            {
                throw new TimeoutException("dependency unavailable");
            }

            await gate.WaitAsync(cancellationToken);
        }
    }

    public sealed class Control
    {
        private volatile bool _failing;
        private volatile Task _gate = Task.CompletedTask;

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

        internal Task Gate
        {
            get
            {
                return _gate;
            }
            set
            {
                _gate = value;
            }
        }

        internal Channel<int> Values
        {
            get;
        } = Channel.CreateUnbounded<int>();
    }

    private sealed class Fixture : IDisposable
    {
        private readonly NatsOpts _options;
        private readonly string _subject = TestContext.Current!.Isolation.GetIsolatedName("circuit_orders");
        private readonly string _dead = TestContext.Current!.Isolation.GetIsolatedName("circuit_dead");
        private NatsJSContext? _jetStream;

        internal Fixture(NatsOpts options)
        {
            _options = options;
            States = new(Stream);
        }

        internal string Stream
        {
            get;
        } = TestContext.Current!.Isolation.GetIsolatedName("circuit");

        internal CircuitStates States
        {
            get;
        }

        internal Control Control
        {
            get;
        } = new();

        internal Clock Clock
        {
            get;
        } = new();

        // The returned connection stays usable for the whole test. It is separate from the consumer's connection.
        internal async Task<NatsConnection> ProvisionAsync(CancellationToken token, TimeSpan? ackWait = null)
        {
            var native = new NatsConnection(_options);
            _jetStream = new(native);
            await _jetStream.CreateStreamAsync(new(Stream, [_subject]), token);
            await _jetStream.CreateStreamAsync(new(_dead, [_dead]), token);
            await _jetStream.CreateConsumerAsync(Stream, new("worker")
            {
                AckWait = ackWait ?? TimeSpan.FromSeconds(30)
            }, token);
            return native;
        }

        internal IHost Host(int concurrency = 1, int maxMsgs = 1, ConsumerCircuitOptions? circuit = null)
        {
            var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(Control);
            builder.Services.AddSingleton<TimeProvider>(Clock);
            builder.Services.AddRelayer(relayer =>
            {
                relayer.AddMessageTypesFromThisAssembly();
                relayer.UseJsonSerializer(NatsCircuitJson.Default);
                relayer.Nats("nats", nats =>
                {
                    nats.TopologyMode = TopologyMode.None;
                    nats.Options.Configure(transport =>
                    {
                        transport.ConnectionOptions = _options;
                        transport.Streams.Add(new(Stream));
                        transport.Consumers.Add(new(Stream, "worker"));
                    });
                    nats.Consume("worker", consumer =>
                    {
                        consumer.Handler<Handler>();
                        consumer.Concurrency(concurrency);
                        consumer.Options.Stream = Stream;
                        consumer.Options.Settings = new()
                        {
                            MaxMsgs = maxMsgs,
                            DrainOnCancel = true
                        };
                        consumer.Options.CircuitBreaker = circuit ?? new()
                        {
                            MinimumThroughput = 1
                        };
                        consumer.Failures(new()
                        {
                            RetryDelays = [],
                            RedeliveryDelays = [],
                            DeadLetterEndpoint = _dead
                        });
                    });
                });
            });
            return builder.Build();
        }

        internal async Task PublishAsync(int start, int count, CancellationToken token)
        {
            for (var value = start; value < start + count; value++)
            {
                await PublishAsync($$"""{"Value":{{value}}}""", token);
            }
        }

        internal async Task PublishAsync(string body, CancellationToken token)
        {
            var headers = new NatsHeaders
            {
                ["ce-specversion"] = "1.0",
                ["ce-id"] = Guid.NewGuid().ToString("N"),
                ["ce-source"] = "tests",
                ["ce-type"] = "nats.circuit.work;v=1",
                ["content-type"] = "application/json"
            };
            (await _jetStream!.PublishAsync(_subject, body, NatsUtf8PrimitivesSerializer<string>.Default, headers: headers, cancellationToken: token))
                .EnsureSuccess();
        }

        internal async Task PurgeAsync(CancellationToken token)
        {
            await _jetStream!.PurgeStreamAsync(Stream, new(), token);
        }

        internal async Task<NATS.Client.JetStream.Models.ConsumerInfo> ConsumerAsync(CancellationToken token)
        {
            return (await _jetStream!.GetConsumerAsync(Stream, "worker", token)).Info;
        }

        // The circuit records its state before the workers drain. Every probe adds two states.
        internal async Task WaitForPauseAsync(int states, CancellationToken token)
        {
            while (States.Values.Count < states)
            {
                await Task.Delay(10, token);
            }

            await WaitForNoPullsAsync(token);
        }

        internal async Task WaitForNoPullsAsync(CancellationToken token)
        {
            while ((await ConsumerAsync(token)).NumWaiting != 0)
            {
                await Task.Delay(10, token);
            }
        }

        internal async Task WaitForAcknowledgedAsync(CancellationToken token)
        {
            while (await ConsumerAsync(token) is { NumPending: not 0 } or { NumAckPending: not 0 })
            {
                await Task.Delay(10, token);
            }
        }

        internal async Task<long> DeadLettersAsync(CancellationToken token)
        {
            return (await _jetStream!.GetStreamAsync(_dead, cancellationToken: token)).Info.State.Messages;
        }

        public void Dispose()
        {
            States.Dispose();
        }
    }

    // The circuit creates its sampling timer first and its recovery timer second. Nothing else uses this clock's timers.
    private sealed class Clock : TimeProvider
    {
        private readonly List<ManualTimer> _timers = [];

        internal ManualTimer Recovery => _timers[1];

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(() => callback(state));
            _timers.Add(timer);
            return timer;
        }
    }

    private sealed class ManualTimer(Action callback) : ITimer
    {
        internal void Fire()
        {
            callback();
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            return true;
        }

        public void Dispose()
        {
        }

        public ValueTask DisposeAsync()
        {
            return default;
        }
    }

    private sealed class CircuitStates : IDisposable
    {
        private readonly MeterListener _listener;

        internal ConcurrentQueue<int> Values
        {
            get;
        } = new();

        internal CircuitStates(string stream)
        {
            _listener = new()
            {
                InstrumentPublished = static (instrument, listener) =>
                {
                    if (instrument.Name == "relayer.circuit.state")
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                }
            };
            _listener.SetMeasurementEventCallback<int>((_, state, tags, _) =>
            {
                foreach (var tag in tags)
                {
                    // Other tests in this process use other streams.
                    if (tag.Key == "messaging.destination.name" && Equals(tag.Value, stream))
                    {
                        Values.Enqueue(state);
                    }
                }
            });
            _listener.Start();
        }

        public void Dispose()
        {
            _listener.Dispose();
        }
    }
}

[JsonSerializable(typeof(NatsCircuitTests.Work))]
internal partial class NatsCircuitJson : JsonSerializerContext;
