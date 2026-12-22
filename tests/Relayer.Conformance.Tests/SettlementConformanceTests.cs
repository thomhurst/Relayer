using System.Buffers;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Relayer.Testing;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Conformance.Tests;

public class SettlementConformanceTests
{
    [Test]
    public async Task Settlement_rejects_original_replay_during_restart_drain()
    {
        var fixture = new SettlementFixture(replayDuringDrain: true);
        var suite = new TransportConformanceSuite<OutgoingMessage, TestBinding>((_, _) => new(fixture));

        var error = await Assert.That(async () =>
        {
            await suite.RunAsync(TransportConformanceCase.SendReceiveSettle);
        }).Throws<InvalidOperationException>();

        await Assert.That(error!.InnerException!.Message).Contains("Original message replayed after the restart marker");
        await Assert.That(fixture.SettledBodies)
            .IsEquivalentTo(["{\"Value\":1}", "{\"Value\":2}", "{\"Value\":1}"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Settlement_accepts_healthy_restart_and_checks_native_completion()
    {
        var fixture = new SettlementFixture(replayDuringDrain: false);
        var suite = new TransportConformanceSuite<OutgoingMessage, TestBinding>((_, _) => new(fixture));

        var result = await suite.RunAsync(TransportConformanceCase.SendReceiveSettle);

        await Assert.That(result.Skipped).IsFalse();
        await Assert.That(fixture.SettlementVerified).IsTrue();
        await Assert.That(fixture.SettledBodies).IsEquivalentTo(["{\"Value\":1}", "{\"Value\":2}"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Early_scheduled_delivery_reports_the_due_and_received_times()
    {
        // The fixture delivers inside SendAsync, so the message arrives before its due time.
        var fixture = new SettlementFixture(replayDuringDrain: false)
        {
            Capabilities = new()
            {
                MaxDeliveryDelay = TimeSpan.FromMinutes(1)
            }
        };
        var suite = new TransportConformanceSuite<OutgoingMessage, TestBinding>((_, _) => new(fixture));

        var error = await Assert.That(async () =>
        {
            await suite.RunAsync(TransportConformanceCase.Delay);
        }).Throws<InvalidOperationException>();

        var message = error!.InnerException!.Message;
        var times = Regex.Match(message, @"Scheduled delivery ran before its due time\. Due: (\S+); received: (\S+); early by: (\S+)\.$");
        await Assert.That(times.Success).IsTrue().Because(message);
        var due = DateTimeOffset.Parse(times.Groups[1].Value, CultureInfo.InvariantCulture);
        var received = DateTimeOffset.Parse(times.Groups[2].Value, CultureInfo.InvariantCulture);
        await Assert.That(due).IsEqualTo(fixture.DeliverAt!.Value);
        await Assert.That(received).IsLessThan(due);
        await Assert.That(TimeSpan.Parse(times.Groups[3].Value, CultureInfo.InvariantCulture)).IsEqualTo(due - received);
    }

    private readonly struct TestBinding : IMessageBinding<OutgoingMessage>
    {
        public static ReadOnlySequence<byte> GetBody(OutgoingMessage message)
        {
            return new(message.Body);
        }

        public static int? GetDeliveryCount(OutgoingMessage message)
        {
            return null;
        }

        public static bool TryGetHeader(OutgoingMessage message, string name, out WireString value)
        {
            foreach (var header in message.Headers.Span)
            {
                if (header.Key == name)
                {
                    value = header.Value;
                    return true;
                }
            }

            value = default;
            return false;
        }
    }

    private sealed class SettlementFixture(bool replayDuringDrain) : ITransportConformanceFixture<OutgoingMessage>, ITransport
    {
        private Func<OutgoingMessage, CancellationToken, ValueTask<Disposition>> _receive = null!;
        private OutgoingMessage? _replay;
        private int _starts;
        private int _pending;

        internal List<string> SettledBodies
        {
            get;
        } = [];

        internal TransportCapabilities Capabilities
        {
            get; init;
        } = new();

        internal DateTimeOffset? DeliverAt
        {
            get; private set;
        }

        internal bool SettlementVerified
        {
            get; private set;
        }

        public ITransport Transport => this;

        public string Name => "conformance";

        public string Destination => "settlement";

        public string MessagingSystem => "test";

        public string SettlementOperation => "complete";

        public HeaderNames HeaderNames
        {
            get;
        } = new();

        public void RegisterConsumer(Func<OutgoingMessage, CancellationToken, ValueTask<Disposition>> receive)
        {
            _receive = receive;
        }

        public async ValueTask SendAsync(OutgoingMessage message, CancellationToken token)
        {
            DeliverAt = message.DeliverAt;

            if (replayDuringDrain && _starts == 1)
            {
                _replay = new(message.Destination, message.Body.ToArray(), message.Headers.ToArray());
            }

            await DeliverAsync(message, token);
        }

        public ValueTask SettleAsync(OutgoingMessage incoming, Disposition disposition, CancellationToken token)
        {
            if (disposition.Kind != DispositionKind.Complete)
            {
                throw new InvalidOperationException("Expected the delivery to complete.");
            }

            SettledBodies.Add(Encoding.UTF8.GetString(incoming.Body.Span));
            _pending--;
            return ValueTask.CompletedTask;
        }

        public Task StartAsync(CancellationToken token)
        {
            _starts++;
            return Task.CompletedTask;
        }

        public async Task StopAsync(CancellationToken token)
        {
            if (_starts == 2 && _replay is { } replay)
            {
                // The marker was settled in SendAsync. Only this drain delivers the original again.
                _replay = null;
                await DeliverAsync(replay, token);
            }
        }

        public ValueTask VerifySettlementAsync(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();

            if (_pending != 0)
            {
                throw new InvalidOperationException("The queue still has unsettled messages.");
            }

            SettlementVerified = true;
            return ValueTask.CompletedTask;
        }

        private async ValueTask DeliverAsync(OutgoingMessage message, CancellationToken token)
        {
            _pending++;
            await _receive(message, token);
        }

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return Capabilities;
        }

        public ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken token)
        {
            throw new NotSupportedException();
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken token)
        {
            throw new NotSupportedException();
        }

        public ValueTask<ConformanceDeadLetter> ReadDeadLetterAsync(CancellationToken token)
        {
            throw new NotSupportedException();
        }

        public Task DisconnectAsync(CancellationToken token)
        {
            throw new NotSupportedException();
        }

        public Task ReconnectAsync(CancellationToken token)
        {
            throw new NotSupportedException();
        }
    }
}
