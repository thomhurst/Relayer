using System.Collections.Concurrent;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using TUnit.Assertions.Enums;

namespace Relayer.Tests;

public sealed class SqsCircuitFlociTests
{
    [Test]
    [Arguments(false, 1, false)]
    [Arguments(false, 10, false)]
    [Arguments(false, 10, true)]
    [Arguments(true, 1, false)]
    public async Task Open_circuit_keeps_messages_in_the_queue_until_a_probe_succeeds(bool fifo, int size, bool batch)
    {
        const int Count = 5;
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        using var client = new CountingClient(await SharedBrokers.FlociUrlAsync(token));
        var suffix = fifo ? ".fifo" : "";
        var source = TestContext.Current!.Isolation.GetIsolatedName("circuit") + suffix;
        var dead = TestContext.Current!.Isolation.GetIsolatedName("circuit-dead") + suffix;
        var attributes = fifo ? new Dictionary<string, string> { ["FifoQueue"] = "true" } : [];
        var url = (await client.CreateQueueAsync(new CreateQueueRequest(source) { Attributes = attributes }, token)).QueueUrl;

        // Fill the queue first, so the first receive can return several messages before one fails.
        for (var value = 1; value <= Count; value++)
        {
            var message = SqsReceiveTests.Message($$"""{"Value":{{value}}}""", 1);
            await client.SendMessageAsync(new SendMessageRequest
            {
                QueueUrl = url,
                MessageBody = message.Body,
                MessageAttributes = message.MessageAttributes,
                MessageGroupId = fifo ? "group" : null,
                MessageDeduplicationId = fifo ? "event-" + value : null
            }, token);
        }

        var clock = new ConsumerCircuitTests.Clock();
        var control = new SqsCircuitTests.Control
        {
            Failing = true
        };
        using var host = SqsCircuitTests.Host(client, control, clock, size: size, source: source, dead: dead, topology: TopologyMode.Provision, batch: batch);
        using var states = new SqsCircuitTests.CircuitStates(host);
        await host.StartAsync(token);

        // The failure that opens the circuit, then two failed probes.
        for (var attempt = 1; attempt <= 3; attempt++)
        {
            var failed = await control.Values.Reader.ReadAsync(token);

            if (fifo)
            {
                await Assert.That(failed).IsEqualTo(1);
            }

            await WaitForVisibleAsync(client, url, Count, token);
            await Assert.That(client.Receives.Count).IsEqualTo(attempt);

            // A batch handler receives the whole first batch. Each probe has one message.
            for (var other = 1; batch && attempt == 1 && other < Count; other++)
            {
                await Assert.That(control.Values.Reader.TryRead(out _)).IsTrue();
            }

            await Assert.That(control.Values.Reader.TryRead(out _)).IsFalse();
            control.Failing = attempt < 3;
            clock.Recovery.Fire();
        }

        var handled = new List<int>();

        while (handled.Count < Count)
        {
            handled.Add(await control.Values.Reader.ReadAsync(token));
        }

        await Assert.That(handled).IsEquivalentTo(Enumerable.Range(1, Count), fifo ? CollectionOrdering.Matching : CollectionOrdering.Any);
        await WaitForVisibleAsync(client, url, 0, token);
        await host.StopAsync(token);
        await Assert.That(client.Receives.Take(4).ToArray()).IsEquivalentTo(new[] { size, 1, 1, 1 }, CollectionOrdering.Matching);
        await Assert.That(states.Values.ToArray()).IsEquivalentTo(new[] { 0, 1, 2, 1, 2, 1, 2, 0 }, CollectionOrdering.Matching);
        var deadUrl = (await client.GetQueueUrlAsync(dead, token)).QueueUrl;
        await WaitForVisibleAsync(client, deadUrl, 0, token);
    }

    // Also requires that no message is in flight.
    private static async Task WaitForVisibleAsync(AmazonSQSClient client, string url, int count, CancellationToken token)
    {
        while (true)
        {
            var queue = await client.GetQueueAttributesAsync(url,
                ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"], token);

            if (queue.ApproximateNumberOfMessages == count && queue.ApproximateNumberOfMessagesNotVisible == 0)
            {
                return;
            }

            await Task.Delay(20, token);
        }
    }

    private sealed class CountingClient(string url) : AmazonSQSClient(new BasicAWSCredentials("test", "test"),
        new AmazonSQSConfig { ServiceURL = url, AuthenticationRegion = "us-east-1" })
    {
        internal ConcurrentQueue<int> Receives
        {
            get;
        } = new();

        public override Task<ReceiveMessageResponse> ReceiveMessageAsync(ReceiveMessageRequest request, CancellationToken cancellationToken = default)
        {
            Receives.Enqueue(request.MaxNumberOfMessages!.Value);
            return base.ReceiveMessageAsync(request, cancellationToken);
        }
    }
}
