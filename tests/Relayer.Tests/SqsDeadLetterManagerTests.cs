using System.Collections.Concurrent;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.DependencyInjection;
using TUnit.Assertions.Enums;

namespace Relayer.Tests;

public sealed class SqsDeadLetterManagerTests
{
    private const string Dead = "orders-errors";

    [Test]
    public async Task List_returns_the_dead_letter_queue_of_each_consumer()
    {
        using var client = new Client();
        await using var provider = SqsDeadLetterTests.Provider(client, null, ("orders", Dead), ("billing", "billing-errors"));

        await Assert.That(Manager(provider).List()).IsEquivalentTo(new[]
        {
            new DeadLetterSource(Dead, "orders"),
            new DeadLetterSource("billing-errors", "billing")
        });
    }

    [Test]
    public async Task Two_sources_cannot_share_a_dead_letter_queue()
    {
        using var client = new Client();
        await using var provider = SqsDeadLetterTests.Provider(client, null, ("orders", Dead), ("billing", Dead));

        await Assert.That(() => Manager(provider)).Throws<InvalidOperationException>()
            .WithMessageContaining("'orders-errors' has multiple redrive destinations");
    }

    [Test]
    public async Task Invalid_requests_fail_before_the_broker_is_used()
    {
        using var client = new Client("first");
        await using var provider = SqsDeadLetterTests.Provider(client, null, ("orders", Dead));
        var manager = Manager(provider);

        await Assert.That(async () => await manager.PeekAsync(Dead, 0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.RedriveAsync(Dead, maxMessages: 101)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.PurgeAsync("orders")).Throws<ArgumentException>().WithMessageContaining("'orders'");
        await Assert.That(async () => await manager.PeekAsync(Dead, cursor: "1")).Throws<ArgumentException>()
            .WithMessageContaining("Omit the cursor");
        await Assert.That(client.Calls).IsEmpty();
    }

    [Test]
    public async Task Cancellation_during_a_receive_returns_the_received_messages()
    {
        using var cancellation = new CancellationTokenSource();
        using var client = new Client("first");
        // Cancelling the native request could hide messages whose receipt handles are lost.
        client.OnReceive = token =>
        {
            cancellation.Cancel();
            token.ThrowIfCancellationRequested();
        };
        await using var provider = SqsDeadLetterTests.Provider(client, null, ("orders", Dead));

        await Assert.That(async () => await Manager(provider).PeekAsync(Dead, cancellationToken: cancellation.Token))
            .Throws<OperationCanceledException>();
        await Assert.That(client.Calls).IsEquivalentTo(["receive", "release first"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task A_message_delivered_twice_is_examined_once_and_settled_with_its_newest_receipt()
    {
        using var client = new Client("first", "first");
        await using var provider = SqsDeadLetterTests.Provider(client, null, ("orders", Dead));
        var examined = 0;

        var count = await Manager(provider).RedriveAsync(Dead, _ => ++examined > 0);

        await Assert.That(count).IsEqualTo(1);
        await Assert.That(examined).IsEqualTo(1);
        await Assert.That(client.Calls).IsEquivalentTo(["receive", "receive", "send first", "delete first#2"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task A_slow_filter_extends_the_hold_before_the_send()
    {
        var clock = new Clock();
        using var client = new Client("first");
        await using var provider = SqsDeadLetterTests.Provider(client, clock, ("orders", Dead));

        await Manager(provider).RedriveAsync(Dead, _ =>
        {
            clock.Advance(TimeSpan.FromSeconds(30));
            return true;
        });

        await Assert.That(client.Calls).IsEquivalentTo(["receive", "receive", "extend first", "send first", "delete first"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task A_message_whose_hold_was_lost_is_not_sent()
    {
        var clock = new Clock();
        using var client = new Client("first")
        {
            VisibilityFailure = new AmazonSQSException("not in flight")
        };
        await using var provider = SqsDeadLetterTests.Provider(client, clock, ("orders", Dead));

        await Assert.That(async () => await Manager(provider).RedriveAsync(Dead, _ =>
        {
            clock.Advance(TimeSpan.FromMinutes(2));
            return true;
        })).Throws<AmazonSQSException>().WithMessageContaining("not in flight");
        // The hold has ended, so there is nothing to release.
        await Assert.That(client.Calls).IsEquivalentTo(["receive", "receive", "extend first"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task A_failed_release_fails_a_peek_but_does_not_hide_an_earlier_error()
    {
        using var client = new Client("first")
        {
            FailRelease = true
        };
        await using var provider = SqsDeadLetterTests.Provider(client, null, ("orders", Dead));

        await Assert.That(async () => await Manager(provider).PeekAsync(Dead)).Throws<InvalidOperationException>()
            .WithMessageContaining("return to the queue within 60 seconds");

        client.Add("second");
        await Assert.That(async () => await Manager(provider).RedriveAsync(Dead, _ => throw new FormatException("filter")))
            .Throws<FormatException>();
    }

    [Test]
    public async Task A_failed_purge_entry_fails_the_call_and_releases_the_message()
    {
        using var client = new Client("first")
        {
            FailDelete = true
        };
        await using var provider = SqsDeadLetterTests.Provider(client, null, ("orders", Dead));

        await Assert.That(async () => await Manager(provider).PurgeAsync(Dead)).Throws<AmazonSQSException>()
            .WithMessageContaining("delete");
        await Assert.That(client.Calls).IsEquivalentTo(["receive", "purge first", "release first"], CollectionOrdering.Matching);
    }

    private static IDeadLetterManager Manager(ServiceProvider provider)
    {
        return provider.GetRequiredKeyedService<IDeadLetterManager>("sqs");
    }

    private sealed class Clock : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp()
        {
            return _ticks;
        }

        internal void Advance(TimeSpan time)
        {
            _ticks += time.Ticks;
        }
    }

    // Returns one message per receive. The receipt handle is the message ID, with a suffix for a repeated delivery.
    private sealed class Client(params string[] ids) : AmazonSQSClient(new BasicAWSCredentials("test", "test"),
        new AmazonSQSConfig { ServiceURL = "http://localhost", AuthenticationRegion = "us-east-1" })
    {
        private readonly Queue<string> _ids = new(ids);
        private readonly Dictionary<string, int> _deliveries = [];

        internal ConcurrentQueue<string> Calls
        {
            get;
        } = new();

        internal Action<CancellationToken>? OnReceive
        {
            get; set;
        }

        internal Exception? VisibilityFailure
        {
            get; init;
        }

        internal bool FailRelease
        {
            get; init;
        }

        internal bool FailDelete
        {
            get; init;
        }

        internal void Add(string id)
        {
            _ids.Enqueue(id);
        }

        public override Task<GetQueueUrlResponse> GetQueueUrlAsync(string queueName, CancellationToken cancellationToken = default)
        {
            return Task.FromResult(new GetQueueUrlResponse { QueueUrl = "http://localhost/" + queueName });
        }

        public override Task<ReceiveMessageResponse> ReceiveMessageAsync(ReceiveMessageRequest request, CancellationToken cancellationToken = default)
        {
            Calls.Enqueue("receive");
            OnReceive?.Invoke(cancellationToken);
            var response = new ReceiveMessageResponse();

            if (_ids.TryDequeue(out var id))
            {
                var delivery = _deliveries[id] = _deliveries.GetValueOrDefault(id) + 1;
                response.Messages =
                [
                    new()
                    {
                        MessageId = id,
                        Body = id,
                        ReceiptHandle = delivery == 1 ? id : $"{id}#{delivery}"
                    }
                ];
            }

            return Task.FromResult(response);
        }

        public override Task<SendMessageResponse> SendMessageAsync(SendMessageRequest request, CancellationToken cancellationToken = default)
        {
            Calls.Enqueue("send " + request.MessageBody);
            return Task.FromResult(new SendMessageResponse());
        }

        public override Task<DeleteMessageResponse> DeleteMessageAsync(DeleteMessageRequest request, CancellationToken cancellationToken = default)
        {
            Calls.Enqueue("delete " + request.ReceiptHandle);
            return Task.FromResult(new DeleteMessageResponse());
        }

        public override Task<DeleteMessageBatchResponse> DeleteMessageBatchAsync(DeleteMessageBatchRequest request, CancellationToken cancellationToken = default)
        {
            var response = new DeleteMessageBatchResponse();

            foreach (var entry in request.Entries)
            {
                Calls.Enqueue("purge " + entry.ReceiptHandle);

                if (FailDelete)
                {
                    (response.Failed ??= []).Add(new()
                    {
                        Id = entry.Id,
                        Code = "InternalError",
                        Message = "delete"
                    });
                }
                else
                {
                    (response.Successful ??= []).Add(new()
                    {
                        Id = entry.Id
                    });
                }
            }

            return Task.FromResult(response);
        }

        public override Task<ChangeMessageVisibilityResponse> ChangeMessageVisibilityAsync(ChangeMessageVisibilityRequest request, CancellationToken cancellationToken = default)
        {
            Calls.Enqueue("extend " + request.ReceiptHandle);
            return VisibilityFailure is { } error ? Task.FromException<ChangeMessageVisibilityResponse>(error)
                : Task.FromResult(new ChangeMessageVisibilityResponse());
        }

        public override Task<ChangeMessageVisibilityBatchResponse> ChangeMessageVisibilityBatchAsync(ChangeMessageVisibilityBatchRequest request, CancellationToken cancellationToken = default)
        {
            var response = new ChangeMessageVisibilityBatchResponse();

            foreach (var entry in request.Entries)
            {
                Calls.Enqueue("release " + entry.ReceiptHandle);

                if (FailRelease)
                {
                    (response.Failed ??= []).Add(new()
                    {
                        Id = entry.Id,
                        Code = "InternalError",
                        Message = "release"
                    });
                }
            }

            return Task.FromResult(response);
        }
    }
}
