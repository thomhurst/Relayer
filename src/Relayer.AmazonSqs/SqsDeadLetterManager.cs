using System.Globalization;
using System.Text;
using Amazon.SQS;
using Amazon.SQS.Model;
using Relayer.Transports;

namespace Relayer.AmazonSqs;

// SQS cannot read a queue without receiving its messages. Every operation hides one bounded batch
// and makes what it does not delete visible again.
internal sealed class SqsDeadLetterManager : IDeadLetterManager
{
    // The SQS message ID is new for every dead copy, so this ID cannot match an earlier send. It stays the same
    // when a redrive is repeated because its delete failed, so SQS then drops the duplicate.
    internal const string DeduplicationPrefix = "relayer-redrive-";

    private const int MaxNativeBatch = 10;
    private static readonly TimeSpan s_hold = TimeSpan.FromSeconds(60);

    private readonly SqsSendTransport _transport;
    private readonly TimeProvider _time;
    private readonly Dictionary<string, string> _sources = new(StringComparer.Ordinal);
    private readonly IReadOnlyList<DeadLetterSource> _listed;

    internal SqsDeadLetterManager(SqsSendTransport transport, IReadOnlyList<IConsumerDefinition> consumers, TimeProvider? time = null)
    {
        _transport = transport;
        _time = time ?? TimeProvider.System;

        foreach (var consumer in consumers)
        {
            // Transport validation requires the endpoint.
            var queue = consumer.Failure.DeadLetterEndpoint!;

            if (_sources.TryGetValue(queue, out var destination) && destination != consumer.Source)
            {
                throw new InvalidOperationException($"SQS dead-letter queue '{queue}' has multiple redrive destinations. Configure a distinct dead-letter queue for each source.");
            }

            _sources[queue] = consumer.Source;
        }

        _listed = Array.AsReadOnly(_sources.Select(item => new DeadLetterSource(item.Key, item.Value)).ToArray());
    }

    public IReadOnlyList<DeadLetterSource> List()
    {
        return _listed;
    }

    public async ValueTask<DeadLetterPage> PeekAsync(string source, int maxMessages = 20, string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        GetDestination(source, maxMessages);

        if (cursor is not null)
        {
            throw new ArgumentException("SQS queues have no read position to continue from. Omit the cursor; every peek receives the messages that are available.", nameof(cursor));
        }

        var batch = await OpenAsync(source, cancellationToken).ConfigureAwait(false);
        await using var lifetime = batch.ConfigureAwait(false);
        await batch.ReceiveAsync(maxMessages, cancellationToken).ConfigureAwait(false);
        var messages = batch.Held.Select(held => Snapshot(held.Message)).ToArray();
        await batch.ReleaseAsync().ConfigureAwait(false);
        return new(Array.AsReadOnly(messages), null);
    }

    public async ValueTask<int> RedriveAsync(string source, Func<DeadLetterMessage, bool>? filter = null,
        int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        var destination = GetDestination(source, maxMessages);
        var batch = await OpenAsync(source, cancellationToken).ConfigureAwait(false);
        await using var lifetime = batch.ConfigureAwait(false);
        var destinationUrl = _transport.GetUrl(destination);
        var fifo = destination.EndsWith(".fifo", StringComparison.Ordinal);
        // Receive the whole batch first. A redriven message that fails again at once can then not be examined twice.
        await batch.ReceiveAsync(maxMessages, cancellationToken).ConfigureAwait(false);
        var changed = 0;

        foreach (var held in batch.Held.ToArray())
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (filter is not null && !filter(Snapshot(held.Message)))
            {
                continue;
            }

            await batch.ExtendAsync(held, cancellationToken).ConfigureAwait(false);
            await _transport.Client.SendMessageAsync(CreateRedrive(held.Message, destinationUrl, fifo), cancellationToken).ConfigureAwait(false);
            await batch.DeleteAsync(held).ConfigureAwait(false);
            changed++;
        }

        await batch.ReleaseAsync().ConfigureAwait(false);
        return changed;
    }

    public async ValueTask<int> PurgeAsync(string source, int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        GetDestination(source, maxMessages);
        var batch = await OpenAsync(source, cancellationToken).ConfigureAwait(false);
        await using var lifetime = batch.ConfigureAwait(false);
        var removed = 0;

        // Delete each native batch before the next receive: a FIFO group returns no more messages while some are hidden.
        while (removed < maxMessages && await batch.ReceiveOnceAsync(maxMessages - removed, cancellationToken).ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            removed += await batch.DeleteAllAsync().ConfigureAwait(false);
        }

        return removed;
    }

    private string GetDestination(string source, int maxMessages)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxMessages, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxMessages, 100);
        ArgumentNullException.ThrowIfNull(source);
        return _sources.TryGetValue(source, out var destination) ? destination
            : throw new ArgumentException($"Unknown SQS dead-letter queue '{source}'. Use List() to find configured queues.", nameof(source));
    }

    private async ValueTask<Batch> OpenAsync(string source, CancellationToken cancellationToken)
    {
        await _transport.ResolveUrlsAsync(cancellationToken).ConfigureAwait(false);
        return new(_transport.Client, _transport.GetUrl(source), _time);
    }

    private static DeadLetterMessage Snapshot(Message message)
    {
        var result = new DeadLetterMessage
        {
            MessageId = message.MessageId,
            Body = Encoding.UTF8.GetBytes(message.Body ?? string.Empty)
        };
        result.Features.Set(message);
        return result;
    }

    private static SendMessageRequest CreateRedrive(Message message, string url, bool fifo)
    {
        var system = message.Attributes;
        var request = new SendMessageRequest
        {
            QueueUrl = url,
            MessageBody = message.Body,
            MessageAttributes = message.MessageAttributes,
            // Standard queues use native groups for fairness.
            MessageGroupId = system?.GetValueOrDefault("MessageGroupId"),
            MessageDeduplicationId = fifo ? DeduplicationPrefix + message.MessageId : null
        };

        if (system?.GetValueOrDefault("AWSTraceHeader") is { } trace)
        {
            request.MessageSystemAttributes = new()
            {
                ["AWSTraceHeader"] = new()
                {
                    DataType = "String",
                    StringValue = trace
                }
            };
        }

        return request;
    }

    private sealed class HeldMessage
    {
        internal required Message Message
        {
            get; set;
        }

        // Taken after the response, so the hold has certainly ended once s_hold has elapsed.
        internal required long HeldAt
        {
            get; set;
        }
    }

    private sealed class Batch(IAmazonSQS client, string url, TimeProvider time) : IAsyncDisposable
    {
        internal List<HeldMessage> Held
        {
            get;
        } = [];

        internal async ValueTask ReceiveAsync(int maxMessages, CancellationToken cancellationToken)
        {
            while (Held.Count < maxMessages &&
                await ReceiveOnceAsync(maxMessages - Held.Count, cancellationToken).ConfigureAwait(false))
            {
            }
        }

        // Returns false when the queue has no further message to offer.
        internal async ValueTask<bool> ReceiveOnceAsync(int maxMessages, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            // Not cancelled in flight: SQS could hide messages whose receipt handles never arrive. The long poll
            // asks every SQS server, unlike a short poll, and ends as soon as a message is available.
            var response = await client.ReceiveMessageAsync(new ReceiveMessageRequest
            {
                QueueUrl = url,
                MaxNumberOfMessages = Math.Min(maxMessages, MaxNativeBatch),
                VisibilityTimeout = (int)s_hold.TotalSeconds,
                WaitTimeSeconds = 1,
                MessageAttributeNames = ["All"],
                MessageSystemAttributeNames = ["All"]
            }, CancellationToken.None).ConfigureAwait(false);
            var heldAt = time.GetTimestamp();
            var added = false;

            foreach (var message in response.Messages ?? [])
            {
                // Standard queues can deliver a hidden message again. Only its newest receipt handle is reliable.
                if (Held.Find(held => held.Message.MessageId == message.MessageId) is { } duplicate)
                {
                    duplicate.Message = message;
                    duplicate.HeldAt = heldAt;
                    continue;
                }

                Held.Add(new()
                {
                    Message = message,
                    HeldAt = heldAt
                });
                added = true;
            }

            return added;
        }

        // A slow filter can outlast the hold. SQS rejects the change once the message is visible again, so a message
        // that another receiver can already have taken is not sent.
        internal async ValueTask ExtendAsync(HeldMessage held, CancellationToken cancellationToken)
        {
            if (time.GetElapsedTime(held.HeldAt) < s_hold / 2)
            {
                return;
            }

            await client.ChangeMessageVisibilityAsync(new ChangeMessageVisibilityRequest
            {
                QueueUrl = url,
                ReceiptHandle = held.Message.ReceiptHandle,
                VisibilityTimeout = (int)s_hold.TotalSeconds
            }, cancellationToken).ConfigureAwait(false);
            held.HeldAt = time.GetTimestamp();
        }

        // Never cancelled: SQS has already accepted the new message.
        internal async ValueTask DeleteAsync(HeldMessage held)
        {
            await client.DeleteMessageAsync(new DeleteMessageRequest
            {
                QueueUrl = url,
                ReceiptHandle = held.Message.ReceiptHandle
            }, CancellationToken.None).ConfigureAwait(false);
            Held.Remove(held);
        }

        // Deletes at most one native batch, which is all that ReceiveOnceAsync adds.
        internal async ValueTask<int> DeleteAllAsync()
        {
            var messages = Held.ToArray();
            var response = await client.DeleteMessageBatchAsync(new DeleteMessageBatchRequest
            {
                QueueUrl = url,
                Entries = messages.Select((held, index) => new DeleteMessageBatchRequestEntry
                {
                    Id = AwsBatch.EntryId(index),
                    ReceiptHandle = held.Message.ReceiptHandle
                }).ToList()
            }, CancellationToken.None).ConfigureAwait(false);

            foreach (var entry in response.Successful ?? [])
            {
                Held.Remove(messages[int.Parse(entry.Id, CultureInfo.InvariantCulture)]);
            }

            ThrowIfFailed(response.Failed, response.ResponseMetadata?.RequestId);

            if (Held.Count != 0)
            {
                throw new InvalidOperationException("SQS DeleteMessageBatch omitted the result of a dead-letter message.");
            }

            return messages.Length;
        }

        internal async ValueTask ReleaseAsync()
        {
            // SQS rejects a change for a message whose hold has already ended, and that message is visible anyway.
            var pending = Held.Where(held => time.GetElapsedTime(held.HeldAt) < s_hold).ToArray();
            Held.Clear();
            Exception? failure = null;

            foreach (var chunk in pending.Chunk(MaxNativeBatch))
            {
                try
                {
                    var response = await client.ChangeMessageVisibilityBatchAsync(new ChangeMessageVisibilityBatchRequest
                    {
                        QueueUrl = url,
                        Entries = chunk.Select((held, index) => new ChangeMessageVisibilityBatchRequestEntry
                        {
                            Id = AwsBatch.EntryId(index),
                            ReceiptHandle = held.Message.ReceiptHandle,
                            VisibilityTimeout = 0
                        }).ToList()
                    }, CancellationToken.None).ConfigureAwait(false);
                    ThrowIfFailed(response.Failed, response.ResponseMetadata?.RequestId);
                }
                catch (Exception error)
                {
                    // Still release the other messages.
                    failure ??= error;
                }
            }

            if (failure is not null)
            {
                throw new InvalidOperationException($"SQS did not make every dead-letter message visible again. The messages return to the queue within {(int)s_hold.TotalSeconds} seconds.", failure);
            }
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await ReleaseAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Keep the original failure. The messages become visible when their hold ends.
            }
        }

        private static void ThrowIfFailed(List<BatchResultErrorEntry>? failed, string? requestId)
        {
            if (failed is [var first, ..])
            {
                throw new AmazonSQSException(first.Message)
                {
                    ErrorCode = first.Code,
                    RequestId = requestId
                };
            }
        }
    }
}
