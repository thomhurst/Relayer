using System.Buffers;
using Amazon.SQS.Model;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.AmazonSqs;

internal sealed class SqsHostedService(IServiceProvider provider, string name)
    : ConsumerHostedService($"SQS transport '{name}'", provider.GetService<IHostApplicationLifetime>())
{
    private SqsSendTransport? _transport;
    private bool _composed;

    protected override bool AutoStartConsumers =>
        provider.GetRequiredService<IOptionsMonitor<AmazonSqsTransportOptions>>().Get(name).AutoStartConsumers;

    protected override Task StartConsumersAsync(CancellationToken cancellationToken)
    {
        return _transport!.StartAsync(cancellationToken);
    }

    protected override Task StopConsumersAsync(CancellationToken cancellationToken)
    {
        return _transport?.StopAsync(cancellationToken) ?? Task.CompletedTask;
    }

    protected override async Task ComposeAsync(CancellationToken cancellationToken)
    {
        _transport ??= provider.GetRequiredKeyedService<SqsSendTransport>(name);
        await _transport.ResolveUrlsAsync(cancellationToken).ConfigureAwait(false);

        if (!_composed)
        {
            var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
            var tracing = provider.GetRequiredService<MessageTracing>();
            var handlers = provider.GetRequiredService<HandlerRegistry>();
            var receivers = new List<SqsConsumer>(definition.Consumers.Count);

            foreach (var declaration in definition.Consumers)
            {
                var consumer = (ConsumerDefinition<AmazonSqsConsumerOptions>)declaration;
                var endpoint = new MessagingEndpoint
                {
                    System = "aws_sqs",
                    Destination = consumer.Source,
                    ServerAddress = _transport.Server.Address,
                    ServerPort = _transport.Server.Port
                };
                var batched = consumer.BatchSize > 1;
                var settlement = new SqsSettlement(tracing, endpoint);
                var telemetry = provider.GetRequiredService<RelayerInstrumentation>().CreateEndpoint(new()
                {
                    System = "aws_sqs",
                    Destination = consumer.Source,
                    ServerAddress = endpoint.ServerAddress,
                    ServerPort = endpoint.ServerPort
                });
                var failures = new FailurePipeline(provider, name, consumer.Source, consumer.Source,
                    nativeRedeliveryOnly: false, consumer.Failure,
                    (context, destination) => Copy(context, consumer.Options.HeaderNames.Id, _transport.GetIdentityHeader(destination),
                        deadLetter: destination != consumer.Source),
                    provider.GetService<IFailureScheduler>(), timeProvider: null)
                {
                    // A batch pipeline has no endpoint recorder, so its dead letters are counted here.
                    EnlistDeadLetterCount = batched ? () => telemetry.RecordDeadLettered() : null,
                };
                await _transport.ValidateRedriveAsync(consumer.Source, failures.GetLongestNativeRedeliveryRun(), cancellationToken).ConfigureAwait(false);
                var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
                    provider.GetRequiredService<MessageTypeRegistry>(), provider.GetMessageSerializer(name), failures,
                    consumer.FailureClassifier ?? provider.GetService<IFailureClassifier>());
                pipeline.Tracing(tracing, endpoint);

                if (batched)
                {
                    pipeline.Settle(settlement.SettleBatchItemAsync);
                }
                else
                {
                    pipeline.Telemetry(telemetry).Settle(settlement.SettleAsync);
                }

                pipeline.ConfigureConsumer(provider, consumer);

                ConsumePipeline composed;
                int capacity;

                if (batched)
                {
                    capacity = checked(consumer.Concurrency * consumer.BatchSize);
                    composed = pipeline.BuildBatch(handlers.Descriptors.Single(consumer.Selects), consumer);
                }
                else
                {
                    foreach (var handler in handlers.Descriptors)
                    {
                        if (consumer.Selects(handler))
                        {
                            pipeline.Handler(handler);
                        }
                    }

                    // Standard workers may retain up to ten durable deliveries awaiting native batch deletion.
                    capacity = checked(consumer.Concurrency * (consumer.Source.EndsWith(".fifo", StringComparison.Ordinal) ? 1 : 10));
                    composed = pipeline.Build(capacity);
                }

                var receive = new ReceivePipeline<SqsDelivery, SqsMessageBinding>(composed, consumer.Options.HeaderNames, capacity);
                var receiver = new SqsConsumer(consumer, _transport.Client, _transport.GetUrl(consumer.Source), receive.ProcessSettledAsync,
                    provider.GetService<TimeProvider>(), provider.GetService<ILoggerFactory>()?.CreateLogger<SqsConsumer>())
                {
                    ReceiveBatch = batched ? receive.ProcessBatchAsync : null,
                    BatchDeleteMetrics = settlement.DeleteMetrics,
                    TrackHealth = _transport.HealthTracking
                };

                if (consumer.Options.CircuitBreaker is { } circuit)
                {
                    receiver.ConfigureCircuit(circuit, composed, telemetry);
                }

                receivers.Add(receiver);
            }

            _transport.Consumers.AddRange(receivers);
            _composed = true;
        }
    }

    internal static OutgoingMessage Copy(MessageContext context, string sourceIdentityHeader = "ce_id", string destinationIdentityHeader = "ce_id",
        bool deadLetter = true)
    {
        var delivery = context.Features.GetRequired<NativeMessage<SqsDelivery>>().Message;
        var attributes = delivery.Message.MessageAttributes;
        var fifo = delivery.QueueUrl.EndsWith(".fifo", StringComparison.Ordinal);
        // Normal envelope copies remain persistable. A malformed or differently bound FIFO
        // identity can require the original native fallback, which an outbox cannot store.
        var hasSourceIdentity = attributes?.TryGetValue(sourceIdentityHeader, out var sourceIdentity) == true &&
            sourceIdentity.DataType == "String" && IsDeduplicationId(sourceIdentity.StringValue);
        var hasDestinationIdentity = attributes?.TryGetValue(destinationIdentityHeader, out var destinationIdentity) == true &&
            destinationIdentity.DataType == "String" && IsDeduplicationId(destinationIdentity.StringValue);
        var nativeDeduplication = delivery.Message.Attributes?.GetValueOrDefault("MessageDeduplicationId");
        // A redriven message can fail again within five minutes of its first dead-letter copy. SQS would drop a second
        // copy with the same envelope identity, and the consumer would then delete the only remaining message.
        var redriven = deadLetter && nativeDeduplication?.StartsWith(SqsDeadLetterManager.DeduplicationPrefix, StringComparison.Ordinal) == true;
        var deduplication = hasSourceIdentity && hasDestinationIdentity && !redriven ? null : nativeDeduplication;
        var bindDestinationIdentity = hasDestinationIdentity && deduplication is null;
        var headers = new List<KeyValuePair<string, WireString>>(attributes?.Count ?? 0);
        Dictionary<string, MessageAttributeValue>? native = null;

        if (attributes is not null)
        {
            foreach (var attribute in attributes)
            {
                // Keep the destination identity native if binding it would overwrite a fallback
                // or produce an invalid FIFO deduplication ID.
                if (attribute.Value.DataType == "String" && attribute.Value.StringValue is { } text &&
                    (!fifo || attribute.Key != destinationIdentityHeader || bindDestinationIdentity))
                {
                    headers.Add(new(attribute.Key, new(text)));
                }
                else
                {
                    (native ??= new(StringComparer.Ordinal)).Add(attribute.Key, attribute.Value);
                }
            }
        }

        SendOptions? options = null;
        var groupId = delivery.Message.Attributes?.GetValueOrDefault("MessageGroupId");
        // Standard queues use native groups for fairness, not portable ordering.
        var fairGroup = fifo ? null : groupId;

        if (native is not null || deduplication is not null || fairGroup is not null)
        {
            options = new SendOptions().ConfigureNative<SendMessageRequest>(request =>
            {
                if (native is not null)
                {
                    foreach (var attribute in native)
                    {
                        request.MessageAttributes[attribute.Key] = attribute.Value;
                    }
                }

                request.MessageDeduplicationId = deduplication;

                if (fairGroup is not null)
                {
                    request.MessageGroupId = fairGroup;
                }
            });
        }

        WireString? group = fifo && groupId is not null ? new(groupId) : null;
        return new(delivery.QueueUrl, delivery.Body, headers.ToArray(), group, options: options);
    }

    private static bool IsDeduplicationId(string? value)
    {
        // SQS accepts 1–128 ASCII alphanumeric/punctuation characters, excluding space.
        if (value is null || value.Length is < 1 or > 128)
        {
            return false;
        }

        foreach (var character in value)
        {
            if (character is < '!' or > '~')
            {
                return false;
            }
        }

        return true;
    }
}
