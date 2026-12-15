using System.Buffers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Stream.Client;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.RabbitMQ.Streams;

internal sealed class RabbitMqStreamsHostedService(IServiceProvider provider, string name)
    : ConsumerHostedService($"RabbitMQ Streams transport '{name}'", provider.GetService<IHostApplicationLifetime>()), IHostedLifecycleService
{
    private RabbitMqStreamsTransport? _transport;
    private bool _composed;
    // Completes with the first consumer that stops at unsettled work, from any start.
    private readonly TaskCompletionSource<Task> _failure = new(TaskCreationOptions.RunContinuationsAsynchronously);

    protected override bool AutoStartConsumers =>
        provider.GetRequiredService<IOptionsMonitor<RabbitMqStreamsOptions>>().Get(name).AutoStartConsumers;

    protected override async Task ComposeAsync(CancellationToken cancellationToken)
    {
        _transport ??= provider.GetRequiredKeyedService<RabbitMqStreamsTransport>(name);

        if (!_composed)
        {
            // A retried start must see only consumers from a complete composition.
            var consumers = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name).Consumers
                .Select(declaration => Compose(_transport, (ConsumerDefinition<RabbitMqStreamsConsumerOptions>)declaration)).ToArray();
            _transport.Consumers.AddRange(consumers);
            _composed = true;
        }

        await _transport.InitializeAsync(cancellationToken).ConfigureAwait(false);
    }

    private RabbitMqStreamConsumer Compose(RabbitMqStreamsTransport transport, ConsumerDefinition<RabbitMqStreamsConsumerOptions> consumer)
    {
        var endpoint = transport.CreateEndpoint(consumer.Source, consumer.Options.Reference);
        var failures = new FailurePipeline(provider, name, consumer.Source, consumer.Options.Reference!, new()
        {
            RetryDelays = consumer.Failure.RetryDelays,
            Jitter = consumer.Failure.Jitter,
            CopyTimeout = consumer.Failure.CopyTimeout,
            DeadLetterEndpoint = RabbitMqStreamConsumer.GetDeadLetterStream(consumer),
        }, Copy)
        {
            RedeliveryUnavailableHint = "RabbitMQ Streams cannot redeliver one message. Use RetryDelays for in-process retries and configure the dead-letter policy for failed messages.",
        };
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetMessageSerializer(name), failures,
            consumer.FailureClassifier ?? provider.GetService<IFailureClassifier>())
            .Tracing(provider.GetRequiredService<MessageTracing>(), endpoint)
            .Telemetry(provider.GetRequiredService<RelayerInstrumentation>().CreateEndpoint(new()
            {
                System = endpoint.System,
                Destination = endpoint.Destination,
                ConsumerGroup = endpoint.ConsumerGroup,
                ServerAddress = endpoint.ServerAddress,
                ServerPort = endpoint.ServerPort,
            }));
        pipeline.ConfigureConsumer(provider, consumer);

        foreach (var handler in provider.GetRequiredService<HandlerRegistry>().Descriptors)
        {
            if (consumer.Selects(handler))
            {
                pipeline.Handler(handler);
            }
        }

        var receive = new ReceivePipeline<RabbitMqStreamDelivery, RabbitMqStreamBinding>(pipeline.Build(consumer.Concurrency),
            new(RabbitMqStreamProducer.HeaderPrefix), consumer.Concurrency);
        return transport.CreateConsumer(consumer, receive.ProcessAsync, provider.GetService<TimeProvider>(), provider.GetService<ILoggerFactory>());
    }

    protected override async Task StartConsumersAsync(CancellationToken cancellationToken)
    {
        await _transport!.StartConsumersAsync(cancellationToken).ConfigureAwait(false);

        foreach (var consumer in _transport.Consumers)
        {
            _ = WatchAsync(consumer.Completion);
        }
    }

    private async Task WatchAsync(Task completion)
    {
        await completion.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        if (completion.IsFaulted)
        {
            _failure.TrySetResult(completion);
        }
    }

    protected override Task StopConsumersAsync(CancellationToken cancellationToken)
    {
        return _transport?.StopConsumersAsync(cancellationToken) ?? Task.CompletedTask;
    }

    // Report a failure immediately; a healthy sibling can run indefinitely.
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        Task failed;

        try
        {
            failed = await _failure.Task.WaitAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested && _failure.Task.IsCompleted)
        {
            // A stop can cancel the wait after a consumer already failed. Report the failure instead of a clean stop.
            failed = await _failure.Task.ConfigureAwait(false);
        }

        await failed.ConfigureAwait(false);
    }

    public Task StartingAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    public Task StartedAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    public Task StoppingAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    public Task StoppedAsync(CancellationToken cancellationToken)
    {
        // Other hosted services can still flush buffered sends during StopAsync.
        return _transport?.CloseAfterStopAsync(cancellationToken) ?? Task.CompletedTask;
    }

    internal static OutgoingMessage Copy(MessageContext context)
    {
        var delivery = context.RabbitMQStreams();
        var message = delivery.Message;
        var properties = message.ApplicationProperties;
        var headers = new KeyValuePair<string, WireString>[(properties?.Count ?? 0) + 1];
        var count = 0;

        if (properties is not null)
        {
            foreach (var pair in properties)
            {
                if (pair is { Key: string key, Value: string value })
                {
                    headers[count++] = new(key, new(value));
                }
            }
        }

        if (message.Properties?.ContentType is { } contentType)
        {
            headers[count++] = new("content-type", new(contentType));
        }

        return new(delivery.Stream, message.Data.Contents.ToArray(), headers.AsMemory(0, count),
            options: new SendOptions().RabbitMQStreams(copy => RestoreNative(copy, message)));
    }

    // Portable headers carry text. Keep the original AMQP properties and the values of every other type.
    private static void RestoreNative(Message copy, Message original)
    {
        copy.Properties = original.Properties;

        if (original.ApplicationProperties is not { } properties)
        {
            return;
        }

        foreach (var pair in properties)
        {
            if (pair.Value is not string)
            {
                copy.ApplicationProperties[pair.Key] = pair.Value;
            }
        }
    }
}
