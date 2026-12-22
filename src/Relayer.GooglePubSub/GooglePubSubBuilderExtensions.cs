using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.GooglePubSub;

/// <summary>Registers named native Google Cloud Pub/Sub transports.</summary>
public static class GooglePubSubBuilderExtensions
{
    /// <summary>Declares topics, streaming consumers and durable failure copies using prepared native API clients.</summary>
    public static IRelayerBuilder GooglePubSub(this IRelayerBuilder builder, string name,
        Action<TransportBuilder<GooglePubSubTransportOptions, GooglePubSubConsumerOptions>> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);
        builder.AddTransport<GooglePubSubTransportOptions, GooglePubSubConsumerOptions>(name, transport =>
        {
            transport.SendDefaults = new()
            {
                HeaderNames = new("ce-")
            };
            configure(transport);
        });
        builder.Services.AddKeyedSingleton<GooglePubSubTransport>(name, (provider, _) =>
        {
            var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
            var options = provider.GetRequiredService<IOptionsMonitor<GooglePubSubTransportOptions>>().Get(name);
            return new(name, options, definition, provider.GetRequiredService<HandlerRegistry>(), provider.GetRequiredService<MessageTracing>());
        });
        builder.Services.AddSingleton<ITransport>(provider => provider.GetRequiredKeyedService<GooglePubSubTransport>(name));
        builder.Services.AddKeyedSingleton<IGooglePubSubClients>(name, (provider, _) => provider.GetRequiredKeyedService<GooglePubSubTransport>(name));
        builder.Services.AddKeyedSingleton<IDeadLetterManager>(name, (provider, _) =>
        {
            var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
            return new GooglePubSubDeadLetterManager(provider.GetRequiredKeyedService<GooglePubSubTransport>(name), definition.Consumers,
                provider.GetService<TimeProvider>());
        });
        builder.Services.AddSingleton<IHostedService>(provider => new GooglePubSubHostedService(provider, name));
        return builder;
    }
}

internal sealed class GooglePubSubHostedService(IServiceProvider provider, string name) : BackgroundService
{
    private GooglePubSubTransport? _transport;
    private bool _consumersRegistered;

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        _transport ??= provider.GetRequiredKeyedService<GooglePubSubTransport>(name);

        if (!_consumersRegistered)
        {
            RegisterConsumers(_transport);
            _consumersRegistered = true;
        }

        await _transport.StartAsync(cancellationToken).ConfigureAwait(false);
        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    private void RegisterConsumers(GooglePubSubTransport transport)
    {
        var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
        var registry = provider.GetRequiredService<HandlerRegistry>();
        var tracing = provider.GetRequiredService<MessageTracing>();
        var time = provider.GetService<TimeProvider>() ?? TimeProvider.System;

        // Publish the worker set only after every receive pipeline has been built.
        var workers = new List<GooglePubSubConsumer>(definition.Consumers.Count);

        foreach (var declaration in definition.Consumers)
        {
            var consumer = (ConsumerDefinition<GooglePubSubConsumerOptions>)declaration;
            var batched = consumer.BatchSize > 1;
            var endpoint = new MessagingEndpoint { System = "gcp_pubsub", Destination = transport.TopicFor(consumer.Source), Subscription = consumer.Source };
            var telemetry = provider.GetRequiredService<RelayerInstrumentation>().CreateEndpoint(new()
            {
                System = "gcp_pubsub",
                Destination = endpoint.Destination,
                Subscription = endpoint.Subscription
            });
            var failures = new FailurePipeline(provider, name, consumer.Source, consumer.Source, consumer.Failure, Copy)
            {
                // A batch pipeline has no endpoint recorder, so its dead letters are counted here.
                EnlistDeadLetterCount = batched ? () => telemetry.RecordDeadLettered() : null,
            };
            var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
                provider.GetRequiredService<MessageTypeRegistry>(), provider.GetMessageSerializer(name), failures,
                consumer.FailureClassifier ?? provider.GetService<IFailureClassifier>())
                .Tracing(tracing, endpoint);
            var worker = transport.CreateConsumer(consumer);

            if (transport.HealthTracking)
            {
                worker.EnableHealthTracking(consumer.Concurrency, time);
            }

            pipeline.Settle(worker.SettleContextAsync);

            if (batched)
            {
                pipeline.ConfigureConsumer(provider, consumer);
                var batch = new ReceivePipeline<GooglePubSubDelivery, GooglePubSubBinding>(
                    pipeline.BuildBatch(registry.Descriptors.Single(consumer.Selects), consumer), new("ce-"), consumer.Concurrency * consumer.BatchSize);
                worker.ConfigureBatch(batch.ProcessBatchAsync, single => new(provider, name, consumer, consumer.Source, singleReceive: single, timeProvider: time),
                    consumer.Concurrency, time);
                workers.Add(worker);
                continue;
            }

            pipeline.Telemetry(telemetry).ConfigureConsumer(provider, consumer);

            foreach (var handler in registry.Descriptors)
            {
                if (consumer.Selects(handler))
                {
                    pipeline.Handler(handler);
                }
            }

            var consume = pipeline.Build(consumer.Concurrency);

            if (consumer.Options.CircuitBreaker is { } circuit)
            {
                worker.ConfigureCircuit(circuit, consume, telemetry, time);
            }

            var receive = new ReceivePipeline<GooglePubSubDelivery, GooglePubSubBinding>(consume, new("ce-"), consumer.Concurrency);
            worker.Receive = receive.ProcessAsync;
            workers.Add(worker);
        }

        transport.Consumers.AddRange(workers);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var completion in Task.WhenEach(_transport!.Consumers.Select(worker => worker.Completion)).ConfigureAwait(false))
        {
            await completion.ConfigureAwait(false);
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            if (_transport is not null)
            {
                await _transport.StopAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            await base.StopAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    // Pub/Sub rejects a publish that contains one of its own attributes.
    internal static bool IsServiceAttribute(string name)
    {
        return name.StartsWith("goog", StringComparison.Ordinal);
    }

    private static OutgoingMessage Copy(MessageContext context)
    {
        return Copy(context.GooglePubSub().Message);
    }

    internal static OutgoingMessage Copy(Google.Cloud.PubSub.V1.PubsubMessage message)
    {
        var count = 0;

        foreach (var header in message.Attributes)
        {
            if (!IsServiceAttribute(header.Key) && !GooglePubSubFailureHeaders.IsHistory(header.Key))
            {
                count++;
            }
        }

        var headers = new KeyValuePair<string, WireString>[count];
        var index = 0;

        foreach (var header in message.Attributes)
        {
            if (!IsServiceAttribute(header.Key) && !GooglePubSubFailureHeaders.IsHistory(header.Key))
            {
                headers[index++] = new(header.Key, new(header.Value));
            }
        }

        return new("copy", message.Data.Memory, headers, message.OrderingKey.Length == 0 ? null : new WireString(message.OrderingKey));
    }
}
