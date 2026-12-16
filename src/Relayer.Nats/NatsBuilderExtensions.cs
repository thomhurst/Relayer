using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NATS.Client.JetStream;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Nats;

/// <summary>Registers named native NATS JetStream transports.</summary>
public static class NatsBuilderExtensions
{
    /// <summary>Registers an owned connection, explicit topology, confirmed sends and durable pull consumers.</summary>
    public static IRelayerBuilder Nats(this IRelayerBuilder builder, string name,
        Action<TransportBuilder<NatsTransportOptions, NatsConsumerOptions>> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(configure);
        builder.AddTransport<NatsTransportOptions, NatsConsumerOptions>(name, transport =>
        {
            transport.SendDefaults = new()
            {
                HeaderNames = new("ce-")
            };
            configure(transport);
        });
        builder.Services.AddKeyedSingleton<NatsNativeTransport>(name, (provider, _) => new(name,
            provider.GetRequiredService<IOptionsMonitor<NatsTransportOptions>>().Get(name),
            provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name),
            provider.GetRequiredService<MessageTracing>(), provider.GetService<ILoggerFactory>()));
        builder.Services.AddSingleton<ITransport>(provider => provider.GetRequiredKeyedService<NatsNativeTransport>(name));
        builder.Services.AddSingleton<IHostedService>(provider => new NatsHostedService(provider, name));
        return builder;
    }
}

/// <summary>Native durable pull consumer selection and failure policy.</summary>
public sealed class NatsConsumerOptions
{
    /// <summary>The declared stream containing this durable consumer.</summary>
    public string Stream
    {
        get; set;
    } = "";

    /// <summary>Unchanged native pull buffering and drain settings. DrainOnCancel must be true.</summary>
    /// <remarks>With a batch handler, <c>Batch(maxSize, maxWait)</c> sets the native size and wait, so leave the message, byte,
    /// threshold and expiry settings at their defaults. The heartbeat, priority group, 503 limit and notification handler still apply.</remarks>
    public NatsJSConsumeOpts Settings
    {
        get; set;
    } = new()
    {
        MaxMsgs = 1,
        DrainOnCancel = true
    };

    /// <summary>Optional circuit breaker that pauses this consumer when most of its messages fail. Disabled by default.</summary>
    /// <remarks>Requires single-message handlers. While the circuit is open, the consumer pulls no messages, so the stream keeps them. After the break,
    /// one message tests recovery. Only failures classified as retryable count.</remarks>
    public ConsumerCircuitOptions? CircuitBreaker
    {
        get; set;
    }
}

internal sealed class NatsHostedService(IServiceProvider provider, string name) : BackgroundService, IHostedLifecycleService
{
    private NatsNativeTransport? _transport;
    private bool _consumersRegistered;

    public Task StartingAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        _transport ??= provider.GetRequiredKeyedService<NatsNativeTransport>(name);

        if (!_consumersRegistered)
        {
            RegisterConsumers(_transport);
            _consumersRegistered = true;
        }

        await _transport.StartAsync(cancellationToken).ConfigureAwait(false);
        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    private void RegisterConsumers(NatsNativeTransport transport)
    {
        var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
        var registry = provider.GetRequiredService<HandlerRegistry>();

        // Publish the worker set only after every receive pipeline has been built.
        var workers = new List<NatsConsumerWorker>(definition.Consumers.Count);

        foreach (var declaration in definition.Consumers)
        {
            var consumer = (ConsumerDefinition<NatsConsumerOptions>)declaration;
            var batchHandler = consumer.SelectBatchHandler(registry, "NATS", "Batch(maxSize, maxWait)", "a separate durable consumer");
            var endpoint = new MessagingEndpoint
            {
                System = "nats",
                Destination = consumer.Options.Stream,
                Subscription = consumer.Source,
                ClientId = transport.ClientId,
                ServerAddress = transport.Server.Address,
                ServerPort = transport.Server.Port
            };
            var telemetry = provider.GetRequiredService<RelayerInstrumentation>().CreateEndpoint(new()
            {
                System = "nats",
                Destination = consumer.Options.Stream,
                Subscription = consumer.Source,
                ServerAddress = endpoint.ServerAddress,
                ServerPort = endpoint.ServerPort
            });
            var failures = new FailurePipeline(provider, name, consumer.Source, consumer.Source, consumer.Failure, Copy)
            {
                // A batch pipeline has no endpoint recorder, so its dead letters are counted here.
                EnlistDeadLetterCount = batchHandler is null ? null : () => telemetry.RecordDeadLettered(),
            };
            var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
                provider.GetRequiredService<MessageTypeRegistry>(), provider.GetMessageSerializer(name), failures,
                consumer.FailureClassifier ?? provider.GetService<IFailureClassifier>())
                .Tracing(provider.GetRequiredService<MessageTracing>(), endpoint);
            var worker = transport.CreateConsumer(consumer.Options.Stream, consumer.Source, consumer.Options.Settings,
                consumer.Concurrency, consumer.Failure.DeadLetterEndpoint);
            pipeline.Settle(worker.SettleContextAsync);

            if (batchHandler is null)
            {
                pipeline.Telemetry(telemetry);
            }

            pipeline.ConfigureConsumer(provider, consumer);

            if (batchHandler is not null)
            {
                var batch = new ReceivePipeline<NatsDelivery, NatsBinding>(pipeline.BuildBatch(batchHandler, consumer), new("ce-"),
                    checked(consumer.BatchSize * consumer.Concurrency));
                worker.ConfigureBatch(NatsBatchRequests.Create(consumer)!, batch.ProcessBatchAsync);
            }
            else
            {
                foreach (var handler in registry.Descriptors)
                {
                    if (consumer.Selects(handler))
                    {
                        pipeline.Handler(handler);
                    }
                }

                var composed = pipeline.Build(consumer.Concurrency);
                var receive = new ReceivePipeline<NatsDelivery, NatsBinding>(composed, new("ce-"), consumer.Concurrency);
                worker.Receive = receive.ProcessAsync;

                if (consumer.Options.CircuitBreaker is { } circuit)
                {
                    worker.ConfigureCircuit(circuit, composed, telemetry, endpoint, provider.GetService<TimeProvider>());
                }
            }

            if (transport.HealthTracking)
            {
                worker.TrackHealth(consumer, provider.GetService<TimeProvider>());
            }

            workers.Add(worker);
        }

        transport.Consumers.AddRange(workers);
    }

    public Task StartedAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var completion in Task.WhenEach(_transport!.Consumers.Select(worker => worker.Completion)).ConfigureAwait(false))
        {
            await completion.ConfigureAwait(false);
        }
    }

    public Task StoppingAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            if (_transport is not null)
            {
                await _transport.StopAsync(cancellationToken, closeConnection: false).ConfigureAwait(false);
            }
        }
        finally
        {
            await base.StopAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public Task StoppedAsync(CancellationToken cancellationToken)
    {
        // Other hosted services can still flush buffered sends during StopAsync.
        return _transport?.CloseAfterDrainAsync(cancellationToken) ?? Task.CompletedTask;
    }

    private static OutgoingMessage Copy(MessageContext context)
    {
        var message = context.Nats().Message;
        var headers = new KeyValuePair<string, WireString>[message.Headers?.Count ?? 0];
        var index = 0;

        if (message.Headers is { } source)
        {
            foreach (var pair in source)
            {
                // Publish controls belong to the original send, including headers JetStream can read as a schedule purge.
                if (string.Equals(pair.Key, "Nats-Msg-Id", StringComparison.OrdinalIgnoreCase) ||
                    pair.Key.StartsWith("Nats-Expected-", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(pair.Key, "Nats-Rollup", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(pair.Key, "Nats-TTL", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(pair.Key, "Nats-Schedule", StringComparison.OrdinalIgnoreCase) ||
                    pair.Key.StartsWith("Nats-Schedule-", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(pair.Key, "Nats-Scheduler", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                headers[index++] = new(pair.Key, new(pair.Value.ToString()));
            }
        }

        return new(message.Subject, message.Data, headers.AsMemory(0, index), options: new SendOptions().Nats(
            native =>
            {
                ((NatsPublishHeaders)native).IsFailureCopy = true;
                // Portable headers carry a single string; preserve unchanged native lists after
                // the core has added failure metadata. Do not overwrite updated failure headers.
                if (message.Headers is not { } original)
                {
                    return;
                }

                foreach (var pair in original)
                {
                    if (pair.Value.Count > 1 && native.TryGetValue(pair.Key, out var current) &&
                        current.ToString() == pair.Value.ToString())
                    {
                        native[pair.Key] = pair.Value;
                    }
                }
            }));
    }
}
