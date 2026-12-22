using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

// Keeps the BackgroundService fault contract: a terminal consumer failure faults ExecuteTask, which stops the host.
internal sealed class RabbitMqHostedService(RabbitMqConsumerControl consumers) : BackgroundService, IHostedLifecycleService
{
    public Task StartingAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        await consumers.StartAsync(cancellationToken).ConfigureAwait(false);
        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    public Task StartedAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            await consumers.Faulted.WaitAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // A stop can cancel the wait after a consumer already faulted; report that fault instead of a clean stop.
            await consumers.FaultOrCompleted().ConfigureAwait(false);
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
            await consumers.StopAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // StoppedAsync still closes the connection and reports the shutdown cancellation once.
        }
        finally
        {
            await base.StopAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public Task StoppedAsync(CancellationToken cancellationToken)
    {
        // Outbox workers can still publish during StopAsync, even when services stop concurrently.
        return consumers.CloseAsync(cancellationToken);
    }
}

// Owns the consumers' lifetime for the host and for the transport's keyed IConsumerControl.
internal sealed class RabbitMqConsumerControl(IServiceProvider provider, string name)
    : ConsumerHostedService($"RabbitMQ transport '{name}'", provider.GetService<IHostApplicationLifetime>())
{
    private readonly TaskCompletionSource _faulted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private RabbitMqNativeTransport? _transport;
    private bool _composed;

    /// <summary>Faults with the first terminal failure of a started consumer; never completes otherwise.</summary>
    internal Task Faulted => _faulted.Task;

    /// <summary>
    /// Returns a started consumer's terminal failure, or a completed task. Reads the consumers' completions as well as
    /// <see cref="Faulted"/>, because they resume continuations asynchronously and forwarding a fault can still be queued.
    /// </summary>
    internal Task FaultOrCompleted()
    {
        if (_faulted.Task.IsFaulted)
        {
            return _faulted.Task;
        }

        if (_transport is { } transport)
        {
            foreach (var consumer in transport.Consumers)
            {
                if (consumer.Completion.IsFaulted)
                {
                    return consumer.Completion;
                }
            }
        }

        return Task.CompletedTask;
    }

    protected override bool AutoStartConsumers =>
        provider.GetRequiredService<IOptionsMonitor<RabbitMqTransportOptions>>().Get(name).AutoStartConsumers;

    protected override async Task ComposeAsync(CancellationToken cancellationToken)
    {
        _transport ??= RabbitMqNativeTransport.Resolve(provider, name);

        if (!_composed)
        {
            var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
            // Publish only a complete set, so a retried start cannot compose a consumer twice.
            var receivers = new List<RabbitMqConsumer>(definition.Consumers.Count);

            foreach (var declaration in definition.Consumers)
            {
                var consumer = (ConsumerDefinition<RabbitMqConsumerOptions>)declaration;
                var composer = new RabbitMqReceiveComposer(provider, name, consumer, _transport.Options);
                var receiver = new RabbitMqConsumer(consumer, consumer.Options, composer.ProcessAsync,
                    provider.GetRequiredService<MessageTracing>(), provider.GetService<TimeProvider>(), _transport.Options.ConnectionFactory, provider.GetService<ILogger<RabbitMqConsumer>>());

                if (consumer.BatchSize > 1)
                {
                    receiver.ConfigureBatch(composer.ProcessBatchAsync, single => new(provider, name, consumer, consumer.Source,
                        singleReceive: single, timeProvider: provider.GetService<TimeProvider>()));
                }

                if (consumer.Options.CircuitBreaker is { } circuit)
                {
                    receiver.ConfigureCircuit(circuit, composer.Pipeline, composer.Telemetry);
                }

                receivers.Add(receiver);
            }

            _transport.Consumers.AddRange(receivers);
            _composed = true;
        }

        await _transport.ConnectAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override async Task StartConsumersAsync(CancellationToken cancellationToken)
    {
        await _transport!.StartConsumersAsync(cancellationToken).ConfigureAwait(false);
        // Each start replaces the consumers' completions; a stop completes them successfully.
        foreach (var consumer in _transport.Consumers)
        {
            _ = consumer.Completion.ContinueWith(static (completion, state) =>
            {
                if (completion.Exception is { } error)
                {
                    ((TaskCompletionSource)state!).TrySetException(error.InnerExceptions);
                }
            }, _faulted, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }
    }

    protected override Task StopConsumersAsync(CancellationToken cancellationToken)
    {
        return _transport?.StopConsumersAsync(cancellationToken) ?? Task.CompletedTask;
    }

    /// <summary>Closes the publishers and the connection on host shutdown.</summary>
    internal Task CloseAsync(CancellationToken cancellationToken)
    {
        return _transport?.StopAsync(cancellationToken) ?? Task.CompletedTask;
    }
}

// Compose the handler and failure pipeline once at startup. Native deliveries supply cached tracing
// operations separately because a queue may receive arbitrary exchange/routing-key combinations.
internal sealed class RabbitMqReceiveComposer
{
    private readonly ReceivePipeline<RabbitMqDelivery, RabbitMqMessageBinding> _receive;
    private readonly IServiceProvider _provider;
    private readonly string _name;
    private readonly ConsumerDefinition<RabbitMqConsumerOptions> _consumer;
    private readonly RabbitMqTransportOptions _options;

    internal RabbitMqReceiveComposer(IServiceProvider provider, string name, ConsumerDefinition<RabbitMqConsumerOptions> consumer, RabbitMqTransportOptions options)
    {
        _provider = provider;
        _name = name;
        _consumer = consumer;
        _options = options;
        (Pipeline, Telemetry) = Compose();
        _receive = new(Pipeline, new("cloudEvents:"), checked(consumer.Concurrency * consumer.BatchSize), preserveSettledFailures: true);
    }

    internal ConsumePipeline Pipeline
    {
        get;
    }

    internal EndpointTelemetry Telemetry
    {
        get;
    }

    internal ValueTask<Disposition> ProcessAsync(RabbitMqDelivery delivery, CancellationToken token)
    {
        return _receive.ProcessAsync(delivery, token);
    }

    internal ValueTask ProcessBatchAsync(ReadOnlyMemory<RabbitMqDelivery> deliveries, Memory<Disposition> dispositions, CancellationToken token)
    {
        return _receive.ProcessBatchAsync(deliveries, dispositions, token);
    }

    private (ConsumePipeline Pipeline, EndpointTelemetry Telemetry) Compose()
    {
        var endpoint = new MessagingEndpoint
        {
            System = "rabbitmq",
            Destination = "::" + _consumer.Source,
            ClientId = _options.ConnectionFactory.ClientProvidedName,
            ServerAddress = _options.ConnectionFactory.HostName,
            ServerPort = _options.ConnectionFactory.Endpoint.Port,
        };
        var telemetry = _provider.GetRequiredService<RelayerInstrumentation>().CreateEndpoint(new()
        {
            System = "rabbitmq",
            Destination = _consumer.Source,
            ServerAddress = endpoint.ServerAddress,
            ServerPort = endpoint.ServerPort
        });
        var batched = _consumer.BatchSize > 1;
        var policy = _consumer.Failure;
        var failures = new FailurePipeline(_provider, _name, _consumer.Source, _consumer.Source, new()
        {
            RetryDelays = policy.RetryDelays,
            RedeliveryDelays = policy.RedeliveryDelays,
            Jitter = policy.Jitter,
            CopyTimeout = policy.CopyTimeout,
            DeadLetterEndpoint = policy.DeadLetterEndpoint ?? RabbitMqConsumer.DefaultDeadLetterEndpoint(_consumer.Source),
        }, Copy)
        {
            // A batch pipeline has no endpoint recorder, so its dead letters are counted here.
            EnlistDeadLetterCount = batched ? () => telemetry.RecordDeadLettered() : null,
        };
        var tracing = _provider.GetRequiredService<MessageTracing>();
        var settlement = new RabbitMqSettlement(tracing, endpoint);
        var pipeline = new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(),
            _provider.GetRequiredService<MessageTypeRegistry>(), _provider.GetMessageSerializer(_name), failures,
            _consumer.FailureClassifier ?? _provider.GetService<IFailureClassifier>());
        pipeline.Tracing(tracing, endpoint).Settle(settlement.SettleAsync);
        var handlers = _provider.GetRequiredService<HandlerRegistry>().Descriptors;

        if (batched)
        {
            pipeline.ConfigureConsumer(_provider, _consumer);
            return (pipeline.BuildBatch(handlers.Single(_consumer.Selects), _consumer), telemetry);
        }

        pipeline.Telemetry(telemetry).ConfigureConsumer(_provider, _consumer);

        foreach (var handler in handlers)
        {
            if (_consumer.Selects(handler))
            {
                pipeline.Handler(handler);
            }
        }

        return (pipeline.Build(_consumer.Concurrency), telemetry);
    }

    internal static OutgoingMessage Copy(MessageContext context)
    {
        var delivery = context.RabbitMQ();
        var properties = delivery.Message.BasicProperties;
        var headers = new List<KeyValuePair<string, WireString>>();

        if (properties.Headers is { } native)
        {
            foreach (var header in native)
            {
                if (RabbitMqMessageBinding.TryGetHeader(delivery, header.Key, out var value))
                {
                    headers.Add(new(header.Key, value));
                }
            }
        }

        if (properties.ContentType is { } contentType)
        {
            headers.Add(new("content-type", new(contentType)));
        }
        // Native, non-text fields and basic properties survive confirmed error-path copies unchanged.
        var options = new SendOptions().RabbitMQ(target =>
        {
            target.Headers = properties.Headers;
            target.ContentEncoding = properties.ContentEncoding;
            target.CorrelationId = properties.CorrelationId;
            target.ReplyTo = properties.ReplyTo;
            target.MessageId = properties.MessageId;
            target.Type = properties.Type;
            target.AppId = properties.AppId;
            target.Priority = properties.Priority;
        });
        return new(delivery.Message.RoutingKey.Length == 0 ? ":" : delivery.Message.RoutingKey, delivery.Message.Body, headers.ToArray(), options: options);
    }
}
