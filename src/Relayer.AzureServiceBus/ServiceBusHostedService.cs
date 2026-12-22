using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.AzureServiceBus;

internal sealed class ServiceBusHostedService(IServiceProvider provider, string name)
    : ConsumerHostedService($"Service Bus transport '{name}'", provider.GetService<IHostApplicationLifetime>())
{
    private ServiceBusSendTransport? _transport;
    private bool _composed;

    protected override bool AutoStartConsumers =>
        provider.GetRequiredService<IOptionsMonitor<ServiceBusTransportOptions>>().Get(name).AutoStartConsumers;

    protected override Task ComposeAsync(CancellationToken cancellationToken)
    {
        Compose();
        return Task.CompletedTask;
    }

    protected override Task StartConsumersAsync(CancellationToken cancellationToken)
    {
        return _transport!.StartAsync(cancellationToken);
    }

    protected override Task StopConsumersAsync(CancellationToken cancellationToken)
    {
        return _transport?.StopAsync(cancellationToken) ?? Task.CompletedTask;
    }

    private void Compose()
    {
        _transport ??= provider.GetRequiredKeyedService<ServiceBusSendTransport>(name);

        if (!_composed)
        {
            var definition = provider.GetRequiredService<RelayerConfiguration>().Transports.Single(item => item.Name == name);
            var tracing = provider.GetRequiredService<MessageTracing>();
            var handlers = provider.GetRequiredService<HandlerRegistry>();
            var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
            // Publish only a complete set, so a retried start cannot compose a consumer twice.
            var receivers = new List<ServiceBusConsumer>(definition.Consumers.Count);

            foreach (var declaration in definition.Consumers)
            {
                var consumer = (ConsumerDefinition<ServiceBusConsumerOptions>)declaration;
                var endpoint = new MessagingEndpoint
                {
                    System = "servicebus",
                    Destination = consumer.Source,
                    Subscription = consumer.Options.Subscription,
                    ClientId = _transport.Client.Identifier,
                    ServerAddress = _transport.Client.FullyQualifiedNamespace,
                };
                string? subscription = consumer.Options.Subscription;
                string entity = subscription is null ? consumer.Source : consumer.Source + "/Subscriptions/" + subscription;
                var telemetry = instrumentation.CreateEndpoint(new()
                {
                    System = "servicebus",
                    Destination = consumer.Source,
                    Subscription = consumer.Options.Subscription,
                    ServerAddress = endpoint.ServerAddress,
                });
                var batched = consumer.BatchSize > 1;
                var settlement = new ServiceBusSettlement(tracing, endpoint);
                var failures = new FailurePipeline(provider, name, consumer.Source, entity, consumer.Failure)
                {
                    // A batch pipeline has no endpoint recorder, so dead-letter copies are counted here.
                    EnlistDeadLetterCount = batched ? () => telemetry.RecordDeadLettered() : null,
                };
                _transport.ValidateRedeliveryBudget(consumer.Source, subscription, entity, failures.GetLongestNativeRedeliveryRun());
                var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
                    provider.GetRequiredService<MessageTypeRegistry>(), provider.GetMessageSerializer(name), failures,
                    consumer.FailureClassifier ?? provider.GetService<IFailureClassifier>());
                pipeline.Tracing(tracing, endpoint);
                var logger = provider.GetService<ILoggerFactory>()?.CreateLogger<ServiceBusConsumer>();
                var time = provider.GetService<TimeProvider>();

                if (batched)
                {
                    receivers.Add(ComposeBatch(consumer, pipeline, settlement, telemetry, handlers, time, logger));
                    continue;
                }

                pipeline.Telemetry(telemetry).Settle(settlement.SettleAsync);
                pipeline.ConfigureConsumer(provider, consumer).UseTransportMiddleware(settlement);

                foreach (var handler in handlers.Descriptors)
                {
                    if (consumer.Selects(handler))
                    {
                        pipeline.Handler(handler);
                    }
                }

                var composed = pipeline.Build(consumer.Concurrency);
                ServiceBusConsumer receiver;

                if (consumer.Options.SessionProcessorOptions is { } sessionOptions)
                {
                    var receive = new ReceivePipeline<ProcessSessionMessageEventArgs, ServiceBusSessionMessageBinding>(composed,
                        ServiceBusMessageBinding.CloudEventsHeaders, consumer.Concurrency);
                    var native = consumer.Options.Subscription is { } sub
                        ? _transport.Client.CreateSessionProcessor(consumer.Source, sub, sessionOptions)
                        : _transport.Client.CreateSessionProcessor(consumer.Source, sessionOptions);
                    receiver = new(consumer, native, receive.ProcessSettledAsync, time, logger);
                }
                else
                {
                    var receive = new ReceivePipeline<ProcessMessageEventArgs, ServiceBusMessageBinding>(composed,
                        ServiceBusMessageBinding.CloudEventsHeaders, consumer.Concurrency);
                    receiver = new(consumer, CreateProcessor(consumer), receive.ProcessSettledAsync, time, logger);
                }

                if (consumer.Options.CircuitBreaker is { } circuit)
                {
                    receiver.ConfigureCircuit(circuit, composed, telemetry);
                }

                receivers.Add(receiver);
            }

            foreach (var receiver in receivers)
            {
                receiver.TrackHealth = _transport.HealthTracking;
                receiver.ReceiverErrors = instrumentation.ServiceBusReceiverErrors;
            }

            _transport.Consumers.AddRange(receivers);
            _composed = true;
        }
    }

    private ServiceBusConsumer ComposeBatch(ConsumerDefinition<ServiceBusConsumerOptions> consumer, ConsumePipelineBuilder pipeline,
        ServiceBusSettlement settlement, EndpointTelemetry telemetry, HandlerRegistry handlers, TimeProvider? time, ILogger? logger)
    {
        // Each completion is a request to the broker, so the messages of a batch settle at the same time.
        pipeline.SettleBatchConcurrently(settlement.SettleAsync, context => ServiceBusSettlement.BatchItemSettled(context, telemetry)).ConfigureConsumer(provider, consumer);
        var composed = pipeline.BuildBatch(handlers.Descriptors.Single(consumer.Selects), consumer);
        var receive = new ReceivePipeline<ProcessMessageEventArgs, ServiceBusMessageBinding>(composed, ServiceBusMessageBinding.CloudEventsHeaders,
            checked(consumer.Concurrency * consumer.BatchSize), preserveSettledFailures: true, features => features.Set(settlement));
        var receiver = new ServiceBusConsumer(consumer, CreateProcessor(consumer), receive: null, time, logger);
        receiver.ConfigureBatch(receive.ProcessHandlerBatchAsync,
            (args, token) => settlement.SettleAsync(args, Disposition.Redeliver(TimeSpan.Zero), token),
            single => new(provider, name, consumer, consumer.Source, singleReceive: single, timeProvider: time));
        return receiver;
    }

    private ServiceBusProcessor CreateProcessor(ConsumerDefinition<ServiceBusConsumerOptions> consumer)
    {
        return consumer.Options.Subscription is { } subscription
            ? _transport!.Client.CreateProcessor(consumer.Source, subscription, consumer.Options.ProcessorOptions)
            : _transport!.Client.CreateProcessor(consumer.Source, consumer.Options.ProcessorOptions);
    }
}
