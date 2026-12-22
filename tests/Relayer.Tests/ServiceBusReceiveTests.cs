using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json.Serialization;
using System.Threading.Tasks.Sources;
using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Relayer.AzureServiceBus;
using Relayer.HealthChecks;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Tests;

public sealed class ServiceBusReceiveTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Receiver_errors_are_logged_and_count_pre_delivery_callbacks_without_recording_deliveries(bool sessions)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        using var logs = new LogCapture();
        var client = new NativeClient();
        await using var provider = Provider(client, consumer =>
        {
            if (sessions)
            {
                consumer.Options.SessionProcessorOptions = new()
                {
                    AutoCompleteMessages = false,
                    MaxConcurrentSessions = 1
                };
            }
        }, subscription: sessions ? null : "audit", sessions: sessions, logs: logs);
        using var capture = new TelemetryTests.Capture(provider.GetRequiredService<RelayerInstrumentation>());
        await Start(provider);

        Func<ProcessErrorEventArgs, Task> emit = sessions ? client.SessionProcessors.Single().EmitError : client.Processors.Single().EmitError;
        var entity = sessions ? "orders" : "events/Subscriptions/audit";
        var source = sessions ? ServiceBusErrorSource.AcceptSession : ServiceBusErrorSource.Receive;

        foreach (var errorSource in new[] { source, ServiceBusErrorSource.ProcessMessageCallback, ServiceBusErrorSource.Complete, source })
        {
            var failure = new InvalidOperationException();
            await emit(new(failure, errorSource, client.FullyQualifiedNamespace, entity, "processor", default));
            var entry = await logs.NextAsync("ProcessorFailed", deadline.Token);
            await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
            await Assert.That(entry.Exception).IsSameReferenceAs(failure);
            await Assert.That(entry.Message).IsEqualTo($"Service Bus processor failed for {entity} during {errorSource}.");
        }

        await Stop(provider);
        var errors = capture.Values.ToArray();
        await Assert.That(errors.Length).IsEqualTo(2);

        foreach (var error in errors)
        {
            await Assert.That(error.Name).IsEqualTo("relayer.servicebus.receiver.errors");
            await Assert.That(error.Number).IsEqualTo(1d);
            await Assert.That(error.Tags["messaging.system"]).IsEqualTo("servicebus");
            await Assert.That(error.Tags["messaging.destination.name"]).IsEqualTo(entity);
            await Assert.That(error.Tags["server.address"]).IsEqualTo(client.FullyQualifiedNamespace);
            await Assert.That(error.Tags["relayer.servicebus.error_source"]).IsEqualTo(source.ToString());
        }
    }

    [Test]
    public async Task Declared_transaction_can_compose_and_middleware_has_native_settlement_features()
    {
        var client = new NativeClient();
        await using var provider = Provider(client, consumer => consumer.ConfigurePipeline(pipeline =>
            pipeline.Use(new DeclaredBoundary()).Use(new NativeSettlementProbe())));
        await Start(provider);
        var receiver = new NativeReceiver();
        await client.Processors.Single().Emit(Args(receiver));
        await Assert.That(receiver.Operations.ToArray()).IsEquivalentTo(new[] { "complete" });
        await Stop(provider);
    }

    private sealed class DeclaredBoundary : IConsumeTransactionMiddleware
    {
        public ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
        {
            return next(context);
        }
    }

    private sealed class NativeSettlementProbe : IConsumeMiddleware
    {
        public async ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
        {
            await context.ServiceBus().CompleteAsync();
            await next(context);
        }
    }

    [Test]
    public async Task Queue_and_subscription_processors_keep_native_options_and_complete_after_handler_work()
    {
        var client = new NativeClient();
        var native = new ServiceBusProcessorOptions { AutoCompleteMessages = false, PrefetchCount = 17 };
        await using var provider = Provider(client, consumer => consumer.Options.ProcessorOptions = native, subscription: "audit");
        await Start(provider);
        var processor = client.Processors.Single();
        await Assert.That(processor.Source).IsEqualTo("events");
        await Assert.That(processor.Subscription).IsEqualTo("audit");
        await Assert.That(processor.Options).IsSameReferenceAs(native);
        var control = provider.GetRequiredService<Control>();
        var receiver = new NativeReceiver();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        control.Handle = async (_, context, _) =>
        {
            await Assert.That(context.ServiceBus().Message).IsSameReferenceAs(receiver.Incoming);
            entered.SetResult();
            await release.Task;
        };
        var processing = processor.Emit(Args(receiver));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(receiver.Operations.Count).IsEqualTo(0);
        release.SetResult();
        await processing;
        await Assert.That(receiver.Operations.ToArray()).IsEquivalentTo(new[] { "complete" });
        await Stop(provider);
    }

    [Test]
    public async Task Session_processor_preserves_native_callback_options_and_manual_completion()
    {
        var client = new NativeClient();
        var options = new ServiceBusSessionProcessorOptions { AutoCompleteMessages = false, MaxConcurrentSessions = 1, PrefetchCount = 13 };
        await using var provider = Provider(client, consumer => consumer.Options.SessionProcessorOptions = options, sessions: true);
        var message = ServiceBusModelFactory.ServiceBusReceivedMessage(new BinaryData("{\"Value\":42}"), sessionId: "customer", deliveryCount: 1,
            properties: new Dictionary<string, object> { ["cloudEvents:id"] = "id", ["cloudEvents:type"] = "servicebus.receive-test;v=1" });
        var receiver = new NativeSessionReceiver();
        var callback = new ProcessSessionMessageEventArgs(message, receiver, "session-test", default);
        provider.GetRequiredService<Control>().Handle = async (_, context, _) =>
        {
            await Assert.That(context.ServiceBus().SessionCallback).IsSameReferenceAs(callback);
            await Assert.That(context.ServiceBus().Message).IsSameReferenceAs(message);
            await Assert.That(() => context.ServiceBus().Callback).Throws<InvalidOperationException>();
            await context.ServiceBus().CompleteAsync();
        };
        await Start(provider);
        var processor = client.SessionProcessors.Single();
        await Assert.That(processor.Options).IsSameReferenceAs(options);
        await processor.Emit(callback);
        await Assert.That(receiver.Completions).IsEqualTo(1);
        await Stop(provider);
    }

    [Test]
    public async Task Default_failure_policy_retries_transient_handler_failure_before_native_completion()
    {
        var client = new NativeClient();
        await using var provider = Provider(client);
        var attempts = 0;
        provider.GetRequiredService<Control>().Handle = (_, _, _) => ++attempts == 1
            ? ValueTask.FromException(new TimeoutException("dependency unavailable")) : ValueTask.CompletedTask;
        await Start(provider);
        var receiver = new NativeReceiver();
        await client.Processors.Single().Emit(Args(receiver, 1));
        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(receiver.Operations.Single()).IsEqualTo("complete");
        await Stop(provider);
    }

    [Test]
    public async Task Failure_pipeline_dead_letters_poison_and_continues_with_healthy_delivery()
    {
        var client = new NativeClient();
        await using var provider = Provider(client);
        var control = provider.GetRequiredService<Control>();
        control.Handle = (message, _, _) => message.Value == 1
            ? ValueTask.FromException(new InvalidOperationException("poison")) : ValueTask.CompletedTask;
        await Start(provider);
        var processor = client.Processors.Single();
        var receiver = new NativeReceiver();
        await processor.Emit(Args(receiver, 1));
        await Assert.That(receiver.Operations.Single()).IsEqualTo("dead_letter");
        await Assert.That(receiver.Reason).IsEqualTo("Processing failed");
        await Assert.That(receiver.Description).IsEqualTo("poison");
        await Assert.That(receiver.Properties!.Count > 0).IsTrue();
        await processor.Emit(Args(receiver, 2));
        await Assert.That(receiver.Operations.Last()).IsEqualTo("complete");
        await Stop(provider);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Unsupported_amqp_bodies_use_poison_policy_without_retries(bool sequence)
    {
        var client = new NativeClient();
        await using var provider = Provider(client, consumer => consumer.Failures(new() { RetryDelays = [TimeSpan.Zero] }));
        var handled = 0;
        provider.GetRequiredService<Control>().Handle = (_, _, _) =>
        {
            handled++;
            return default;
        };
        await Start(provider);
        var processor = client.Processors.Single();
        var receiver = new NativeReceiver();
        var callback = Args(receiver);
        callback.Message.GetRawAmqpMessage().Body = sequence
            ? AmqpMessageBody.FromSequence(new[] { new object[] { 42 } })
            : AmqpMessageBody.FromValue("{\"Value\":42}");

        await processor.Emit(callback);

        await Assert.That(receiver.Operations.Single()).IsEqualTo("dead_letter");
        await Assert.That(receiver.Reason).IsEqualTo("Processing failed");
        await Assert.That(receiver.Description).Contains(sequence ? "Sequence" : "Value");
        await Assert.That(receiver.Properties![FailureHeaders.Attempts]).IsEqualTo("1");
        await Assert.That(handled).IsEqualTo(0);
        await processor.Emit(Args(receiver));
        await Assert.That(receiver.Operations.Last()).IsEqualTo("complete");
        await Assert.That(handled).IsEqualTo(1);
        await Stop(provider);
    }

    [Test]
    [Arguments("complete", "billing-api")]
    [Arguments("abandon", "billing-api")]
    [Arguments("defer", "billing-api")]
    [Arguments("dead_letter", "billing-api")]
    [Arguments("complete", null)]
    public async Task Manual_settlement_runs_once_and_has_native_settlement_span(string operation, string? clientId)
    {
        var client = new NativeClient { ClientId = clientId };
        await using var provider = Provider(client);
        var tracing = provider.GetRequiredService<MessageTracing>();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        provider.GetRequiredService<Control>().Handle = async (_, context, _) =>
        {
            var native = context.ServiceBus();

            if (operation == "complete")
            {
                await native.CompleteAsync();
            }
            else if (operation == "abandon")
            {
                await native.AbandonAsync();
            }
            else if (operation == "defer")
            {
                await native.DeferAsync();
            }
            else
            {
                await native.DeadLetterAsync("manual", "details");
            }
        };
        await Start(provider);
        var receiver = new NativeReceiver();
        await client.Processors.Single().Emit(Args(receiver));
        await Assert.That(receiver.Operations.Single()).IsEqualTo(operation);
        var process = spans.Single(span => Equals(span.GetTagItem("messaging.operation.type"), "process"));
        var settle = spans.Single(span => Equals(span.GetTagItem("messaging.operation.type"), "settle"));
        await Assert.That(settle.DisplayName).IsEqualTo(operation + " orders");
        await Assert.That(settle.ParentSpanId).IsEqualTo(process.SpanId);
        await Assert.That(settle.GetTagItem("messaging.client.id")).IsEqualTo(clientId);
        await Assert.That(process.GetTagItem("messaging.client.id")).IsEqualTo(clientId);
        await Assert.That(settle.GetTagItem("messaging.servicebus.disposition_status")).IsNotNull();
        await Assert.That(process.GetTagItem("messaging.servicebus.message.delivery_count")).IsEqualTo(1);
        await Assert.That(process.GetTagItem("messaging.servicebus.message.enqueued_time")).IsNotNull();
        await Stop(provider);
    }

    [Test]
    public async Task Native_settlement_failure_never_completes_or_reenters_handler()
    {
        var client = new NativeClient();
        await using var provider = Provider(client);
        var calls = 0;
        provider.GetRequiredService<Control>().Handle = (_, _, _) =>
        {
            calls++;
            return default;
        };
        await Start(provider);
        var receiver = new NativeReceiver { Failure = new ServiceBusException("lost", ServiceBusFailureReason.MessageLockLost) };
        await Assert.That(async () => await client.Processors.Single().Emit(Args(receiver))).Throws<ServiceBusException>();
        await Assert.That(calls).IsEqualTo(1);
        await Assert.That(receiver.Operations.ToArray()).IsEquivalentTo(new[] { "complete" });
        await Stop(provider);
    }

    [Test]
    public async Task Successful_native_settlement_then_handler_error_does_not_retry_or_settle_again()
    {
        var client = new NativeClient();
        await using var provider = Provider(client, consumer => consumer.Failures(new() { RetryDelays = new[] { TimeSpan.Zero } }));
        var calls = 0;
        provider.GetRequiredService<Control>().Handle = async (_, context, _) =>
        {
            calls++;
            await context.ServiceBus().CompleteAsync();
            throw new InvalidOperationException("Failure after native completion");
        };
        await Start(provider);
        var receiver = new NativeReceiver();
        await Assert.That(async () => await client.Processors.Single().Emit(Args(receiver))).Throws<InvalidOperationException>();
        await Assert.That(calls).IsEqualTo(1);
        await Assert.That(receiver.Operations.ToArray()).IsEquivalentTo(new[] { "complete" });
        await Stop(provider);
    }

    [Test]
    public async Task Portable_request_rejects_manual_settlement_before_touching_the_broker()
    {
        var client = new NativeClient();
        await using var provider = Provider(client);
        provider.GetRequiredService<Control>().Handle = async (_, context, _) =>
        {
            context.Features.GetRequired<ISettlementFeature>().Complete();
            await Assert.That(async () => await context.ServiceBus().CompleteAsync()).Throws<InvalidOperationException>();
        };
        await Start(provider);
        var receiver = new NativeReceiver();
        await client.Processors.Single().Emit(Args(receiver));
        await Assert.That(receiver.Operations.ToArray()).IsEquivalentTo(new[] { "complete" });
        await Stop(provider);
    }

    [Test]
    public async Task Optional_health_registration_uses_exact_key_and_stopped_consumers_are_unavailable()
    {
        var client = new NativeClient();
        await using var provider = Provider(client, health: true);
        await Assert.That(provider.GetKeyedService<IConsumerHealthProvider>("BUS")).IsNull();
        await Assert.That(provider.GetKeyedService<ITransportHealthProbe>("BUS")).IsNull();
        var health = provider.GetRequiredKeyedService<IConsumerHealthProvider>("bus");
        var declaration = provider.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers.Single();
        await Assert.That(await health.GetStateAsync(declaration, default)).IsNull();
        await Start(provider);
        await Assert.That((await health.GetStateAsync(declaration, default))!.Value.IsIdle).IsTrue();
        await Stop(provider);
        await Assert.That(await health.GetStateAsync(declaration, default)).IsNull();
    }

    [Test]
    public async Task Liveness_reports_oldest_active_worker_until_that_worker_finishes()
    {
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var declaration = new ConsumerDefinition<ServiceBusConsumerOptions>("orders", new(), [], 2, 1, TimeSpan.FromMilliseconds(100));
        var clock = new TestTimeProvider();
        var activated = clock.Now;
        var calls = 0;
        var processor = new NativeProcessor("orders", null, new()
        {
            MaxConcurrentCalls = 2,
            AutoCompleteMessages = false
        });
        await using var consumer = new ServiceBusConsumer(declaration, processor,
            (_, _) => new(++calls == 1 ? first.Task : second.Task), clock)
        {
            TrackHealth = true
        };
        await consumer.StartAsync(default);
        var one = processor.Emit(Args(new()));
        clock.Now = clock.Now.AddMinutes(1);
        var two = processor.Emit(Args(new()));
        var state = consumer.GetHealthState()!.Value;
        await Assert.That(state.IsIdle).IsFalse();
        await Assert.That(state.LastProgressAt).IsEqualTo(activated);
        first.SetResult();
        await one;
        await Assert.That(consumer.GetHealthState()!.Value.LastProgressAt).IsEqualTo(clock.Now);
        second.SetResult();
        await two;
        await Assert.That(consumer.GetHealthState()!.Value.IsIdle).IsTrue();
        await consumer.StopAsync(default);
        await Assert.That(consumer.GetHealthState()).IsNull();
    }

    [Test]
    [Arguments("auto-complete")]
    [Arguments("receive-delete")]
    [Arguments("batch")]
    public async Task Unsupported_declarations_fail_before_starting_processors(string invalid)
    {
        var client = new NativeClient();
        await using var provider = Provider(client, consumer =>
        {
            if (invalid == "auto-complete")
            {
                consumer.Options.ProcessorOptions.AutoCompleteMessages = true;
            }

            if (invalid == "receive-delete")
            {
                consumer.Options.ProcessorOptions.ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete;
            }

            if (invalid == "batch")
            {
                consumer.Batch(2, TimeSpan.FromMilliseconds(10));
            }
        });
        await Assert.That(async () => await Start(provider)).ThrowsException();
        await Assert.That(client.Processors.All(processor => processor.Starts == 0)).IsTrue();
    }

    internal static ServiceProvider Provider(NativeClient client, Action<ConsumerBuilder<ServiceBusConsumerOptions>>? configure = null,
        string? subscription = null, bool health = false, bool sessions = false, TimeProvider? time = null,
        bool autoStart = true, int? maxDeliveryCount = 10, ILoggerProvider? logs = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging =>
        {
            if (logs is not null)
            {
                logging.AddProvider(logs);
            }
        });
        services.AddSingleton<Control>();

        if (time is not null)
        {
            services.AddSingleton(time);
        }

        if (health)
        {
            services.AddRelayerServiceBusHealthProviders("bus");
        }

        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("servicebus.receive-test");
            builder.UseJsonSerializer(ServiceBusReceiveTestJson.Default);
            builder.ServiceBus("bus", bus =>
            {
                bus.TopologyMode = TopologyMode.None;
                bus.Options.Configure(options =>
                {
                    options.Client = client;
                    options.AutoStartConsumers = autoStart;

                    if (maxDeliveryCount is not { } limit)
                    {
                        return;
                    }

                    if (subscription is null)
                    {
                        options.Queues.Add(new("orders")
                        {
                            RequiresSession = sessions,
                            MaxDeliveryCount = limit
                        });
                    }
                    else
                    {
                        options.Topics.Add(new("events"));
                        options.Subscriptions.Add(new("events", subscription)
                        {
                            MaxDeliveryCount = limit
                        });
                    }
                });
                bus.Consume(subscription is null ? "orders" : "events", consumer =>
                {
                    consumer.Handler<Handler>();
                    consumer.Options.Subscription = subscription;
                    configure?.Invoke(consumer);
                });
            });
        });
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    internal static async Task Start(ServiceProvider provider, CancellationToken token = default)
    {
        var services = provider.GetServices<IHostedService>().ToArray();

        foreach (var lifecycle in services.OfType<IHostedLifecycleService>())
        {
            await lifecycle.StartingAsync(token);
        }

        foreach (var service in services)
        {
            await service.StartAsync(token);
        }
    }

    internal static async Task Stop(ServiceProvider provider, CancellationToken token = default)
    {
        foreach (var service in provider.GetServices<IHostedService>().Reverse())
        {
            await service.StopAsync(token);
        }
    }

    internal static ProcessMessageEventArgs Args(NativeReceiver receiver, int value = 42, int delivery = 1)
    {
        receiver.Incoming = ServiceBusModelFactory.ServiceBusReceivedMessage(new BinaryData($"{{\"Value\":{value}}}"),
            messageId: "native-id", deliveryCount: delivery, enqueuedTime: DateTimeOffset.UtcNow,
            properties: new Dictionary<string, object>
            {
                ["cloudEvents:id"] = "creation-id",
                ["cloudEvents:type"] = "servicebus.receive-test;v=1",
                ["traceparent"] = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
            });
        return new(receiver.Incoming, receiver, "test", default);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task A_suspended_callback_allocates_only_the_task_the_SDK_requires(bool health)
    {
        var declaration = new ConsumerDefinition<ServiceBusConsumerOptions>("orders", new(), [], 1, 1, TimeSpan.FromMilliseconds(100));
        var gate = new ReusableGate();
        await using var consumer = new ServiceBusConsumer(declaration,
            new NativeProcessor("orders", null, new()
            {
                AutoCompleteMessages = false
            }), (_, _) => gate.Wait())
        {
            TrackHealth = health
        };
        var args = Args(new());

        for (var i = 0; i < 1_000; i++)
        {
            Once();
        }

        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1_000; i++)
        {
            Once();
        }

        var perCallback = (GC.GetAllocatedBytesForCurrentThread() - before) / 1_000;
        // ValueTask.AsTask's one-shot Task. A raw async callback allocates more than this for its own Task.
        await Assert.That(perCallback).IsLessThanOrEqualTo(80);

        void Once()
        {
            var task = consumer.ProcessAsync(args);

            if (task.IsCompleted)
            {
                throw new InvalidOperationException("The callback did not suspend.");
            }

            gate.Release();

            if (!task.IsCompletedSuccessfully)
            {
                throw new InvalidOperationException("The callback did not complete.");
            }
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Callbacks_beyond_the_declared_concurrency_are_processed_with_or_without_health(bool health)
    {
        var declaration = new ConsumerDefinition<ServiceBusConsumerOptions>("orders", new(), [], 1, 1, TimeSpan.FromMilliseconds(100));
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        await using var consumer = new ServiceBusConsumer(declaration,
            new NativeProcessor("orders", null, new()
            {
                AutoCompleteMessages = false
            }),
            (_, _) =>
            {
                calls++;
                return new(release.Task);
            })
        {
            TrackHealth = health
        };
        var first = consumer.ProcessAsync(Args(new()));
        var second = consumer.ProcessAsync(Args(new()));
        release.SetResult();
        await first;
        await second;
        await Assert.That(calls).IsEqualTo(2);
    }

    [Test]
    public async Task A_failed_composition_retries_without_duplicating_consumers()
    {
        var client = new NativeClient { FailProcessorNamed = "payments" };
        var services = new ServiceCollection();
        services.AddSingleton<Control>();
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("servicebus.receive-test");
            builder.UseJsonSerializer(ServiceBusReceiveTestJson.Default);
            builder.ServiceBus("bus", bus =>
            {
                bus.TopologyMode = TopologyMode.None;
                bus.Options.Configure(options =>
                {
                    options.Client = client;
                    options.Queues.Add(new("orders"));
                    options.Queues.Add(new("payments"));
                });
                bus.Consume("orders", consumer => consumer.Handler<Handler>());
                bus.Consume("payments", consumer => consumer.Handler<Handler>());
            });
        });
        await using var provider = services.BuildServiceProvider();
        await Assert.That(async () => await Start(provider)).Throws<InvalidOperationException>().WithMessageContaining("Native processor failed");
        client.FailProcessorNamed = null;
        await Start(provider);
        await Assert.That(provider.GetRequiredKeyedService<ServiceBusSendTransport>("bus").Consumers.Count).IsEqualTo(2);
        await Stop(provider);
    }

    [Test]
    public async Task Consumers_deserialize_with_the_transport_serializer_used_for_sending()
    {
        var client = new NativeClient();
        var serializer = new TransportSerializer();
        var services = new ServiceCollection();
        services.AddSingleton<Control>();
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("servicebus.receive-test");
            builder.ServiceBus("bus", bus =>
            {
                bus.TopologyMode = TopologyMode.None;
                bus.UseSerializer(_ => serializer);
                bus.Options.Configure(options =>
                {
                    options.Client = client;
                    options.Queues.Add(new("orders"));
                });
                bus.Consume("orders", consumer => consumer.Handler<Handler>());
            });
        });
        await using var provider = services.BuildServiceProvider();
        await Start(provider);
        var receiver = new NativeReceiver();
        await client.Processors.Single().Emit(Args(receiver));
        await Assert.That(serializer.Reads).IsEqualTo(1);
        await Assert.That(receiver.Operations.Single()).IsEqualTo("complete");
        await Stop(provider);
    }

    private sealed class TransportSerializer : IMessageSerializer
    {
        internal int Reads
        {
            get; private set;
        }

        public string ContentType => "application/test";

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            throw new NotSupportedException();
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            Reads++;
            return (TMessage)(object)new Payload(42);
        }
    }

    private sealed class ReusableGate : IValueTaskSource
    {
        private ManualResetValueTaskSourceCore<bool> _core;

        internal ValueTask Wait()
        {
            _core.Reset();
            return new(this, _core.Version);
        }

        internal void Release()
        {
            _core.SetResult(true);
        }

        public void GetResult(short token)
        {
            _core.GetResult(token);
        }

        public ValueTaskSourceStatus GetStatus(short token)
        {
            return _core.GetStatus(token);
        }

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        {
            _core.OnCompleted(continuation, state, token, flags);
        }
    }

    [Message("servicebus.receive-test")]
    public sealed record Payload(int Value);

    public sealed class Control
    {
        public Func<Payload, MessageContext, CancellationToken, ValueTask> Handle
        {
            get; set;
        } = static (_, _, _) => default;
    }

    public sealed class Handler(Control control) : IHandler<Payload>
    {
        public ValueTask HandleAsync(Payload message, MessageContext context, CancellationToken cancellationToken)
        {
            return control.Handle(message, context, cancellationToken);
        }
    }

    internal sealed class NativeClient : ServiceBusClient
    {
        internal List<NativeProcessor> Processors
        {
            get;
        } = [];

        internal List<NativeSessionProcessor> SessionProcessors
        {
            get;
        } = [];

        internal string? FailProcessorNamed
        {
            get; set;
        }
        internal Func<NativeProcessor, Task>? OnStart;

        public override string FullyQualifiedNamespace => "test.servicebus.windows.net";

        internal string? ClientId;

        public override string Identifier => ClientId!;

        public override ServiceBusSender CreateSender(string queueOrTopicName)
        {
            return new ServiceBusSendTests.NativeSender(queueOrTopicName);
        }

        public override ServiceBusProcessor CreateProcessor(string queueName, ServiceBusProcessorOptions options)
        {
            return Add(queueName, null, options);
        }

        public override ServiceBusProcessor CreateProcessor(string topicName, string subscriptionName, ServiceBusProcessorOptions options)
        {
            return Add(topicName, subscriptionName, options);
        }

        public override ServiceBusReceiver CreateReceiver(string queueName)
        {
            return new ServiceBusSendTests.NativeReceiver();
        }

        public override ServiceBusReceiver CreateReceiver(string queueName, ServiceBusReceiverOptions options)
        {
            return new NativeReceiver();
        }

        public override ServiceBusSessionProcessor CreateSessionProcessor(string queueName, ServiceBusSessionProcessorOptions options)
        {
            var processor = new NativeSessionProcessor(options);
            SessionProcessors.Add(processor);
            return processor;
        }

        private NativeProcessor Add(string source, string? subscription, ServiceBusProcessorOptions options)
        {
            if (source == FailProcessorNamed)
            {
                throw new InvalidOperationException("Native processor failed.");
            }

            var processor = new NativeProcessor(source, subscription, options);
            processor.StartWork = () => OnStart?.Invoke(processor) ?? Task.CompletedTask;
            Processors.Add(processor);
            return processor;
        }

        public override ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class NativeProcessor(string source, string? subscription, ServiceBusProcessorOptions options) : ServiceBusProcessor
    {
        internal string Source => source;

        internal string? Subscription => subscription;

        internal ServiceBusProcessorOptions Options => options;
        internal int Starts;
        internal int Stops;
        internal int Disposals;

        internal System.Threading.Channels.Channel<string> Lifecycle
        {
            get;
        } = System.Threading.Channels.Channel.CreateUnbounded<string>();
        internal Task Drain = Task.CompletedTask;
        internal Func<Task>? StartWork;
        internal Action? BeforeStop;

        internal Task Emit(ProcessMessageEventArgs args)
        {
            return OnProcessMessageAsync(args);
        }

        internal Task EmitError(ProcessErrorEventArgs args)
        {
            return OnProcessErrorAsync(args);
        }

        public override Task StartProcessingAsync(CancellationToken cancellationToken = default)
        {
            Starts++;
            Lifecycle.Writer.TryWrite("start");
            return StartWork?.Invoke() ?? Task.CompletedTask;
        }

        public override Task StopProcessingAsync(CancellationToken cancellationToken = default)
        {
            BeforeStop?.Invoke();
            Stops++;
            Lifecycle.Writer.TryWrite("stop");
            return Drain;
        }

        public override Task CloseAsync(CancellationToken cancellationToken = default)
        {
            Disposals++;
            return Task.CompletedTask;
        }
    }

    internal sealed class NativeReceiver : ServiceBusReceiver
    {
        internal readonly ConcurrentQueue<string> Operations = new();
        internal ServiceBusReceivedMessage? Incoming;
        internal IDictionary<string, object>? Properties;
        internal string? Reason;
        internal string? Description;
        internal Exception? Failure;

        private Task Record(string operation, IDictionary<string, object>? properties = null, string? reason = null, string? description = null)
        {
            Operations.Enqueue(operation);
            Properties = properties;
            Reason = reason;
            Description = description;
            return Failure is { } failure ? Task.FromException(failure) : Task.CompletedTask;
        }

        public override Task CompleteMessageAsync(ServiceBusReceivedMessage message, CancellationToken cancellationToken = default)
        {
            return Record("complete");
        }

        public override Task AbandonMessageAsync(ServiceBusReceivedMessage message, IDictionary<string, object>? propertiesToModify = null,
            CancellationToken cancellationToken = default)
        {
            return Record("abandon", propertiesToModify);
        }

        public override Task DeferMessageAsync(ServiceBusReceivedMessage message, IDictionary<string, object>? propertiesToModify = null,
            CancellationToken cancellationToken = default)
        {
            return Record("defer", propertiesToModify);
        }

        public override Task DeadLetterMessageAsync(ServiceBusReceivedMessage message, IDictionary<string, object>? propertiesToModify,
            string deadLetterReason, string? deadLetterErrorDescription = null, CancellationToken cancellationToken = default)
        {
            return Record("dead_letter", propertiesToModify, deadLetterReason, deadLetterErrorDescription);
        }

        public override Task DeadLetterMessageAsync(ServiceBusReceivedMessage message, string deadLetterReason,
            string? deadLetterErrorDescription = null, CancellationToken cancellationToken = default)
        {
            return Record("dead_letter", reason: deadLetterReason, description: deadLetterErrorDescription);
        }

        public override ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class NativeSessionReceiver : ServiceBusSessionReceiver
    {
        internal int Completions;
        internal int Abandons;
        internal int DeadLetters;

        public override Task AbandonMessageAsync(ServiceBusReceivedMessage message, IDictionary<string, object>? propertiesToModify = null, CancellationToken cancellationToken = default)
        {
            Abandons++;
            return Task.CompletedTask;
        }

        public override Task DeadLetterMessageAsync(ServiceBusReceivedMessage message, string deadLetterReason, string? deadLetterErrorDescription = null, CancellationToken cancellationToken = default)
        {
            DeadLetters++;
            return Task.CompletedTask;
        }

        public override Task CompleteMessageAsync(ServiceBusReceivedMessage message, CancellationToken cancellationToken = default)
        {
            Completions++;
            return Task.CompletedTask;
        }
    }

    internal sealed class NativeSessionProcessor(ServiceBusSessionProcessorOptions options) : ServiceBusSessionProcessor
    {
        protected override ServiceBusProcessor InnerProcessor
        {
            get;
        } = new NativeProcessor("sessions", null, new()
        {
            AutoCompleteMessages = false
        });

        internal ServiceBusSessionProcessorOptions Options => options;

        internal System.Threading.Channels.Channel<string> Lifecycle
        {
            get;
        } = System.Threading.Channels.Channel.CreateUnbounded<string>();
        internal Task Drain = Task.CompletedTask;

        internal Task Emit(ProcessSessionMessageEventArgs args)
        {
            return OnProcessSessionMessageAsync(args);
        }

        internal Task EmitError(ProcessErrorEventArgs args)
        {
            return OnProcessErrorAsync(args);
        }

        public override Task StartProcessingAsync(CancellationToken cancellationToken = default)
        {
            Lifecycle.Writer.TryWrite("start");
            return Task.CompletedTask;
        }

        public override Task StopProcessingAsync(CancellationToken cancellationToken = default)
        {
            Lifecycle.Writer.TryWrite("stop");
            return Drain;
        }

        public override Task CloseAsync(CancellationToken cancellationToken = default)
        {
            return Task.CompletedTask;
        }
    }

    private sealed class TestTimeProvider : TimeProvider
    {
        internal DateTimeOffset Now = new(2026, 11, 1, 12, 0, 0, TimeSpan.Zero);

        public override DateTimeOffset GetUtcNow()
        {
            return Now;
        }
    }
}

[JsonSerializable(typeof(ServiceBusReceiveTests.Payload))]
internal partial class ServiceBusReceiveTestJson : JsonSerializerContext;
