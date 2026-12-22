using System.Collections.Concurrent;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading.Channels;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.AmazonSqs;
using Relayer.HealthChecks;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Tests;

public sealed class SqsReceiveTests
{
    [Test]
    public async Task Delivery_releases_oversized_storage_and_encodes_multibyte_bodies_after_reuse()
    {
        using var client = new ReceiveClient();
        using var delivery = new SqsDelivery(client, "url");
        delivery.Prepare(Message("small", 1), 0, null);
        delivery.Clear();

        var large = new string('界', 32 * 1024);
        delivery.Prepare(Message(large, 1), 0, null);
        await Assert.That(Encoding.UTF8.GetString(delivery.Body.Span)).IsEqualTo(large);
        delivery.Clear();

        delivery.Prepare(Message("🚚é", 1), 0, null);
        await Assert.That(Encoding.UTF8.GetString(delivery.Body.Span)).IsEqualTo("🚚é");
        MemoryMarshal.TryGetArray(delivery.Body, out var storage);
        await Assert.That(storage.Array!.Length).IsLessThanOrEqualTo(64 * 1024);
    }

    [Test]
    public async Task Binding_reuses_body_and_native_objects_and_combines_copy_and_receive_counts()
    {
        using var client = new ReceiveClient();
        using var delivery = new SqsDelivery(client, "url");
        var native = Message("{\"Value\":1}", 3);
        native.MessageAttributes[FailureHeaders.Redeliveries] = new()
        {
            DataType = "Number",
            StringValue = "2"
        };
        delivery.Prepare(native, TimeProvider.System.GetTimestamp(), "request");
        await Assert.That(Encoding.UTF8.GetString(SqsMessageBinding.GetBody(delivery).FirstSpan)).IsEqualTo(native.Body);
        await Assert.That(delivery.Message).IsSameReferenceAs(native);
        await Assert.That(SqsMessageBinding.GetDeliveryCount(delivery)).IsEqualTo(3);
        await Assert.That(SqsMessageBinding.TryGetHeader(delivery, FailureHeaders.Redeliveries, out var retries)).IsTrue();
        await Assert.That(retries.ToString()).IsEqualTo("4");
        await Assert.That(SqsMessageBinding.TryGetHeader(delivery, "ce_type", out var type)).IsTrue();
        await Assert.That(type.ToString()).IsEqualTo("sqs.receive;v=1");
        delivery.Clear();
        delivery.Prepare(Message("short", 1), TimeProvider.System.GetTimestamp(), null);
        await Assert.That(SqsMessageBinding.GetBody(delivery).Length).IsEqualTo(5);
        SqsMessageBinding.TryGetHeader(delivery, FailureHeaders.Redeliveries, out retries);
        await Assert.That(retries.ToString()).IsEqualTo("0");
    }

    [Test]
    public async Task Context_borrows_native_objects_without_exposing_receiver_ownership()
    {
        using var client = new ReceiveClient();
        using var delivery = new SqsDelivery(client, "url");
        var message = Message("body", 1);
        delivery.Prepare(message, TimeProvider.System.GetTimestamp(), "request");
        var context = new NativeContext();
        context.Features.Set(new NativeMessage<SqsDelivery> { Message = delivery });

        SqsMessageContext view = context.AmazonSqs();
        await Assert.That(view.Message).IsSameReferenceAs(message);
        await Assert.That(view.Client).IsSameReferenceAs(client);
        await Assert.That(view.QueueUrl).IsEqualTo("url");
        await Assert.That(view.RequestId).IsEqualTo("request");
        await Assert.That((object)view is IDisposable).IsFalse();

        // Processing a later message must still be able to reuse receiver-owned storage.
        delivery.Clear();
        var next = Message("next", 1);
        delivery.Prepare(next, TimeProvider.System.GetTimestamp(), null);
        await Assert.That(context.AmazonSqs().Message).IsSameReferenceAs(next);
        await Assert.That(context.AmazonSqs().RequestId).IsNull();
    }

    private sealed class NativeContext : MessageContext
    {
        public override string MessageId => "id";

        public override MessageType MessageType => default;

        public override MessageHeaders Headers => MessageHeaders.Empty;

        public override int Attempt => 1;

        public override IServiceProvider Services => throw new NotSupportedException();

        public override MessageFeatures Features
        {
            get;
        } = new();

        public override CancellationToken CancellationToken => default;
    }

    [Test]
    public async Task Receive_errors_retry_without_permanently_losing_worker()
    {
        using var client = new ReceiveClient { PollFailure = new AmazonSQSException("temporarily denied") };
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = new SqsConsumer(Declaration(), client, "url", (_, _) =>
        {
            handled.TrySetResult();
            return default;
        });
        await consumer.StartAsync(default);
        await client.Deliveries.Writer.WriteAsync(Message("body", 1));
        await handled.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(client.Polls >= 2).IsTrue();
        await consumer.StopAsync(default);
    }

    [Test]
    public async Task Failed_polls_are_logged_and_wait_longer_until_a_poll_succeeds()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var logs = new LogCapture();
        var failure = new AmazonSQSException("access denied");
        using var client = new ReceiveClient { PollFailure = failure };
        var clock = new BackoffClock();
        await using var consumer = new SqsConsumer(Declaration(), client, "url", (_, _) =>
        {
            // The poll after this message fails again.
            client.PollFailure = failure;
            return default;
        }, clock, logs);
        await consumer.StartAsync(default);

        foreach (var seconds in new[] { 1, 2, 4, 8, 16, 30 })
        {
            var wait = await NextWaitAsync(seconds);
            client.PollFailure = failure;
            wait.Fire();
        }

        var last = await NextWaitAsync(30);
        await client.Deliveries.Writer.WriteAsync(Message("body", 1), deadline.Token);
        last.Fire();
        await NextWaitAsync(1);
        await consumer.StopAsync(deadline.Token);

        async Task<ConsumerCircuitTests.Timer> NextWaitAsync(int seconds)
        {
            var wait = await clock.Waits.Reader.ReadAsync(deadline.Token);
            await Assert.That(wait.Due).IsEqualTo(TimeSpan.FromSeconds(seconds));
            var entry = logs.Take("PollFailed").Single();
            await Assert.That(entry.Level).IsEqualTo(LogLevel.Warning);
            await Assert.That(entry.Exception).IsSameReferenceAs(failure);
            await Assert.That(entry.Message).Contains("orders");
            return wait;
        }
    }

    // Each wait ends only when the test fires its timer.
    private sealed class BackoffClock : TimeProvider
    {
        internal Channel<ConsumerCircuitTests.Timer> Waits
        {
            get;
        } = Channel.CreateUnbounded<ConsumerCircuitTests.Timer>();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ConsumerCircuitTests.Timer(callback, state);
            timer.Change(dueTime, period);
            Waits.Writer.TryWrite(timer);
            return timer;
        }
    }

    [Test]
    public async Task Failed_processing_is_logged_and_the_worker_continues()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var client = new ReceiveClient();
        using var logs = new LogCapture();
        var failure = new InvalidOperationException("durable failure copy failed");
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = new SqsConsumer(Declaration(), client, "url", (delivery, _) =>
        {
            if (delivery.Message.Body == "fail")
            {
                throw failure;
            }

            handled.TrySetResult();
            return default;
        }, logger: logs);
        await consumer.StartAsync(default);
        await client.Deliveries.Writer.WriteAsync(Message("fail", 1));
        await client.Deliveries.Writer.WriteAsync(Message("body", 1));
        await handled.Task.WaitAsync(deadline.Token);
        await consumer.StopAsync(default);
        var entry = await logs.NextAsync("ProcessingFailed", deadline.Token);
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Exception).IsSameReferenceAs(failure);
        await Assert.That(entry.Message).Contains("orders");
    }

    [Test]
    public async Task Health_reports_the_error_that_stopped_a_worker()
    {
        using var client = new ReceiveClient();
        var failure = new InvalidOperationException("clock failed");
        var consumer = new SqsConsumer(Declaration(), client, "url", static (_, _) => default, new FailingClock(failure))
        {
            TrackHealth = true
        };

        try
        {
            await consumer.StartAsync(default);
            var error = await Assert.That(() => consumer.GetHealthState()).Throws<InvalidOperationException>()
                .WithMessageContaining("SQS receive worker stopped.");
            await Assert.That(error!.InnerException!.GetBaseException()).IsSameReferenceAs(failure);
        }
        finally
        {
            // Closing the consumer reports the worker error again.
            var closed = await Assert.That(async () => await consumer.DisposeAsync()).Throws<InvalidOperationException>();
            await Assert.That(closed).IsSameReferenceAs(failure);
        }
    }

    [Test]
    public async Task Failed_startup_logs_every_consumer_that_cannot_stop_and_keeps_the_startup_error()
    {
        using var client = new ReceiveClient();
        using var logs = new LogCapture();
        using var logging = LoggerFactory.Create(builder => builder.AddProvider(logs));
        var failure = new InvalidOperationException("clock failed");
        var secondFailure = new InvalidOperationException("second clock failed");
        var startupFailure = new InvalidOperationException("receive configuration failed");
        var invalid = new ConsumerDefinition<AmazonSqsConsumerOptions>("invalid", new()
        {
            ConfigureReceive = _ => throw startupFailure
        }, [], 1, 1, default);
        var transport = new SqsSendTransport("sqs-main", client, false, new(), logging: logging);
        // The first two workers stop with an error at once, so stopping their consumers fails.
        transport.Consumers.Add(new(Declaration(), client, "url", static (_, _) => default, new FailingClock(failure)));
        transport.Consumers.Add(new(Declaration(), client, "url", static (_, _) => default, new FailingClock(secondFailure)));
        transport.Consumers.Add(new(invalid, client, "url", static (_, _) => default));

        try
        {
            var error = await Assert.That(() => transport.StartAsync(default)).Throws<InvalidOperationException>();
            await Assert.That(error).IsSameReferenceAs(startupFailure);
            var entry = logs.Take("StartupRollbackFailed").Single();
            await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
            var errors = await Assert.That(entry.Exception).IsTypeOf<AggregateException>();
            await Assert.That(errors!.InnerExceptions).IsEquivalentTo(new Exception[] { failure, secondFailure });
            await Assert.That(entry.Message).Contains("sqs-main");
        }
        finally
        {
            var closed = await Assert.That(async () => await transport.DisposeAsync()).Throws<InvalidOperationException>();
            await Assert.That(closed).IsSameReferenceAs(failure);
        }
    }

    // A worker reads the clock before each poll, outside its error handling, so this error stops it.
    private sealed class FailingClock(Exception failure) : TimeProvider
    {
        public override long GetTimestamp()
        {
            throw failure;
        }
    }

    [Test]
    public async Task Visibility_uses_original_monotonic_receive_deadline_and_never_deletes_on_failed_retry()
    {
        using var client = new ReceiveClient();
        var time = new ManualTime();
        using var delivery = new SqsDelivery(client, "url", time);
        delivery.Prepare(Message("body", 1), time.GetTimestamp(), "request");
        using var instrumentation = new RelayerInstrumentation();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), [], instrumentation: instrumentation);
        var settlement = new SqsSettlement(tracing, new()
        {
            System = "aws_sqs",
            Destination = "orders"
        });
        time.Advance(TimeSpan.FromHours(11));
        await settlement.SettleAsync(delivery, Disposition.Redeliver(TimeSpan.FromSeconds(1.1)), default);
        await Assert.That(client.Visibility.ToArray()).IsEquivalentTo(new[] { 2 });
        await AssertOperations("change_visibility");

        time.Advance(TimeSpan.FromMinutes(59));
        await Assert.That(async () => await settlement.SettleAsync(delivery, Disposition.Redeliver(TimeSpan.FromMinutes(2)), default)).Throws<InvalidOperationException>();
        await Assert.That(client.Deletes).IsEqualTo(0);
        await AssertOperations("change_visibility");

        await settlement.SettleAsync(delivery, Disposition.Complete, default);
        await Assert.That(client.Deletes).IsEqualTo(1);
        await AssertOperations("change_visibility", "delete");

        await settlement.SettleAsync(delivery, Disposition.SettledByHandler, default);
        await AssertOperations("change_visibility", "delete");

        async Task AssertOperations(params string[] expected)
        {
            var operations = metrics.Values.Where(value => value.Name == "messaging.client.operation.duration")
                .Select(value => (string)value.Tags["messaging.operation.name"]!).ToArray();
            await Assert.That(operations).IsEquivalentTo(expected, CollectionOrdering.Matching);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Delete_duration_records_once_after_native_completion(bool fail)
    {
        var response = new TaskCompletionSource<DeleteMessageResponse>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var client = new ReceiveClient { DeleteResponse = response.Task };
        using var delivery = new SqsDelivery(client, "url");
        delivery.Prepare(Message("body", 1), TimeProvider.System.GetTimestamp(), null);
        using var instrumentation = new RelayerInstrumentation();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), [], instrumentation: instrumentation);
        var settlement = new SqsSettlement(tracing, new()
        {
            System = "aws_sqs",
            Destination = "orders"
        });

        var pending = settlement.SettleAsync(delivery, Disposition.Complete, default);
        await Assert.That(client.Deletes).IsEqualTo(1);
        await Assert.That(metrics.Values.IsEmpty).IsTrue();

        if (fail)
        {
            response.SetException(new AmazonSQSException("denied") { ErrorCode = "AccessDenied" });
            await Assert.That(async () => await pending).Throws<AmazonSQSException>();
        }
        else
        {
            response.SetResult(new());
            await pending;
        }

        var duration = metrics.Values.Single();
        await Assert.That(duration.Name).IsEqualTo("messaging.client.operation.duration");
        await Assert.That(duration.Number).IsGreaterThan(0);
        await Assert.That(duration.Tags["messaging.system"]).IsEqualTo("aws_sqs");
        await Assert.That(duration.Tags["messaging.destination.name"]).IsEqualTo("orders");
        await Assert.That(duration.Tags["messaging.operation.name"]).IsEqualTo("delete");
        await Assert.That(duration.Tags.GetValueOrDefault("error.type")).IsEqualTo(fail ? "_OTHER" : null);
    }

    [Test]
    public async Task Stop_cancels_long_polls_but_drains_work_and_reports_oldest_active_worker()
    {
        using var client = new ReceiveClient();
        var time = new ManualTime();
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSecond = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var count = 0;
        await using var receiver = new SqsConsumer(Declaration(2), client, "url", async (_, token) =>
        {
            var current = Interlocked.Increment(ref count);

            if (current == 1)
            {
                first.SetResult();
                await releaseFirst.Task.WaitAsync(token);
            }
            else
            {
                second.SetResult();
                await releaseSecond.Task.WaitAsync(token);
            }
        }, time)
        {
            TrackHealth = true
        };
        await receiver.StartAsync(default);
        await client.Deliveries.Writer.WriteAsync(Message("one", 1));
        await first.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var oldest = receiver.GetHealthState()!.Value.LastProgressAt;
        time.Advance(TimeSpan.FromMinutes(1));
        await client.Deliveries.Writer.WriteAsync(Message("two", 1));
        await second.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(receiver.GetHealthState()!.Value.LastProgressAt).IsEqualTo(oldest);
        var stop = receiver.StopAsync(default);
        await Assert.That(stop.IsCompleted).IsFalse();
        releaseSecond.SetResult();
        await Assert.That(receiver.GetHealthState()!.Value.LastProgressAt).IsEqualTo(oldest);
        releaseFirst.SetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(receiver.GetHealthState()).IsNull();
        await receiver.StartAsync(default);
        await Assert.That(receiver.GetHealthState()!.Value.IsIdle).IsTrue();
        await receiver.StopAsync(default);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Poll_cancellation_source_survives_an_overlapping_stop(bool restart)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        using var releaseCancellation = new ManualResetEventSlim();
        var cancelEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        CancellationToken poll = default;
        using var client = new ReceiveClient(token => poll = token);
        await using var receiver = new SqsConsumer(Declaration(), client, "url", static (_, _) => default);
        await receiver.StartAsync(default);
        CancellationToken firstPoll = poll;
        bool signaled = false;
        using var registration = firstPoll.Register(() =>
        {
            cancelEntered.SetResult();
            releaseCancellation.Wait(deadline.Token);
            signaled = firstPoll.WaitHandle.WaitOne(0);
        });
        Task stop = Task.Run(() => receiver.StopAsync(deadline.Token));

        try
        {
            await cancelEntered.Task.WaitAsync(deadline.Token);
            // Complete the native poll while the first stop still runs a cancellation callback.
            await client.Deliveries.Writer.WriteAsync(Message("body", 1), deadline.Token);

            if (restart)
            {
                await receiver.StopAsync(deadline.Token);
                await receiver.StartAsync(deadline.Token);
            }
            else
            {
                await receiver.DisposeAsync();
            }
        }
        finally
        {
            releaseCancellation.Set();
            await stop;
        }

        await Assert.That(signaled).IsTrue();
        await Assert.That(() => firstPoll.WaitHandle).Throws<ObjectDisposedException>();
    }

    [Test]
    public async Task Named_health_is_read_only_preserves_connectivity_failure_and_cancellation()
    {
        using var client = new ReceiveClient();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddRelayerAmazonSqsHealthProviders("ExactSqs");
        services.AddRelayerAmazonSqsHealthProviders("ExactSqs");
        services.AddRelayer(builder => builder.AmazonSqs("ExactSqs", sqs =>
        {
            sqs.Options.Configure(options =>
            {
                options.SqsClient = client;
                options.Queues.Add(new("orders"));
            });
        }));
        await using var provider = services.BuildServiceProvider();
        var probe = provider.GetRequiredKeyedService<ITransportHealthProbe>("ExactSqs");
        await Assert.That(provider.GetKeyedService<ITransportHealthProbe>("exactsqs")).IsNull();
        await Assert.That((await probe.CheckAsync(default)).Status).IsEqualTo(HealthStatus.Healthy);
        var failure = new HttpRequestException("disconnected");
        client.ConnectivityFailure = failure;
        var failed = await probe.CheckAsync(default);
        await Assert.That(failed.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(failed.Exception).IsSameReferenceAs(failure);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        await Assert.That(async () => await probe.CheckAsync(cancellation.Token)).Throws<OperationCanceledException>();
        await Assert.That(client.Deletes).IsEqualTo(0);
        await Assert.That(client.Polls).IsEqualTo(0);
    }

    [Test]
    public async Task Connectivity_is_unhealthy_when_a_named_sqs_transport_has_no_queues()
    {
        using var emptyClient = new ReceiveClient();
        using var ordersClient = new ReceiveClient();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AmazonSqs("empty", sqs =>
            {
                sqs.TopologyMode = TopologyMode.None;
                sqs.Options.Configure(options => options.SqsClient = emptyClient);
            });
            relayer.AmazonSqs("orders", sqs =>
            {
                sqs.TopologyMode = TopologyMode.None;
                sqs.Options.Configure(options =>
                {
                    options.SqsClient = ordersClient;
                    options.Queues.Add(new("orders"));
                });
            });
        });
        builder.Services.AddRelayerAmazonSqsHealthProviders("empty");
        builder.Services.AddRelayerAmazonSqsHealthProviders("orders");
        builder.Services.AddRelayerHealthChecks();
        using var host = builder.Build();

        await host.StartAsync();

        try
        {
            var checks = host.Services.GetRequiredService<HealthCheckService>();
            var report = await checks.CheckHealthAsync(check => check.Name == "relayer.transport");
            var entry = report.Entries["relayer.transport"];
            var empty = (HealthCheckResult)entry.Data["empty"];
            var orders = (HealthCheckResult)entry.Data["orders"];

            await Assert.That(report.Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(empty.Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(empty.Description!).Contains("Declare at least one queue");
            await Assert.That(emptyClient.AttributeReads).IsEqualTo(0);
            await Assert.That(orders.Status).IsEqualTo(HealthStatus.Healthy);
            await Assert.That(ordersClient.AttributeReads).IsEqualTo(1);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Test]
    public async Task Redrive_must_leave_room_for_final_failure_metadata_copy()
    {
        using var client = new ReceiveClient();
        var options = new AmazonSqsTransportOptions { SqsClient = client };
        options.Queues.Add(new("orders"));
        await using var transport = new SqsSendTransport("sqs", client, false, options);
        await transport.ResolveUrlsAsync(default);
        client.Redrive = "{\"maxReceiveCount\":\"1\",\"deadLetterTargetArn\":\"arn\"}";
        await Assert.That(() => transport.ValidateRedriveAsync("orders", 1, default)).Throws<InvalidOperationException>();
        client.Redrive = "{\"maxReceiveCount\":2,\"deadLetterTargetArn\":\"arn\"}";
        await transport.ValidateRedriveAsync("orders", 1, default);
    }

    [Test]
    [Arguments("queue-url")]
    [Arguments("wait-below-minimum")]
    [Arguments("wait-above-maximum")]
    [Arguments("visibility-below-minimum")]
    [Arguments("visibility-above-maximum")]
    [Arguments("fixed-attempt-id")]
    [Arguments("message-attributes")]
    [Arguments("system-attributes")]
    public async Task Invalid_receive_customization_fails_before_any_poll(string setting)
    {
        using var client = new ReceiveClient();
        var invalid = new ConsumerDefinition<AmazonSqsConsumerOptions>("orders", new()
        {
            ConfigureReceive = request =>
            {
                switch (setting)
                {
                    case "queue-url":
                        request.QueueUrl = "other-url";
                        break;
                    case "wait-below-minimum":
                        request.WaitTimeSeconds = 0;
                        break;
                    case "wait-above-maximum":
                        request.WaitTimeSeconds = 21;
                        break;
                    case "visibility-below-minimum":
                        request.VisibilityTimeout = -1;
                        break;
                    case "visibility-above-maximum":
                        request.VisibilityTimeout = 43_201;
                        break;
                    case "fixed-attempt-id":
                        request.ReceiveRequestAttemptId = "attempt";
                        break;
                    case "message-attributes":
                        request.MessageAttributeNames = ["ce_id"];
                        break;
                    case "system-attributes":
                        request.MessageSystemAttributeNames = ["ApproximateReceiveCount"];
                        break;
                    default:
                        throw new ArgumentOutOfRangeException(nameof(setting), setting, null);
                }
            }
        }, [], 1, 1, default);
        await using var consumer = new SqsConsumer(invalid, client, "url", static (_, _) => default);

        await Assert.That(async () => await consumer.StartAsync(default)).Throws<InvalidOperationException>()
            .WithMessageContaining("SQS receive request requires");
        await Assert.That(client.Polls).IsEqualTo(0);
    }

    [Test]
    public async Task Native_request_validation_fails_before_any_poll_and_aborted_drain_cancels_work()
    {
        using var client = new ReceiveClient();
        var invalid = new ConsumerDefinition<AmazonSqsConsumerOptions>("orders", new()
        {
            ConfigureReceive = request => request.MaxNumberOfMessages = 11
        }, [], 1, 1, default);

        await using (var receiver = new SqsConsumer(invalid, client, "url", static (_, _) => default))
        {
            await Assert.That(async () => await receiver.StartAsync(default)).Throws<InvalidOperationException>();
        }

        await Assert.That(client.Polls).IsEqualTo(0);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var canceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = new SqsConsumer(Declaration(), client, "url", async (_, token) =>
        {
            entered.SetResult();

            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
            }
            finally
            {
                canceled.SetResult();
                // Keep the drain incomplete: WaitAsync may return success when workers
                // finish before it observes an already-canceled deadline.
                await release.Task;
            }
        });
        await consumer.StartAsync(default);
        await client.Deliveries.Writer.WriteAsync(Message("body", 1));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        using var deadline = new CancellationTokenSource();
        deadline.Cancel();

        try
        {
            await Assert.That(async () => await consumer.StopAsync(deadline.Token)).Throws<OperationCanceledException>();
        }
        finally
        {
            release.SetResult();
        }

        await canceled.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(async () => await consumer.StartAsync(default)).Throws<InvalidOperationException>();
        await Assert.That(client.Deletes).IsEqualTo(0);
    }

    internal static ConsumerDefinition<AmazonSqsConsumerOptions> Declaration(int concurrency = 1)
    {
        return new("orders", new(), [], concurrency, 1, default, failure: new()
        {
            DeadLetterEndpoint = "dead"
        });
    }

    internal static Message Message(string body, int count)
    {
        return new()
        {
            Body = body,
            ReceiptHandle = Guid.NewGuid().ToString(),
            Attributes = new()
            {
                ["ApproximateReceiveCount"] = count.ToString(System.Globalization.CultureInfo.InvariantCulture)
            },
            MessageAttributes = new()
            {
                ["ce_id"] = new()
                {
                    DataType = "String",
                    StringValue = "id"
                },
                ["ce_type"] = new()
                {
                    DataType = "String",
                    StringValue = "sqs.receive;v=1"
                }
            },
        };
    }

    internal sealed class ManualTime : TimeProvider
    {
        private long _ticks = DateTimeOffset.UtcNow.UtcTicks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp()
        {
            return _ticks;
        }

        public override DateTimeOffset GetUtcNow()
        {
            return new(_ticks, TimeSpan.Zero);
        }

        internal void Advance(TimeSpan span)
        {
            _ticks += span.Ticks;
        }
    }

    internal sealed class ReceiveClient(Action<CancellationToken>? onPoll = null) : AmazonSQSClient(new BasicAWSCredentials("test", "test"), new AmazonSQSConfig { ServiceURL = "http://localhost", AuthenticationRegion = "us-east-1" })
    {
        internal readonly Channel<Message> Deliveries = Channel.CreateUnbounded<Message>();
        internal readonly ConcurrentQueue<int> Visibility = new();
        internal Task<DeleteMessageResponse>? DeleteResponse;
        internal int Deletes;
        internal int Sends;
        internal Exception? PollFailure;
        internal int Polls;
        internal readonly ConcurrentQueue<int> PollSizes = new();
        internal int AttributeReads;
        internal Exception? ConnectivityFailure;
        internal string? Redrive;
        internal Exception? SendFailure;
        internal readonly TaskCompletionSource NextPoll = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override Task<SendMessageResponse> SendMessageAsync(SendMessageRequest request, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Sends);
            return SendFailure is { } error ? Task.FromException<SendMessageResponse>(error) : Task.FromResult(new SendMessageResponse());
        }

        public override async Task<ReceiveMessageResponse> ReceiveMessageAsync(ReceiveMessageRequest request, CancellationToken cancellationToken = default)
        {
            PollSizes.Enqueue(request.MaxNumberOfMessages!.Value);

            if (Interlocked.Increment(ref Polls) == 2)
            {
                NextPoll.TrySetResult();
            }

            onPoll?.Invoke(cancellationToken);

            if (Interlocked.Exchange(ref PollFailure, null) is { } failure)
            {
                throw failure;
            }

            List<Message> messages = [await Deliveries.Reader.ReadAsync(cancellationToken)];

            while (messages.Count < request.MaxNumberOfMessages && Deliveries.Reader.TryRead(out var next))
            {
                messages.Add(next);
            }

            return new()
            {
                Messages = messages
            };
        }

        public override Task<DeleteMessageBatchResponse> DeleteMessageBatchAsync(DeleteMessageBatchRequest request, CancellationToken cancellationToken = default)
        {
            Interlocked.Add(ref Deletes, request.Entries.Count);
            return Task.FromResult(new DeleteMessageBatchResponse
            {
                Successful = request.Entries.Select(static entry => new DeleteMessageBatchResultEntry { Id = entry.Id }).ToList()
            });
        }

        public override Task<DeleteMessageResponse> DeleteMessageAsync(DeleteMessageRequest request, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Deletes);
            return DeleteResponse ?? Task.FromResult(new DeleteMessageResponse());
        }

        public override Task<ChangeMessageVisibilityResponse> ChangeMessageVisibilityAsync(ChangeMessageVisibilityRequest request, CancellationToken cancellationToken = default)
        {
            Visibility.Enqueue(request.VisibilityTimeout!.Value);
            return Task.FromResult(new ChangeMessageVisibilityResponse());
        }

        public override Task<GetQueueUrlResponse> GetQueueUrlAsync(string name, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(new GetQueueUrlResponse { QueueUrl = "http://localhost/" + name });
        }

        public override Task<GetQueueAttributesResponse> GetQueueAttributesAsync(GetQueueAttributesRequest request, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            Interlocked.Increment(ref AttributeReads);

            if (ConnectivityFailure is { } failure)
            {
                throw failure;
            }

            return Task.FromResult(new GetQueueAttributesResponse { Attributes = Redrive is { } policy ? new() { ["RedrivePolicy"] = policy } : [] });
        }
    }
}
