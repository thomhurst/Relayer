using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Dekaf;
using Dekaf.Admin;
using Dekaf.Consumer;
using Dekaf.Errors;
using Dekaf.Producer;
using Dekaf.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.Testing;
using Relayer.Tests;
using Relayer.Transports;

namespace Relayer.Kafka.Tests;

public class KafkaReceiveTests
{
    // Tests that leave the broker running share one broker and isolate their topics and groups.
    [ClassDataSource<KafkaHeaderSnapshotBroker>(Shared = SharedType.PerTestSession)]
    public required KafkaHeaderSnapshotBroker Broker
    {
        get; init;
    }

    [Test]
    public async Task Handled_observation_preserves_receiver_failure_and_releases_the_pending_read()
    {
        using var cancellation = new CancellationTokenSource();
        var control = new KafkaReceiveControl();
        var failure = new InvalidOperationException("receiver failed");

        try
        {
            var read = control.ReadHandledAsync(Task.FromException(failure), cancellation.Token)
                .WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(await Assert.ThrowsAsync<InvalidOperationException>(() => read)).IsSameReferenceAs(failure);
            control.Handled.Writer.TryWrite(42);
            var next = control.Handled.Reader.ReadAsync(cancellation.Token);
            await Assert.That(next.IsCompleted).IsTrue();
            await Assert.That(await next).IsEqualTo(42);
        }
        finally
        {
            await cancellation.CancelAsync();
        }
    }

    [Test]
    public async Task Handled_observation_preserves_receiver_cancellation()
    {
        using var cancellation = new CancellationTokenSource();
        using var receiver = new CancellationTokenSource();
        await receiver.CancelAsync();
        var control = new KafkaReceiveControl();

        try
        {
            var read = control.ReadHandledAsync(Task.FromCanceled(receiver.Token), cancellation.Token)
                .WaitAsync(TimeSpan.FromSeconds(10));
            var error = await Assert.ThrowsAsync<OperationCanceledException>(() => read);
            await Assert.That(error!.CancellationToken).IsEqualTo(receiver.Token);
            await Assert.That(cancellation.IsCancellationRequested).IsFalse();
        }
        finally
        {
            await cancellation.CancelAsync();
        }
    }

    [Test]
    public async Task Handled_observation_preserves_failure_during_a_pending_read()
    {
        var control = new KafkaReceiveControl();
        var receiver = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failure = new InvalidOperationException("receiver failed during the read");
        var read = control.ReadHandledAsync(receiver.Task, CancellationToken.None);
        await Assert.That(read.IsCompleted).IsFalse();
        receiver.SetException(failure);
        // Give a broken observer a terminal channel too, so the regression cannot hang.
        control.Handled.Writer.TryComplete(new InvalidOperationException("channel closed after receiver failure"));
        await Assert.That(await Assert.ThrowsAsync<InvalidOperationException>(() => read)).IsSameReferenceAs(failure);
    }

    [Test]
    [Arguments(TaskStatus.Faulted)]
    [Arguments(TaskStatus.Canceled)]
    [Arguments(TaskStatus.RanToCompletion)]
    public async Task Handled_observation_observes_channel_fault_when_receiver_completes(TaskStatus receiverStatus)
    {
        var channelFailure = new InvalidOperationException("channel failed while receiver completed");
        var unobserved = new ConcurrentQueue<Exception>();

        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            foreach (var error in args.Exception.InnerExceptions)
            {
                if (error is ChannelClosedException && ReferenceEquals(error.InnerException, channelFailure))
                {
                    unobserved.Enqueue(error);
                }
            }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;

        try
        {
            await ExerciseFaultedHandledReadAsync(receiverStatus, channelFailure);
            // Finalize unreachable task exception holders while the scoped observer is registered.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Assert.That(unobserved.IsEmpty).IsTrue();
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [Test]
    public async Task Handled_observation_rejects_receiver_completion_before_a_message()
    {
        using var cancellation = new CancellationTokenSource();
        var control = new KafkaReceiveControl();

        try
        {
            var read = control.ReadHandledAsync(Task.CompletedTask, cancellation.Token)
                .WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(async () => await read).Throws<InvalidOperationException>()
                .WithMessageContaining("stopped before handling the expected message");
        }
        finally
        {
            await cancellation.CancelAsync();
        }
    }

    [Test]
    public async Task Handled_observation_returns_messages_while_receiver_is_running()
    {
        var control = new KafkaReceiveControl();
        var receiver = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        control.Handled.Writer.TryWrite(42);
        await Assert.That(await control.ReadHandledAsync(receiver.Task, CancellationToken.None)).IsEqualTo(42);
        await Assert.That(receiver.Task.IsCompleted).IsFalse();
    }

    [Test]
    public async Task Handled_observation_cancels_its_pending_read_with_the_caller()
    {
        using var cancellation = new CancellationTokenSource();
        var control = new KafkaReceiveControl();
        var receiver = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var read = control.ReadHandledAsync(receiver.Task, cancellation.Token);
        await cancellation.CancelAsync();
        var error = await Assert.ThrowsAsync<OperationCanceledException>(() => read);
        await Assert.That(error!.CancellationToken).IsEqualTo(cancellation.Token);
        await Assert.That(receiver.Task.IsCompleted).IsFalse();
        control.Handled.Writer.TryWrite(42);
        var next = control.Handled.Reader.ReadAsync();
        await Assert.That(next.IsCompleted).IsTrue();
        await Assert.That(await next).IsEqualTo(42);
    }

    [Test]
    public async Task Partial_start_failure_disposes_consumers_already_started()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await Broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, Topic(), token);
        fixture.RegisterConsumer(static (_, _) => new(Disposition.Complete));
        fixture.RegisterConsumer(static (_, _) => new(Disposition.Complete));
        var transport = (KafkaProducerTransport)fixture.Transport;
        // Simulate an unrestartable second consumer without relying on broker timing.
        await transport.Consumers[1].DisposeAsync();
        await Assert.That(async () => await transport.StartAsync(token)).Throws<ObjectDisposedException>();
        await Assert.That(transport.Consumers[0].Completion.IsCompleted).IsTrue();
        await Assert.That(async () => await transport.StartAsync(token)).Throws<ObjectDisposedException>();
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Core_retry_durable_dead_letter_and_native_commits_preserve_creation_context(bool configureProducer,
        bool unacknowledgedProducer)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await Broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, Topic(), token);
        var control = new KafkaReceiveControl();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name is "Relayer" or "Dekaf",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        using var host = BuildHost(fixture.Bootstrap, fixture.Destination, control,
            unacknowledgedProducer: unacknowledgedProducer, configureProducer: configureProducer, observe: true);
        var source = fixture.Destination;
        using var native = new KafkaTelemetryTests.Capture(source, false, true);
        using var relayerMetrics = new KafkaTelemetryTests.Capture(source, false, true,
            host.Services.GetRequiredService<RelayerInstrumentation>());
        await host.StartAsync(token);
        var transport = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events");
        await fixture.Transport.StartAsync(token);
        await fixture.Transport.SendAsync(Message(source, 1), token);
        await control.Entered.Task.WaitAsync(token);
        await using var offsets = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithGroupId(source).WithOffsetCommitMode(OffsetCommitMode.Manual).WithAutoOffsetStore(false).Build();
        await offsets.InitializeAsync(token);
        var before = await offsets.GetCommittedOffsetAsync(new(source, 0), token);
        await Assert.That(before is null or < 0).IsTrue();
        control.Release.SetResult();
        await Assert.That(await control.ReadHandledAsync(transport.Consumers[0].Completion, token)).IsEqualTo(1);
        var poison = Message(source, 2);
        await fixture.Transport.SendAsync(new(source, poison.Body, poison.Headers, poison.OrderingKey,
            options: new SendOptions().ConfigureNative<Dekaf.Serialization.Headers>(static headers =>
                headers.Add(new Dekaf.Serialization.Header("nullable", (byte[]?)null))
                    .Add("between", "middle").Add("nullable", "second"))), token);
        var tombstone = Message(source, 4);
        await fixture.Transport.SendAsync(new(source, default, tombstone.Headers, tombstone.OrderingKey,
            isTombstone: true), token);
        // Bypass Relayer's send marker handling to simulate an untrusted source header.
        await using var rawProducer = new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).Build();
        await rawProducer.InitializeAsync(token);
        await rawProducer.ProduceAsync(new()
        {
            Topic = source,
            Key = "customer-1"u8.ToArray(),
            Value = [],
            Headers = new Dekaf.Serialization.Headers().Add("ce_id", "empty-with-marker")
                .Add("ce_type", "tests.kafka.receive;v=1").Add("traceparent", Creation)
                .Add(KafkaSendState.TombstoneHeader, "true")
                .Add(new Dekaf.Serialization.Header(KafkaSendState.TombstoneHeader, (byte[]?)null)),
        }, token);
        await fixture.Transport.SendAsync(Message(source, 3), token);
        await Assert.That(await control.ReadHandledAsync(transport.Consumers[0].Completion, token)).IsEqualTo(3);
        var lag = await native.WaitForZeroLagAsync(token);
        await host.StopAsync(token);
        await Assert.That(lag.Instrument.Unit).IsEqualTo("{message}");
        await Assert.That(lag.Value).IsEqualTo(0d);
        await Assert.That(lag.Tags["messaging.consumer.group.name"]).IsEqualTo(source);
        await Assert.That(lag.Tags["messaging.destination.partition.id"]).IsEqualTo("0");
        await Assert.That(native.Points.Where(p => p.Instrument.Name == "messaging.client.consumed.messages").Sum(p => p.Value)).IsEqualTo(5d);
        await Assert.That(relayerMetrics.Points.Where(p => p.Instrument.Name == "messaging.client.consumed.messages").Sum(p => p.Value)).IsEqualTo(5d);
        await Assert.That(relayerMetrics.Points.Where(p => p.Instrument.Name == "relayer.retries").Sum(p => p.Value)).IsEqualTo(2d);
        await Assert.That(relayerMetrics.Points.Where(p => p.Instrument.Name == "relayer.dead_lettered").Sum(p => p.Value)).IsEqualTo(3d);
        await Assert.That(transport.Consumers.Count).IsEqualTo(1);
        await Assert.That(control.FirstAttempts).IsEqualTo(2);
        await Assert.That(control.LastFeature.ConsumeResult.Topic).IsNull();
        await Assert.That(await offsets.GetCommittedOffsetAsync(new(source, 0), token)).IsEqualTo(5L);

        await using var deadReader = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest).WithOffsetCommitMode(OffsetCommitMode.Manual).Build();
        deadReader.Assign(new TopicPartition(source + ".dead-letter", 0));
        await deadReader.InitializeAsync(token);
        var dead = (await deadReader.ConsumeOneAsync(TimeSpan.FromSeconds(30), token))!.Value;
        await Assert.That(Encoding.UTF8.GetString(dead.Value)).IsEqualTo("{\"Number\":2}");
        await Assert.That(Encoding.UTF8.GetString(dead.Key!)).IsEqualTo("customer-1");
        await Assert.That(dead.Headers.First(header => header.Key == "traceparent").GetValueAsString()).IsEqualTo(Creation);
        await Assert.That(dead.Headers.First(header => header.Key == "tracestate").GetValueAsString()).IsEqualTo("tenant=original");
        await Assert.That(dead.Headers.First(header => header.Key == FailureHeaders.History).GetValueAsString()).Contains("poison record");
        var harness = host.Services.GetRequiredService<RelayerHarness>();
        var observed = harness.Dispatched.Where(message => message.Destination == dead.Topic && message.MessageId == "record-2").ToArray();
        await Assert.That(observed.Length).IsEqualTo(1);
        await Assert.That(observed[0].TransportName).IsEqualTo("events");
        await Assert.That(harness.Read<KafkaReceiveMessage>(observed[0]).Number).IsEqualTo(2);
        var application = dead.Headers.Where(header => header.Key is "nullable" or "between").ToArray();
        await Assert.That(application.Length).IsEqualTo(3);
        await Assert.That(application[0].Key).IsEqualTo("nullable");
        await Assert.That(application[0].IsValueNull).IsTrue();
        await Assert.That(application[1].Key).IsEqualTo("between");
        await Assert.That(application[1].GetValueAsString()).IsEqualTo("middle");
        await Assert.That(application[2].Key).IsEqualTo("nullable");
        await Assert.That(application[2].GetValueAsString()).IsEqualTo("second");
        var deadTombstone = (await deadReader.ConsumeOneAsync(TimeSpan.FromSeconds(30), token))!.Value;
        await Assert.That(deadTombstone.Value).IsNull();
        await Assert.That(deadTombstone.Headers.First(header => header.Key == "traceparent").GetValueAsString()).IsEqualTo(Creation);
        await Assert.That(deadTombstone.Headers.First(header => header.Key == "tracestate").GetValueAsString()).IsEqualTo("tenant=original");
        var deadEmpty = (await deadReader.ConsumeOneAsync(TimeSpan.FromSeconds(30), token))!.Value;
        await Assert.That(deadEmpty.Value).IsNotNull();
        await Assert.That(deadEmpty.Value.Length).IsEqualTo(0);
        await Assert.That(deadEmpty.Headers.Any(header => header.Key == KafkaSendState.TombstoneHeader)).IsFalse();
        var processes = spans.Where(span => span.Source.Name == "Relayer" && span.DisplayName == "process " + source).ToArray();
        await Assert.That(processes.Length).IsEqualTo(5);
        await Assert.That(processes.Count(span => Equals(span.GetTagItem("messaging.kafka.message.tombstone"), true))).IsEqualTo(1);
        await Assert.That(processes.All(span => Equals(span.GetTagItem("messaging.consumer.group.name"), source))).IsTrue();
        await Assert.That(processes.All(span => Equals(span.GetTagItem("messaging.destination.partition.id"), "0"))).IsTrue();
        await Assert.That(processes.All(span => Equals(span.GetTagItem("messaging.kafka.message.key"), "customer-1"))).IsTrue();
        await Assert.That(processes.All(span => span.GetTagItem("messaging.kafka.offset") is long)).IsTrue();
        var commits = spans.Where(span => span.Source.Name == "Relayer" && span.DisplayName == "commit " + source).ToArray();
        await Assert.That(commits.Length).IsGreaterThan(0);
        await Assert.That(processes.Concat(commits).All(span => Equals(span.GetTagItem("messaging.client.id"), "billing-consumer"))).IsTrue();
        await Assert.That(commits.All(span => span.GetTagItem("messaging.batch.message_count") is int &&
            processes.All(process => process.SpanId != span.ParentSpanId))).IsTrue();
        var copySends = spans.Where(span => span.Source.Name == "Relayer" && span.DisplayName == "send " + source + ".dead-letter").ToArray();
        // A failure copy is sent by the producer, so its span carries the producer's client ID, not the consumer's.
        var producerId = configureProducer ? "observation-audit" : "dekaf-producer";
        await Assert.That(copySends.All(copy => Equals(copy.GetTagItem("messaging.client.id"), producerId))).IsTrue();
        await Assert.That(copySends.All(copy => spans.Any(span => span.Source.Name == "Dekaf" && span.ParentSpanId == copy.SpanId))).IsTrue();
    }

    [Test]
    public async Task Broker_rejection_of_dead_letter_copy_leaves_source_offset_uncommitted_with_acks_none()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await Broker.Started.WaitAsync(token);
        var deadLetterConfigs = new Dictionary<string, string> { ["max.message.bytes"] = "1024" };
        await using var fixture = await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, Topic(), token, deadLetterConfigs);
        var control = new KafkaReceiveControl();
        using var host = BuildHost(fixture.Bootstrap, fixture.Destination, control, unacknowledgedProducer: true);
        await host.StartAsync(token);
        await fixture.Transport.StartAsync(token);
        var transport = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events");
        var source = fixture.Destination;
        var poison = Message(source, 2);
        var oversized = Encoding.UTF8.GetBytes("{\"Number\":2}" + new string(' ', 8 * 1024));
        var deadLetter = new TopicPartition(source + ".dead-letter", 0);
        // A direct send still uses the caller's Acks.None, even to the same topic.
        await transport.SendAsync(new(deadLetter.Topic, oversized, poison.Headers, poison.OrderingKey), token);
        await fixture.Transport.SendAsync(new(source, oversized, poison.Headers, poison.OrderingKey), token);
        await fixture.Transport.SendAsync(Message(source, 3), token);

        var error = await Assert.ThrowsAsync<KafkaException>(async () =>
            await control.ReadHandledAsync(transport.Consumers[0].Completion, token));
        await Assert.That(error!.ErrorCode).IsEqualTo(ErrorCode.MessageTooLarge);
        await Assert.That(async () => await host.StopAsync(token)).Throws<KafkaException>();

        await using var offsets = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithGroupId(source).WithOffsetCommitMode(OffsetCommitMode.Manual).WithAutoOffsetStore(false).Build();
        await offsets.InitializeAsync(token);
        var committed = await offsets.GetCommittedOffsetAsync(new(source, 0), token);
        await Assert.That(committed is null or < 0).IsTrue();

        await using var admin = new AdminClientBuilder().WithBootstrapServers(fixture.Bootstrap).Build();
        var latest = await admin.ListOffsetsAsync([new() { TopicPartition = deadLetter, Spec = OffsetSpec.Latest }], cancellationToken: token);
        await Assert.That(latest[deadLetter].Offset).IsEqualTo(0L);
    }

    [Test]
    public async Task Failing_classifier_dead_letters_the_record_and_the_consumer_handles_the_next_one()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await Broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, Topic(), token);
        var control = new KafkaReceiveControl();
        using var logs = new LogCapture();
        var classifier = new FailureClassifierBuilder()
            .On<InvalidOperationException>(FailureAction.Discard, static (_, _) => throw new FormatException("classifier failed")).Build();
        using var host = BuildHost(fixture.Bootstrap, fixture.Destination, control, raw: consumer => consumer.Classify(classifier), logs: logs);
        await host.StartAsync(token);
        await fixture.Transport.StartAsync(token);
        var receiver = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers[0];
        await fixture.Transport.SendAsync(Message(fixture.Destination, 2), token);
        await fixture.Transport.SendAsync(Message(fixture.Destination, 3), token);
        await Assert.That(await control.ReadHandledAsync(receiver.Completion, token)).IsEqualTo(3);
        await host.StopAsync(token);

        // The first attempt and its one in-process retry each fail and are classified.
        await Assert.That(logs.Take("ClassificationFailed").Select(static entry => entry.Exception!.Message))
            .IsEquivalentTo(["classifier failed", "classifier failed"]);
        await using var dead = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest).WithOffsetCommitMode(OffsetCommitMode.Manual).Build();
        dead.Assign(new TopicPartition(fixture.Destination + ".dead-letter", 0));
        await dead.InitializeAsync(token);
        var copy = (await dead.ConsumeOneAsync(TimeSpan.FromSeconds(30), token))!.Value;
        await Assert.That(Encoding.UTF8.GetString(copy.Value)).IsEqualTo("{\"Number\":2}");
        var history = copy.Headers.First(header => header.Key == FailureHeaders.History).GetValueAsString();
        await Assert.That(history).Contains("poison record");
        await Assert.That(history).DoesNotContain("classifier failed");
        await using var offsets = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithGroupId(fixture.Destination).WithOffsetCommitMode(OffsetCommitMode.Manual).WithAutoOffsetStore(false).Build();
        await offsets.InitializeAsync(token);
        await Assert.That(await offsets.GetCommittedOffsetAsync(new(fixture.Destination, 0), token)).IsEqualTo(2L);
    }

    [Test]
    public async Task Failed_dead_letter_copy_stops_receiver_without_committing_original()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await Broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, Topic(), token);
        var control = new KafkaReceiveControl();
        using var host = BuildHost(fixture.Bootstrap, fixture.Destination, control, missingDeadLetter: true);
        await host.StartAsync(token);
        await fixture.Transport.StartAsync(token);
        var transport = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events");
        var read = control.ReadHandledAsync(transport.Consumers[0].Completion, token);
        await Assert.That(read.IsCompleted).IsFalse();
        await fixture.Transport.SendAsync(Message(fixture.Destination, 2), token);
        await Assert.That(async () => await read).Throws<OperationCanceledException>();
        await Assert.That(timeout.IsCancellationRequested).IsFalse();
        await using var offsets = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithGroupId(fixture.Destination).WithOffsetCommitMode(OffsetCommitMode.Manual).WithAutoOffsetStore(false).Build();
        await offsets.InitializeAsync(token);
        var committed = await offsets.GetCommittedOffsetAsync(new(fixture.Destination, 0), token);
        await Assert.That(committed is null or < 0).IsTrue();
    }

    [Test]
    public async Task Failed_consumer_reaches_host_while_sibling_is_running_and_shutdown_stops_both()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await Broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, Topic(), token);
        var control = new KafkaReceiveControl();
        using var host = BuildHost(fixture.Bootstrap, fixture.Destination, control, missingDeadLetter: true, healthySibling: true);
        await host.StartAsync(token);
        var transport = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events");
        await fixture.Transport.StartAsync(token);
        await fixture.Transport.SendAsync(Message(fixture.Destination, 3), token);
        await Assert.That(await control.ReadHandledAsync(transport.Consumers[0].Completion, token)).IsEqualTo(3);
        await Assert.That(await control.ReadHandledAsync(transport.Consumers[0].Completion, token)).IsEqualTo(3);
        var service = host.Services.GetServices<IHostedService>().OfType<KafkaHostedService>().Single();
        await fixture.Transport.SendAsync(Message(fixture.Destination, 2), token);
        await Assert.That(async () => await transport.Consumers[0].Completion.WaitAsync(token)).Throws<OperationCanceledException>();
        await Assert.That(transport.Consumers[1].Completion.IsCompleted).IsFalse();
        await Assert.That(async () => await service.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(10), token))
            .Throws<OperationCanceledException>();
        await Assert.That(async () => await host.StopAsync(token)).Throws<OperationCanceledException>();
        await Assert.That(transport.Consumers[0].Completion.IsCompleted).IsTrue();
        await Assert.That(transport.Consumers[1].Completion.IsCompletedSuccessfully).IsTrue();
        await Assert.That(timeout.IsCancellationRequested).IsFalse();
    }

    [Test]
    public async Task Consumer_failure_recorded_before_shutdown_cancels_the_wait_still_faults_execution()
    {
        // Synchronous continuations run in registration order, so the stop registered here cancels the wait
        // after the failure is recorded but before the wait itself observes the failure.
        var failure = new TaskCompletionSource<Task>();
        using var stopping = new CancellationTokenSource();
        _ = failure.Task.ContinueWith(
            static (_, state) => ((CancellationTokenSource)state!).Cancel(),
            stopping,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        var execution = KafkaHostedService.ReportFailureAsync(failure.Task, stopping.Token);
        var error = new InvalidOperationException("receiver failed");
        failure.SetResult(Task.FromException(error));
        await Assert.That(stopping.IsCancellationRequested).IsTrue();
        await Assert.That(await Assert.ThrowsAsync<InvalidOperationException>(() => execution)).IsSameReferenceAs(error);
    }

    [Test]
    public async Task Shutdown_without_consumer_failure_cancels_execution()
    {
        var failure = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stopping = new CancellationTokenSource();
        var execution = KafkaHostedService.ReportFailureAsync(failure.Task, stopping.Token);
        stopping.Cancel();
        await Assert.That(async () => await execution).Throws<OperationCanceledException>();
    }

    // Keep completed read tasks out of the collecting test's stack, including in Release builds.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task ExerciseFaultedHandledReadAsync(TaskStatus receiverStatus, Exception channelFailure)
    {
        var control = new KafkaReceiveControl();
        control.Handled.Writer.TryComplete(channelFailure);
        using var receiverCancellation = new CancellationTokenSource();
        receiverCancellation.Cancel();
        var receiverFailure = new InvalidOperationException("receiver failed");
        var receiver = receiverStatus switch
        {
            TaskStatus.Faulted => Task.FromException(receiverFailure),
            TaskStatus.Canceled => Task.FromCanceled(receiverCancellation.Token),
            _ => Task.CompletedTask,
        };
        var read = control.ReadHandledAsync(receiver, CancellationToken.None);

        if (receiverStatus == TaskStatus.Canceled)
        {
            var error = await Assert.ThrowsAsync<OperationCanceledException>(() => read);
            await Assert.That(error!.CancellationToken).IsEqualTo(receiverCancellation.Token);
        }
        else
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => read);

            if (receiverStatus == TaskStatus.Faulted)
            {
                await Assert.That(error).IsSameReferenceAs(receiverFailure);
            }
            else
            {
                await Assert.That(error!.Message).Contains("stopped before handling the expected message");
            }
        }
    }

    [Test]
    [Arguments(false, false, false)]
    [Arguments(true, false, false)]
    [Arguments(false, true, false)]
    [Arguments(false, false, true)]
    public async Task Circuit_retains_failed_offset_and_preserves_permanent_dead_letter_handling(bool stopOpen, bool retry, bool permanentPoison)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await Broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, Topic(), token);
        var control = new KafkaReceiveControl { CircuitFailure = true };
        var clock = new CircuitClock();
        var states = Channel.CreateUnbounded<int>();
        using var meter = new System.Diagnostics.Metrics.MeterListener();
        meter.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == "Relayer" && instrument.Name == "relayer.circuit.state")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meter.SetMeasurementEventCallback<int>((_, state, tags, _) =>
        {
            foreach (var tag in tags)
            {
                if (tag.Key == "messaging.destination.name" && Equals(tag.Value, fixture.Destination))
                {
                    states.Writer.TryWrite(state);
                }
            }
        });
        meter.Start();
        using var host = BuildHost(fixture.Bootstrap, fixture.Destination, control, circuitClock: clock, circuitRetry: retry);
        await host.StartAsync(token);
        var receiver = host.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers[0];
        await fixture.Transport.StartAsync(token);
        var retainedOffset = permanentPoison ? 1L : 0L;

        if (permanentPoison)
        {
            await fixture.Transport.SendAsync(Message(fixture.Destination, 6), token);
        }

        await fixture.Transport.SendAsync(Message(fixture.Destination, 5), token);
        await State(1);
        await fixture.Transport.SendAsync(Message(fixture.Destination, 3), token);
        await using var offsets = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithGroupId(fixture.Destination).WithOffsetCommitMode(OffsetCommitMode.Manual).Build();
        await offsets.InitializeAsync(token);
        var committedBeforeProbe = await offsets.GetCommittedOffsetAsync(new(fixture.Destination, 0), token);
        await Assert.That(committedBeforeProbe is null || committedBeforeProbe <= retainedOffset).IsTrue();
        // A replay seek stops the lane of the held record, which leaves unprocessed and stays held after replay.
        await host.Services.GetRequiredKeyedService<IKafkaConsumerControl>("events")
            .SeekAsync(fixture.Destination, new TopicPartitionOffset(fixture.Destination, 0, retainedOffset), token);
        await Assert.That(receiver.Completion.IsCompleted).IsFalse();
        await Assert.That(control.CircuitAttempts).IsEqualTo(retry ? 2 : 1);

        if (stopOpen)
        {
            await host.StopAsync(token);
            clock.Recover(); // A late timer cannot restart a stopped native receiver.
            await Assert.That(receiver.Completion.IsCompletedSuccessfully).IsTrue();
            await Assert.That(control.CircuitAttempts).IsEqualTo(retry ? 2 : 1);
            await Assert.That(await offsets.GetCommittedOffsetAsync(new(fixture.Destination, 0), token) is null or < 0).IsTrue();
            return;
        }

        clock.Recover();
        await State(2);
        await State(1);
        await Assert.That(control.CircuitAttempts).IsEqualTo(retry ? 4 : 2);
        control.CircuitFailure = false;
        clock.Recover();
        await Assert.That(await control.ReadHandledAsync(receiver.Completion, token)).IsEqualTo(5);
        await Assert.That(await control.ReadHandledAsync(receiver.Completion, token)).IsEqualTo(3);
        await host.StopAsync(token);
        // GetCommittedOffsetAsync caches a successful lookup in this native consumer.
        // Use a fresh observer so the pre-probe lookup cannot hide the final broker commit.
        await using var finalOffsets = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithGroupId(fixture.Destination).WithOffsetCommitMode(OffsetCommitMode.Manual).Build();
        await finalOffsets.InitializeAsync(token);
        await Assert.That(await finalOffsets.GetCommittedOffsetAsync(new(fixture.Destination, 0), token)).IsEqualTo(2L + retainedOffset);
        await using var dead = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).Build();
        await dead.InitializeAsync(token);
        var ends = await dead.QueryWatermarkOffsetsAsync(new(fixture.Destination + ".dead-letter", 0), token);
        await Assert.That(ends.High).IsEqualTo(retainedOffset);

        async Task State(int expected)
        {
            while (await states.Reader.ReadAsync(token) != expected)
            {
            }
        }
    }

    [Test]
    public async Task Revoke_moves_a_circuit_held_record_to_the_new_owner_without_stopping_the_consumer()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await Broker.Started.WaitAsync(token);
        var topic = TestContext.Current!.Isolation.GetIsolatedName("held").ToLowerInvariant();

        await using (var admin = new AdminClientBuilder().WithBootstrapServers(Broker.Bootstrap).Build())
        {
            await admin.CreateTopicsAsync([new() { Name = topic, NumPartitions = 2, ReplicationFactor = 1 },
                new() { Name = topic + ".dead-letter", NumPartitions = 1, ReplicationFactor = 1 }], cancellationToken: token);
        }

        var heldControl = new KafkaReceiveControl { CircuitFailure = true };
        using var held = BuildHost(Broker.Bootstrap, topic, heldControl, circuitClock: new CircuitClock(), concurrency: 2);
        await held.StartAsync(token);
        var receiver = held.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers[0];
        // The first record opens the circuit; both partitions then hold a record, so whichever moves is held.
        await using (var producer = await new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(Broker.Bootstrap).BuildAsync(token))
        {
            for (var partition = 0; partition < 2; partition++)
            {
                await producer.ProduceAsync(new()
                {
                    Topic = topic,
                    Partition = partition,
                    Key = [(byte)partition],
                    Value = "{\"Number\":5}"u8.ToArray(),
                    Headers = new Dekaf.Serialization.Headers().Add("ce_id", "held-" + partition).Add("ce_type", "tests.kafka.receive;v=1"),
                }, token);
            }
        }

        while (Volatile.Read(ref heldControl.CircuitAttempts) == 0)
        {
            await Task.Delay(20, token);
        }

        // A second member takes one partition, revoking it from the held lane.
        var ownerControl = new KafkaReceiveControl();
        using var owner = BuildHost(Broker.Bootstrap, topic, ownerControl);
        await owner.StartAsync(token);
        var ownerReceiver = owner.Services.GetRequiredKeyedService<KafkaProducerTransport>("events").Consumers[0];
        await Assert.That(await ownerControl.ReadHandledAsync(ownerReceiver.Completion, token)).IsEqualTo(5);
        await Assert.That(receiver.Completion.IsCompleted).IsFalse();
        await Assert.That(heldControl.Handled.Reader.TryRead(out _)).IsFalse();

        await held.StopAsync(token);
        await Assert.That(receiver.Completion.IsCompletedSuccessfully).IsTrue();
        await owner.StopAsync(token);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Raw_json_survives_poison_and_preserves_native_headers(bool mixed)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await Broker.Started.WaitAsync(token);
        await using var fixture = await KafkaFixture.CreateAsync(tracing, Broker.Bootstrap, Topic(), token);
        var control = new KafkaReceiveControl();
        var topic = fixture.Destination;
        using var host = BuildHost(fixture.Bootstrap, topic, control, raw: consumer =>
        {
            if (mixed)
            {
                consumer.Raw<KafkaReceiveMessage>("kind", "number");
            }
            else
            {
                consumer.Raw<KafkaReceiveMessage>();
            }
        });
        await host.StartAsync(token);
        await using var producer = new ProducerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap).Build();
        await producer.InitializeAsync(token);

        if (mixed)
        {
            await producer.ProduceAsync(new()
            {
                Topic = topic,
                Value = "{\"Number\":7}"u8.ToArray(),
                Headers = new Dekaf.Serialization.Headers().Add("kind", "other").Add("ce_type", "tests.kafka.receive;v=1").Add("ce_id", "wrong")
            }, token);
        }

        await producer.ProduceAsync(new()
        {
            Topic = topic,
            Value = "{"u8.ToArray(),
            Headers = new Dekaf.Serialization.Headers().Add("kind", "number")
        }, token);
        var headers = new Dekaf.Serialization.Headers().Add("traceparent", Creation).Add("correlation", "order-1");

        if (mixed)
        {
            headers.Add("kind", "number");
        }

        await producer.ProduceAsync(new()
        {
            Topic = topic,
            Value = "{\"Number\":3}"u8.ToArray(),
            Headers = headers,
        }, token);
        await Assert.That(await control.Handled.Reader.ReadAsync(token)).IsEqualTo(3);
        await Assert.That(control.Correlation).IsEqualTo("order-1");
        await Assert.That(control.TraceParent).IsEqualTo(Creation);
        await host.StopAsync(token);
        await using var reader = new ConsumerBuilder<byte[], byte[]>().WithBootstrapServers(fixture.Bootstrap)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest).WithOffsetCommitMode(OffsetCommitMode.Manual).Build();
        reader.Assign(new TopicPartition(topic + ".dead-letter", 0));
        await reader.InitializeAsync(token);

        for (var i = 0; i < (mixed ? 2 : 1); i++)
        {
            var dead = (await reader.ConsumeOneAsync(TimeSpan.FromSeconds(30), token))!.Value;
            await Assert.That(dead.TryGetHeader(FailureHeaders.History, out _)).IsTrue();
            await Assert.That(Encoding.UTF8.GetString(dead.Value)).IsEqualTo(mixed && i == 0 ? "{\"Number\":7}" : "{");
        }
    }

    private static string Topic()
    {
        return TestContext.Current!.Isolation.GetIsolatedName("receive").ToLowerInvariant();
    }

    internal sealed class CircuitClock : TimeProvider
    {
        private ManualTimer? _recovery;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            return new ManualTimer(this, callback, state);
        }

        internal void Recover()
        {
            (_recovery ?? throw new InvalidOperationException("No recovery is scheduled.")).Fire();
        }

        private sealed class ManualTimer(CircuitClock clock, TimerCallback callback, object? state) : ITimer
        {
            private bool _disposed;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                if (_disposed)
                {
                    return false;
                }

                if (dueTime != Timeout.InfiniteTimeSpan && period == Timeout.InfiniteTimeSpan)
                {
                    clock._recovery = this;
                }

                return true;
            }

            public void Dispose()
            {
                _disposed = true;
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return default;
            }

            internal void Fire()
            {
                if (!_disposed)
                {
                    callback(state);
                }
            }
        }
    }

    private const string Creation = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";

    private static OutgoingMessage Message(string topic, int number)
    {
        return new(topic, Encoding.UTF8.GetBytes($"{{\"Number\":{number}}}"),
                new KeyValuePair<string, WireString>[] { new("ce_id", new("record-" + number)), new("ce_type", new("tests.kafka.receive;v=1")),
            new("traceparent", new(Creation)), new("tracestate", new("tenant=original")) }, new WireString("customer-1"));
    }

    private static IHost BuildHost(string bootstrap, string destination, KafkaReceiveControl control, bool missingDeadLetter = false,
        bool healthySibling = false, CircuitClock? circuitClock = null, bool circuitRetry = false, int concurrency = 1,
        bool unacknowledgedProducer = false, bool configureProducer = true, bool observe = false, Action<IConsumerBuilder>? raw = null,
        LogCapture? logs = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.SetMinimumLevel(LogLevel.Debug).AddSimpleConsole(options =>
        {
            options.SingleLine = true;
            options.TimestampFormat = "HH:mm:ss.fff ";
        });

        if (logs is not null)
        {
            builder.Logging.AddProvider(logs);
        }

        builder.Services.Configure<HostOptions>(options => options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore);
        builder.Services.AddSingleton(control);

        if (circuitClock is not null)
        {
            builder.Services.AddSingleton<TimeProvider>(circuitClock);
        }

        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(KafkaReceiveJson.Default);
            relayer.Kafka("events", kafka =>
            {
                kafka.TopologyMode = TopologyMode.None;
                kafka.Options.Configure(options =>
                {
                    options.BootstrapServers.Add(bootstrap);
                    options.ConfigureConsumer = native => native.WithClientId("billing-consumer").WithAutoOffsetReset(AutoOffsetReset.Earliest)
                        .WithOffsetCommitMode(OffsetCommitMode.Auto).WithAutoOffsetStore(); // Relayer must override both.

                    if (configureProducer)
                    {
                        options.ConfigureProducer = native =>
                        {
                            native.WithClientId("observation-audit").WithAllowAutoCreateTopics(false);

                            if (unacknowledgedProducer)
                            {
                                native.WithIdempotence(false).WithAcks(Acks.None);
                            }
                        };
                    }
                });
                kafka.Consume(destination, consumer =>
                {
                    consumer.Options.Group = destination;
                    raw?.Invoke(consumer);
                    consumer.Concurrency(concurrency);

                    if (circuitClock is not null)
                    {
                        consumer.Options.CircuitBreaker = new()
                        {
                            MinimumThroughput = 1
                        };
                        // Expiry fails the run. A held record must leave a stopping lane long before it, within the test deadline.
                        consumer.Options.Processing = new()
                        {
                            Ordering = PartitionedProcessingOrder.Key,
                            MaxConcurrentHandlersPerPartition = concurrency,
                            CommitPolicy = PartitionCommitPolicy.CommitCompletedPeriodically,
                            StopTimeout = TimeSpan.FromMinutes(1),
                        };
                    }

                    consumer.Failures(new()
                    {
                        RetryDelays = circuitClock is null || circuitRetry ? new[] { TimeSpan.Zero } : [],
                        Jitter = 0,
                        DeadLetterEndpoint = missingDeadLetter ? destination + ".missing" : null,
                        // Only missing-topic scenarios need a short failure-injection deadline.
                        CopyTimeout = missingDeadLetter ? TimeSpan.FromSeconds(1) : new FailureOptions().CopyTimeout,
                    });
                    consumer.Handler<KafkaReceiveHandler>();
                });

                if (healthySibling)
                {
                    kafka.Consume(destination, consumer =>
                    {
                        consumer.Options.Group = destination + ".sibling";
                        consumer.Handler<KafkaReceiveHandler>();
                    });
                }
            });
        });

        if (observe)
        {
            builder.Services.AddRelayerHarness();
        }

        return builder.Build();
    }
}

[Message("tests.kafka.receive")]
public sealed record KafkaReceiveMessage(int Number);

public sealed class KafkaReceiveControl
{
    public string? Correlation
    {
        get; set;
    }

    public string? TraceParent
    {
        get; set;
    }

    internal TaskCompletionSource Entered
    {
        get;
    } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal TaskCompletionSource Release
    {
        get;
    } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal Channel<int> Handled
    {
        get;
    } = Channel.CreateUnbounded<int>();
    internal int FirstAttempts;
    internal volatile bool CircuitFailure;
    internal int CircuitAttempts;
    internal KafkaConsumeFeature LastFeature;

    internal async Task<int> ReadHandledAsync(Task receiverCompletion, CancellationToken cancellationToken)
    {
        using var readCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var read = Handled.Reader.ReadAsync(readCancellation.Token).AsTask();

        try
        {
            await Task.WhenAny(read, receiverCompletion);

            if (receiverCompletion.IsCompleted)
            {
                await receiverCompletion;
                throw new InvalidOperationException("Kafka receiver stopped before handling the expected message.");
            }

            cancellationToken.ThrowIfCancellationRequested();
            return await read;
        }
        finally
        {
            readCancellation.Cancel();

            try
            {
                await read;
            }
            catch (Exception error) when (error is OperationCanceledException or ChannelClosedException)
            {
                // Observe the losing read without replacing the receiver's exception or cancellation.
            }
        }
    }
}

public sealed class KafkaReceiveHandler(KafkaReceiveControl control) : IHandler<KafkaReceiveMessage>
{
    public async ValueTask HandleAsync(KafkaReceiveMessage message, MessageContext context, CancellationToken cancellationToken)
    {
        control.LastFeature = context.Kafka();

        if (context.Kafka().ConsumeResult.TryGetHeader("correlation", out var correlation))
        {
            control.Correlation = correlation.GetValueAsString();
            control.TraceParent = context.Headers.TryGetValue("traceparent", out var parent) ? parent.ToString() : null;
        }

        if (message.Number == 1 && Interlocked.Increment(ref control.FirstAttempts) == 1)
        {
            control.Entered.SetResult();
            await control.Release.Task.WaitAsync(cancellationToken);
            throw new InvalidOperationException("retry me");
        }

        if (message.Number == 6)
        {
            throw new MessageEnvelopeException("permanent poison");
        }

        if (message.Number == 5)
        {
            Interlocked.Increment(ref control.CircuitAttempts);

            if (control.CircuitFailure)
            {
                throw new InvalidOperationException("dependency unavailable");
            }
        }

        if (message.Number == 2)
        {
            throw new InvalidOperationException("poison record");
        }

        control.Handled.Writer.TryWrite(message.Number);
    }
}

[JsonSerializable(typeof(KafkaReceiveMessage))]
internal partial class KafkaReceiveJson : JsonSerializerContext;
