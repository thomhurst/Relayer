using System.Reflection;
using Dekaf;
using Dekaf.Producer;
using Dekaf.Serialization;
using Microsoft.Extensions.Options;
using Relayer.Transports;

namespace Relayer.Kafka.Tests;

public class KafkaMixedSendTests
{
    [Test]
    public async Task Cached_tracing_skips_empty_batches_after_checking_cancellation_and_disposal()
    {
        var producer = DispatchProxy.Create<IKafkaProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>, ControlledProducer>();
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await using var transport = new KafkaProducerTransport("test", producer, ["a"], tracing);
        var send = transport.GetSendTracing("a")!;
        var empty = ReadOnlyMemory<OutgoingMessage>.Empty;

        await send.SendBatchAsync(empty);
        await Assert.That(async () => await send.SendBatchAsync(empty, new CancellationToken(true))).Throws<OperationCanceledException>();

        await transport.DisposeAsync();
        await Assert.That(async () => await send.SendBatchAsync(empty)).Throws<ObjectDisposedException>();
    }

    [Test]
    public async Task Validates_before_admission_and_drains_every_send_after_failure()
    {
        var producer = DispatchProxy.Create<IKafkaProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>, ControlledProducer>();
        var probe = (ControlledProducer)producer;
        await using var transport = new KafkaProducerTransport("test", producer, ["a", "b"]);
        OutgoingMessage[] messages = [new("a", default), new("b", default), new("a", default)];
        await Assert.That(async () => await transport.SendBatchAsync(new[] { messages[0], new OutgoingMessage("unknown", default) }, default))
            .Throws<InvalidOperationException>();
        await Assert.That(probe.Topics).IsEmpty();

        var batch = transport.SendBatchAsync(messages, default).AsTask();
        await Assert.That(probe.Topics.SequenceEqual(["a", "b", "a"])).IsTrue();
        probe.Pending[0].SetException(new InvalidOperationException("first"));
        probe.Pending[1].SetException(new InvalidOperationException("second"));
        await Assert.That(batch.IsCompleted).IsFalse();
        probe.Pending[2].SetResult(default);
        await Assert.That(async () => await batch).Throws<InvalidOperationException>().WithMessageContaining("first");
    }

    [Test]
    public async Task Preparation_failure_stops_admission_and_waits_for_prior_sends()
    {
        var producer = DispatchProxy.Create<IKafkaProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>, ControlledProducer>();
        var probe = (ControlledProducer)producer;
        await using var transport = new KafkaProducerTransport("test", producer, ["a", "b"]);
        var invalid = new SendOptions().Kafka(static _ => throw new InvalidOperationException("callback"));
        OutgoingMessage[] messages = [new("a", default), new("b", default, options: invalid), new("a", default)];
        var batch = transport.SendBatchAsync(messages, default).AsTask();
        await Assert.That(batch.IsCompleted).IsFalse();
        probe.Pending.Single().SetResult(default);
        await Assert.That(async () => await batch).Throws<InvalidOperationException>().WithMessageContaining("callback");
        await Assert.That(probe.Topics.Single()).IsEqualTo("a");
    }

    internal class ControlledProducer : DispatchProxy
    {
        internal List<string> Topics
        {
            get;
        } = [];

        internal List<TaskCompletionSource<RecordMetadata>> Pending
        {
            get;
        } = [];

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod!.Name)
            {
                case "ForTopic":
                    return null;
                case "DisposeAsync":
                    return ValueTask.CompletedTask;
                case "ProduceAsync":
                    Topics.Add((string)args![0]!);
                    var completion = new TaskCompletionSource<RecordMetadata>();
                    Pending.Add(completion);
                    return new ValueTask<RecordMetadata>(completion.Task);
                default:
                    throw new NotSupportedException(targetMethod.Name);
            }
        }
    }
}
