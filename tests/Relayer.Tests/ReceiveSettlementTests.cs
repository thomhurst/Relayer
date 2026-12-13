using System.Diagnostics;
using System.Reflection;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using Relayer.AzureServiceBus;
using Relayer.RabbitMQ;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Tests;

public sealed class ReceiveSettlementTests
{
    [Test]
    [Arguments(false, "sync")]
    [Arguments(false, "async")]
    [Arguments(false, "fault")]
    [Arguments(false, "cancel")]
    [Arguments(true, "sync")]
    [Arguments(true, "async")]
    [Arguments(true, "fault")]
    [Arguments(true, "cancel")]
    public async Task Settlement_tracks_native_completion(bool traced, string outcome)
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var stopped = new System.Collections.Concurrent.ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => traced && ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = stopped.Enqueue
        };
        ActivitySource.AddActivityListener(listener);

        // TUnit listens globally. Detach only this test's source to exercise native task forwarding.
        if (!traced)
        {
            tracing.Source.Dispose();
        }

        using var parent = new Activity("parent").Start();
        using var cancellation = new CancellationTokenSource();
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var channel = DispatchProxy.Create<IChannel, Channel>();
        var native = new NativeMessage<RabbitMqDelivery>(new(channel, new("tag", 1, false, "", "key", new BasicProperties(), default, default)));
        var context = new TestMessageContext(default, cancellationToken: cancellation.Token);
        context.Features.Set(native);
        var rabbit = new RabbitMqSettlement(tracing, new()
        {
            System = "rabbitmq",
            Destination = "orders"
        });
        var bus = new ServiceBusSettlement(tracing, new()
        {
            System = "servicebus",
            Destination = "orders"
        });
        await using var receiver = new ServiceBusReceiveTests.NativeReceiver();
        var args = new Callback(receiver, completion.Task);

        if (outcome == "sync")
        {
            completion.SetResult();
        }

        if (!traced)
        {
            ((Channel)channel).Completion = Task.CompletedTask;
            var nack = rabbit.SettleAsync(native.Message, Disposition.Redeliver(TimeSpan.Zero), cancellation.Token);
            await Assert.That(nack.Equals(new ValueTask(Task.CompletedTask))).IsTrue();
            await nack;
        }

        ((Channel)channel).Completion = completion.Task;
        var ack = rabbit.SettleAsync(context);
        var complete = bus.SettleAsync(args, Disposition.Complete, cancellation.Token);

        if (!traced)
        {
            await Assert.That(complete.Equals(new ValueTask(completion.Task))).IsTrue();
        }

        await Assert.That(Activity.Current).IsSameReferenceAs(parent);

        if (outcome != "sync")
        {
            await Assert.That(native.Disposition.Kind).IsEqualTo(DispositionKind.Complete);
            await Assert.That(stopped.Count).IsEqualTo(0);
            await Assert.That(ack.IsCompleted).IsFalse();
            await Assert.That(complete.IsCompleted).IsFalse();
        }

        if (outcome == "fault")
        {
            completion.SetException(new InvalidOperationException("failed"));
            await Assert.That(async () => await ack).Throws<InvalidOperationException>();
            await Assert.That(async () => await complete).Throws<InvalidOperationException>();
        }
        else if (outcome == "cancel")
        {
            await cancellation.CancelAsync();
            completion.SetCanceled(cancellation.Token);
            await Assert.That(async () => await ack).Throws<OperationCanceledException>();
            await Assert.That(async () => await complete).Throws<OperationCanceledException>();
        }
        else
        {
            completion.TrySetResult();
            await ack;
            await complete;
        }

        await Assert.That(native.Disposition.Kind).IsEqualTo(outcome is "sync" or "async" ? DispositionKind.SettledByHandler : DispositionKind.Complete);
        await Assert.That(stopped.Count).IsEqualTo(traced ? 2 : 0);

        if (traced && outcome == "fault")
        {
            await Assert.That(stopped.All(activity => activity.Status == ActivityStatusCode.Error)).IsTrue();
        }
    }

    public class Channel : DispatchProxy
    {
        internal Task Completion
        {
            get; set;
        } = null!;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            return targetMethod?.Name switch
            {
                nameof(IChannel.BasicAckAsync) => new ValueTask(Completion),
                nameof(IChannel.BasicNackAsync) when args?[2] is true => new ValueTask(Completion),
                _ => throw new NotSupportedException()
            };
        }
    }

    private sealed class Callback(ServiceBusReceiver receiver, Task completion)
        : ProcessMessageEventArgs(ServiceBusModelFactory.ServiceBusReceivedMessage(), receiver, "test", default)
    {
        public override Task CompleteMessageAsync(ServiceBusReceivedMessage message, CancellationToken cancellationToken = default)
        {
            return completion;
        }
    }
}
