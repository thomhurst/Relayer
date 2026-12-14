using System.Buffers;
using Microsoft.Extensions.Options;
using Relayer.InMemory;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Conformance.Tests;

public class InMemoryConformanceTests
{
    [Test]
    [Arguments(TransportConformanceCase.SendReceiveSettle)]
    [Arguments(TransportConformanceCase.Retry)]
    [Arguments(TransportConformanceCase.DeadLetter)]
    [Arguments(TransportConformanceCase.Delay)]
    [Arguments(TransportConformanceCase.RedeliveryDelay)]
    [Arguments(TransportConformanceCase.OrderingByKey)]
    [Arguments(TransportConformanceCase.TracePropagation)]
    [Arguments(TransportConformanceCase.CreationContextCopies)]
    [Arguments(TransportConformanceCase.Reconnect)]
    [Arguments(TransportConformanceCase.CleanShutdown)]
    public async Task Queue_passes(TransportConformanceCase scenario)
    {
        var result = await Suite(log: false).RunAsync(scenario);
        await Assert.That(result.Skipped).IsFalse();
    }

    [Test]
    [Arguments(TransportConformanceCase.SendReceiveSettle)]
    [Arguments(TransportConformanceCase.Retry)]
    [Arguments(TransportConformanceCase.DeadLetter)]
    [Arguments(TransportConformanceCase.Delay)]
    [Arguments(TransportConformanceCase.RedeliveryDelay)]
    [Arguments(TransportConformanceCase.OrderingByKey)]
    [Arguments(TransportConformanceCase.TracePropagation)]
    [Arguments(TransportConformanceCase.CreationContextCopies)]
    [Arguments(TransportConformanceCase.Reconnect)]
    [Arguments(TransportConformanceCase.CleanShutdown)]
    public async Task Log_passes(TransportConformanceCase scenario)
    {
        var result = await Suite(log: true).RunAsync(scenario);
        await Assert.That(result.Skipped).IsFalse();
    }

    [Test]
    public async Task Fixture_captures_adapter_failures_after_disposal()
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var fixture = new InMemoryFixture(tracing, capabilities: new()
        {
            MaxMessageBytes = 1,
        });

        await using (fixture)
        {
            var message = new OutgoingMessage(fixture.Destination, new byte[] { 1, 2 });
            await Assert.That(async () => await fixture.Transport.SendAsync(message, CancellationToken.None))
                .Throws<InvalidOperationException>();
        }

        var error = await Assert.That(fixture.Logs.AssertClean).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains("Relayer.InMemory.InMemoryTransport [Error] Message send failed.");
    }

    [Test]
    public async Task Cancelled_dead_letter_read_reports_phase_and_cleans_up_before_late_fault()
    {
        using var cancellation = new CancellationTokenSource();
        var readStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pendingRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        InMemoryFixture? fixture = null;
        var suite = new TransportConformanceSuite<InMemoryDelivery, InMemoryMessageBinding>((tracing, _) =>
        {
            fixture = new InMemoryFixture(tracing)
            {
                AfterDeadLetterRead = () =>
                {
                    readStarted.SetResult();
                    return pendingRead.Task;
                },
            };
            return new(fixture);
        });
        var run = suite.RunAsync(TransportConformanceCase.DeadLetter, cancellation.Token);
        var watchdog = TimeSpan.FromSeconds(5);

        try
        {
            await readStarted.Task.WaitAsync(watchdog);
            cancellation.Cancel();
            var error = await Assert.That(async () =>
            {
                await run.WaitAsync(watchdog);
            }).Throws<InvalidOperationException>();
            await Assert.That(error!.Message).Contains("dead-letter receive");
            await Assert.That(error.InnerException is OperationCanceledException).IsTrue();
            await Assert.That(fixture!.StoppedBeforeDisposal).IsTrue();
            await Assert.That(fixture.Disposed).IsTrue();
            await Assert.That(pendingRead.Task.IsCompleted).IsFalse();

            pendingRead.SetException(new InvalidOperationException("Dead-letter read failed after fixture disposal."));
        }
        finally
        {
            pendingRead.TrySetResult();

            try
            {
                await run.WaitAsync(watchdog);
            }
            catch (InvalidOperationException)
            {
            }
        }
    }

    [Test]
    public async Task Ordering_allows_native_backpressure_with_one_unsettled_message()
    {
        var suite = new TransportConformanceSuite<InMemoryDelivery, InMemoryMessageBinding>((tracing, _) =>
            new ValueTask<ITransportConformanceFixture<InMemoryDelivery>>(new InMemoryFixture(tracing, capacity: 1)),
            TimeSpan.FromSeconds(5));
        await Assert.That((await suite.RunAsync(TransportConformanceCase.OrderingByKey)).Skipped).IsFalse();
    }

    [Test]
    [Arguments(TransportConformanceCase.Retry)]
    [Arguments(TransportConformanceCase.DeadLetter)]
    [Arguments(TransportConformanceCase.Delay)]
    [Arguments(TransportConformanceCase.RedeliveryDelay)]
    [Arguments(TransportConformanceCase.OrderingByKey)]
    public async Task Unsupported_native_capabilities_report_explicit_skips(TransportConformanceCase scenario)
    {
        var suite = new TransportConformanceSuite<InMemoryDelivery, InMemoryMessageBinding>((tracing, _) =>
            new ValueTask<ITransportConformanceFixture<InMemoryDelivery>>(new InMemoryFixture(tracing, capabilities: new())));
        var result = await suite.RunAsync(scenario);
        await Assert.That(result.Skipped).IsTrue();
        await Assert.That(result.SkipReason).IsNotNull();
    }

    [Test]
    public async Task Immediate_only_redelivery_skips_delay_but_bounded_delivery_delay_runs()
    {
        var suite = new TransportConformanceSuite<InMemoryDelivery, InMemoryMessageBinding>((tracing, _) =>
            new ValueTask<ITransportConformanceFixture<InMemoryDelivery>>(new InMemoryFixture(tracing,
                capabilities: new()
                {
                    MaxRedeliveryDelay = TimeSpan.Zero,
                    MaxDeliveryDelay = TimeSpan.FromMilliseconds(100)
                })));
        await Assert.That((await suite.RunAsync(TransportConformanceCase.Retry)).Skipped).IsFalse();
        await Assert.That((await suite.RunAsync(TransportConformanceCase.RedeliveryDelay)).Skipped).IsTrue();
        await Assert.That((await suite.RunAsync(TransportConformanceCase.Delay)).Skipped).IsFalse();
    }

    [Test]
    public async Task Missing_native_send_tracing_fails_instead_of_skipping()
    {
        var suite = new TransportConformanceSuite<InMemoryDelivery, InMemoryMessageBinding>((_, _) =>
            new ValueTask<ITransportConformanceFixture<InMemoryDelivery>>(new InMemoryFixture(null)));
        await Assert.That(async () => await suite.RunAsync(TransportConformanceCase.TracePropagation))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Overwritten_creation_context_fails_instead_of_skipping()
    {
        var suite = new TransportConformanceSuite<InMemoryDelivery, BrokenCreationBinding>((tracing, _) =>
            new ValueTask<ITransportConformanceFixture<InMemoryDelivery>>(new InMemoryFixture(tracing)));
        await Assert.That(async () => await suite.RunAsync(TransportConformanceCase.CreationContextCopies))
            .Throws<InvalidOperationException>();
    }

    private static TransportConformanceSuite<InMemoryDelivery, InMemoryMessageBinding> Suite(bool log)
    {
        return new((tracing, _) => new ValueTask<ITransportConformanceFixture<InMemoryDelivery>>(new InMemoryFixture(tracing, log)));
    }

    private readonly struct BrokenCreationBinding : IMessageBinding<InMemoryDelivery>
    {
        public static ReadOnlySequence<byte> GetBody(InMemoryDelivery message)
        {
            return InMemoryMessageBinding.GetBody(message);
        }

        public static int? GetDeliveryCount(InMemoryDelivery message)
        {
            return message.Attempt;
        }

        public static bool TryGetHeader(InMemoryDelivery message, string name, out WireString value)
        {
            if (name == "traceparent")
            {
                value = new WireString("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01");
                return true;
            }

            return InMemoryMessageBinding.TryGetHeader(message, name, out value);
        }
    }
}
