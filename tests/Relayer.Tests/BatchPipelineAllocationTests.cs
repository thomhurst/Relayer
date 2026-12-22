using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;
using static Relayer.Tests.BatchPipelineTests;

namespace Relayer.Tests;

// Thread-local allocation assertions for batch dispatch, kept apart from BatchPipelineTests so that
// mutation runs can exclude them (https://github.com/StuDevLabs/mutato/issues/939).
public class BatchPipelineAllocationTests
{
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    public async Task Warmed_batches_add_no_allocations_beyond_identical_fresh_DI_scope_and_sender(bool bufferedSends, bool metrics)
    {
        const int Iterations = 1_000;
        await using var provider = Provider(size: 10);
        provider.GetRequiredService<AllocationHandler>().BufferedSends = bufferedSends;
        using var batchCancellation = new CancellationTokenSource();
        var deliveries = Enumerable.Range(0, 10).Select(_ => new CancellationTokenSource()).ToArray();
        var scopes = provider.GetRequiredService<IServiceScopeFactory>();
        using var instrumentation = new RelayerInstrumentation();
        using var listener = new MeterListener();
        long durations = 0;
        listener.SetMeasurementEventCallback<long>(static (_, _, _, _) =>
        {
        });
        listener.SetMeasurementEventCallback<double>((_, _, _, _) => durations++);

        if (metrics)
        {
            listener.EnableMeasurementEvents(instrumentation.Consumed);
            listener.EnableMeasurementEvents(instrumentation.ProcessDuration);
        }

        var consumer = new ConsumePipelineBuilder(scopes, provider.GetRequiredService<MessageTypeRegistry>(),
            provider.GetRequiredService<IMessageSerializer>(), static (_, error, _) => ValueTask.FromException(error))
            .Telemetry(instrumentation.CreateEndpoint(new()
            {
                System = "test",
                Destination = "source"
            }))
            .BuildBatch(provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<Payload, AllocationHandler>(), Definition(provider));
        var message = new ConsumeMessage { MessageId = "allocation", MessageType = new("batch.payload", 1), Body = new(new byte[] { 1 }) };
        var contexts = new DefaultMessageContext[10];

        for (var iteration = 0; iteration < Iterations; iteration++)
        {
            for (var i = 0; i < contexts.Length; i++)
            {
                contexts[i] = consumer.RentContext(message, deliveries[i].Token);
            }

            await consumer.ProcessBatchAsync(contexts, batchCancellation.Token);

            for (var i = 0; i < contexts.Length; i++)
            {
                contexts[i].Dispose();
            }

            using var scope = scopes.CreateScope();
            _ = scope.ServiceProvider.GetRequiredService<ScopedBaseline>();
        }
        // Preserve native finite deadlines and parallel execution; warm their shared
        // runtime lock state separately from the native-DI versus pipeline comparison.
        if (bufferedSends)
        {
            TimerQueueWarmup.WarmContention();
        }

        (int Batch, long Native, long Pipeline)? firstMismatch = null;
        long nativeTotal = 0;
        long pipelineTotal = 0;

        for (var iteration = 0; iteration < Iterations; iteration++)
        {
            var start = GC.GetAllocatedBytesForCurrentThread();

            using (var scope = scopes.CreateScope())
            {
                _ = scope.ServiceProvider.GetRequiredService<ScopedBaseline>();
            }

            var native = GC.GetAllocatedBytesForCurrentThread() - start;
            start = GC.GetAllocatedBytesForCurrentThread();

            for (var i = 0; i < contexts.Length; i++)
            {
                contexts[i] = consumer.RentContext(message, deliveries[i].Token);
            }

            var pending = consumer.ProcessBatchAsync(contexts, batchCancellation.Token);
            var completedSynchronously = pending.IsCompleted;
            await pending;

            for (var i = 0; i < contexts.Length; i++)
            {
                contexts[i].Dispose();
            }

            if (!completedSynchronously)
            {
                throw new InvalidOperationException("Expected synchronous completion for the thread-local allocation comparison.");
            }

            var pipeline = GC.GetAllocatedBytesForCurrentThread() - start;
            nativeTotal += native;
            pipelineTotal += pipeline;

            if (native != pipeline && firstMismatch is null)
            {
                firstMismatch = (iteration + 1, native, pipeline);
            }
        }

        foreach (var delivery in deliveries)
        {
            delivery.Dispose();
        }

        await Assert.That(durations).IsEqualTo(metrics ? Iterations * 2 : 0);

        if (firstMismatch is { } mismatch)
        {
            Console.WriteLine($"Batch {mismatch.Batch}: native DI {mismatch.Native} B, pipeline {mismatch.Pipeline} B. " +
                $"Totals: native DI {nativeTotal} B, pipeline {pipelineTotal} B.");
            await Assert.That(mismatch.Pipeline).IsEqualTo(mismatch.Native);
        }
    }
}
