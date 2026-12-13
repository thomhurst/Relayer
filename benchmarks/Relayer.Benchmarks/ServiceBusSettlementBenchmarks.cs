using Azure.Messaging.ServiceBus;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.Options;
using Relayer.AzureServiceBus;
using Relayer.Transports;

namespace Relayer.Benchmarks;

[MemoryDiagnoser]
public class ServiceBusSettlementBenchmarks
{
    private readonly MessageTracing _tracing = new(Options.Create(new TracingOptions()), []);
    private readonly Receiver _receiver = new();
    private ProcessMessageEventArgs _args = null!;
    private ServiceBusSettlement _settlement = null!;

    [GlobalSetup]
    public void Setup()
    {
        _args = new(ServiceBusModelFactory.ServiceBusReceivedMessage(), _receiver, "benchmark", default);
        _settlement = new(_tracing, new()
        {
            System = "servicebus",
            Destination = "orders"
        });
    }

    [Benchmark]
    public ValueTask Complete()
    {
        return _settlement.SettleAsync(_args, Disposition.Complete, default);
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        _tracing.Dispose();
        await _receiver.DisposeAsync();
    }

    private sealed class Receiver : ServiceBusReceiver
    {
        public override ValueTask DisposeAsync()
        {
            return default;
        }

        public override Task CompleteMessageAsync(ServiceBusReceivedMessage message, CancellationToken cancellationToken = default)
        {
            return Task.CompletedTask;
        }
    }
}
