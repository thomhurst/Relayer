using System.Buffers;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using BenchmarkDotNet.Attributes;
using Relayer.AzureServiceBus;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Measures endpoint resolution, preparation and return without broker latency or database I/O.</summary>
[MemoryDiagnoser]
public class ServiceBusPreparationBenchmarks
{
    private ServiceBusSendTransport _transport = null!;
    private OutgoingMessage[] _messages = null!;

    [Params(false, true)]
    public bool Outbox
    {
        get; set;
    }

    [GlobalSetup]
    public void Setup()
    {
        var client = new Client();
        var options = new ServiceBusTransportOptions { Client = client };
        options.Queues.Add(new CreateQueueOptions("orders"));
        _transport = new("bus", client, false, options, ["orders"], TopologyMode.None);
        _messages = new OutgoingMessage[32];

        for (var i = 0; i < _messages.Length; i++)
        {
            KeyValuePair<string, WireString>[] headers =
            [
                new("cloudEvents:id", new(System.Text.Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()))),
                new("cloudEvents:type", WireString.Encode("order;v=1")),
                new("cloudEvents:source", WireString.Encode("/orders")),
                new("cloudEvents:specversion", WireString.Encode("1.0")),
                new("content-type", new("application/json"))
            ];
            var buffer = new ArrayBufferWriter<byte>();

            if (Outbox)
            {
                DurableOutboxHeaderCodec.Write(buffer, headers);
                DurableOutboxHeaderCodec.Read(buffer.WrittenMemory, ref headers);
            }

            _messages[i] = new("orders", default, headers);
        }
    }

    [Benchmark]
    public ValueTask Single()
    {
        return _transport.SendAsync(_messages[0], default);
    }

    [Benchmark(OperationsPerInvoke = 32)]
    public ValueTask Batch()
    {
        return _transport.SendBatchAsync(_messages, default);
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await _transport.DisposeAsync();
    }

    private sealed class Client : ServiceBusClient
    {
        public override ServiceBusSender CreateSender(string queueOrTopicName)
        {
            return new Sender();
        }
    }

    private sealed class Sender : ServiceBusSender
    {
        public override Task SendMessageAsync(ServiceBusMessage message, CancellationToken cancellationToken = default)
        {
            return Task.CompletedTask;
        }

        public override ValueTask<ServiceBusMessageBatch> CreateMessageBatchAsync(CancellationToken cancellationToken = default)
        {
            return new(ServiceBusModelFactory.ServiceBusMessageBatch(65536, new List<ServiceBusMessage>(32),
                new()
                {
                    MaxSizeInBytes = 65536
                }, static _ => true));
        }

        public override Task SendMessagesAsync(ServiceBusMessageBatch messageBatch, CancellationToken cancellationToken = default)
        {
            return Task.CompletedTask;
        }

        public override ValueTask DisposeAsync()
        {
            return default;
        }
    }
}
