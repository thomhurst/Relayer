using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using Relayer.Transports;

namespace Relayer.RabbitMQ.Streams.Tests;

public class LocatorCheckpointTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Locator_stores_delivered_offsets_after_reliable_consumer_close(bool superStream)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var broker = await RabbitMqStreamsTestBroker.Current.WaitAsync(deadline.Token);
        var name = TestContext.Current!.Isolation.GetIsolatedName("orders");
        const string Reference = "checkpoint-test";
        await using var provider = ConfigurationTests.Provider(options =>
        {
            options.Configuration = broker.Configuration();

            if (superStream)
            {
                options.SuperStreams.Add(new(name)
                {
                    Configuration = new PartitionsSuperStreamSpec(name, 2),
                });
            }
            else
            {
                options.Streams.Add(new(name)
                {
                    Configuration = new StreamSpec(name),
                });
            }
        });
        var topology = await provider.GetRequiredService<ITransport>().ApplyTopologyAsync(TopologyMode.Provision, deadline.Token);
        await Assert.That(topology.Differences.Count).IsEqualTo(0);

        var configuration = broker.Configuration();
        configuration.AddressResolver = new AddressResolver(configuration.Endpoints[0]);
        await using var system = await StreamSystem.Create(configuration);
        string[] streams = superStream ? await system.QueryPartition(name) : [name];
        await Assert.That(streams.Length).IsEqualTo(superStream ? 2 : 1);
        var deliveries = streams.ToDictionary(stream => stream,
            _ => new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously));
        var consumer = await Consumer.Create(new ConsumerConfig(system, name)
        {
            Reference = Reference,
            IsSuperStream = superStream,
            OffsetSpec = new OffsetTypeFirst(),
            MessageHandler = (stream, _, context, _) =>
            {
                deliveries[stream].TrySetResult(context.Offset);
                return Task.CompletedTask;
            },
        });

        try
        {
            foreach (var stream in streams)
            {
                var producer = await Producer.Create(new ProducerConfig(system, stream));

                try
                {
                    await producer.Send(new Message(new byte[] { 1 }));
                    await deliveries[stream].Task.WaitAsync(deadline.Token);
                }
                finally
                {
                    await producer.Close();
                }
            }
        }
        finally
        {
            await consumer.Close();
        }

        foreach (var (stream, delivery) in deliveries)
        {
            ulong offset = await delivery.Task;
            await Assert.That(await system.TryQueryOffset(Reference, stream)).IsNull();
            await system.StoreOffset(Reference, stream, offset);
            await Assert.That(await system.TryQueryOffset(Reference, stream)).IsEqualTo(offset);
        }
    }
}
