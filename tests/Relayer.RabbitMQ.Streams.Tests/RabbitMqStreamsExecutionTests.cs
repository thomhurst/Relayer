using System.Buffers;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.RabbitMQ.Streams.Tests;

public class RabbitMqStreamsExecutionTests
{
    [Test]
    [Arguments(0)]
    [Arguments(2)]
    public async Task Host_sends_handles_dead_letters_and_resumes_from_the_stored_offset(int partitions)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = deadline.Token;
        var broker = await RabbitMqStreamsTestBroker.Current.WaitAsync(token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("orders_" + partitions);
        var control = new ExecutionControl();

        await using (var host = CreateHost(broker, stream, partitions, control))
        {
            await host.Value.StartAsync(token);
            await SendAsync(host.Value, new(1), token);
            await Assert.That(await control.Handled.Reader.ReadAsync(token)).IsEqualTo(1);

            // The serializer rejects this body. The copy must keep the AMQP values that a text header cannot carry.
            var transport = host.Value.Services.GetRequiredService<ITransport>();
            await transport.SendAsync(new(stream, "poison"u8.ToArray(),
                new KeyValuePair<string, WireString>[] { new("cloudEvents:type", new("streams.execution;v=1")), new("application", new("text")) },
                options: new SendOptions().RabbitMQStreams(native =>
                {
                    native.Properties.Subject = "native-subject";
                    native.ApplicationProperties["attempt"] = 7;
                })), token);
            await SendAsync(host.Value, new(2), token);
            await Assert.That(await control.Handled.Reader.ReadAsync(token)).IsEqualTo(2);
            var copy = await ReadFirstAsync(broker, stream + ".dead-letter", token);
            await Assert.That(System.Text.Encoding.UTF8.GetString(copy.Data.Contents.ToArray())).IsEqualTo("poison");
            await Assert.That(copy.Properties.Subject).IsEqualTo("native-subject");
            await Assert.That(copy.ApplicationProperties["attempt"]).IsEqualTo(7);
            await Assert.That(copy.ApplicationProperties["application"]).IsEqualTo("text");
            await Assert.That(copy.ApplicationProperties.ContainsKey(FailureHeaders.History)).IsTrue();
            await host.Value.StopAsync(token);
        }

        await using var next = CreateHost(broker, stream, partitions, control);
        await next.Value.StartAsync(token);
        await SendAsync(next.Value, new(3), token);
        await Assert.That(await control.Handled.Reader.ReadAsync(token)).IsEqualTo(3);
        await next.Value.StopAsync(token);
        await Assert.That(control.Handled.Reader.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Host_fails_and_keeps_the_message_when_its_dead_letter_copy_is_not_confirmed()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = deadline.Token;
        var broker = await RabbitMqStreamsTestBroker.Current.WaitAsync(token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("orders");
        var control = new ExecutionControl();
        await using var host = CreateHost(broker, stream, 0, control, options =>
            options.ConfigureProducer = config => config with
            {
                TimeoutMessageAfter = TimeSpan.FromSeconds(1)
            });
        var stopping = new TaskCompletionSource();
        using var registration = host.Value.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping.Register(stopping.SetResult);
        await host.Value.StartAsync(token);
        await using var system = await StreamSystem.Create(broker.Configuration());
        await system.DeleteStream(stream + ".dead-letter");
        await SendAsync(host.Value, new(-1), token);
        await SendAsync(host.Value, new(2), token);
        await stopping.Task.WaitAsync(token);

        try
        {
            await host.Value.StopAsync(token);
        }
        catch (Exception error) when (error is RabbitMqStreamsPublishException or AlreadyClosedException)
        {
            // The native producer either times out or notices the deleted stream and closes.
            // From .NET 11, the host also rethrows the background failure from StopAsync.
        }

        await Assert.That(control.Handled.Reader.Count).IsEqualTo(0);
        await Assert.That(await system.TryQueryOffset("billing", stream)).IsNull();
    }

    [Test]
    public async Task Consumer_control_starts_and_stops_consumers_while_sends_continue()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = deadline.Token;
        var broker = await RabbitMqStreamsTestBroker.Current.WaitAsync(token);
        var control = new ExecutionControl();
        await using var host = CreateHost(broker, TestContext.Current!.Isolation.GetIsolatedName("orders"), 0, control, options => options.AutoStartConsumers = false);
        await host.Value.StartAsync(token);
        var consumers = host.Value.Services.GetRequiredKeyedService<IConsumerControl>("streams");
        await SendAsync(host.Value, new(1), token);
        await Assert.That(control.Handled.Reader.Count).IsEqualTo(0);
        await consumers.StartAsync(token);
        await Assert.That(await control.Handled.Reader.ReadAsync(token)).IsEqualTo(1);
        await consumers.StopAsync(token);
        await SendAsync(host.Value, new(2), token);
        await consumers.StartAsync(token);
        await Assert.That(await control.Handled.Reader.ReadAsync(token)).IsEqualTo(2);
        await host.Value.StopAsync(token);
    }

    [Test]
    public async Task Missing_stream_fails_host_start_with_the_fix()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var broker = await RabbitMqStreamsTestBroker.Current.WaitAsync(deadline.Token);
        await using var host = CreateHost(broker, TestContext.Current!.Isolation.GetIsolatedName("missing"), 0, new(), provision: false);
        var error = await Assert.That(async () => await host.Value.StartAsync(deadline.Token)).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains("TopologyMode.Provision");
    }

    [Test]
    [Arguments("", "-0")]
    [Arguments("-0", "")]
    public async Task Dead_letter_endpoint_that_shares_a_partition_with_the_source_fails_host_start(string source, string deadLetter)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var broker = await RabbitMqStreamsTestBroker.Current.WaitAsync(deadline.Token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("orders" + source);
        await using var host = CreateHost(broker, stream, 2, new(), source: stream + source, deadLetter: stream + deadLetter);
        var error = await Assert.That(async () => await host.Value.StartAsync(deadline.Token)).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains($"DeadLetterEndpoint '{stream + deadLetter}' shares partition '{stream}-0'");
    }

    [Test]
    public async Task Dead_letter_endpoint_can_be_another_partition_of_the_same_super_stream()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var broker = await RabbitMqStreamsTestBroker.Current.WaitAsync(deadline.Token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("orders");
        await using var host = CreateHost(broker, stream, 2, new(), source: stream + "-0", deadLetter: stream + "-1");
        await host.Value.StartAsync(deadline.Token);
        await host.Value.StopAsync(deadline.Token);
    }

    [Test]
    [Arguments("", "-0")]
    [Arguments("-0", "")]
    public async Task Consumers_that_share_a_partition_and_a_reference_fail_host_start(string source, string second)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var broker = await RabbitMqStreamsTestBroker.Current.WaitAsync(deadline.Token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("orders" + source);
        await using var host = CreateHost(broker, stream, 2, new(), source: stream + source, deadLetter: stream + ".dead-letter",
            secondSource: stream + second);
        var error = await Assert.That(async () => await host.Value.StartAsync(deadline.Token)).Throws<InvalidOperationException>();
        await Assert.That(error!.Message).Contains($"consumer '{stream + second}': Reference 'billing' is already used by consumer '{stream + source}' for partition '{stream}-0'");
    }

    [Test]
    [Arguments("", "-0", "audit")]
    [Arguments("-0", "-1", "billing")]
    public async Task Consumers_with_separate_offsets_start(string source, string second, string secondReference)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var broker = await RabbitMqStreamsTestBroker.Current.WaitAsync(deadline.Token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("orders" + source);
        await using var host = CreateHost(broker, stream, 2, new(), source: stream + source, deadLetter: stream + ".dead-letter",
            secondSource: stream + second, secondReference: secondReference);
        await host.Value.StartAsync(deadline.Token);
        await host.Value.StopAsync(deadline.Token);
    }

    [Test]
    [Arguments(0)]
    [Arguments(3)]
    public async Task Batch_confirms_every_message_in_order(int partitions)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(partitions, deadline.Token);
        var received = Channel.CreateUnbounded<int>();
        stream.Consume((delivery, _) =>
        {
            received.Writer.TryWrite(int.Parse(System.Text.Encoding.UTF8.GetString(delivery.Message.Data.Contents.ToArray())));
            return new(Disposition.Complete);
        });
        await stream.Transport.StartAsync(deadline.Token);
        // More than two publish windows, with one key so a super stream uses one partition.
        var batch = Enumerable.Range(0, 250).Select(i => new OutgoingMessage(stream.Name, System.Text.Encoding.UTF8.GetBytes(i.ToString()), orderingKey: new WireString("key"))).ToArray();
        await stream.Transport.SendBatchAsync(batch, deadline.Token);
        var order = new List<int>();

        while (order.Count < 250)
        {
            order.Add(await received.Reader.ReadAsync(deadline.Token));
        }

        await Assert.That(order).IsEquivalentTo(Enumerable.Range(0, 250).ToArray(), CollectionOrdering.Matching);
    }

    [Test]
    public async Task Concurrent_sends_keep_every_body_intact_across_buffer_reuse()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(0, deadline.Token);
        var received = Channel.CreateUnbounded<byte[]>();
        stream.Consume((delivery, _) =>
        {
            received.Writer.TryWrite(delivery.Message.Data.Contents.ToArray());
            return new(Disposition.Complete);
        });
        await stream.Transport.StartAsync(deadline.Token);
        // Sizes on both sides of the retained buffer limit, in rounds so confirmed operations are reused.
        int[] sizes = [1, 100, 4096, 5000, 60_000];

        for (var round = 0; round < 10; round++)
        {
            await Task.WhenAll(Enumerable.Range(0, 50).Select(async i =>
            {
                var body = new byte[sizes[i % sizes.Length]];
                Array.Fill(body, (byte)i);
                await stream.Transport.SendAsync(new(stream.Name, body), deadline.Token);
                // The adapter must not read the caller's buffer after the send completes.
                Array.Clear(body);
            }));
        }

        var counts = new int[50];

        for (var i = 0; i < 500; i++)
        {
            var body = await received.Reader.ReadAsync(deadline.Token);
            await Assert.That(body.Length).IsEqualTo(sizes[body[0] % sizes.Length]);
            await Assert.That(body.AsSpan().ContainsAnyExcept(body[0])).IsFalse();
            counts[body[0]]++;
        }

        await Assert.That(counts.All(count => count == 10)).IsTrue();
    }

    [Test]
    public async Task Unconfirmed_send_fails_and_later_sends_do_not_reuse_its_message()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(0, deadline.Token, configure: options =>
            options.ConfigureProducer = config => config with
            {
                TimeoutMessageAfter = TimeSpan.FromSeconds(1)
            });
        await stream.Transport.StartAsync(deadline.Token);
        await stream.SendAsync("0", deadline.Token);
        await using var system = await StreamSystem.Create(stream.Broker.Configuration());
        await system.DeleteStream(stream.Name);
        var error = await Assert.That(async () =>
        {
            while (true)
            {
                await stream.SendAsync("1", deadline.Token);
            }
        }).Throws<Exception>();
        await Assert.That(error is RabbitMqStreamsPublishException or AlreadyClosedException).IsTrue();
    }

    [Test]
    public async Task Cancelled_send_stops_waiting_and_leaves_the_transport_usable()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await using var stream = await TestStream.CreateAsync(0, deadline.Token);
        await stream.Transport.StartAsync(deadline.Token);

        for (var i = 0; i < 50; i++)
        {
            using var cancellation = new CancellationTokenSource();
            var send = stream.SendAsync("cancelled", cancellation.Token);
            cancellation.Cancel();

            try
            {
                await send;
            }
            catch (OperationCanceledException error)
            {
                await Assert.That(error.CancellationToken).IsEqualTo(cancellation.Token);
            }

            await stream.SendAsync("confirmed", deadline.Token);
        }
    }

    private static async Task SendAsync(IHost host, ExecutionMessage message, CancellationToken token)
    {
        using var scope = host.Services.CreateScope();
        await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(message, cancellationToken: token);
    }

    private static async Task<Message> ReadFirstAsync(TopologyTests.Broker broker, string stream, CancellationToken token)
    {
        await using var system = await StreamSystem.Create(broker.Configuration());
        var first = new TaskCompletionSource<Message>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = await Consumer.Create(new(system, stream)
        {
            OffsetSpec = new OffsetTypeFirst(),
            MessageHandler = (_, _, _, message) =>
            {
                first.TrySetResult(message);
                return Task.CompletedTask;
            },
        });

        try
        {
            return await first.Task.WaitAsync(token);
        }
        finally
        {
            await consumer.Close();
        }
    }

    private static OwnedHost CreateHost(TopologyTests.Broker broker, string stream, int partitions, ExecutionControl control,
        Action<RabbitMqStreamsOptions>? configure = null, bool provision = true, string? source = null, string? deadLetter = null,
        string? secondSource = null, string secondReference = "billing")
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(control);
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(ExecutionJson.Default);
            relayer.RabbitMQStreams("streams", transport =>
            {
                transport.TopologyMode = provision ? TopologyMode.Provision : TopologyMode.None;
                transport.Options.Configure(options =>
                {
                    options.Configuration = broker.Configuration();
                    options.Streams.Add(new(stream + ".dead-letter")
                    {
                        Configuration = new(stream + ".dead-letter")
                    });

                    if (partitions == 0)
                    {
                        options.Streams.Add(new(stream)
                        {
                            Configuration = new(stream)
                        });
                    }
                    else
                    {
                        options.SuperStreams.Add(new(stream)
                        {
                            Configuration = new PartitionsSuperStreamSpec(stream, partitions)
                        });
                    }

                    configure?.Invoke(options);
                });
                transport.Send<ExecutionMessage>(stream);
                Consume(source ?? stream, "billing");

                if (secondSource is not null)
                {
                    Consume(secondSource, secondReference);
                }

                void Consume(string name, string reference)
                {
                    transport.Consume(name, consumer =>
                    {
                        consumer.Options.Reference = reference;
                        consumer.Concurrency(name == stream ? Math.Max(1, partitions) : 1);

                        if (deadLetter is not null)
                        {
                            consumer.Failures(new FailureOptions
                            {
                                DeadLetterEndpoint = deadLetter
                            });
                        }

                        consumer.Handler<ExecutionHandler>();
                    });
                }
            });
        });
        return new(builder.Build());
    }

    private sealed class OwnedHost(IHost host) : IAsyncDisposable
    {
        internal IHost Value => host;

        public ValueTask DisposeAsync()
        {
            return ((IAsyncDisposable)host).DisposeAsync();
        }
    }
}

[Message("streams.execution", Version = 1)]
public sealed record ExecutionMessage(int Value);

[JsonSerializable(typeof(ExecutionMessage))]
internal sealed partial class ExecutionJson : JsonSerializerContext;

public sealed class ExecutionControl
{
    internal Channel<int> Handled
    {
        get;
    } = Channel.CreateUnbounded<int>();
}

public sealed class ExecutionHandler(ExecutionControl control) : IHandler<ExecutionMessage>
{
    public ValueTask HandleAsync(ExecutionMessage message, MessageContext context, CancellationToken cancellationToken)
    {
        if (message.Value < 0)
        {
            throw new InvalidOperationException("negative");
        }

        control.Handled.Writer.TryWrite(message.Value);
        return ValueTask.CompletedTask;
    }
}
