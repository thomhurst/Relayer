using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Relayer.InMemory;
using Relayer.Transports;

namespace Relayer.Nats.Tests;

public sealed class NatsShutdownTests
{
    [Test]
    public async Task Host_stop_with_expired_token_closes_send_only_nats()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("shutdown");
        var subject = TestContext.Current!.Isolation.GetIsolatedName("output");
        await using var native = new NatsConnection(broker.Options());
        var jetStream = new NatsJSContext(native);
        await jetStream.CreateStreamAsync(new(stream, [subject]), token);

        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(NatsShutdownJson.Default);
            relayer.Nats("nats", transport =>
            {
                transport.TopologyMode = TopologyMode.None;
                transport.Options.Configure(options => options.ConnectionOptions = broker.Options());
                transport.Send<Output>(subject);
            });
        });

        var host = builder.Build();
        await using var lifetime = (IAsyncDisposable)host;
        await host.StartAsync(token);
        await using var scope = host.Services.CreateAsyncScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await sender.SendAsync(new Output(42), cancellationToken: token);

        try
        {
            await host.StopAsync(new CancellationToken(true));
        }
        catch (OperationCanceledException)
        {
            // Cleanup must still happen when host stop reports cancellation.
        }

        await Assert.That(async () => await sender.SendAsync(new Output(43), cancellationToken: token))
            .Throws<InvalidOperationException>().WithMessageContaining("Start the NATS transport before sending.");
        await Assert.That((await jetStream.GetStreamAsync(stream, cancellationToken: token)).Info.State.Messages)
            .IsEqualTo(1L);
    }

    [Test]
    public async Task Concurrent_host_stop_keeps_send_only_nats_open_for_buffered_handler_sends()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("shutdown");
        var subject = TestContext.Current!.Isolation.GetIsolatedName("output");
        await using var native = new NatsConnection(broker.Options());
        var jetStream = new NatsJSContext(native);
        await jetStream.CreateStreamAsync(new(stream, [subject]), token);

        var gate = new StopGate();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.Configure<HostOptions>(options => options.ServicesStopConcurrently = true);
        builder.Services.AddSingleton(gate);
        // The host invokes the StopAsync methods in reverse order, so the gate releases after NATS enters StopAsync.
        builder.Services.AddSingleton<IHostedService>(gate);
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(NatsShutdownJson.Default);
            relayer.Nats("nats", transport =>
            {
                transport.TopologyMode = TopologyMode.None;
                transport.Options.Configure(options => options.ConnectionOptions = broker.Options());
                transport.Send<Output>(subject);
            });
            relayer.InMemory("input", transport =>
            {
                transport.Send<Input>("input");
                transport.Consume("input", consumer => consumer.Handler<Forward>());
            });
        });

        var host = builder.Build();
        await using var lifetime = (IAsyncDisposable)host;
        var transport = host.Services.GetRequiredKeyedService<NatsNativeTransport>("nats");
        await host.StartAsync(token);

        try
        {
            await host.Services.GetRequiredService<ISender>().SendAsync(new Input(42), cancellationToken: token);
            await gate.Buffered.Task.WaitAsync(token);
            await Assert.That((await jetStream.GetStreamAsync(stream, cancellationToken: token)).Info.State.Messages).IsEqualTo(0L);
        }
        finally
        {
            await host.StopAsync(token);
        }

        await Assert.That((await jetStream.GetStreamAsync(stream, cancellationToken: token)).Info.State.Messages).IsEqualTo(1L);
        await Assert.That(transport.Connection).IsNull();
    }

    [Test]
    public async Task Expired_stop_cancels_the_running_handler_and_allows_disposal()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("shutdown");
        var subject = TestContext.Current!.Isolation.GetIsolatedName("input");
        await using var provider = NatsConfigurationTests.Provider(options =>
        {
            options.ConnectionOptions = broker.Options();
            options.Streams.Add(new(stream)
            {
                Configuration = new(stream, [subject])
            });
            options.Consumers.Add(new(stream, "worker")
            {
                Configuration = new("worker")
                {
                    FilterSubject = subject
                }
            });
        });
        var adapter = (NatsNativeTransport)provider.GetRequiredService<ITransport>();
        await adapter.ApplyTopologyAsync(TopologyMode.Provision, token);
        var worker = adapter.CreateConsumer(stream, "worker", new()
        {
            MaxMsgs = 1,
            DrainOnCancel = true
        }, 1);
        var entered = new TaskCompletionSource<CancellationToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        worker.Receive = async (_, processing) =>
        {
            entered.TrySetResult(processing);
            await release.Task.WaitAsync(processing);
            return Disposition.Complete;
        };
        adapter.Consumers.Add(worker);

        try
        {
            await adapter.StartAsync(token);
            await using var native = new NatsConnection(broker.Options());
            (await new NatsJSContext(native).PublishAsync(subject, new byte[] { 0 }, NatsRawSerializer<byte[]>.Default, cancellationToken: token)).EnsureSuccess();
            var processing = await entered.Task.WaitAsync(token);

            using var stop = new CancellationTokenSource();
            var stopping = adapter.StopAsync(stop.Token);
            await Assert.That(processing.IsCancellationRequested).IsFalse();
            // Cancel runs the token callbacks on this thread, newest first, so the stop can end before older callbacks run.
            stop.Cancel();
            await Assert.That(async () => await stopping.WaitAsync(token)).Throws<OperationCanceledException>();
            await Assert.That(processing.IsCancellationRequested).IsTrue();
            // The stop already reported the cancelled work, so disposal must not report it again.
            await adapter.DisposeAsync();
        }
        finally
        {
            // Disposal drains the worker without a deadline, so a handler that was not cancelled must still end.
            release.TrySetResult();
        }
    }

    [Test]
    public async Task Failed_startup_logs_every_consumer_that_cannot_stop_and_keeps_the_startup_error()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var broker = await NatsSessionBroker.Current.WaitAsync(token);
        var stream = TestContext.Current!.Isolation.GetIsolatedName("rollback");
        await using var native = new NatsConnection(broker.Options());
        var jetStream = new NatsJSContext(native);
        await jetStream.CreateStreamAsync(new(stream, [TestContext.Current!.Isolation.GetIsolatedName("input")]), token);
        using var logs = new LogCapture();
        await using var provider = new ServiceCollection()
            .AddLogging(logging => logging.AddProvider(logs))
            .AddRelayer(relayer => relayer.Nats("events", transport => transport.Options.Configure(options =>
            {
                options.ConnectionOptions = broker.Options();

                foreach (var name in new[] { "first", "second", "missing" })
                {
                    options.Consumers.Add(new(stream, name));
                }
            }))).BuildServiceProvider();
        var adapter = provider.GetRequiredKeyedService<NatsNativeTransport>("events");

        foreach (var name in new[] { "first", "second" })
        {
            await jetStream.CreateConsumerAsync(stream, new(name), token);
            // The native client rejects two limits when the pull starts, so stopping the consumer reports that error.
            adapter.Consumers.Add(adapter.CreateConsumer(stream, name, new()
            {
                MaxMsgs = 1,
                MaxBytes = 1024,
                DrainOnCancel = true
            }, 1));
        }

        adapter.Consumers.Add(adapter.CreateConsumer(stream, "missing", new(), 1));

        await Assert.That(async () => await adapter.StartAsync(token)).Throws<NatsJSApiException>().WithMessageContaining("consumer not found");

        var entry = logs.Take("StartupRollbackFailed").Single();
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Message).Contains("events");
        var errors = await Assert.That(entry.Exception).IsTypeOf<AggregateException>();
        await Assert.That(errors!.InnerExceptions).IsEquivalentTo(
            adapter.Consumers.Take(2).Select(consumer => consumer.Completion.Exception!.InnerException!));
        await Assert.That(adapter.Connection).IsNull();
    }

    [Message("nats.shutdown.input")]
    public sealed record Input(int Value);

    [Message("nats.shutdown.output")]
    public sealed record Output(int Value);

    public sealed class Forward(ISender sender, StopGate gate) : IHandler<Input>
    {
        public async ValueTask HandleAsync(Input message, MessageContext context, CancellationToken cancellationToken)
        {
            await sender.SendAsync(new Output(message.Value), cancellationToken: cancellationToken);
            gate.Buffered.TrySetResult();
            await gate.Stopping.Task.WaitAsync(cancellationToken);
        }
    }

    public sealed class StopGate : IHostedService
    {
        internal TaskCompletionSource Buffered
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Stopping
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            Stopping.TrySetResult();
            return Task.CompletedTask;
        }
    }
}

[JsonSerializable(typeof(NatsShutdownTests.Input))]
[JsonSerializable(typeof(NatsShutdownTests.Output))]
internal partial class NatsShutdownJson : JsonSerializerContext;
