using System.Reflection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Relayer.RabbitMQ;
using Relayer.Transports;

namespace Relayer.Tests;

public sealed class RabbitMqStartupRollbackTests
{
    [Test]
    public async Task Failed_startup_logs_every_consumer_that_cannot_stop_and_keeps_the_startup_error()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var broker = await RabbitMqTopologyTests.Broker.StartAsync(token);
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        using var logs = new LogCapture();
        var failure = new InvalidOperationException("first cancel refused");
        var secondFailure = new InvalidOperationException("second cancel refused");
        await using var transport = new RabbitMqNativeTransport("rabbit-main", new()
        {
            ConnectionFactory = broker.Factory()
        }, [], tracing, logger: logs);
        // A real broker does not refuse a cancel, so these two consumers already run on channels that do.
        transport.Consumers.Add(await StartRefusingAsync(tracing, failure, token));
        transport.Consumers.Add(await StartRefusingAsync(tracing, secondFailure, token));
        transport.Consumers.Add(CreateConsumer("missing", tracing));

        var error = await Assert.That(async () => await transport.StartAsync(token)).Throws<OperationInterruptedException>();

        await Assert.That(error!.Message).Contains("missing");
        var entry = logs.Take("StartupRollbackFailed").Single();
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Message).Contains("rabbit-main");
        var errors = await Assert.That(entry.Exception).IsTypeOf<AggregateException>();
        await Assert.That(errors!.InnerExceptions).IsEquivalentTo(new Exception[] { failure, secondFailure });
    }

    private static async Task<RabbitMqConsumer> StartRefusingAsync(MessageTracing tracing, Exception refusal, CancellationToken token)
    {
        var channel = DispatchProxy.Create<IChannel, RabbitMqCircuitFailureTests.NativeChannel>();
        var controls = (RabbitMqCircuitFailureTests.NativeChannel)channel;
        controls.Held = nameof(IChannel.BasicCancelAsync);
        controls.Answer.SetException(refusal);
        var connection = DispatchProxy.Create<IConnection, RabbitMqCircuitFailureTests.NativeConnection>();
        ((RabbitMqCircuitFailureTests.NativeConnection)connection).Channel = channel;
        var consumer = CreateConsumer("orders", tracing);
        await consumer.StartAsync(connection, token);
        return consumer;
    }

    private static RabbitMqConsumer CreateConsumer(string source, MessageTracing tracing)
    {
        var options = new RabbitMqConsumerOptions();
        return new(new ConsumerDefinition<RabbitMqConsumerOptions>(source, options, [], 1, 1, TimeSpan.Zero), options,
            static (_, _) => new(Disposition.Complete), tracing);
    }
}
