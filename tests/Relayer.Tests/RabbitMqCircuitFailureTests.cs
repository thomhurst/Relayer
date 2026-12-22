using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Relayer.Pipeline;
using Relayer.RabbitMQ;
using Relayer.Transports;

namespace Relayer.Tests;

// A broker that refuses an operation also closes the channel, and the consumer reports that close on its own.
// These channels refuse but stay open, so only the circuit control can report the failure.
public sealed class RabbitMqCircuitFailureTests
{
    [Test]
    [Arguments(nameof(IChannel.BasicCancelAsync))]
    [Arguments(nameof(IChannel.BasicConsumeAsync))]
    public async Task Refused_pause_or_resume_is_logged_and_fails_the_consumer(string refused)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        using var fixture = new Fixture();
        var consumer = fixture.Consumer;
        await fixture.StartAsync(token);
        await fixture.ReachAsync(refused, token);
        await Assert.That(consumer.Completion.IsCompleted).IsFalse();
        var error = Refusal();
        fixture.Channel.Answer.SetException(error);

        var failure = await Assert.That(async () => await consumer.Completion.WaitAsync(token)).Throws<InvalidOperationException>();
        await Assert.That(failure!.Message).Contains("could not pause or resume RabbitMQ consumer 'orders'");
        await Assert.That(failure.InnerException).IsSameReferenceAs(error);
        var health = await Assert.That(() => consumer.GetHealthState()).Throws<InvalidOperationException>();
        await Assert.That(health!.InnerException).IsSameReferenceAs(failure);
        var entry = await fixture.Logs.NextAsync("CircuitControlFailed", token);
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Exception).IsSameReferenceAs(error);
        await Assert.That(entry.Message).IsEqualTo("RabbitMQ circuit control failed for orders.");
        await consumer.StopAsync(token);
    }

    [Test]
    [Arguments(nameof(IChannel.BasicCancelAsync))]
    [Arguments(nameof(IChannel.BasicConsumeAsync))]
    public async Task Pause_or_resume_that_fails_while_the_consumer_stops_is_not_reported(string refused)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        using var fixture = new Fixture();
        var consumer = fixture.Consumer;
        await fixture.StartAsync(token);
        await fixture.ReachAsync(refused, token);

        var stop = consumer.StopAsync(token);
        await Assert.That(stop.IsCompleted).IsFalse();
        fixture.Channel.Answer.SetException(Refusal());
        await stop;

        await Assert.That(consumer.Completion.IsCompletedSuccessfully).IsTrue();
        await Assert.That(fixture.Logs.Take("CircuitControlFailed")).IsEmpty();
    }

    private static OperationInterruptedException Refusal()
    {
        return new(new ShutdownEventArgs(ShutdownInitiator.Peer, 403, "ACCESS_REFUSED"));
    }

    private sealed class Fixture : IDisposable
    {
        private readonly ConsumerCircuitTests.Clock _clock = new();
        private readonly IHost _host = RabbitMqReceiveTests.Host(new ConnectionFactory(), new RabbitMqReceiveControl());
        private readonly ConsumePipeline _pipeline;

        internal Fixture()
        {
            var services = _host.Services;
            _pipeline = new ConsumePipelineBuilder(services.GetRequiredService<IServiceScopeFactory>(),
                services.GetRequiredService<MessageTypeRegistry>(), services.GetMessageSerializer("rabbit"),
                static (_, _, _) => default)
                .Handler(services.GetRequiredService<HandlerRegistry>().Descriptors.Single())
                .Build();
            var telemetry = services.GetRequiredService<RelayerInstrumentation>().CreateEndpoint(new()
            {
                System = "rabbitmq",
                Destination = "orders"
            });
            var options = new RabbitMqConsumerOptions();
            Consumer = new(new ConsumerDefinition<RabbitMqConsumerOptions>("orders", options, [], 1, 1, TimeSpan.Zero), options,
                static (_, _) => new(Disposition.Complete), services.GetRequiredService<MessageTracing>(), _clock, logger: Logs)
            {
                TrackHealth = true
            };
            Consumer.ConfigureCircuit(new()
            {
                MinimumThroughput = 1
            }, _pipeline, telemetry);
        }

        internal RabbitMqConsumer Consumer
        {
            get;
        }

        internal LogCapture Logs
        {
            get;
        } = new();

        internal NativeChannel Channel
        {
            get;
        } = (NativeChannel)DispatchProxy.Create<IChannel, NativeChannel>();

        internal Task StartAsync(CancellationToken token)
        {
            var connection = DispatchProxy.Create<IConnection, NativeConnection>();
            ((NativeConnection)connection).Channel = (IChannel)(object)Channel;
            return Consumer.StartAsync(connection, token);
        }

        // Opens the circuit and ends its break, then waits until the consumer calls the operation.
        internal async Task ReachAsync(string operation, CancellationToken token)
        {
            Channel.Held = operation;
            _pipeline.CircuitChanged!(_pipeline.Circuit!.Complete(false, true));
            _clock.Recovery.Fire();
            await Channel.Reached.Task.WaitAsync(token);
        }

        public void Dispose()
        {
            _pipeline.Circuit!.Dispose();
            _host.Dispose();
            Logs.Dispose();
        }
    }

    // Public for DispatchProxy's generated type.
    public class NativeConnection : DispatchProxy
    {
        internal IChannel Channel
        {
            get; set;
        } = null!;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            return targetMethod switch
            {
                { Name: "get_IsOpen" } => true,
                { Name: nameof(IConnection.CreateChannelAsync) } => Task.FromResult(Channel),
                { IsSpecialName: true } when targetMethod.ReturnType == typeof(void) => null,
                _ => throw new NotSupportedException(targetMethod?.Name)
            };
        }
    }

    // Public for DispatchProxy's generated type. Confirms every operation except the held one, and never closes.
    public class NativeChannel : DispatchProxy
    {
        private IAsyncBasicConsumer? _consumer;

        internal string? Held
        {
            get; set;
        }

        internal TaskCompletionSource Reached
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Answer
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            return targetMethod switch
            {
                { Name: "get_IsOpen" } => true,
                { Name: nameof(IChannel.BasicQosAsync) or nameof(IChannel.CloseAsync) } => Task.CompletedTask,
                { Name: nameof(IChannel.BasicConsumeAsync) } => ConsumeAsync(args!.OfType<IAsyncBasicConsumer>().Single(), (string)args![2]!),
                { Name: nameof(IChannel.BasicCancelAsync) } => CancelAsync((string)args![0]!),
                { Name: nameof(IAsyncDisposable.DisposeAsync) } => default(ValueTask),
                { IsSpecialName: true } when targetMethod.ReturnType == typeof(void) => null,
                _ => throw new NotSupportedException(targetMethod?.Name)
            };
        }

        private async Task<string> ConsumeAsync(IAsyncBasicConsumer consumer, string tag)
        {
            await AnswerAsync(nameof(IChannel.BasicConsumeAsync));
            _consumer = consumer;
            await consumer.HandleBasicConsumeOkAsync(tag);
            return tag;
        }

        private async Task CancelAsync(string tag)
        {
            await AnswerAsync(nameof(IChannel.BasicCancelAsync));
            await _consumer!.HandleBasicCancelOkAsync(tag);
        }

        private Task AnswerAsync(string operation)
        {
            if (Held != operation)
            {
                return Task.CompletedTask;
            }

            Reached.TrySetResult();
            return Answer.Task;
        }
    }
}
