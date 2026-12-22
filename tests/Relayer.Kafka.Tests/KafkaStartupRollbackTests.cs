using System.Reflection;
using Dekaf;
using Dekaf.Consumer;
using Dekaf.Producer;
using Dekaf.Serialization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.Tests;
using Relayer.Transports;

namespace Relayer.Kafka.Tests;

public class KafkaStartupRollbackTests
{
    [Test]
    public async Task Failed_startup_logs_every_consumer_that_cannot_stop_and_keeps_the_startup_error()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        using var logs = new LogCapture();
        using var logging = LoggerFactory.Create(builder => builder.AddProvider(logs));
        var failure = new InvalidOperationException("first consumer could not leave its group");
        var secondFailure = new InvalidOperationException("second consumer could not leave its group");
        var startupFailure = new InvalidOperationException("third consumer could not connect");
        await using var transport = CreateTransport(logging);
        transport.Consumers.Add(CreateConsumer(tracing, disposeError: failure));
        transport.Consumers.Add(CreateConsumer(tracing, disposeError: secondFailure));
        transport.Consumers.Add(CreateConsumer(tracing, initialize: _ => throw startupFailure));

        var error = await Assert.That(async () => await transport.StartConsumersAsync(timeout.Token)).Throws<InvalidOperationException>();

        await Assert.That(error).IsSameReferenceAs(startupFailure);
        var entry = logs.Take("StartupRollbackFailed").Single();
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Message).Contains("events");
        var errors = await Assert.That(entry.Exception).IsTypeOf<AggregateException>();
        await Assert.That(errors!.InnerExceptions).IsEquivalentTo(new Exception[] { failure, secondFailure });
    }

    [Test]
    public async Task Cancelled_startup_logs_nothing()
    {
        using var stop = new CancellationTokenSource();
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        using var logs = new LogCapture();
        using var logging = LoggerFactory.Create(builder => builder.AddProvider(logs));
        await using var transport = CreateTransport(logging);
        transport.Consumers.Add(CreateConsumer(tracing, initialize: token =>
        {
            stop.Cancel();
            token.ThrowIfCancellationRequested();
        }));
        transport.Consumers.Add(CreateConsumer(tracing));

        await Assert.That(async () => await transport.StartConsumersAsync(stop.Token)).Throws<OperationCanceledException>();

        await Assert.That(logs.Take("StartupRollbackFailed")).IsEmpty();
    }

    private static KafkaProducerTransport CreateTransport(ILoggerFactory logging)
    {
        var producer = DispatchProxy.Create<IKafkaProducer<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>, KafkaMixedSendTests.ControlledProducer>();
        return new("events", producer, [], loggerFactory: logging);
    }

    private static KafkaConsumer CreateConsumer(MessageTracing tracing, Action<CancellationToken>? initialize = null, Exception? disposeError = null)
    {
        var native = DispatchProxy.Create<IKafkaConsumer<byte[], byte[]>, NativeConsumer>();
        ((NativeConsumer)(object)native).Initialize = initialize;
        ((NativeConsumer)(object)native).DisposeError = disposeError;
        return new(() => native, tracing, "orders", "orders", KafkaProcessing.Defaults(1), 1)
        {
            Receive = static (_, _) => new(Disposition.Complete)
        };
    }

    // The receive loop disposes its native consumer when it ends, so a failed disposal always fails the stop.
    internal class NativeConsumer : DispatchProxy
    {
        private Exception? _disposeError;

        internal Action<CancellationToken>? Initialize
        {
            get; set;
        }

        internal Exception? DisposeError
        {
            set
            {
                _disposeError = value;
            }
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod!.Name)
            {
                case "InitializeAsync":
                    Initialize?.Invoke((CancellationToken)args![0]!);
                    return ValueTask.CompletedTask;
                case "DisposeAsync":
                    return Interlocked.Exchange(ref _disposeError, null) is { } error ? ValueTask.FromException(error) : ValueTask.CompletedTask;
                default:
                    throw new NotSupportedException(targetMethod.Name);
            }
        }
    }
}
