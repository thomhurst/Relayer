using System.Globalization;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Nats;

internal sealed partial class NatsConsumerWorker(string stream, string name, NatsJSConsumeOpts settings, int concurrency,
    MessageTracing tracing, ILogger<NatsConsumerWorker>? logger = null, string? deadLetterSubject = null, string? clientId = null,
    NatsServerEndpoint server = default)
{
    private readonly MessageOperationTracing _ack = new(tracing, new()
    {
        System = "nats",
        Destination = stream,
        Subscription = name,
        ClientId = clientId,
        ServerAddress = server.Address,
        ServerPort = server.Port
    }, MessagingOperation.Settle, "ack");
    private CancellationTokenSource? _pull;
    private CancellationTokenSource? _processing;

    internal Func<NatsDelivery, CancellationToken, ValueTask<Disposition>> Receive
    {
        get; set;
    } = null!;

    internal Task Completion
    {
        get; private set;
    } = Task.CompletedTask;

    internal async Task StartAsync(NatsJSContext context, CancellationToken token)
    {
        if (_pull is not null)
        {
            throw new InvalidOperationException("JetStream consumer is already running.");
        }

        var consumer = await context.GetConsumerAsync(stream, name, token).ConfigureAwait(false);
        Validate(consumer.Info.Config, stream, name);

        if (deadLetterSubject is not null)
        {
            await ValidateDeadLetterStreamAsync(context, consumer.Info.Config, deadLetterSubject, token).ConfigureAwait(false);
        }

        _pull = new();
        _processing = new();
        var tasks = new Task[concurrency];

        if (ExecutionContext.IsFlowSuppressed())
        {
            for (var i = 0; i < tasks.Length; i++)
            {
                tasks[i] = RunAsync(consumer, _pull.Token, _processing.Token);
            }
        }
        else
        {
            using (ExecutionContext.SuppressFlow())
            {
                for (var i = 0; i < tasks.Length; i++)
                {
                    tasks[i] = RunAsync(consumer, _pull.Token, _processing.Token);
                }
            }
        }

        Completion = Task.WhenAll(tasks);
    }

    internal static void Validate(ConsumerConfig config, string stream, string name)
    {
        if (config.AckPolicy != ConsumerConfigAckPolicy.Explicit || config.DeliverSubject is not null ||
            config.DurableName != name || config.HeadersOnly || config.MaxDeliver > 0)
        {
            throw new InvalidOperationException($"NATS consumer '{stream}/{name}': use a durable pull consumer with AckPolicy.Explicit, full payloads and unlimited MaxDeliver. Finite MaxDeliver can strand poison messages before the durable dead-letter copy succeeds.");
        }
    }

    private async ValueTask ValidateDeadLetterStreamAsync(NatsJSContext context, ConsumerConfig config, string subject, CancellationToken token)
    {
        await foreach (var destinationStream in context.ListStreamNamesAsync(subject, token).ConfigureAwait(false))
        {
            if (destinationStream != stream)
            {
                continue;
            }

            var nativeStream = await context.GetStreamAsync(stream, cancellationToken: token).ConfigureAwait(false);
            var storedSubject = GetStoredDeadLetterSubject(subject, nativeStream.Info.Config.SubjectTransform);

            if (MatchesConsumerFilter(config, storedSubject))
            {
                var rewrite = storedSubject == subject ? "" : $" after the JetStream stream subject transform rewrites it to '{storedSubject}'";
                throw new InvalidOperationException($"NATS consumer '{stream}/{name}' can receive its dead-letter subject '{subject}'{rewrite}. Narrow the JetStream consumer filter or choose a different DeadLetterEndpoint.");
            }

            break;
        }

        token.ThrowIfCancellationRequested();
    }

    private string GetStoredDeadLetterSubject(string subject, SubjectTransform? transform)
    {
        if (transform?.Dest is not { Length: > 0 } destination ||
            (transform.Src is { Length: > 0 } source && !MatchesSubjectFilter(subject, source)))
        {
            return subject;
        }

        // Leave wildcard substitution and mapping functions to JetStream.
        if (destination.Split('.').Any(static token =>
                token == ">" ||
                (token.StartsWith("{{", StringComparison.Ordinal) && token.EndsWith("}}", StringComparison.Ordinal)) ||
                (token.StartsWith('$') && long.TryParse(token.AsSpan(1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out _))))
        {
            throw new InvalidOperationException($"NATS consumer '{stream}/{name}' cannot validate its dead-letter subject '{subject}' through the JetStream stream subject transform to '{destination}'. Choose a DeadLetterEndpoint outside this transform, or configure a literal destination.");
        }

        return destination;
    }

    private static bool MatchesConsumerFilter(ConsumerConfig config, string subject)
    {
        if (config.FilterSubject is { Length: > 0 } filter)
        {
            return MatchesSubjectFilter(subject, filter);
        }

        return config.FilterSubjects is not { Count: > 0 } filters || filters.Any(pattern => MatchesSubjectFilter(subject, pattern));
    }

    private static bool MatchesSubjectFilter(string subject, string filter)
    {
        var subjectTokens = subject.Split('.');
        var filterTokens = filter.Split('.');

        for (var i = 0; i < filterTokens.Length; i++)
        {
            if (i == subjectTokens.Length)
            {
                return false;
            }

            var filterToken = filterTokens[i];

            if (filterToken == ">")
            {
                return true;
            }

            if (filterToken != "*" && filterToken != subjectTokens[i])
            {
                return false;
            }
        }

        return filterTokens.Length == subjectTokens.Length;
    }

    private async Task RunAsync(INatsJSConsumer consumer, CancellationToken pull, CancellationToken processing)
    {
        try
        {
            await foreach (var message in consumer.ConsumeAsync(NatsRawSerializer<ReadOnlyMemory<byte>>.Default, settings, pull).ConfigureAwait(false))
            {
                message.EnsureSuccess();
                var delivery = new NatsDelivery(message, consumer);

                try
                {
                    var disposition = await Receive(delivery, processing).ConfigureAwait(false);

                    if (disposition.Kind != DispositionKind.SettledByHandler)
                    {
                        await SettleAsync(delivery, disposition, processing).ConfigureAwait(false);
                    }
                }
                catch (Exception error) when (!processing.IsCancellationRequested)
                {
                    // Durable failure handling did not complete. Leave this delivery unacked;
                    // native AckWait owns redelivery while healthy workers keep consuming.
                    if (logger is not null)
                    {
                        ProcessingFailed(logger, error, stream, name);
                    }
                }
            }
        }
        catch
        {
            // A failed native enumerator must stop its siblings so the hosted completion can fail.
            await _processing!.CancelAsync().ConfigureAwait(false);
            await _pull!.CancelAsync().ConfigureAwait(false);
            throw;
        }
    }

    internal ValueTask SettleContextAsync(MessageContext context)
    {
        var feature = context.Features.GetRequired<NativeMessage<NatsDelivery>>();
        return SettleAsync(feature.Message, feature.Disposition, context.CancellationToken, context, feature);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask SettleAsync(NatsDelivery delivery, Disposition disposition, CancellationToken token,
        MessageContext? context = null, NativeMessage<NatsDelivery>? feature = null)
    {
        if (disposition.Kind == DispositionKind.SettledByHandler)
        {
            return;
        }

        if (disposition.Kind != DispositionKind.Complete)
        {
            throw new NotSupportedException("NATS settlement uses confirmed ACK after durable work. NAK cannot update failure headers; use in-process retries and a DeadLetterEndpoint, or native message APIs explicitly.");
        }

        using var activity = _ack.Start();

        try
        {
            await delivery.Message.AckAsync(new()
            {
                DoubleAck = true
            }, token).ConfigureAwait(false);
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            // Work is durable. An uncertain ACK must not stop healthy sibling consumers or
            // be retried by a parallel recovery loop: native AckWait owns redelivery.
            MessageOperationTracing.Fail(activity, "_OTHER");
            (context as DefaultMessageContext)?.CoreProcessing.RecordSettlementFailure(error);

            if (logger is not null)
            {
                AckFailed(logger, error, stream, name);
            }
        }

        if (feature is not null)
        {
            feature.Disposition = Disposition.SettledByHandler;
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "NATS confirmed ACK failed for {Stream}/{Consumer}; native AckWait controls redelivery.")]
    private static partial void AckFailed(ILogger logger, Exception exception, string stream, string consumer);

    [LoggerMessage(Level = LogLevel.Error, Message = "NATS processing or settlement failed for {Stream}/{Consumer}; delivery remains unacknowledged and native AckWait controls redelivery.")]
    private static partial void ProcessingFailed(ILogger logger, Exception exception, string stream, string consumer);

    internal async Task StopAsync(CancellationToken token)
    {
        if (_pull is null)
        {
            return;
        }

        using var abort = token.Register(static state => ((CancellationTokenSource)state!).Cancel(), _processing);
        await _pull.CancelAsync().ConfigureAwait(false);
        // Native DrainOnCancel stops pulls, fences buffered deliveries and leaves the connection open for ACKs.
        try
        {
            await Completion.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Token callbacks run newest first, so the wait can end and unregister the abort callback before it runs.
            _processing!.Cancel();
            throw;
        }
        finally
        {
            if (Completion.IsCompleted)
            {
                _pull.Dispose();
                _processing!.Dispose();
                _pull = null;
                _processing = null;
            }
        }
    }
}
