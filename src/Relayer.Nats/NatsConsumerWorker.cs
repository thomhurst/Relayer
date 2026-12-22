using System.Diagnostics;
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
    private const string UnsupportedSettlement = "NATS settlement uses confirmed ACK after durable work. NAK cannot update failure headers; use in-process retries and a DeadLetterEndpoint, or native message APIs explicitly.";
    private static readonly AckOpts s_confirmed = new()
    {
        DoubleAck = true
    };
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

        if (_batch is not null)
        {
            ValidateBatch(consumer.Info.Config, _batch, stream, name);
        }

        if (deadLetterSubject is not null)
        {
            await ValidateDeadLetterStreamAsync(context, consumer.Info.Config, deadLetterSubject, token).ConfigureAwait(false);
        }

        _pull = new();
        _processing = new();
        _circuitPull = _circuit is null ? null : new();
        var tasks = new Task[concurrency];

        if (ExecutionContext.IsFlowSuppressed())
        {
            for (var i = 0; i < tasks.Length; i++)
            {
                tasks[i] = RunAsync(consumer, i, _pull.Token, _processing.Token);
            }
        }
        else
        {
            using (ExecutionContext.SuppressFlow())
            {
                for (var i = 0; i < tasks.Length; i++)
                {
                    tasks[i] = RunAsync(consumer, i, _pull.Token, _processing.Token);
                }
            }
        }

        Completion = Task.WhenAll(tasks);
        Volatile.Write(ref _loops, tasks);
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
            var transform = nativeStream.Info.Config.SubjectTransform;
            var storedSubject = GetStoredSubject(subject, transform)
                ?? throw new InvalidOperationException($"NATS consumer '{stream}/{name}' cannot validate its dead-letter subject '{subject}' through the JetStream stream subject transform to '{transform!.Dest}'. Choose a DeadLetterEndpoint outside this transform, or configure a literal destination.");

            if (MatchesConsumerFilter(config, storedSubject))
            {
                var rewrite = storedSubject == subject ? "" : $" after the JetStream stream subject transform rewrites it to '{storedSubject}'";
                throw new InvalidOperationException($"NATS consumer '{stream}/{name}' can receive its dead-letter subject '{subject}'{rewrite}. Narrow the JetStream consumer filter or choose a different DeadLetterEndpoint.");
            }

            break;
        }

        token.ThrowIfCancellationRequested();
    }

    // Null when the transform applies and its destination is a template.
    internal static string? GetStoredSubject(string subject, SubjectTransform? transform)
    {
        if (transform?.Dest is not { Length: > 0 } destination ||
            (transform.Src is { Length: > 0 } source && !SubjectsOverlap(subject, source)))
        {
            return subject;
        }

        // Leave wildcard substitution and mapping functions to JetStream.
        return destination.Split('.').Any(IsTemplate) ? null : destination;
    }

    // True when the stream can store another subject under the stored subject of this one.
    internal static bool SharesStoredSubject(string subject, string storedSubject, StreamConfig config)
    {
        if (config.SubjectTransform is not { Dest: { Length: > 0 } destination } transform || config.Subjects is not { } captured)
        {
            return false;
        }

        var source = transform.Src is { Length: > 0 } pattern ? pattern : ">";

        // The stored subject can also be published directly when the transform does not apply to it.
        if (storedSubject != subject && !SubjectsOverlap(storedSubject, source) && captured.Any(item => SubjectsOverlap(storedSubject, item)))
        {
            return true;
        }

        // Two patterns can both be wider than the subject and still have only the subject in common, such as orders.* and *.dead.
        return SubjectsOverlap(storedSubject, GetProducedPattern(destination)) &&
            captured.Any(item => IntersectSubjects(item, source) is { } common && common != subject);
    }

    // The first source that can add messages under the stored subject, or null. Its messages do not pass the stream's subjects.
    // A source that keeps the subject counts too, because its origin can already have stored another subject under it.
    internal static StreamSource? FindSourceOf(string storedSubject, StreamConfig config)
    {
        return config.Sources?.FirstOrDefault(origin => GetDeliveredPatterns(origin).Any(delivered =>
            SubjectsOverlap(storedSubject, delivered) ||
            (config.SubjectTransform is { Dest: { Length: > 0 } destination } transform &&
                (transform.Src is not { Length: > 0 } source || SubjectsOverlap(delivered, source)) &&
                SubjectsOverlap(storedSubject, GetProducedPattern(destination)))));
    }

    // The subjects that a source delivers. Its transforms are also its filters, and one without a destination only filters.
    private static IEnumerable<string> GetDeliveredPatterns(StreamSource origin)
    {
        if (origin.SubjectTransforms is { Count: > 0 } transforms)
        {
            return transforms.Select(static item => item.Dest is { Length: > 0 } destination ? GetProducedPattern(destination)
                : item.Src is { Length: > 0 } source ? source : ">");
        }

        return [origin.FilterSubject is { Length: > 0 } filter ? filter : ">"];
    }

    // A mapping function can produce several tokens, so it is treated as matching the rest of the subject.
    private static string GetProducedPattern(string destination)
    {
        return string.Join('.', destination.Split('.').Select(static token =>
            !IsTemplate(token) ? token : token.StartsWith('$') ? "*" : ">"));
    }

    private static bool IsTemplate(string token)
    {
        return token == ">" ||
            (token.StartsWith("{{", StringComparison.Ordinal) && token.EndsWith("}}", StringComparison.Ordinal)) ||
            (token.StartsWith('$') && long.TryParse(token.AsSpan(1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out _));
    }

    private static bool MatchesConsumerFilter(ConsumerConfig config, string subject)
    {
        if (config.FilterSubject is { Length: > 0 } filter)
        {
            return SubjectsOverlap(subject, filter);
        }

        return config.FilterSubjects is not { Count: > 0 } filters || filters.Any(pattern => SubjectsOverlap(subject, pattern));
    }

    // True when the consumer can receive a message that is published to this literal subject.
    internal static bool CanReceive(ConsumerConfig config, StreamConfig stream, string subject)
    {
        // The consumer filters the subject that the stream stores, which can differ from the published one.
        if (Captures(stream, subject))
        {
            return GetStoredSubject(subject, stream.SubjectTransform) is { } stored && MatchesConsumerFilter(config, stored);
        }

        // A mirror or an aggregate stream does not list the subjects of its origin, so only a specific consumer filter limits them.
        IEnumerable<string> filters = config.FilterSubject is { Length: > 0 } filter ? [filter] : config.FilterSubjects ?? [];
        return filters.Any(pattern => !pattern.StartsWith('*') && !pattern.StartsWith('>') && SubjectsOverlap(subject, pattern)) &&
            GetOrigins(stream, subject).Any();
    }

    // The mirrored or sourced streams from which this stream copies the subject without a change.
    internal static IEnumerable<StreamSource> GetOrigins(StreamConfig stream, string subject)
    {
        IEnumerable<StreamSource> origins = stream.Mirror is { } mirror ? [mirror] : stream.Sources ?? [];
        return GetStoredSubject(subject, stream.SubjectTransform) == subject ? origins.Where(origin => KeepsSubject(origin, subject)) : [];
    }

    // Server subjects such as $JS.API.> need an explicit pattern, because a wildcard is not meant to include them.
    internal static bool Captures(StreamConfig stream, string subject)
    {
        return stream.Subjects?.Any(pattern => SubjectsOverlap(subject, pattern) && (subject[0] != '$' || pattern.StartsWith('$'))) == true;
    }

    // True when a mirror or source copies the subject from its origin without a change. Its transforms are also its filters.
    private static bool KeepsSubject(StreamSource origin, string subject)
    {
        if (origin.SubjectTransforms is { Count: > 0 } transforms)
        {
            var applied = transforms.FirstOrDefault(item => item.Src is not { Length: > 0 } source || SubjectsOverlap(subject, source));
            return applied is not null && GetStoredSubject(subject, applied) == subject;
        }

        return origin.FilterSubject is not { Length: > 0 } filter || SubjectsOverlap(subject, filter);
    }

    private static bool SubjectsOverlap(string first, string second)
    {
        return IntersectSubjects(first, second) is not null;
    }

    // The subject or pattern that matches exactly what both sides match, or null when they have nothing in common.
    private static string? IntersectSubjects(string first, string second)
    {
        var firstTokens = first.Split('.');
        var secondTokens = second.Split('.');
        var common = new List<string>(Math.Max(firstTokens.Length, secondTokens.Length));

        for (var i = 0; i < Math.Min(firstTokens.Length, secondTokens.Length); i++)
        {
            var firstToken = firstTokens[i];
            var secondToken = secondTokens[i];

            if (firstToken == ">")
            {
                return string.Join('.', common.Concat(secondTokens.Skip(i)));
            }

            if (secondToken == ">")
            {
                return string.Join('.', common.Concat(firstTokens.Skip(i)));
            }

            if (firstToken != "*" && secondToken != "*" && firstToken != secondToken)
            {
                return null;
            }

            common.Add(firstToken == "*" ? secondToken : firstToken);
        }

        return firstTokens.Length == secondTokens.Length ? string.Join('.', common) : null;
    }

    private async Task RunAsync(INatsJSConsumer consumer, int loop, CancellationToken pull, CancellationToken processing)
    {
        try
        {
            await (_circuit is not null ? RunCircuitAsync(consumer, loop, pull, processing)
                : _batch is not null ? ReceiveBatchesAsync(consumer, _batch, loop, probe: false, window: null, pull, processing)
                : ReceiveAsync(consumer, settings, loop, probe: false, pull, processing)).ConfigureAwait(false);
        }
        catch
        {
            // A failed native enumerator must stop its siblings so the hosted completion can fail.
            await _processing!.CancelAsync().ConfigureAwait(false);
            await CancelPullAsync().ConfigureAwait(false);
            throw;
        }
    }

    // Adds the messages that an open circuit rejects to returned, which is null without a circuit breaker.
    internal async Task ReceiveAsync(INatsJSConsumer consumer, NatsJSConsumeOpts options, int loop, bool probe, CancellationToken pull,
        CancellationToken processing, List<NatsDelivery>? returned = null)
    {
        var active = _active;

        await foreach (var message in consumer.ConsumeAsync(NatsRawSerializer<ReadOnlyMemory<byte>>.Default, options, pull).ConfigureAwait(false))
        {
            message.EnsureSuccess();
            var delivery = new NatsDelivery(message, consumer);

            if (returned is { Count: not 0 })
            {
                // The pause cancelled this pull, so the rest of it returns too, even if the break has already ended.
                // A handler that ran here would keep the pull open and hold back the messages that wait to return.
                returned.Add(delivery);
                continue;
            }

            if (active is not null)
            {
                Volatile.Write(ref active[loop], _clock!.GetUtcNow().UtcTicks);
            }

            try
            {
                var disposition = await Receive(delivery, processing).ConfigureAwait(false);

                if (disposition.Kind == DispositionKind.Redeliver && returned is not null)
                {
                    returned.Add(delivery);
                }
                else if (disposition.Kind != DispositionKind.SettledByHandler)
                {
                    await SettleAsync(delivery, disposition, processing).ConfigureAwait(false);
                }
            }
            catch (Exception error) when (!processing.IsCancellationRequested)
            {
                _returnParents?.TryRemove(delivery.Message, out _);
                // Durable failure handling did not complete. Leave this delivery unacked;
                // native AckWait owns redelivery while healthy workers keep consuming.
                if (logger is not null)
                {
                    ProcessingFailed(logger, error, stream, name);
                }
            }
            finally
            {
                if (active is not null)
                {
                    Volatile.Write(ref active[loop], 0);
                }
            }

            if (probe)
            {
                // The native consumer requests another message only when the enumeration continues.
                return;
            }
        }
    }

    private async Task CancelPullAsync()
    {
        await _pull!.CancelAsync().ConfigureAwait(false);

        if (Volatile.Read(ref _circuitPull) is { } circuitPull)
        {
            await circuitPull.CancelAsync().ConfigureAwait(false);
        }
    }

    internal ValueTask SettleContextAsync(MessageContext context)
    {
        var feature = context.Features.GetRequired<NativeMessage<NatsDelivery>>();

        // Only an open circuit selects Redeliver. Relayer rejects every other redelivery before settlement.
        if (feature.Disposition.Kind == DispositionKind.Redeliver && _circuit is not null)
        {
            DeferReturn(feature.Message);
            return default;
        }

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
            throw new NotSupportedException(UnsupportedSettlement);
        }

        using var activity = _ack.Start();

        try
        {
            await delivery.Message.AckAsync(s_confirmed, token).ConfigureAwait(false);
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

    [LoggerMessage(Level = LogLevel.Error, Message = "NATS confirmed NAK failed for {Stream}/{Consumer}; native AckWait controls redelivery.")]
    private static partial void NakFailed(ILogger logger, Exception exception, string stream, string consumer);

    [LoggerMessage(Level = LogLevel.Error, Message = "NATS processing or settlement failed for {Stream}/{Consumer}; delivery remains unacknowledged and native AckWait controls redelivery.")]
    private static partial void ProcessingFailed(ILogger logger, Exception exception, string stream, string consumer);

    [LoggerMessage(Level = LogLevel.Error, Message = "NATS batch processing or settlement failed for {Stream}/{Consumer}; unacknowledged messages remain in the stream and native AckWait controls redelivery.")]
    private static partial void BatchProcessingFailed(ILogger logger, Exception exception, string stream, string consumer);

    internal async Task StopAsync(CancellationToken token)
    {
        if (_pull is null)
        {
            return;
        }

        using var abort = token.Register(static state => ((CancellationTokenSource)state!).Cancel(), _processing);
        await CancelPullAsync().ConfigureAwait(false);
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
                _circuitPull = null;
            }
        }
    }
}
