using System.Buffers;
using System.Globalization;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Relayer.Transports;

namespace Relayer.Nats;

// A stream is a log, so reading by sequence takes nothing. A source is the configured dead-letter subject;
// its stream can store the messages under another subject.
internal sealed class NatsDeadLetterManager : IDeadLetterManager
{
    private const int NoMessageFound = 10037;
    private const int StreamNotFound = 10059;

    private readonly NatsNativeTransport _transport;
    private readonly Dictionary<string, List<(string Stream, string Name)>> _sources = new(StringComparer.Ordinal);
    private readonly IReadOnlyList<DeadLetterSource> _listed;

    internal NatsDeadLetterManager(NatsNativeTransport transport, IReadOnlyList<IConsumerDefinition> consumers)
    {
        _transport = transport;

        foreach (var declaration in consumers)
        {
            var consumer = (ConsumerDefinition<NatsConsumerOptions>)declaration;
            // The transport has already rejected a consumer without a dead-letter subject.
            var subject = consumer.Failure.DeadLetterEndpoint!;

            if (!_sources.TryGetValue(subject, out var readers))
            {
                _sources[subject] = readers = [];
            }

            readers.Add((consumer.Options.Stream, consumer.Source));
        }

        // Each message returns to its own subject, so the portable destination can only name the streams.
        _listed = Array.AsReadOnly(_sources.Select(item => new DeadLetterSource(item.Key,
            string.Join(", ", item.Value.Select(reader => reader.Stream).Distinct(StringComparer.Ordinal)))).ToArray());
    }

    public IReadOnlyList<DeadLetterSource> List()
    {
        return _listed;
    }

    public async ValueTask<DeadLetterPage> PeekAsync(string source, int maxMessages = 20, string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        Validate(source, maxMessages);
        var next = ParseCursor(source, cursor);
        var (stream, subject) = await FindAsync(_transport.Context, source, cancellationToken).ConfigureAwait(false);
        var messages = new List<DeadLetterMessage>();

        while (messages.Count < maxMessages)
        {
            if (await ReadAsync(stream, subject, next, cancellationToken).ConfigureAwait(false) is not { } message)
            {
                return new(messages.AsReadOnly(), null);
            }

            messages.Add(Snapshot(message, ReadHeaders(message)));
            next = message.Seq + 1;
        }

        return new(messages.AsReadOnly(), source + ":" + next.ToString(CultureInfo.InvariantCulture));
    }

    public ValueTask<int> RedriveAsync(string source, Func<DeadLetterMessage, bool>? filter = null,
        int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        return RedriveCoreAsync(source, null, filter, maxMessages, cancellationToken);
    }

    public ValueTask<int> RedriveFromAsync(string source, string cursor, Func<DeadLetterMessage, bool>? filter = null,
        int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(cursor);
        return RedriveCoreAsync(source, cursor, filter, maxMessages, cancellationToken);
    }

    private async ValueTask<int> RedriveCoreAsync(string source, string? cursor, Func<DeadLetterMessage, bool>? filter,
        int maxMessages, CancellationToken cancellationToken)
    {
        Validate(source, maxMessages);
        var next = ParseCursor(source, cursor);
        var context = _transport.Context;
        var (stream, subject) = await FindAsync(context, source, cancellationToken).ConfigureAwait(false);
        var config = stream.Info.Config;

        // Check before the first publish. Otherwise every attempt would add a copy and keep the original.
        if (config.DenyDelete || config.Sealed)
        {
            throw new InvalidOperationException($"NATS stream '{config.Name}' does not allow deleting messages (StreamConfig.{(config.Sealed ? nameof(config.Sealed) : nameof(config.DenyDelete))}), so a redriven message would stay in dead-letter subject '{source}'. No message was redriven. Store dead letters in a stream that allows deletes.");
        }

        // A redriven message that fails again at once gets a later sequence and is not examined twice.
        var last = stream.Info.State.LastSeq;
        var changed = 0;
        List<(ConsumerConfig Consumer, StreamConfig Stream)>? readers = null;

        for (var scanned = 0; scanned < maxMessages; scanned++)
        {
            if (await ReadAsync(stream, subject, next, cancellationToken).ConfigureAwait(false) is not { } message || message.Seq > last)
            {
                break;
            }

            next = message.Seq + 1;
            var headers = ReadHeaders(message);

            if (filter is not null && !filter(Snapshot(message, headers)))
            {
                continue;
            }

            readers ??= await GetReadersAsync(context, source, cancellationToken).ConfigureAwait(false);
            var destination = FindOriginalSubject(readers, source, subject, message, headers);
            var target = await FindTargetAsync(context, readers, source, message, destination, cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            await PublishAsync(context, destination, target, message, headers, cancellationToken).ConfigureAwait(false);
            await DeleteAsync(stream, message, destination).ConfigureAwait(false);
            changed++;
        }

        return changed;
    }

    public async ValueTask<int> PurgeAsync(string source, int maxMessages = 20, CancellationToken cancellationToken = default)
    {
        Validate(source, maxMessages);
        var (stream, subject) = await FindAsync(_transport.Context, source, cancellationToken).ConfigureAwait(false);
        var config = stream.Info.Config;

        if (config.DenyPurge || config.Sealed)
        {
            throw new InvalidOperationException($"NATS stream '{config.Name}' does not allow purging messages (StreamConfig.{(config.Sealed ? nameof(config.Sealed) : nameof(config.DenyPurge))}). No message of dead-letter subject '{source}' was removed. Store dead letters in a stream that allows purges, or let the stream's own limits remove them.");
        }

        // Native purge has no message limit, so find the sequence that ends the batch.
        ulong next = 1;

        for (var scanned = 0; scanned < maxMessages; scanned++)
        {
            if (await ReadAsync(stream, subject, next, cancellationToken).ConfigureAwait(false) is not { } message)
            {
                break;
            }

            next = message.Seq + 1;
        }

        if (next == 1)
        {
            return 0;
        }

        // The sequence is exclusive. Filter limits the purge to this subject.
        var response = await stream.PurgeAsync(new()
        {
            Filter = subject,
            Seq = next
        }, cancellationToken).ConfigureAwait(false);
        return checked((int)response.Purged);
    }

    private void Validate(string source, int maxMessages)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxMessages, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxMessages, 100);
        ArgumentNullException.ThrowIfNull(source);

        if (!_sources.ContainsKey(source))
        {
            throw new ArgumentException($"Unknown NATS dead-letter subject '{source}'. Use List() to find configured subjects.", nameof(source));
        }
    }

    // A subject can contain ':', so only the last one separates the sequence.
    private static ulong ParseCursor(string source, string? cursor)
    {
        if (cursor is null)
        {
            return 1;
        }

        var separator = cursor.LastIndexOf(':');

        if (separator < 0 || !cursor.AsSpan(0, separator).SequenceEqual(source) ||
            !ulong.TryParse(cursor.AsSpan(separator + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var sequence) || sequence == 0)
        {
            throw new ArgumentException($"The cursor does not belong to NATS dead-letter subject '{source}'. Pass a NextCursor that PeekAsync returned for this subject, or omit the cursor to start at the oldest message.", nameof(cursor));
        }

        return sequence;
    }

    private static async ValueTask<(INatsJSStream Stream, string Subject)> FindAsync(NatsJSContext context, string source, CancellationToken token)
    {
        var stream = await FindStreamAsync(context, source, token).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"No JetStream stream captures NATS dead-letter subject '{source}'. Add the subject to a stream.");
        var name = stream.Info.Config.Name;
        var transform = stream.Info.Config.SubjectTransform;
        var subject = NatsConsumerWorker.GetStoredSubject(source, transform)
            ?? throw new InvalidOperationException($"Cannot find dead-letter subject '{source}' in NATS stream '{name}', because the stream's subject transform to '{transform!.Dest}' is a template. Choose a DeadLetterEndpoint outside this transform, or configure a literal destination.");

        // A purge or redrive would otherwise also take the messages of the other subjects.
        if (NatsConsumerWorker.SharesStoredSubject(source, subject, stream.Info.Config))
        {
            throw new InvalidOperationException($"Cannot tell which messages belong to dead-letter subject '{source}' in NATS stream '{name}', because the stream's subject transform to '{transform!.Dest}' can store other subjects under '{subject}' too. Nothing was read or changed. Store each dead-letter subject under its own subject, or choose a DeadLetterEndpoint outside this transform.");
        }

        if (NatsConsumerWorker.FindSourceOf(subject, stream.Info.Config) is { } origin)
        {
            throw new InvalidOperationException($"Cannot tell which messages belong to dead-letter subject '{source}' in NATS stream '{name}', because its source '{origin.Name}' can add messages under '{subject}' too. Nothing was read or changed. Limit the source with a filter or subject transform that excludes '{subject}', or store dead letters in a stream without this source.");
        }

        return (stream, subject);
    }

    // Null when no stream of this account captures the subject.
    private static async ValueTask<INatsJSStream?> FindStreamAsync(NatsJSContext context, string subject, CancellationToken token)
    {
        // JetStream does not let two streams of an account capture the same subject.
        string? name = null;

        await foreach (var candidate in context.ListStreamNamesAsync(subject, token).ConfigureAwait(false))
        {
            name = candidate;
            break;
        }

        // The native listing can end without an error when it is cancelled.
        token.ThrowIfCancellationRequested();
        return name is null ? null : await context.GetStreamAsync(name, cancellationToken: token).ConfigureAwait(false);
    }

    private static async ValueTask<StoredMessage?> ReadAsync(INatsJSStream stream, string subject, ulong sequence, CancellationToken token)
    {
        try
        {
            var response = await stream.GetAsync(new()
            {
                Seq = sequence,
                NextBySubj = subject
            }, token).ConfigureAwait(false);
            return response.Message;
        }
        catch (NatsJSApiException error) when (error.Error.ErrCode == NoMessageFound)
        {
            return null;
        }
    }

    private NatsHeaders ReadHeaders(StoredMessage message)
    {
        var parser = _transport.Context.Connection.HeaderParser;
        var headers = new NatsHeaders(parser.CaseSensitiveHeaders);

        if (message.Hdrs is { Length: > 0 } encoded)
        {
            parser.ParseHeaders(new(new ReadOnlySequence<byte>(Convert.FromBase64String(encoded))), headers);
        }

        return headers;
    }

    private static DeadLetterMessage Snapshot(StoredMessage message, NatsHeaders headers)
    {
        // Failure copies have no native message ID. The sequence identifies every message, including malformed ones.
        var result = new DeadLetterMessage
        {
            MessageId = message.Seq.ToString(CultureInfo.InvariantCulture),
            Body = message.Data
        };
        result.Features.Set(message);
        result.Features.Set(headers);
        return result;
    }

    private async ValueTask<List<(ConsumerConfig Consumer, StreamConfig Stream)>> GetReadersAsync(NatsJSContext context, string source,
        CancellationToken token)
    {
        var readers = new List<(ConsumerConfig, StreamConfig)>();

        foreach (var (name, consumerName) in _sources[source])
        {
            var stream = await context.GetStreamAsync(name, cancellationToken: token).ConfigureAwait(false);
            var consumer = await context.GetConsumerAsync(name, consumerName, token).ConfigureAwait(false);
            readers.Add((consumer.Info.Config, stream.Info.Config));
        }

        return readers;
    }

    private static string FindOriginalSubject(List<(ConsumerConfig Consumer, StreamConfig Stream)> readers, string source, string stored,
        StoredMessage message, NatsHeaders headers)
    {
        string? subject;

        if (headers.TryGetLastValue(NatsPublishHeaders.OriginalSubject, out var recorded))
        {
            subject = recorded;
        }
        else
        {
            // A transform can store several dead-letter subjects under one, and then the source is unknown too.
            subject = stored == source ? FindConsumerSubject(readers) : null;

            if (subject is null)
            {
                throw new InvalidOperationException($"Cannot redrive message {message.Seq} of NATS dead-letter subject '{source}': it has no '{NatsPublishHeaders.OriginalSubject}' header, and the consumer filters do not name one literal subject. The message stays in place. Exclude it with the redrive filter, or publish it again yourself.");
            }
        }

        try
        {
            NatsNativeTransport.ValidateSubject(subject);
        }
        catch (ArgumentException error)
        {
            throw new InvalidOperationException($"Cannot redrive message {message.Seq} of NATS dead-letter subject '{source}': its '{NatsPublishHeaders.OriginalSubject}' header is not a valid subject. The message stays in place.", error);
        }

        // Anyone who can publish to the dead-letter subject can write the header. It must not choose a destination
        // that only this connection may publish to.
        if (!readers.Any(reader => NatsConsumerWorker.CanReceive(reader.Consumer, reader.Stream, subject)))
        {
            throw new InvalidOperationException($"Cannot redrive message {message.Seq} of NATS dead-letter subject '{source}' to '{subject}': no consumer of this dead-letter subject receives that subject from its stream. The message stays in place. Check the consumer filters, the stream subjects and the stream subject transforms. Exclude the message with the redrive filter, or publish it again yourself.");
        }

        return subject;
    }

    // Finds the stream that must accept the message, so that a consumer of this dead-letter subject receives it.
    private static async ValueTask<string> FindTargetAsync(NatsJSContext context, List<(ConsumerConfig Consumer, StreamConfig Stream)> readers,
        string source, StoredMessage message, string subject, CancellationToken token)
    {
        var receiving = readers.Where(reader => NatsConsumerWorker.CanReceive(reader.Consumer, reader.Stream, subject))
            .Select(static reader => reader.Stream).ToArray();

        if (receiving.FirstOrDefault(stream => NatsConsumerWorker.Captures(stream, subject)) is { } direct)
        {
            return direct.Name!;
        }

        // A mirror or an aggregate stream receives the message only through the stream that captures the subject.
        var capturing = (await FindStreamAsync(context, subject, token).ConfigureAwait(false))?.Info.Config;

        if (capturing is not null && NatsConsumerWorker.GetStoredSubject(subject, capturing.SubjectTransform) != subject)
        {
            throw new InvalidOperationException($"Cannot redrive message {message.Seq} of NATS dead-letter subject '{source}' to '{subject}': the subject transform of NATS stream '{capturing.Name}' can rewrite that subject, so the consumer might not receive it. The message stays in place. Exclude it with the redrive filter, or publish it again yourself.");
        }

        var pending = new Queue<StreamConfig>(receiving);
        var visited = new HashSet<string>(StringComparer.Ordinal);
        var external = new HashSet<string>(StringComparer.Ordinal);

        while (pending.TryDequeue(out var stream))
        {
            var origins = NatsConsumerWorker.GetOrigins(stream, subject).ToArray();

            if (capturing is not null && origins.Any(origin => origin.External is null && origin.Name == capturing.Name))
            {
                return capturing.Name!;
            }

            foreach (var origin in origins)
            {
                if (origin.External is not null)
                {
                    external.Add(origin.Name!);
                }
                else if (visited.Add(origin.Name!) && await GetOriginAsync(context, origin.Name!, token).ConfigureAwait(false) is { } next)
                {
                    pending.Enqueue(next);
                }
            }
        }

        if (capturing is not null)
        {
            throw new InvalidOperationException($"Cannot redrive message {message.Seq} of NATS dead-letter subject '{source}' to '{subject}': NATS stream '{capturing.Name}' captures that subject, but no consumer of this dead-letter subject reads from it, directly or through a mirror or source. The message stays in place. Exclude it with the redrive filter, or publish it again yourself.");
        }

        // The configuration of a stream in another account or domain is not visible here, but JetStream checks its name.
        return external.Count == 1
            ? external.Single()
            : throw new InvalidOperationException($"Cannot redrive message {message.Seq} of NATS dead-letter subject '{source}' to '{subject}': {(external.Count == 0 ? "no JetStream stream captures that subject" : "several streams of other accounts or domains can be its origin")}. The message stays in place. Exclude it with the redrive filter, or publish it again yourself.");
    }

    // Null when the origin no longer exists.
    private static async ValueTask<StreamConfig?> GetOriginAsync(NatsJSContext context, string name, CancellationToken token)
    {
        try
        {
            return (await context.GetStreamAsync(name, cancellationToken: token).ConfigureAwait(false)).Info.Config;
        }
        catch (NatsJSApiException error) when (error.Error.ErrCode == StreamNotFound)
        {
            return null;
        }
    }

    private static string? FindConsumerSubject(List<(ConsumerConfig Consumer, StreamConfig Stream)> readers)
    {
        string? subject = null;

        foreach (var (config, _) in readers)
        {
            var filter = config.FilterSubjects is { Count: 1 } filters ? filters.Single() : config.FilterSubject;

            if (string.IsNullOrEmpty(filter) || filter.Split('.').Any(static part => part is "*" or ">") || (subject is not null && subject != filter))
            {
                return null;
            }

            subject = filter;
        }

        return subject;
    }

    private async ValueTask PublishAsync(NatsJSContext context, string subject, string target, StoredMessage message, NatsHeaders original,
        CancellationToken token)
    {
        // A redrive is a new publication, like a failure copy: it keeps the creation context and drops the publish controls.
        var headers = new NatsPublishHeaders(context.Connection.HeaderParser.CaseSensitiveHeaders)
        {
            IsFailureCopy = true,
            // JetStream rejects the message if another stream captures the subject by now.
            ExpectedStream = target
        };

        foreach (var header in original)
        {
            if (!NatsPublishHeaders.IsPublishControl(header.Key))
            {
                headers[header.Key] = header.Value;
            }
        }

        headers.TryGetValue("traceparent", out headers.TraceParent);
        headers.TryGetValue("tracestate", out headers.TraceState);

        try
        {
            var response = await context.PublishAsync(subject, message.Data, headers, _transport.PublishOptions, headers, token).ConfigureAwait(false);
            response.EnsureSuccess();
        }
        catch (NatsJSPublishNoResponseException error)
        {
            throw new InvalidOperationException($"No JetStream stream acknowledged message {message.Seq} on its original subject '{subject}'. The message stays in the dead-letter stream. Check that a stream captures the subject.", error);
        }
    }

    // Never cancelled: JetStream has already accepted the new message.
    private static async ValueTask DeleteAsync(INatsJSStream stream, StoredMessage message, string destination)
    {
        try
        {
            await stream.DeleteMessageAsync(new()
            {
                Seq = message.Seq
            }, CancellationToken.None).ConfigureAwait(false);
        }
        catch (NatsException error)
        {
            throw new InvalidOperationException($"Message {message.Seq} was redriven to '{destination}', but NATS stream '{stream.Info.Config.Name}' did not confirm its deletion. If the message is still there, another redrive sends it again.", error);
        }
    }
}
