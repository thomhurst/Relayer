using System.Buffers;
using System.Text;
using Dekaf.Producer;
using Dekaf.Serialization;
using Relayer.Transports;

namespace Relayer.Kafka;

internal sealed class KafkaKeySerializer : ISerializer<WireString?>
{
    public void Serialize<TWriter>(WireString? value, ref TWriter destination, SerializationContext context)
        where TWriter : IBufferWriter<byte>, allows ref struct
    {
        if (value is not { } bytes)
        {
            return;
        }

        if (bytes.Text is { } text)
        {
            var size = Encoding.UTF8.GetByteCount(text);
            var written = Encoding.UTF8.GetBytes(text, destination.GetSpan(size));
            destination.Advance(written);
        }
        else
        {
            bytes.Utf8.Span.CopyTo(destination.GetSpan(bytes.Utf8.Length));
            destination.Advance(bytes.Utf8.Length);
        }
    }
}

// Each operation owns its native objects and encoding storage until every native send completes.
internal sealed class KafkaSendState
{
    internal const string TombstoneHeader = "relayer.internal.kafka.tombstone";
    private readonly Headers _headers = new(16);
    private byte[] _utf8 = [];
    private KafkaSendCompletion? _completion;

    internal ValueTask<Dekaf.Producer.RecordMetadata> TrackSend(ValueTask<Dekaf.Producer.RecordMetadata> pending, SendTracing.NativeSendOperation duration)
    {
        return (_completion ??= new()).Track(pending, duration);
    }

    internal ProducerMessage<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?>? Record
    {
        get; private set;
    }

    internal WireString? Key
    {
        get; private set;
    }

    internal bool Tombstone
    {
        get; set;
    }

    internal Headers Headers => _headers;

    internal void Prepare(OutgoingMessage outgoing)
    {
        // Fresh or cleared on pool return, including after a failed callback.
        var size = 0;

        foreach (var header in outgoing.Headers.Span)
        {
            if (header.Value.Text is { } text)
            {
                size = checked(size + Encoding.UTF8.GetByteCount(text));
            }
        }

        if (_utf8.Length < size)
        {
            _utf8 = new byte[Math.Max(size, 256)];
        }

        var removeMarker = outgoing.HasNativeConfigurators;
        var position = 0;
        Key = outgoing.OrderingKey;

        foreach (var header in outgoing.Headers.Span)
        {
            removeMarker |= header.Key == TombstoneHeader;
            _headers.Add(new Header(header.Key, Encode(header.Value, ref position)));
        }

        if (outgoing.HasNativeTransforms)
        {
            bool preserveTraceHeaders = outgoing.PreserveCreationContext ||
                (outgoing.IsTombstone && _headers.GetFirst("traceparent") is not null);
            var record = outgoing.ApplyNative(_headers, CreateRecord(outgoing, preserveTraceHeaders));

            if (record.Topic != outgoing.Destination)
            {
                throw new InvalidOperationException("KafkaRecord cannot change the declared destination topic. Configure a send route instead.");
            }

            Record = record;

            if (!record.PreserveTraceHeaders && NeedsTracePreservation(outgoing.PreserveCreationContext, record.Value is null, record.Headers))
            {
                Record = record with
                {
                    PreserveTraceHeaders = true
                };
            }
        }
        else
        {
            outgoing.ApplyNative(_headers);

            if (NeedsTracePreservation(outgoing.PreserveCreationContext, outgoing.IsTombstone, _headers))
            {
                Record = CreateRecord(outgoing, preserveTraceHeaders: true);
            }
        }

        // Legacy private markers are never trusted, including ones supplied by native callbacks.
        if (removeMarker)
        {
            _headers.Remove(TombstoneHeader);
        }

        Tombstone = outgoing.IsTombstone;
    }

    private static bool NeedsTracePreservation(bool preserveCreationContext, bool tombstone, Headers? headers)
    {
        // Null values bypass the serializer. For regular replays the serializer can restore an
        // existing parent, but only Dekaf can keep a missing parent absent during native tracing.
        if (tombstone)
        {
            return preserveCreationContext || headers?.GetFirst("traceparent") is not null;
        }

        return preserveCreationContext && headers?.GetFirst("traceparent") is null;
    }

    private ProducerMessage<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?> CreateRecord(
        OutgoingMessage outgoing, bool preserveTraceHeaders)
    {
        return new()
        {
            Topic = outgoing.Destination,
            Key = Key,
            Value = outgoing.IsTombstone ? null : (outgoing.Body, _headers),
            Headers = _headers,
            PreserveTraceHeaders = preserveTraceHeaders,
        };
    }

    private ReadOnlyMemory<byte> Encode(WireString value, ref int position)
    {
        if (value.Text is not { } text)
        {
            return value.Utf8;
        }

        var written = Encoding.UTF8.GetBytes(text, _utf8.AsSpan(position));
        var result = _utf8.AsMemory(position, written);
        position += written;
        return result;
    }

    internal void Clear()
    {
        _headers.Clear();

        if (_utf8.Length > 4096)
        {
            _utf8 = [];
        }

        Key = null;
        Record = null;
        Tombstone = false;
    }
}

// Use Dekaf's native record-header serializer hook so its componentwise single/batch
// overloads need no immutable ProducerMessage allocation. Native tracing starts first;
// serialization then restores original creation headers, retaining other native additions.
internal sealed class KafkaValueSerializer : ISerializer<(ReadOnlyMemory<byte> Body, Headers Headers)?>, IRecordHeaderSerializer
{
    public bool ProducesRecordHeaders => true;

    public void Serialize<TWriter>((ReadOnlyMemory<byte> Body, Headers Headers)? record, ref TWriter destination,
        SerializationContext context) where TWriter : IBufferWriter<byte>, allows ref struct
    {
        var value = record.GetValueOrDefault();
        var headers = context.Headers ?? throw new InvalidOperationException("Dekaf did not provide record header storage.");
        // Fresh native storage has nothing to replace, including native trace context.
        // Remove conflicts in one native pass first, so duplicate application headers retain their order.
        if (headers.Count != 0)
        {
            headers.RemoveAll(s_isReplaced, (Application: value.Headers, Trace: value.Headers.GetFirst("traceparent") is not null));
        }

        for (var i = 0; i < value.Headers.Count; i++)
        {
            headers.Add(value.Headers[i]);
        }

        value.Body.Span.CopyTo(destination.GetSpan(value.Body.Length));
        destination.Advance(value.Body.Length);
    }

    private static readonly Func<Header, (Headers Application, bool Trace), bool> s_isReplaced = static (header, state) =>
    {
        // Creation trace context replaces both native trace headers, even when it has no tracestate.
        if (state.Trace && header.Key is "traceparent" or "tracestate")
        {
            return true;
        }

        var application = state.Application;

        for (var i = 0; i < application.Count; i++)
        {
            if (application[i].Key == header.Key)
            {
                return true;
            }
        }

        return false;
    };
}
