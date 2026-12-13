using System.Buffers;
using System.Data.SqlTypes;
using System.Runtime.CompilerServices;
using System.Text;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer;

// Reuse boxed native fields and ordinary payload buffers across units in the same scope.
internal sealed class SqlServerBufferedMessage
{
    private readonly object[] _values = [new byte[16], 0, DBNull.Value, "", "", "", DBNull.Value, DBNull.Value, default(DateTimeOffset), default(DateTimeOffset), DBNull.Value];
    private ArrayBufferWriter<byte> _headers = new();
    private ArrayBufferWriter<byte> _body = new();

    private SqlChars _key = new([]);
    private KeyValuePair<string, WireString>[] _decodedHeaders = [];
    private bool _hasLane;
    private bool _hasDelivery;

    internal int RetainedBytes => _headers.Capacity + _body.Capacity;

    internal static void Validate(OutboxRecord record)
    {
        record.Message.ValidateForOutbox();

        if (record.Id == Guid.Empty || record.Id.Version != 7 || string.IsNullOrWhiteSpace(record.MessageType))
        {
            throw new InvalidOperationException("Outbox sends require the original UUIDv7 identity and stable MessageType. Use ISender or supply the original OutboxRecord metadata.");
        }

        if (record.Attempts != 0 || record.LastError is not null || record.Lane is not null)
        {
            throw new ArgumentException("New outbox sends cannot specify dispatch attempts, errors or lanes. Lanes are computed from the ordering key.", nameof(record));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(record.TransportName);
        ArgumentException.ThrowIfNullOrWhiteSpace(record.Message.Destination);
    }

    internal void Copy(OutboxRecord record, int lanes, bool unordered = false)
    {
        record.Id.TryWriteBytes((byte[])_values[0], bigEndian: true, out _);
        var message = record.Message;
        var headers = _headers;
        _values[2] = DBNull.Value;
        _hasLane = !unordered && message.OrderingKey is not null;

        if (!unordered && message.OrderingKey is { } key)
        {
            // Hash exactly the same UTF-8 bytes as PostgreSQL, including keys supplied as text.
            headers.Clear();

            if (key.Text is { } text)
            {
                var length = Encoding.UTF8.GetByteCount(text);
                Encoding.UTF8.GetBytes(text, headers.GetSpan(length));
                headers.Advance(length);
            }
            else
            {
                headers.Write(key.Utf8.Span);
            }

            uint hash = 2166136261;

            foreach (var value in headers.WrittenSpan)
            {
                hash = unchecked((hash ^ value) * 16777619);
            }

            Unsafe.Unbox<int>(_values[1]) = (int)(hash % (uint)lanes);
            var count = Encoding.UTF8.GetCharCount(headers.WrittenSpan);

            if (_key.MaxLength < count)
            {
                _key = new(new char[count]);
            }

            Encoding.UTF8.GetChars(headers.WrittenSpan, _key.Buffer);
            _key.SetLength(count);
            _values[2] = _key;
        }

        _values[3] = record.TransportName;
        _values[4] = message.Destination;
        _values[5] = record.MessageType;
        headers.Clear();
        DurableOutboxHeaderCodec.Write(headers, message.Headers.Span);
        var body = _body;
        body.ResetWrittenCount();
        body.Write(message.Body.Span);
        Unsafe.Unbox<DateTimeOffset>(_values[8]) = record.CreatedAt.ToUniversalTime();
        _hasDelivery = message.DeliverAt.HasValue;
        Unsafe.Unbox<DateTimeOffset>(_values[9]) = message.DeliverAt.GetValueOrDefault().ToUniversalTime();
        _values[10] = (object?)record.TenantId ?? DBNull.Value;
    }

    internal Guid Id => new((byte[])_values[0], bigEndian: true);

    internal string Transport => (string)_values[3];

    internal string Destination => (string)_values[4];

    internal DateTimeOffset CreatedAt => (DateTimeOffset)_values[8];

    internal DateTimeOffset? DeliverAt => _hasDelivery ? (DateTimeOffset)_values[9] : null;

    internal int? Lane => _hasLane ? (int)_values[1] : null;

    internal OutgoingMessage ToMessage()
    {
        return new OutgoingMessage(Destination, _body.WrittenMemory,
            DurableOutboxHeaderCodec.Read(_headers.WrittenMemory, ref _decodedHeaders))
            .ForOutboxDispatch(_hasDelivery);
    }

    internal object GetValue(int ordinal)
    {
        return ordinal switch
        {
            1 when !_hasLane => DBNull.Value,
            6 => _headers,
            7 => _body,
            9 when !_hasDelivery => DBNull.Value,
            _ => _values[ordinal]
        };
    }

    internal void Clear()
    {
        OutboxBufferRetention.ReleaseHeaders(ref _decodedHeaders);
        _hasLane = _hasDelivery = false;
        _values[2] = _values[10] = DBNull.Value;
        _values[3] = _values[4] = _values[5] = "";

        if (_key.MaxLength > 4096)
        {
            _key = new([]);
        }
        else
        {
            _key.SetLength(0);
        }

        OutboxBufferRetention.Reset(ref _headers);
        OutboxBufferRetention.Reset(ref _body);
    }
}
