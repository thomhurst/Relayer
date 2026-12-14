using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using RabbitMQ.Client;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

internal sealed class RabbitMqPublisher(IChannel channel)
{
    internal IChannel Channel
    {
        get; set;
    } = channel;
    internal readonly BasicProperties Properties = new();
    internal const int MaxRetainedBatchSlots = 256;
    private readonly List<RabbitMqBatchSlot> _batchSlots = [];
    private ConfiguredValueTaskAwaitable.ConfiguredValueTaskAwaiter[] _batchSends = [];

    internal ConfiguredValueTaskAwaitable.ConfiguredValueTaskAwaiter[] BatchSends(int count)
    {
        if (count > MaxRetainedBatchSlots)
        {
            return new ConfiguredValueTaskAwaitable.ConfiguredValueTaskAwaiter[count];
        }

        if (_batchSends.Length < count)
        {
            Array.Resize(ref _batchSends, count);
        }

        return _batchSends;
    }

    internal RabbitMqBatchSlot BatchSlot(int index)
    {
        if (index >= MaxRetainedBatchSlots)
        {
            return new(Channel);
        }

        if (index == _batchSlots.Count)
        {
            _batchSlots.Add(new(Channel));
        }

        var slot = _batchSlots[index];
        slot.Publisher.Channel = Channel;
        return slot;
    }

    private readonly RabbitMqHeaders _headers = new();
    internal const int CacheCapacity = 256;
    private readonly List<object> _slices = [];
    private int _usedSlices;
    private int _nextContentType;
    private readonly List<(byte[] Utf8, string Text)> _contentTypes = new();
    // The native field-table API requires a boxed integer. This publisher exclusively owns and reuses its box.
    private readonly object _delay = 0L;

    internal void Prepare(OutgoingMessage message)
    {
        Properties.Persistent = true;
        Properties.Headers = _headers;
        message.ApplyNative(Properties);

        if (Properties.Headers is { } nativeHeaders && !ReferenceEquals(nativeHeaders, _headers))
        {
            foreach (var header in nativeHeaders)
            {
                _headers[header.Key] = header.Value;
            }
        }

        Properties.Headers = _headers;

        foreach (var header in message.Headers.Span)
        {
            if (header.Key == "content-type")
            {
                Properties.ContentType = ContentType(header.Value);
            }
            else
            {
                _headers[header.Key] = HeaderValue(header.Value);
            }
        }
        // Portable scheduling and durability cannot be disabled by native message configuration.
        Properties.Persistent = true;
        _headers.PreserveContext = null;
    }

    internal void ApplyDelay(long delay)
    {
        if (delay > 0)
        {
            Unsafe.Unbox<long>(_delay) = delay;
            _headers["x-delay"] = _delay;
        }
        else
        {
            _headers.Remove("x-delay");
        }
    }

    private object HeaderValue(WireString value)
    {
        if (value.Text is { } text)
        {
            return text;
        }

        if (MemoryMarshal.TryGetArray(value.Utf8, out var array) && array.Offset == 0 && array.Count == array.Array!.Length)
        {
            return array.Array;
        }

        // Each in-flight field owns a distinct box until the native publish completes.
        if (_usedSlices == _slices.Count)
        {
            _slices.Add(default(ReadOnlyMemory<byte>));
        }

        var box = _slices[_usedSlices++];
        Unsafe.Unbox<ReadOnlyMemory<byte>>(box) = value.Utf8;
        return box;
    }

    private string ContentType(WireString value)
    {
        if (value.Text is { } text)
        {
            return text;
        }

        foreach (var cached in _contentTypes)
        {
            if (value.Utf8.Span.SequenceEqual(cached.Utf8))
            {
                return cached.Text;
            }
        }

        var decoded = value.ToString();
        var entry = (value.Utf8.ToArray(), decoded);

        if (_contentTypes.Count < CacheCapacity)
        {
            _contentTypes.Add(entry);
        }
        else
        {
            _contentTypes[_nextContentType] = entry;
        }

        _nextContentType = (_nextContentType + 1) % CacheCapacity;
        return decoded;
    }

    internal void Clear()
    {
        while (_usedSlices > 0)
        {
            Unsafe.Unbox<ReadOnlyMemory<byte>>(_slices[--_usedSlices]) = default;
        }

        _headers.PreserveContext = false;
        _headers.Clear();
        Properties.ContentType = null;
        Properties.ContentEncoding = null;
        Properties.Headers = null;
        Properties.DeliveryMode = default;
        Properties.Priority = 0;
        Properties.CorrelationId = null;
        Properties.ReplyTo = null;
        Properties.Expiration = null;
        Properties.MessageId = null;
        Properties.Timestamp = default;
        Properties.Type = null;
        Properties.UserId = null;
        Properties.AppId = null;
        Properties.ClusterId = null;
    }
}

// RabbitMQ.Client 7.3.0 still overwrites creation context through IDictionary's indexer (upstream #2143).
// Keep the original creation context while allowing native confirmation headers and other additions.
internal sealed class RabbitMqHeaders : Dictionary<string, object?>, IDictionary<string, object?>
{
    // False during application configuration. Decide once on the first native context
    // write so a newly injected traceparent does not suppress its own tracestate.
    internal bool? PreserveContext = false;

    object? IDictionary<string, object?>.this[string key]
    {
        get
        {
            return this[key];
        }
        set
        {
            if (key is "traceparent" or "tracestate" && (PreserveContext ??= ContainsKey("traceparent")))
            {
                return;
            }

            this[key] = value;
        }
    }
}

// The batch drains each operation before reusing its properties.
internal sealed class RabbitMqBatchSlot
{
    internal readonly RabbitMqPublisher Publisher;
    private readonly RabbitMqSendOperation _operation = new();
    private SendTracing.SingleSlot? _tracing;
    private RabbitMqSendEndpoint _endpoint = null!;

    internal RabbitMqBatchSlot(IChannel channel)
    {
        Publisher = new(channel);
    }

    internal ValueTask Send(RabbitMqSendEndpoint endpoint, OutgoingMessage message, CancellationToken token, bool trace)
    {
        _endpoint = endpoint;
        return trace && endpoint.TraceEnabled
            ? (_tracing ??= new(Publish)).SendAsync(endpoint.Tracing!, message, token)
            : Publish(message, token);
    }

    private ValueTask Publish(OutgoingMessage message, CancellationToken token)
    {
        return _operation.StartBorrowed(_endpoint, Publisher, message, token);
    }
}
