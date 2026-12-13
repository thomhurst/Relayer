using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;
using Relayer.Transports;

namespace Relayer.AzureServiceBus;

// Retain at most 256 idle containers; callers clear borrowed state before returning it.
internal sealed class ServiceBusPool<T>(Func<T> create) where T : class
{
    internal const int Capacity = 256;
    private readonly SlotPool<T> _items = new(capacity: Capacity);

    internal T Rent()
    {
        return _items.TryRent() ?? create();
    }

    internal void Return(T state)
    {
        _items.TryReturn(state);
    }
}

internal sealed class ServiceBusSendState
{
    private readonly ReadOnlyMemory<byte>[] _data = new ReadOnlyMemory<byte>[1];
    private readonly AmqpMessageBody _body;

    private HeaderText _type;
    private HeaderText _source;
    private HeaderText _contentType;

    internal ServiceBusMessage Message
    {
        get;
    }

    internal ServiceBusSendState()
    {
        _body = AmqpMessageBody.FromData(_data);
        Message = new(new AmqpAnnotatedMessage(_body));
    }

    internal void Prepare(OutgoingMessage outgoing, string[]? subjectHeaders = null, string[]? idHeaders = null,
        ServiceBusRouteCallback[]? routeCallbacks = null)
    {
        _data[0] = outgoing.Body;

        if (outgoing.OrderingKey is { } key)
        {
            Message.SessionId = key.ToString();
        }

        if (outgoing.DeliverAt is { } scheduled)
        {
            Message.ScheduledEnqueueTime = scheduled;
        }
        // Route callbacks run first, so a per-send callback can override them.
        if (routeCallbacks is { Length: > 0 })
        {
            ApplyRouteCallback(outgoing, routeCallbacks);
        }

        outgoing.ApplyNative(Message);
        // The original envelope and creation context take precedence over a native callback, except Subject and MessageId:
        // a callback that sets either keeps it. Otherwise the envelope id becomes the native MessageId so broker duplicate
        // detection drops a redispatched copy.
        foreach (var header in outgoing.Headers.Span)
        {
            if (header.Key == "content-type")
            {
                Message.ContentType = header.Value.CachedText ?? _contentType.Decode(header.Value);
            }
            else
            {
                var value = header.Value.CachedText ?? Decode(header.Key, header.Value);
                Message.ApplicationProperties[header.Key] = value;
                // A native callback's Subject wins; otherwise the message type drives subscription filters.
                if (Matches(subjectHeaders, header.Key) && Message.Subject is null)
                {
                    Message.Subject = value;
                }

                if (Matches(idHeaders, header.Key) && Message.MessageId is null)
                {
                    Message.MessageId = value;
                }
            }
        }
    }

    private static bool Matches(string[]? names, string key)
    {
        return names switch
        {
            null or [] => false,
            [var name] => name == key,
            _ => Array.IndexOf(names, key) >= 0
        };
    }

    private string Decode(string key, WireString value)
    {
        return key switch
        {
            "cloudEvents:specversion" when value.Utf8.Span.SequenceEqual("1.0"u8) => "1.0",
            "cloudEvents:type" => _type.Decode(value),
            "cloudEvents:source" => _source.Decode(value),
            _ => value.ToString()
        };
    }

    // A leased message owns two short values per invariant, enough for alternating routes.
    // Never retain borrowed row storage or keep allocating keys for high-cardinality values.
    private struct HeaderText
    {
        private byte[]? _first;
        private string? _firstText;
        private byte[]? _second;
        private string? _secondText;

        internal string Decode(WireString value)
        {
            var bytes = value.Utf8.Span;

            if (bytes.Length is 0 or > 256)
            {
                return value.ToString();
            }

            if (bytes.SequenceEqual(_first))
            {
                return _firstText!;
            }

            if (bytes.SequenceEqual(_second))
            {
                return _secondText!;
            }

            var text = value.ToString();

            if (_first is null)
            {
                _first = bytes.ToArray();
                _firstText = text;
            }
            else if (_second is null)
            {
                _second = bytes.ToArray();
                _secondText = text;
            }

            return text;
        }
    }

    private void ApplyRouteCallback(OutgoingMessage outgoing, ServiceBusRouteCallback[] routeCallbacks)
    {
        foreach (var header in outgoing.Headers.Span)
        {
            foreach (var route in routeCallbacks)
            {
                if (header.Key != route.TypeHeader || !route.Matches(header.Value))
                {
                    continue;
                }

                route.Configure(outgoing, Message);
                return;
            }
        }
    }

    internal void Clear()
    {
        var raw = Message.GetRawAmqpMessage();
        _data[0] = default;
        raw.Body = _body;

        if (raw.HasSection(AmqpMessageSection.ApplicationProperties))
        {
            raw.ApplicationProperties.Clear();
        }

        if (raw.HasSection(AmqpMessageSection.MessageAnnotations))
        {
            raw.MessageAnnotations.Clear();
        }

        if (raw.HasSection(AmqpMessageSection.DeliveryAnnotations))
        {
            raw.DeliveryAnnotations.Clear();
        }

        if (raw.HasSection(AmqpMessageSection.Footer))
        {
            raw.Footer.Clear();
        }

        if (raw.HasSection(AmqpMessageSection.Header))
        {
            var header = raw.Header;
            header.DeliveryCount = null;
            header.Durable = null;
            header.FirstAcquirer = null;
            header.Priority = null;
            header.TimeToLive = null;
        }

        if (!raw.HasSection(AmqpMessageSection.Properties))
        {
            return;
        }

        var properties = raw.Properties;
        properties.AbsoluteExpiryTime = null;
        properties.ContentEncoding = null;
        properties.ContentType = null;
        properties.CorrelationId = null;
        properties.CreationTime = null;
        properties.GroupId = null;
        properties.GroupSequence = null;
        properties.MessageId = null;
        properties.ReplyTo = null;
        properties.ReplyToGroupId = null;
        properties.Subject = null;
        properties.To = null;
        properties.UserId = null;
    }
}

/// <summary>A route's native callback and the CloudEvents type header that identifies the route's sends.</summary>
internal sealed class ServiceBusRouteCallback(string typeHeader, string type, Action<OutgoingMessage, ServiceBusMessage> configure)
{
    private readonly byte[] _typeUtf8 = System.Text.Encoding.UTF8.GetBytes(type);

    internal string TypeHeader
    {
        get;
    } = typeHeader;

    internal Action<OutgoingMessage, ServiceBusMessage> Configure
    {
        get;
    } = configure;

    internal bool Matches(WireString value)
    {
        return value.Text is { } text
                ? string.Equals(text, type, StringComparison.Ordinal)
                : value.Utf8.Span.SequenceEqual(_typeUtf8);
    }
}
