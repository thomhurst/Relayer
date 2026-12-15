using System.Buffers;
using System.Diagnostics;
using RabbitMQ.Stream.Client;
using Relayer.Transports;
using NativeContext = RabbitMQ.Stream.Client.MessageContext;

namespace Relayer.RabbitMQ.Streams;

/// <summary>A borrowed native stream delivery. Valid until the receive callback completes.</summary>
/// <param name="Stream">The stream, or the partition stream of a super stream.</param>
/// <param name="Consumer">The native consumer. Relayer stores its offsets; do not store them from a handler.</param>
/// <param name="Context">The native offset, timestamp and chunk information.</param>
/// <param name="Message">The untouched native message.</param>
public readonly record struct RabbitMqStreamDelivery(string Stream, RawConsumer Consumer, NativeContext Context, Message Message)
{
    internal string? PartitionId
    {
        get; init;
    }
}

/// <summary>Reads stream payloads and binary CloudEvents application properties without copying them.</summary>
public readonly struct RabbitMqStreamBinding : IMessageBinding<RabbitMqStreamDelivery>
{
    /// <inheritdoc />
    public static ReadOnlySequence<byte> GetBody(RabbitMqStreamDelivery message)
    {
        return message.Message.Data.Contents;
    }

    /// <inheritdoc />
    public static int? GetDeliveryCount(RabbitMqStreamDelivery message)
    {
        return null;
    }

    /// <inheritdoc />
    public static string? GetPartitionId(RabbitMqStreamDelivery message)
    {
        return message.PartitionId;
    }

    /// <inheritdoc />
    public static bool TryGetHeader(RabbitMqStreamDelivery message, string name, out WireString value)
    {
        if (name == "content-type" && message.Message.Properties?.ContentType is { } contentType)
        {
            value = new(contentType);
            return true;
        }

        if (message.Message.ApplicationProperties?.TryGetValue(name, out var native) == true)
        {
            return TryRead(native, out value);
        }

        value = default;
        return false;
    }

    /// <inheritdoc />
    public static void EnrichActivity(Activity activity, RabbitMqStreamDelivery message)
    {
        activity.SetTag("relayer.rabbitmq.stream.offset", (long)message.Context.Offset);
    }

    internal static bool TryRead(object? native, out WireString value)
    {
        switch (native)
        {
            case string text:
                value = new(text);
                return true;
            case byte[] bytes:
                value = new(bytes);
                return true;
            default:
                value = default;
                return false;
        }
    }
}

/// <summary>Typed native access for stream handlers and sends.</summary>
public static class RabbitMqStreamsMessageExtensions
{
    /// <summary>Returns the untouched native delivery. Do not retain it after processing.</summary>
    public static RabbitMqStreamDelivery RabbitMQStreams(this MessageContext context)
    {
        return context.Features.GetRequired<NativeMessage<RabbitMqStreamDelivery>>().Message;
    }

    /// <summary>Customizes the native message immediately before a confirmed publish. The message is borrowed until then.</summary>
    /// <remarks>Relayer writes the envelope headers afterward, so they win over an application property with the same name.</remarks>
    public static SendOptions RabbitMQStreams(this SendOptions options, Action<Message> configure)
    {
        return options.ConfigureNative(configure);
    }
}
