using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using Dekaf.Consumer;
using Dekaf.Serialization;
using Relayer.Transports;

namespace Relayer.Kafka;

/// <summary>A borrowed Kafka record, valid only while the receive callback runs.</summary>
/// <param name="Result">The untouched native record.</param>
/// <param name="PartitionId">The native partition identifier.</param>
public readonly record struct KafkaDelivery(ConsumeResult<byte[], byte[]> Result, string PartitionId)
{
    private readonly ConsumeResult<byte[], byte[]> _result = Result;

    /// <summary>The untouched native record.</summary>
    public ConsumeResult<byte[], byte[]> Result
    {
        get
        {
            return _result;
        }
        init
        {
            _result = value;
        }
    }

    // The native record is a large struct. The receive path reads it in place instead of copying it for every read.
    [UnscopedRef]
    internal ref readonly ConsumeResult<byte[], byte[]> Record => ref _result;

    // Only failure copies need an owned snapshot. Each native read can allocate a lazy view.
    internal IReadOnlyList<Header> Headers => Result.Headers;
}

/// <summary>Reads the native Kafka binary CloudEvents binding through borrowed native header lookups and the borrowed body.</summary>
public readonly struct KafkaMessageBinding : IMessageBinding<KafkaDelivery>
{
    /// <inheritdoc />
    public static ReadOnlySequence<byte> GetBody(KafkaDelivery message)
    {
        return new(message.Result.Value ?? []);
    }

    /// <inheritdoc />
    public static bool IsTombstone(KafkaDelivery message)
    {
        return message.Result.Value is null;
    }

    /// <inheritdoc />
    public static WireString? GetTombstoneKey(KafkaDelivery message)
    {
        return message.Result.IsKeyNull ? null : new WireString(message.Result.Key!);
    }

    /// <inheritdoc />
    public static int? GetDeliveryCount(KafkaDelivery message)
    {
        return null;
    }

    /// <inheritdoc />
    public static string GetPartitionId(KafkaDelivery message)
    {
        return message.PartitionId;
    }

    /// <inheritdoc />
    public static bool TryGetHeader(KafkaDelivery message, string name, out WireString value)
    {
        return TryReadHeader(in message, name, out value);
    }

    static bool IMessageBinding<KafkaDelivery>.TryGetHeader<TBinding>(in KafkaDelivery message, string name, out WireString value)
    {
        return TryReadHeader(in message, name, out value);
    }

    static ReadOnlySequence<byte> IMessageBinding<KafkaDelivery>.GetBody<TBinding>(in KafkaDelivery message)
    {
        return new(message.Record.Value ?? []);
    }

    static bool IMessageBinding<KafkaDelivery>.IsTombstone<TBinding>(in KafkaDelivery message)
    {
        return message.Record.Value is null;
    }

    private static bool TryReadHeader(in KafkaDelivery message, string name, out WireString value)
    {
        // Dekaf's borrowed lookup avoids copying every header; the delivery is itself borrowed.
        if (message.Record.TryGetHeader(name, out var header))
        {
            value = new(header.Value);
            return true;
        }

        value = default;
        return false;
    }

    /// <inheritdoc />
    public static void EnrichActivity(Activity activity, KafkaDelivery message)
    {
        var record = message.Result;
        activity.SetTag("messaging.kafka.offset", record.Offset);

        if (!record.IsKeyNull)
        {
            activity.SetTag("messaging.kafka.message.key", Encoding.UTF8.GetString(record.Key!));
        }

        if (record.Value is null)
        {
            activity.SetTag("messaging.kafka.message.tombstone", true);
        }
    }
}

/// <summary>A struct view over the pooled native feature. Do not retain it beyond processing.</summary>
public readonly struct KafkaConsumeFeature
{
    private readonly NativeMessage<KafkaDelivery> _native;

    internal KafkaConsumeFeature(NativeMessage<KafkaDelivery> native)
    {
        _native = native;
    }

    /// <summary>The native Dekaf record, including its headers, key, partition and offset.</summary>
    public ConsumeResult<byte[], byte[]> ConsumeResult => _native.Message.Result;
}

/// <summary>Typed access to the current native Kafka delivery.</summary>
public static class KafkaContextExtensions
{
    /// <summary>Returns a borrowed view of the native record; throws for another transport.</summary>
    public static KafkaConsumeFeature Kafka(this MessageContext context)
    {
        return new(context.Features.GetRequired<NativeMessage<KafkaDelivery>>());
    }
}
