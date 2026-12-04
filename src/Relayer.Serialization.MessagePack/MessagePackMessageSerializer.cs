using System.Buffers;
using MessagePack;

namespace Relayer.Serialization.MessagePack;

/// <summary>Serializes MessagePack bodies using explicitly supplied native options.</summary>
/// <remarks>Use <see cref="MessagePackSerializerOptions.DefaultAot"/> for source-generated and built-in formatters.</remarks>
public sealed class MessagePackMessageSerializer : IMessageSerializer
{
    private readonly MessagePackSerializerOptions _options;
    private readonly MessagePackSerializerOptions _valueOptions;

    /// <summary>Uses the supplied native options for the lifetime of this serializer.</summary>
    public MessagePackMessageSerializer(MessagePackSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
        _valueOptions = options.MessageProcessor is null ? options : options with
        {
            MessageProcessor = null
        };
    }

    /// <inheritdoc />
    public string ContentType => "application/x-msgpack";

    /// <inheritdoc />
    public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(destination);

        try
        {
            MessagePackSerializer.Serialize(destination, message, _options);
        }
        catch (Exception error) when (error is not MessagePackSerializationException)
        {
            throw new MessagePackSerializationException("Failed to serialize the message body.", error);
        }
    }

    /// <inheritdoc />
    public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
    {
        try
        {
            if (_options.MessageProcessor is not { } processor)
            {
                return ReadValue<TMessage>(source);
            }

            // Whole-message Deserialize accepts a prefix. Check the native envelope and its decoded value independently.
            if (processor.DefinesMessageBoundaries &&
                (!processor.TryFindMessageEnd(source, out long length) || length != source.Length))
            {
                throw new MessagePackSerializationException("A message body must contain exactly one complete frame.");
            }

            if (!processor.TryDecode(source, out var decoded))
            {
                return ReadValue<TMessage>(source);
            }

            using (decoded)
            {
                if (!processor.DefinesMessageBoundaries)
                {
                    using var envelope = new MessagePackReader(source);
                    envelope.Skip();
                    EnsureEnd(envelope.End);
                }

                if (decoded.TryGetValue(out DecodedMessage.Buffer buffer))
                {
                    return ReadValue<TMessage>(buffer.Sequence);
                }

                if (decoded.TryGetValue(out DecodedMessage.SourceSlice slice))
                {
                    return ReadValue<TMessage>(source.Slice(slice.Offset, slice.Length));
                }

                throw new MessagePackSerializationException("The message processor returned an empty decoded message.");
            }
        }
        catch (Exception error) when (error is not MessagePackSerializationException)
        {
            throw new MessagePackSerializationException("Failed to deserialize the message body.", error);
        }
    }

    private TMessage ReadValue<TMessage>(ReadOnlySequence<byte> source)
    {
        using var reader = new MessagePackReader(source);
        TMessage message = reader.Deserialize<TMessage>(_valueOptions);
        EnsureEnd(reader.End);
        return message is null ? throw new MessagePackSerializationException("A message body cannot be nil.") : message;
    }

    private static void EnsureEnd(bool end)
    {
        if (!end)
        {
            throw new MessagePackSerializationException("A message body must contain exactly one MessagePack value.");
        }
    }
}
