using System.Buffers;
using System.Collections.Frozen;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Relayer.Pipeline;

namespace Relayer.Serialization;

internal sealed class JsonMessageSerializer : IMessageSerializer, IMessageCodecProvider
{
    private readonly FrozenDictionary<object, Entry> _messageTypes;
    private readonly IReadOnlySet<Type>? _missingMetadata;

    public JsonMessageSerializer(JsonMessageType[] messageTypes, IReadOnlySet<Type>? missingMetadata)
    {
        _missingMetadata = missingMetadata;
        var entries = new Dictionary<object, Entry>(messageTypes.Length, ReferenceEqualityComparer.Instance);
        var pools = new Dictionary<JsonSerializerOptions, WriterPool>(ReferenceEqualityComparer.Instance);

        for (var i = 0; i < messageTypes.Length; i++)
        {
            var typeInfo = messageTypes[i].TypeInfo;

            if (!pools.TryGetValue(typeInfo.Options, out var pool))
            {
                pool = new WriterPool(typeInfo.Options);
                pools.Add(typeInfo.Options, pool);
            }

            entries.Add(messageTypes[i].Key, new Entry(typeInfo, pool));
        }

        _messageTypes = entries.ToFrozenDictionary(ReferenceEqualityComparer.Instance);
    }

    public string ContentType => "application/json";

    internal bool HasMissingMetadata => _missingMetadata is { Count: > 0 };

    internal void ValidateMetadata(Type type)
    {
        if (_missingMetadata?.Contains(type) == true)
        {
            throw MessageTypeRegistry.MissingJsonMetadata(type);
        }
    }

    public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(destination);
        var entry = GetEntry<TMessage>();
        var typeInfo = (JsonTypeInfo<TMessage>)entry.TypeInfo;
        Serialize(message, destination, typeInfo, entry.Pool);
    }

    public Action<TMessage, IBufferWriter<byte>> CreateSerializer<TMessage>()
    {
        var entry = GetEntry<TMessage>();
        var typeInfo = (JsonTypeInfo<TMessage>)entry.TypeInfo;
        return (message, destination) => Serialize(message, destination, typeInfo, entry.Pool);
    }

    private static void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination,
        JsonTypeInfo<TMessage> typeInfo, WriterPool pool)
    {
        var writer = pool.Rent(destination);

        try
        {
            JsonSerializer.Serialize(writer, message, typeInfo);
            writer.Flush();
        }
        finally
        {
            pool.Return(writer);
        }
    }

    public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
    {
        var entry = GetEntry<TMessage>();
        var typeInfo = (JsonTypeInfo<TMessage>)entry.TypeInfo;
        return Deserialize<TMessage>(source, typeInfo, entry.ReaderOptions);
    }

    public Func<ReadOnlySequence<byte>, TMessage> CreateDeserializer<TMessage>()
    {
        var entry = GetEntry<TMessage>();
        var typeInfo = (JsonTypeInfo<TMessage>)entry.TypeInfo;
        return source => Deserialize(source, typeInfo, entry.ReaderOptions);
    }

    private static TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source, JsonTypeInfo<TMessage> typeInfo, JsonReaderOptions options)
    {
        TMessage? message;

        if (source.IsSingleSegment)
        {
            // The reader overload below scans the value once to find its end before it parses it. This one parses
            // once, applies the same reader options from the metadata, and also rejects trailing content.
            message = JsonSerializer.Deserialize(source.FirstSpan, typeInfo);
        }
        else
        {
            var reader = new Utf8JsonReader(source, options);
            message = JsonSerializer.Deserialize(ref reader, typeInfo);

            if (reader.Read())
            {
                throw new JsonException("A message body must contain exactly one JSON value.");
            }
        }

        return message is null ? throw new JsonException("A message body cannot be null.") : message;
    }

    private Entry GetEntry<TMessage>()
    {
        // The generic key is initialized at registration. No reflection, Type lookup or boxing here.
        if (_messageTypes.TryGetValue(JsonMessageType<TMessage>.Key, out var entry))
        {
            return entry;
        }

        throw new InvalidOperationException("No JSON metadata is registered for this message. Register its [Message] type and call AddMessageTypesFromThisAssembly or UseJsonSerializer with a source-generated context.");
    }

    private sealed class Entry(JsonTypeInfo typeInfo, WriterPool pool)
    {
        public JsonTypeInfo TypeInfo
        {
            get;
        } = typeInfo;

        public WriterPool Pool
        {
            get;
        } = pool;

        public JsonReaderOptions ReaderOptions
        {
            get;
        } = new()
        {
            AllowTrailingCommas = typeInfo.Options.AllowTrailingCommas,
            CommentHandling = typeInfo.Options.ReadCommentHandling,
            MaxDepth = typeInfo.Options.MaxDepth
        };
    }

    private sealed class WriterPool(JsonSerializerOptions options)
    {
        private readonly SlotPool<Utf8JsonWriter> _writers = new(Math.Max(1, Environment.ProcessorCount), Math.Max(1, Environment.ProcessorCount));
        private readonly ArrayBufferWriter<byte> _idleDestination = new(1);
        private readonly JsonWriterOptions _options = new()
        {
            Encoder = options.Encoder,
            Indented = options.WriteIndented,
            IndentCharacter = options.IndentCharacter,
            IndentSize = options.IndentSize,
            NewLine = options.NewLine,
            MaxDepth = options.MaxDepth
        };

        public Utf8JsonWriter Rent(IBufferWriter<byte> destination)
        {
            if (_writers.TryRent() is { } writer)
            {
                writer.Reset(destination);
                return writer;
            }

            return new Utf8JsonWriter(destination, _options);
        }

        public void Return(Utf8JsonWriter writer)
        {
            // Reset() alone retains the caller's destination. Detach it even on failure.
            // The idle destination is never written to.
            writer.Reset(_idleDestination);

            if (_writers.TryReturn(writer))
            {
                return;
            }

            writer.Dispose();
        }
    }
}
