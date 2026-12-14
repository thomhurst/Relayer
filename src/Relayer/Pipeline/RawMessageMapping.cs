namespace Relayer.Pipeline;

// Compiled once per consumer. Both native encodings match without decoding on the receive path.
internal sealed class RawMessageMapping(string? header)
{
    private readonly Dictionary<WireString, WireString> _values = new(new ConsumePipeline.WireComparer());
    private readonly HashSet<MessageType> _targets = [];
    private WireString _fixed;

    internal bool RequiresId
    {
        get; private set;
    }

    internal void Add(string? name, string? value, MessageType identity)
    {
        if (name != header || !_fixed.IsEmpty)
        {
            throw new InvalidOperationException("Choose one fixed raw type or map values of one native header per consumer.");
        }

        var wire = new WireString(identity.ToString());

        if (value is null)
        {
            _fixed = wire;
        }
        else if (!_values.TryAdd(new(value), wire) || !_values.TryAdd(WireString.Encode(value), wire))
        {
            throw new InvalidOperationException($"Duplicate raw mapping for '{header}' value '{value}'.");
        }

        _targets.Add(identity);
    }

    internal void Validate(Dictionary<MessageType, ConsumeDelegate> dispatch, bool inbox)
    {
        foreach (var target in _targets)
        {
            if (!dispatch.ContainsKey(target))
            {
                throw new InvalidOperationException($"Add a handler for raw message '{target}' to this consumer.");
            }
        }

        RequiresId = inbox;
    }

    internal WireString Resolve(MessageHeaders headers)
    {
        if (header is null)
        {
            return _fixed;
        }

        return headers.TryGetValue(header, out var value) && _values.TryGetValue(value, out var wire) ? wire : default;
    }

    internal string? Header => header;
}
