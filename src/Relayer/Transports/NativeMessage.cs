namespace Relayer.Transports;

/// <summary>A native delivery feature reused with the receive context.</summary>
/// <remarks>Do not retain this feature or its message beyond processing. Native access does not copy or box the message.</remarks>
public sealed class NativeMessage<TIncoming>
{
    private TIncoming _message = default!;

    internal NativeMessage()
    {
    }

    /// <summary>Creates a feature for a native message, for example to set on a test context's features.</summary>
    /// <remarks>Transports reuse pooled instances; this constructor is for tests and custom transports.</remarks>
    public NativeMessage(TIncoming message)
    {
        _message = message;
    }

    /// <summary>The untouched object or value supplied by the native receive callback.</summary>
    public TIncoming Message
    {
        get
        {
            return _message;
        }
        internal set
        {
            _message = value;
        }
    }

    // The pipeline reads and writes large struct deliveries in place instead of copying them through the property.
    internal ref TIncoming Borrowed => ref _message;

    /// <summary>The resolved native settlement. Set only after durable failure handling or successful manual settlement.</summary>
    /// <remarks>Defaults to Complete. A native transport extension sets SettledByHandler after manual settlement succeeds.</remarks>
    public Disposition Disposition
    {
        get; set;
    } = Disposition.Complete;

    internal void Clear()
    {
        _message = default!;

        // Most deliveries keep the default, and checking is cheaper than storing the large struct.
        if (Disposition.Kind != DispositionKind.Complete)
        {
            Disposition = Disposition.Complete;
        }
    }
}
