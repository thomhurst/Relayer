using RabbitMQ.Stream.Client.Reliable;

namespace Relayer.RabbitMQ.Streams;

/// <summary>The broker rejected a publish, or did not confirm it before the native TimeoutMessageAfter.</summary>
/// <remarks>After ClientTimeoutError the broker may still have stored the message.</remarks>
public sealed class RabbitMqStreamsPublishException : Exception
{
    internal RabbitMqStreamsPublishException(string destination, ConfirmationStatus status)
        : base($"RabbitMQ stream '{destination}' did not confirm the message: {status}.")
    {
        Status = status;
    }

    /// <summary>The native confirmation status.</summary>
    public ConfirmationStatus Status
    {
        get;
    }
}
