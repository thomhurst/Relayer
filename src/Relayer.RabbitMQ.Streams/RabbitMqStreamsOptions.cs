using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace Relayer.RabbitMQ.Streams;

/// <summary>Native stream-system configuration and explicit topology declarations.</summary>
public sealed class RabbitMqStreamsOptions
{
    /// <summary>Passed unchanged to the owned native StreamSystem. Authentication, TLS and recovery remain native.</summary>
    public StreamSystemConfig Configuration
    {
        get; set;
    } = new();

    /// <summary>Whether consumers start with the host. Otherwise start them through the keyed IConsumerControl.</summary>
    public bool AutoStartConsumers
    {
        get; set;
    } = true;

    /// <summary>Adjusts every native producer configuration, for example <c>config => config with { MaxInFlight = 5000 }</c>.</summary>
    /// <remarks>Relayer supplies ConfirmationHandler and super-stream routing by ordering key.</remarks>
    public Func<ProducerConfig, ProducerConfig>? ConfigureProducer
    {
        get; set;
    }

    /// <summary>Streams to validate or provision. Name-only declarations check existence only.</summary>
    public IList<RabbitMqStream> Streams
    {
        get;
    } = [];

    /// <summary>Super streams to validate or provision. Name-only declarations check for native partitions.</summary>
    public IList<RabbitMqSuperStream> SuperStreams
    {
        get;
    } = [];
}

/// <summary>Consumer identity, checkpoint interval and native reliable-consumer configuration.</summary>
public sealed class RabbitMqStreamsConsumerOptions
{
    /// <summary>The required native consumer reference. The broker stores this consumer's offsets under it.</summary>
    /// <remarks>Run one application instance per reference. Every instance receives every message of the stream.</remarks>
    public string? Reference
    {
        get; set;
    }

    /// <summary>How often completed offsets are stored on the broker. A graceful stop always stores the final offset.</summary>
    /// <remarks>After a crash, messages completed since the last stored offset are delivered again.</remarks>
    public TimeSpan CheckpointInterval
    {
        get; set;
    } = TimeSpan.FromSeconds(5);

    /// <summary>Adjusts the native consumer configuration, for example <c>config => config with { InitialCredits = 10 }</c>.</summary>
    /// <remarks>
    /// Relayer starts a reference without a stored offset at the first message in the stream; set OffsetSpec to change that.
    /// Relayer supplies MessageHandler and SubscriptionListener and stores the offsets.
    /// Single active consumers and manual credits are not supported.
    /// </remarks>
    public Func<ConsumerConfig, ConsumerConfig>? ConfigureConsumer
    {
        get; set;
    }
}

/// <summary>A stream name and optional native create-only specification.</summary>
public sealed record RabbitMqStream(string Name)
{
    /// <summary>Passed unchanged to CreateStream in Provision mode. Its Name must match this declaration.</summary>
    /// <remarks>Validate cannot read retention or other settings and reports configuration equivalence as unavailable.</remarks>
    public StreamSpec? Configuration
    {
        get; init;
    }
}

/// <summary>A super-stream name and optional native create-only specification.</summary>
public sealed record RabbitMqSuperStream(string Name)
{
    /// <summary>Passed unchanged to CreateSuperStream in Provision mode. Its Name must match this declaration.</summary>
    /// <remarks>The native API cannot verify configuration equivalence for an existing super stream.</remarks>
    public SuperStreamSpec? Configuration
    {
        get; init;
    }
}
