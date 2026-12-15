using RabbitMQ.Stream.Client;

namespace Relayer.RabbitMQ.Streams;

// The broker decides whether a name is a stream or a super stream, so a route or consumer does not repeat it.
internal sealed record RabbitMqStreamEndpoint(bool IsSuperStream, string[] Partitions)
{
    internal static async Task<RabbitMqStreamEndpoint> ResolveAsync(StreamSystem system, string name)
    {
        if (await system.StreamExists(name).ConfigureAwait(false))
        {
            return new(false, [name]);
        }

        if (await system.SuperStreamExists(name).ConfigureAwait(false) &&
            await system.QueryPartition(name).ConfigureAwait(false) is { Length: > 0 } partitions)
        {
            return new(true, partitions);
        }

        throw new InvalidOperationException($"RabbitMQ stream or super stream '{name}' does not exist. Declare it in Options.Streams or Options.SuperStreams with native Configuration and select TopologyMode.Provision, or create it externally.");
    }

    // Native entities run background loops for their lifetime. They must not capture the caller's activity or other ambient state.
    internal static Task<T> CreateDetachedAsync<T>(Func<Task<T>> create)
    {
        if (ExecutionContext.IsFlowSuppressed())
        {
            return Task.Run(create);
        }

        using (ExecutionContext.SuppressFlow())
        {
            return Task.Run(create);
        }
    }
}
