using System.Diagnostics;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

internal sealed class RabbitMqSendEndpoint
{
    internal readonly string Destination;
    internal readonly CachedString Exchange;
    internal readonly CachedString RoutingKey;
    internal readonly SendTracing? Tracing;
    private readonly MessageTracing? _tracing;

    internal bool TraceEnabled => _tracing is not null &&
        (_tracing.Source.HasListeners() || Activity.Current is { IdFormat: ActivityIdFormat.W3C });
    internal readonly EndpointTelemetry? Telemetry;
    internal CachedString? DelayedExchange;
    internal TransportCapabilities Capabilities = RabbitMqCapabilities.GetCapabilities("endpoint");

    internal RabbitMqSendEndpoint(string destination, ConnectionFactory factory, MessageTracing? tracing, RelayerInstrumentation? instrumentation,
        Func<RabbitMqSendEndpoint, OutgoingMessage, CancellationToken, ValueTask> send,
        Func<ReadOnlyMemory<OutgoingMessage>, CancellationToken, ValueTask> batch)
    {
        Destination = destination;
        var (exchange, routingKey) = ParseDestination(destination);
        Exchange = new(exchange);
        RoutingKey = new(routingKey);
        _tracing = tracing;
        var name = exchange + ":" + routingKey;
        Telemetry = instrumentation?.CreateEndpoint(new()
        {
            System = "rabbitmq",
            Destination = name,
            OperationName = "send",
            ServerAddress = factory.HostName,
            ServerPort = factory.Port == -1 ? (factory.Ssl.Enabled ? 5671 : 5672) : factory.Port,
        });
        MessagingEndpoint tracingEndpoint = new()
        {
            System = "rabbitmq",
            Destination = name,
            ServerAddress = factory.HostName,
            ServerPort = factory.Port == -1 ? (factory.Ssl.Enabled ? 5671 : 5672) : factory.Port,
            Attributes = routingKey.Length == 0 ? default : new KeyValuePair<string, object?>[] { new("messaging.rabbitmq.destination.routing_key", routingKey) },
        };

        if (tracing is not null)
        {
            Tracing = new(tracing, tracingEndpoint, (message, token) => send(this, message, token), batch, headerNames: new("cloudEvents:"));
        }
    }

    internal static (string Exchange, string RoutingKey) ParseDestination(string destination)
    {
        int separator = destination.IndexOf(':');
        return separator < 0 ? ("", destination) : (destination[..separator], destination[(separator + 1)..]);
    }

    internal async ValueTask InitializeAsync(IConnection connection, RabbitMqTransportOptions options,
        TopologyMode mode, CancellationToken token)
    {
        // AMQP cannot inspect exchange types read-only. Only explicit Provision may verify native plugin support.
        if (mode != TopologyMode.Provision || !options.DelayedExchanges.TryGetValue(Exchange.Value, out var declaration))
        {
            return;
        }

        var channel = await connection.CreateChannelAsync(cancellationToken: token).ConfigureAwait(false);
        await using var lifetime = channel.ConfigureAwait(false);

        try
        {
            await channel.ExchangeDeclareAsync(declaration.Name, "x-delayed-message", declaration.Durable ?? true,
                declaration.AutoDelete ?? false, declaration.Arguments, cancellationToken: token).ConfigureAwait(false);
            DelayedExchange = new(declaration.Name);
            Capabilities = Capabilities with
            {
                MaxDeliveryDelay = TimeSpan.FromMilliseconds((long)uint.MaxValue)
            };
        }
        catch (OperationInterruptedException error) when (error.ShutdownReason is { ReplyCode: 406 or 503 } reason &&
            reason.ReplyText.Contains("unknown exchange type", StringComparison.OrdinalIgnoreCase))
        {
            // An absent plugin has no native delay capability. The core selects its existing durable outbox fallback.
        }
    }

    internal long Delay(DateTimeOffset? deliverAt)
    {
        if (deliverAt is null)
        {
            return 0;
        }

        var milliseconds = Math.Ceiling((deliverAt.Value - DateTimeOffset.UtcNow).TotalMilliseconds);

        if (milliseconds <= 0)
        {
            return 0;
        }

        if (DelayedExchange is null || milliseconds > uint.MaxValue)
        {
            throw new NotSupportedException("RabbitMQ native delayed delivery is unavailable or exceeds the plugin limit. Use an active outbox transaction and a due-row dispatcher.");
        }

        return (long)milliseconds;
    }
}
