using RabbitMQ.Client;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

// One queue-scoped operation set per consumer; native routing keys are unconstrained user data.
internal sealed class RabbitMqReceiveEndpoint
{
    internal MessageOperationTracing Process
    {
        get;
    }

    internal RabbitMqSettlement Settlement
    {
        get;
    }

    internal RabbitMqReceiveEndpoint(MessageTracing tracing, string queue, ConnectionFactory? factory = null)
    {
        var endpoint = new MessagingEndpoint
        {
            System = "rabbitmq",
            Destination = queue,
            ClientId = factory?.ClientProvidedName,
            ServerAddress = factory?.HostName,
            // The native endpoint resolves an unset port to the AMQP or AMQPS default.
            ServerPort = factory?.Endpoint.Port,
        };
        Process = new(tracing, endpoint, MessagingOperation.Process);
        Settlement = new(tracing, endpoint);
    }
}
