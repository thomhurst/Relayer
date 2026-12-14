using MassTransit;
using MassTransit.Serialization;
using RabbitMQ.Client;
using Rebus.Activation;
using Rebus.Config;
using Rebus.RabbitMq;
using Rebus.Serialization.Json;
using Relayer.Benchmarks;

var comparison = new RabbitMqSendBenchmarks();
switch (args)
{
    case ["native" or "relayer"]:
        await comparison.CompareAsync(args[0]);
        break;
    case ["rebus"]:
        using (var activator = new BuiltinHandlerActivator())
        {
            await comparison.CompareAsync("rebus", (uri, queue, order) =>
            {
                var bus = Configure.With(activator)
                    .Logging(logging => logging.None())
                    .Transport(t => t.UseRabbitMqAsOneWayClient(uri.AbsoluteUri)
                        .Declarations(false, false, false)
                        .ExchangeNames("")
                        .SetPublisherConfirms(true)
                        .CustomizeConnectionFactory(factory =>
                        {
                            ((ConnectionFactory)factory).AutomaticRecoveryEnabled = false;
                            return factory;
                        })
                        .Mandatory((_, _) => throw new InvalidOperationException("Unroutable send.")))
                    .Serialization(s => s.UseSystemTextJson())
                    .Start();
                return Task.FromResult<Func<ValueTask>>(() => new(bus.Advanced.Routing.Send(queue, order,
                    new Dictionary<string, string> { [RabbitMqHeaders.Mandatory] = "true" })));
            });
        }

        break;
    case ["masstransit"]:
        IBusControl? control = null;
        try
        {
            await comparison.CompareAsync("masstransit", async (uri, queue, order) =>
            {
                control = Bus.Factory.CreateUsingRabbitMq(cfg =>
                {
                    cfg.Host(uri, host => host.PublisherConfirmation = true);
                    // Each sample owns its process. Match the benchmark serializer on the wire.
                    cfg.UseRawJsonSerializer(isDefault: true);
                    SystemTextJsonMessageSerializer.Options.PropertyNamingPolicy = null;
                    SystemTextJsonMessageSerializer.Options.WriteIndented = false;
                });
                await control.StartAsync();
                var endpoint = await control.GetSendEndpoint(new Uri($"queue:{queue}"));
                return () => new(endpoint.Send(order, context => context.GetPayload<RabbitMqSendContext>().Mandatory = true));
            });
        }
        finally
        {
            if (control is not null)
            {
                await control.StopAsync();
            }
        }

        break;
    default:
        throw new ArgumentException("Expected native, relayer, rebus or masstransit.");
}
