using Relayer;
using Relayer.AzureServiceBus;
using Relayer.Kafka;

internal static class SampleMessaging
{
    internal static void Register(IServiceCollection services, IConfiguration configuration, string role)
    {
        services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();

            if (role == "api")
            {
                relayer.Kafka("events", kafka =>
                {
                    kafka.UseAspireConnection(configuration, "kafka");
                    kafka.TopologyMode = TopologyMode.None; // Local broker allows automatic topic creation.
                    kafka.Send<KafkaOrder>("orders");
                });
            }

            relayer.ServiceBus("commands", bus =>
            {
                bus.UseAspireConnection(configuration, "servicebus");
                bus.Options.Configure(options => options.Queues.Add(new("billing-orders")));

                if (role == "billing")
                {
                    bus.Consume("billing-orders", consumer =>
                    {
                        consumer.Failures(new FailureOptions { RetryDelays = [TimeSpan.FromMilliseconds(200)] });
                        consumer.Handler<BillingHandler>();
                    });
                }
                else
                {
                    bus.Send<BillingOrder>("billing-orders");

                    if (role == "api")
                    {
                        bus.Options.Configure(options => options.Queues.Add(new("orders")));
                        bus.Send<ServiceBusOrder>("orders");
                    }
                }
            });
        });
    }
}
