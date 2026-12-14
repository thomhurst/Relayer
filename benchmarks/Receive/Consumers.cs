using System.Text.Json;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Paramore.Brighter.MessagingGateway.RMQ.Async;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Rebus.Activation;
using Rebus.Config;
using Rebus.Retry.Simple;
using Rebus.Serialization.Json;
using Rebus.Workers.TplBased;
using Relayer;
using Relayer.RabbitMQ;
using Relayer.Transports;
using Wolverine;
using Wolverine.RabbitMQ;

namespace Receive;

internal sealed class Consumers(Uri uri, string queue, Sample sample)
{
    public Task RunAsync(string receiver)
    {
        return receiver switch
        {
            "native" => NativeAsync(),
            "relayer" => RelayerAsync(),
            "masstransit" => MassTransitAsync(),
            "rebus" => RebusAsync(),
            "wolverine" => WolverineAsync(),
            "brighter" => BrighterAsync(),
            _ => throw new ArgumentException("Unknown receiver.", nameof(receiver))
        };
    }

    private async Task NativeAsync()
    {
        var factory = new ConnectionFactory { Uri = uri };
        await using var connection = await factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.BasicQosAsync(0, 1, false);
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, delivery) =>
        {
            sample.Record(JsonSerializer.Deserialize(delivery.Body.Span, PayloadJson.Default.Payload)!);
            await channel.BasicAckAsync(delivery.DeliveryTag, false);
        };
        var tag = await channel.BasicConsumeAsync(queue, false, consumer);
        await sample.Done;
        await channel.BasicCancelAsync(tag);
    }

    private async Task RelayerAsync()
    {
        var services = new ServiceCollection();
        services.AddSingleton(sample);
        services.AddSingleton<PayloadHandler>();
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("benchmarks.rabbit-receive");
            builder.UseJsonSerializer(PayloadJson.Default);
            builder.RabbitMQ("benchmark", rabbit =>
            {
                rabbit.TopologyMode = TopologyMode.None;
                rabbit.Options.Configure(options => options.ConnectionFactory = new ConnectionFactory { Uri = uri });
                rabbit.Consume(queue, consumer =>
                {
                    consumer.Options.PrefetchCount = 1;
                    consumer.Failures(FailureOptions.None);
                    consumer.Handler<PayloadHandler>();
                });
            });
        });
        await using var provider = services.BuildServiceProvider();
        var hosts = provider.GetServices<IHostedService>().ToArray();

        foreach (var host in hosts)
        {
            await host.StartAsync(default);
        }

        await sample.Done;

        foreach (var host in hosts.Reverse())
        {
            await host.StopAsync(default);
        }
    }

    private async Task MassTransitAsync()
    {
        var bus = Bus.Factory.CreateUsingRabbitMq(cfg =>
        {
            cfg.Host(uri);
            cfg.ReceiveEndpoint(queue, endpoint =>
            {
                endpoint.ConfigureConsumeTopology = false;
                endpoint.PrefetchCount = 1;
                endpoint.ConcurrentMessageLimit = 1;
                endpoint.UseRawJsonDeserializer(RawSerializerOptions.All, isDefault: true);
                endpoint.Handler<Payload>(context =>
                {
                    sample.Record(context.Message);
                    return Task.CompletedTask;
                });
            });
        });
        await bus.StartAsync();
        await sample.Done;
        await bus.StopAsync();
    }

    private async Task RebusAsync()
    {
        using var activator = new BuiltinHandlerActivator();
        activator.Handle<Payload>(message =>
        {
            sample.Record(message);
            return Task.CompletedTask;
        });
        using var bus = Configure.With(activator)
            .Logging(l => l.None())
            .Transport(t => t.UseRabbitMq(uri.AbsoluteUri, queue).Prefetch(1))
            .Serialization(s => s.UseSystemTextJson())
            .Options(o =>
            {
                o.UseTplToReceiveMessages();
                o.SetNumberOfWorkers(1);
                o.SetMaxParallelism(1);
                o.RetryStrategy(maxDeliveryAttempts: 1);
            })
            .Start();
        await sample.Done;
    }

    private async Task WolverineAsync()
    {
        using var host = new HostBuilder()
            .ConfigureServices(services => services.AddSingleton(sample))
            .UseWolverine(options =>
            {
                options.CodeGeneration.TypeLoadMode = JasperFx.CodeGeneration.TypeLoadMode.Dynamic;
                options.Discovery.DisableConventionalDiscovery().IncludeType<InlineHandler>();
                options.UseRabbitMq(uri);
                options.ListenToRabbitQueue(queue).PreFetchCount(1).ProcessInline().DefaultIncomingMessage<Payload>();
            })
            .Build();
        await host.StartAsync();
        await sample.Done;
        await host.StopAsync();
    }

    private async Task BrighterAsync()
    {
        var gateway = new RmqMessagingGatewayConnection
        {
            AmpqUri = new(uri),
            Exchange = new(queue)
        };
        await using var consumer = new RmqMessageConsumer(gateway, new(queue), new Paramore.Brighter.RoutingKey(queue), true, batchSize: 1);

        while (!sample.Done.IsCompleted)
        {
            var messages = await consumer.ReceiveAsync(TimeSpan.FromMilliseconds(25));
            var message = messages.Single();

            if (message.IsEmpty)
            {
                continue;
            }

            sample.Record(JsonSerializer.Deserialize(message.Body.Memory.Span, PayloadJson.Default.Payload)!);
            await consumer.AcknowledgeAsync(message);
        }
    }
}

public sealed class InlineHandler
{
    public static void Handle(Payload message, Sample sample)
    {
        sample.Record(message);
    }
}

public sealed class PayloadHandler(Sample sample) : IHandler<Payload>
{
    public ValueTask HandleAsync(Payload message, Relayer.MessageContext context, CancellationToken cancellationToken)
    {
        sample.Record(message);
        return default;
    }
}
