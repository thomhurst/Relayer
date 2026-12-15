using Microsoft.Extensions.DependencyInjection;
using Relayer.RabbitMQ;

namespace Relayer.Tests;

public sealed class RabbitMqDeadLetterSourceTests
{
    [Test]
    [Arguments(null, "orders.dead-letter")]
    [Arguments("orders.errors", "orders.errors")]
    [Arguments(":orders.errors", "orders.errors")]
    [Arguments("errors:orders", "bound.errors")]
    public async Task List_returns_the_dead_letter_queue_of_each_consumer(string? endpoint, string queue)
    {
        await using var provider = Provider(endpoint, new RabbitMqBinding("bound.errors", "errors", "orders"), new RabbitMqBinding("other", "errors", "billing"));
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("rabbit");

        await Assert.That(manager.List().Single()).IsEqualTo(new DeadLetterSource(queue, "orders"));
    }

    [Test]
    public async Task An_exchange_without_a_matching_binding_is_not_listed_and_the_error_explains_how_to_configure_it()
    {
        await using var provider = Provider("errors:orders", new RabbitMqBinding("other", "errors", "billing"));
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("rabbit");

        await Assert.That(manager.List()).IsEmpty();
        await Assert.That(async () => await manager.PeekAsync("orders.errors")).Throws<ArgumentException>()
            .WithMessageContaining("'errors:orders'. Set DeadLetterEndpoint to ':queue-name', or add the binding");
    }

    [Test]
    public async Task Two_consumers_cannot_share_a_dead_letter_queue()
    {
        await using var provider = Provider("errors", ["orders", "billing"]);

        await Assert.That(() => provider.GetRequiredKeyedService<IDeadLetterManager>("rabbit")).Throws<InvalidOperationException>()
            .WithMessageContaining("'errors' has multiple redrive destinations");
    }

    [Test]
    public async Task Invalid_requests_fail_before_the_broker_is_used()
    {
        await using var provider = Provider(null);
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("rabbit");

        await Assert.That(async () => await manager.PeekAsync("orders.dead-letter", 0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.RedriveAsync("orders.dead-letter", maxMessages: 101)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.PurgeAsync("orders")).Throws<ArgumentException>().WithMessageContaining("'orders'");
        await Assert.That(async () => await manager.PeekAsync("orders.dead-letter", cursor: "1")).Throws<ArgumentException>()
            .WithMessageContaining("Omit the cursor");
        await Assert.That(async () => await manager.PeekAsync("orders.dead-letter")).Throws<InvalidOperationException>()
            .WithMessageContaining("Start the application host");
    }

    private static ServiceProvider Provider(string? endpoint, params RabbitMqBinding[] bindings)
    {
        return Provider(endpoint, ["orders"], bindings);
    }

    private static ServiceProvider Provider(string? endpoint, string[] queues, params RabbitMqBinding[] bindings)
    {
        var services = new ServiceCollection();
        services.AddRelayer(builder => builder.RabbitMQ("rabbit", rabbit =>
        {
            rabbit.Options.Configure(options =>
            {
                foreach (var binding in bindings)
                {
                    options.Bindings.Add(binding);
                }
            });

            foreach (var queue in queues)
            {
                rabbit.Consume(queue, consumer =>
                {
                    consumer.Failures(new FailureOptions { DeadLetterEndpoint = endpoint });
                    consumer.Handler<RabbitMqReceiveHandler>();
                });
            }
        }));
        return services.BuildServiceProvider();
    }
}
