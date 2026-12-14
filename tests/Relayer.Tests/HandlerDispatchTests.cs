using Relayer.Transports;
using Relayer.Pipeline;
#pragma warning disable RLY001 // Dispatch-only fixtures use primitive messages and do not send wire messages.
using Microsoft.Extensions.DependencyInjection;

namespace Relayer.Tests;

public class HandlerDispatchTests
{
    [Test]
    public async Task Direct_batch_iteration_preserves_delivery_order_and_contexts_on_each_pass()
    {
        using var provider = new ServiceCollection().BuildServiceProvider();
        var first = new TestContext(provider);
        var second = new TestContext(provider);
        var batch = new Batch<int>([new(42, first), new(7, second)]);

        for (var pass = 0; pass < 2; pass++)
        {
            var deliveries = new List<BatchItem<int>>();

            foreach (var item in batch)
            {
                deliveries.Add(item);
            }

            await Assert.That(deliveries.Count).IsEqualTo(2);
            await Assert.That(deliveries[0].Message).IsEqualTo(42);
            await Assert.That(deliveries[0].Context).IsSameReferenceAs(first);
            await Assert.That(deliveries[1].Message).IsEqualTo(7);
            await Assert.That(deliveries[1].Context).IsSameReferenceAs(second);
        }
    }

    [Test]
    public async Task Direct_iteration_of_an_empty_batch_yields_no_items()
    {
        var batch = new Batch<int>([]);
        var count = 0;

        foreach (var _ in batch)
        {
            count++;
        }

        await Assert.That(count).IsEqualTo(0);
    }

    [Test]
    public async Task Consumer_only_registration_supports_single_batch_and_closed_generic_dispatch()
    {
        var services = new ServiceCollection();
        services.AddScoped<ScopedDependency>();
        services.AddRelayer(r => r.AddTransport<BuilderTests.BrokerOptions, BuilderTests.ConsumerOptions>(
            "events", b => b.Consume("orders", c => c.Handler<SingleHandler>().Handler<MultipleHandler>()
                .Handler<GenericHandler<int>>().Handler<SingleHandler>().Concurrency(2))));
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        using var scope = provider.CreateScope();
        var registry = provider.GetRequiredService<HandlerRegistry>();
        var single = registry.GetHandler<int, SingleHandler>();
        var handler = (SingleHandler)single.Resolve(scope.ServiceProvider);
        var context = new TestContext(scope.ServiceProvider);
        await single.DispatchAsync(handler, 42, context, default);
        var batch = registry.GetBatchHandler<int, MultipleHandler>();
        var batchHandler = (MultipleHandler)batch.Resolve(scope.ServiceProvider);
        var messages = new Batch<int>([new(1, context), new(2, context)]);
        await registry.GetHandler<string, MultipleHandler>().DispatchAsync(batchHandler, "hello", context, default);
        var result = await batch.DispatchAsync(batchHandler, messages, default);

        await Assert.That(registry.Descriptors.Count).IsEqualTo(5);
        await Assert.That(handler.Message).IsEqualTo(42);
        await Assert.That(handler.Dependency).IsSameReferenceAs(scope.ServiceProvider.GetRequiredService<ScopedDependency>());
        await Assert.That(batchHandler.Text).IsEqualTo("hello");
        await Assert.That(result).IsSameReferenceAs(batchHandler.Result);
        var generic = registry.GetHandler<int, GenericHandler<int>>();
        await generic.DispatchAsync(generic.Resolve(scope.ServiceProvider), 7, context, default);
        await Assert.That(provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0].Handlers.Count)
            .IsEqualTo(3);
    }

    [Test]
    public async Task Explicit_registration_selects_only_requested_handlers_and_is_idempotent()
    {
        var services = new ServiceCollection();
        services.AddRelayer(r => r.AddTransport<object, object>("events", b => b.Consume("orders", c => c.Handler<SingleHandler>().Handler<SingleHandler>())));
        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<HandlerRegistry>();

        await Assert.That(registry.Descriptors.Count).IsEqualTo(1);
        await Assert.That(registry.GetHandler<int, SingleHandler>().HandlerType).IsEqualTo(typeof(SingleHandler));
        await Assert.That(() => registry.GetHandler<int, OtherHandler>()).Throws<InvalidOperationException>();
        await Assert.That(() => registry.Add(registry.Descriptors[0])).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Inherited_handlers_bind_only_to_their_selected_consumers()
    {
        var services = new ServiceCollection();
        services.AddRelayer(r => r.AddTransport<object, object>("events", transport =>
        {
            transport.Consume("first", c => c.Handler<DerivedHandler>());
            transport.Consume("second", c => c.Handler<OtherHandler>());
        }));
        await using var provider = services.BuildServiceProvider();
        var consumers = provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers;
        var registry = provider.GetRequiredService<HandlerRegistry>();

        await Assert.That(consumers[0].Handlers).IsEquivalentTo(new[] { typeof(DerivedHandler) });
        await Assert.That(consumers[1].Handlers).IsEquivalentTo(new[] { typeof(OtherHandler) });
        await Assert.That(registry.GetHandler<int, DerivedHandler>()).IsNotNull();
        await Assert.That(registry.GetHandler<int, OtherHandler>()).IsNotNull();
    }

    [Test]
    public async Task Resolution_uses_message_scope_and_preserves_custom_registration()
    {
        var services = new ServiceCollection();
        services.AddScoped<ScopedDependency>();
        services.AddScoped<SingleHandler>(p => new SingleHandler(p.GetRequiredService<ScopedDependency>()));
        services.AddRelayer(r => r.AddTransport<object, object>("events", b => b.Consume("orders", c => c.Handler<SingleHandler>())));
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var descriptor = provider.GetRequiredService<HandlerRegistry>().GetHandler<int, SingleHandler>();
        using var firstScope = provider.CreateScope();
        using var secondScope = provider.CreateScope();
        var first = (SingleHandler)descriptor.Resolve(firstScope.ServiceProvider);
        var second = (SingleHandler)descriptor.Resolve(secondScope.ServiceProvider);

        await Assert.That(descriptor.Resolve(firstScope.ServiceProvider)).IsSameReferenceAs(first);
        await Assert.That(first.Dependency).IsSameReferenceAs(firstScope.ServiceProvider.GetRequiredService<ScopedDependency>());
        await Assert.That(first).IsNotSameReferenceAs(second);
    }

    [Test]
    public async Task Typed_dispatch_forwards_message_context_cancellation_and_incomplete_ValueTask()
    {
        var services = new ServiceCollection();
        services.AddRelayer(r => r.AddTransport<object, object>("events", b => b.Consume("orders", c => c.Handler<SingleHandler>())));
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        using var cancellation = new CancellationTokenSource();
        var descriptor = provider.GetRequiredService<HandlerRegistry>().GetHandler<int, SingleHandler>();
        var handler = (SingleHandler)descriptor.Resolve(scope.ServiceProvider);
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        handler.Pending = new ValueTask(completion.Task);
        var context = new TestContext(scope.ServiceProvider);

        var pending = descriptor.DispatchAsync(handler, 42, context, cancellation.Token);

        await Assert.That(pending.IsCompleted).IsFalse();
        await Assert.That(handler.Message).IsEqualTo(42);
        await Assert.That(handler.Context).IsSameReferenceAs(context);
        await Assert.That(handler.Cancellation).IsEqualTo(cancellation.Token);
        completion.SetResult();
        await pending;
    }

    [Test]
    public async Task Batch_and_explicit_interface_dispatch_preserve_results_and_exceptions()
    {
        var services = new ServiceCollection();
        services.AddRelayer(r => r.AddTransport<object, object>("events", b => b.Consume("orders", c => c.Handler<MultipleHandler>())));
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var registry = provider.GetRequiredService<HandlerRegistry>();
        var single = registry.GetHandler<string, MultipleHandler>();
        var batch = registry.GetBatchHandler<int, MultipleHandler>();
        var handler = (MultipleHandler)batch.Resolve(scope.ServiceProvider);
        var context = new TestContext(scope.ServiceProvider);
        var messages = new Batch<int>([new(1, context), new(2, context)]);
        using var cancellation = new CancellationTokenSource();

        await single.DispatchAsync(handler, "hello", context, cancellation.Token);
        var result = await batch.DispatchAsync(handler, messages, cancellation.Token);

        await Assert.That(handler.Text).IsEqualTo("hello");
        await Assert.That(handler.Batch).IsSameReferenceAs(messages);
        await Assert.That(handler.Cancellation).IsEqualTo(cancellation.Token);
        await Assert.That(result).IsSameReferenceAs(handler.Result);
        await Assert.That(result.Error).IsSameReferenceAs(handler.Error);
        await Assert.That(async () => await registry.GetHandler<int, MultipleHandler>()
            .DispatchAsync(handler, 1, context, default)).Throws<InvalidOperationException>().WithMessage("handler failed");
    }

    [Test]
    public async Task Explicit_closed_generic_handlers_are_discovered()
    {
        var services = new ServiceCollection();
        services.AddRelayer(r => r.AddTransport<object, object>("events", b => b.Consume("orders", c => c.Handler<GenericHandler<int>>())));
        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<HandlerRegistry>();
        await Assert.That(registry.GetHandler<int, GenericHandler<int>>()).IsNotNull();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Closed_generic_handler_preserves_open_generic_singleton(bool useGeneratedRegistration)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(GenericHandler<>));
        services.AddRelayer(r => r.AddTransport<object, object>("events", transport =>
        {
            if (useGeneratedRegistration)
            {
                transport.Consume("words", c => c.Handler<GenericHandler<string>>());
            }
            else
            {
                transport.Consume("words", c => c.Handler<GenericHandler<string>, string>());
            }
        }));
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        using var first = provider.CreateScope();
        using var second = provider.CreateScope();
        var descriptor = provider.GetRequiredService<HandlerRegistry>().GetHandler<string, GenericHandler<string>>();
        var handler = descriptor.Resolve(first.ServiceProvider);

        await Assert.That(descriptor.Resolve(second.ServiceProvider)).IsSameReferenceAs(handler);
        await Assert.That(first.ServiceProvider.GetServices<GenericHandler<string>>().Single()).IsSameReferenceAs((GenericHandler<string>)handler);
    }

    [Test]
    public async Task Keyed_open_generic_registration_does_not_replace_unkeyed_scoped_default()
    {
        var services = new ServiceCollection();
        services.AddKeyedSingleton(serviceType: typeof(GenericHandler<>), serviceKey: "custom");
        services.AddRelayer(r => r.AddTransport<object, object>("events", b =>
            b.Consume("words", c => c.Handler<GenericHandler<string>>())));
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        using var first = provider.CreateScope();
        using var second = provider.CreateScope();
        var descriptor = provider.GetRequiredService<HandlerRegistry>().GetHandler<string, GenericHandler<string>>();
        var handler = descriptor.Resolve(first.ServiceProvider);

        await Assert.That(descriptor.Resolve(first.ServiceProvider)).IsSameReferenceAs(handler);
        await Assert.That(descriptor.Resolve(second.ServiceProvider)).IsNotSameReferenceAs(handler);
        await Assert.That(first.ServiceProvider.GetRequiredKeyedService<GenericHandler<string>>("custom")).IsNotSameReferenceAs(handler);
    }

    [Test]
    public async Task Closed_generic_registration_takes_precedence_over_open_generic_registration()
    {
        var services = new ServiceCollection();
        var custom = new GenericHandler<string>();
        services.AddSingleton(custom);
        services.AddTransient(typeof(GenericHandler<>));
        services.AddRelayer(r => r.AddTransport<object, object>("events", b =>
            b.Consume("words", c => c.Handler<GenericHandler<string>, string>())));
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var descriptor = provider.GetRequiredService<HandlerRegistry>().GetHandler<string, GenericHandler<string>>();

        await Assert.That(descriptor.Resolve(provider)).IsSameReferenceAs(custom);
        await Assert.That(provider.GetServices<GenericHandler<string>>().Count()).IsEqualTo(2);
    }

    [Test]
    public async Task Generic_helper_registers_typed_dispatch_for_a_handler_type_parameter()
    {
        var services = new ServiceCollection();
        services.AddScoped<ScopedDependency>();
        services.AddRelayer(r => r.AddTransport<BuilderTests.BrokerOptions, BuilderTests.ConsumerOptions>(
            "events", b => b.Consume("orders", static c => RegisterFromHelper<int, SingleHandler>(c))));
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        using var scope = provider.CreateScope();
        var descriptor = provider.GetRequiredService<HandlerRegistry>().GetHandler<int, SingleHandler>();
        var handler = (SingleHandler)descriptor.Resolve(scope.ServiceProvider);
        await descriptor.DispatchAsync(handler, 42, new TestContext(scope.ServiceProvider), default);

        await Assert.That(handler.Message).IsEqualTo(42);
        await Assert.That(handler.Dependency).IsSameReferenceAs(scope.ServiceProvider.GetRequiredService<ScopedDependency>());
        await Assert.That(provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0].Handlers)
            .IsEquivalentTo([typeof(SingleHandler)]);
    }

    [Test]
    public async Task Generic_helper_selects_only_its_contract_on_each_consumer()
    {
        var services = new ServiceCollection();
        services.AddRelayer(r => r.AddTransport<BuilderTests.BrokerOptions, BuilderTests.ConsumerOptions>("events", b => b
            .Consume("numbers", static c => RegisterFromHelper<int, TwoContractHandler>(c))
            .Consume("words", static c => RegisterFromHelper<string, TwoContractHandler>(c))));
        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<HandlerRegistry>();
        var numbers = registry.GetHandler<int, TwoContractHandler>();
        var words = registry.GetHandler<string, TwoContractHandler>();
        var consumers = provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers;

        await Assert.That(consumers[0].Selects(numbers)).IsTrue();
        await Assert.That(consumers[0].Selects(words)).IsFalse();
        await Assert.That(consumers[1].Selects(words)).IsTrue();
        await Assert.That(consumers[1].Selects(numbers)).IsFalse();
    }

    [Test]
    public async Task Typed_registration_selects_an_accessible_contract_on_a_mixed_handler()
    {
        var services = new ServiceCollection();
        services.AddRelayer(r => r.AddTransport<object, object>("events", b =>
            b.Consume("orders", c => c.Handler<MixedAccessHandler, int>())));
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var registry = provider.GetRequiredService<HandlerRegistry>();
        var descriptor = registry.GetHandler<int, MixedAccessHandler>();
        var handler = (MixedAccessHandler)descriptor.Resolve(scope.ServiceProvider);

        await descriptor.DispatchAsync(handler, 42, new TestContext(scope.ServiceProvider), default);

        await Assert.That(registry.Descriptors.Count).IsEqualTo(1);
        await Assert.That(handler.Message).IsEqualTo(42);
    }

    [Test]
    public async Task Generated_registration_through_a_type_parameter_rejects_inaccessible_contracts()
    {
        var services = new ServiceCollection();

        await Assert.That(() => services.AddRelayer(r => r.AddTransport<object, object>("events", b =>
                b.Consume("orders", static c => RegisterAll<MixedAccessHandler>(c)))))
            .Throws<InvalidOperationException>().WithMessageContaining("HiddenMessage");
        await Assert.That(services.Any(static descriptor => descriptor.ServiceType == typeof(MixedAccessHandler))).IsFalse();

        static void RegisterAll<THandler>(IConsumerBuilder consumer) where THandler : class, IHandlerMarker
        {
            consumer.Handler<THandler>();
        }
    }

    [Test]
    public async Task Generic_helper_registration_rejects_tombstone_contracts()
    {
        await Assert.That(() => new ServiceCollection().AddRelayer(r =>
            r.AddTransport<BuilderTests.BrokerOptions, BuilderTests.ConsumerOptions>("events", b =>
                b.Consume("orders", static c => RegisterFromHelper<Tombstone<string>, TombstoneHandler>(c)))))
            .Throws<InvalidOperationException>().WithMessageContaining("tombstones");
    }

    private static void RegisterFromHelper<TMessage,
        [System.Diagnostics.CodeAnalysis.DynamicallyAccessedMembers(System.Diagnostics.CodeAnalysis.DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        IConsumerBuilder consumer) where THandler : class, IHandler<TMessage>
    {
        consumer.Handler<THandler, TMessage>();
    }

    [Test]
    public async Task Unsupported_handler_registration_fails_during_configuration()
    {
        await Assert.That(() => new ServiceCollection().AddRelayer(r =>
            r.AddTransport<BuilderTests.BrokerOptions, BuilderTests.ConsumerOptions>("events", b =>
                b.Consume("orders", c => c.Handler<MarkerOnly>()))))
            .Throws<InvalidOperationException>().WithMessageContaining("No generated descriptor");
    }

    public sealed class ScopedDependency;

    private sealed class HiddenMessage;

    public sealed class MixedAccessHandler : IHandler<int>, IHandler<HiddenMessage>
    {
        public int Message
        {
            get; private set;
        }

        public ValueTask HandleAsync(int message, MessageContext context, CancellationToken cancellationToken)
        {
            Message = message;
            return default;
        }

        ValueTask IHandler<HiddenMessage>.HandleAsync(HiddenMessage message, MessageContext context, CancellationToken cancellationToken)
        {
            throw new InvalidOperationException("The private contract was not selected.");
        }
    }

    public sealed class TwoContractHandler : IHandler<int>, IHandler<string>
    {
        public ValueTask HandleAsync(int message, MessageContext context, CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask HandleAsync(string message, MessageContext context, CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }

    public sealed class TombstoneHandler : IHandler<Tombstone<string>>
    {
        public ValueTask HandleAsync(Tombstone<string> message, MessageContext context, CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }

    public sealed class SingleHandler(ScopedDependency? dependency = null) : IHandler<int>
    {
        public ScopedDependency? Dependency
        {
            get;
        } = dependency;

        public int Message
        {
            get; private set;
        }

        public MessageContext? Context
        {
            get; private set;
        }

        public CancellationToken Cancellation
        {
            get; private set;
        }

        public ValueTask Pending
        {
            get; set;
        }

        public ValueTask HandleAsync(int message, MessageContext context, CancellationToken cancellationToken)
        {
            Message = message;
            Context = context;
            Cancellation = cancellationToken;
            return Pending;
        }
    }

    public abstract class AbstractHandler : IHandler<int>
    {
        public ValueTask HandleAsync(int message, MessageContext context, CancellationToken cancellationToken)
        {
            return default;
        }
    }

    public sealed class DerivedHandler : AbstractHandler;

    public sealed class OtherHandler : AbstractHandler;

    public sealed class GenericHandler<T> : IHandler<T>
    {
        public ValueTask HandleAsync(T message, MessageContext context, CancellationToken cancellationToken)
        {
            return default;
        }
    }

    public sealed class MarkerOnly : IHandlerMarker;

    public sealed class MultipleHandler : IHandler<int>, IHandler<string>, IBatchHandler<int>
    {
        public string? Text
        {
            get; private set;
        }

        public Batch<int>? Batch
        {
            get; private set;
        }

        public CancellationToken Cancellation
        {
            get; private set;
        }

        public Exception Error
        {
            get;
        } = new InvalidOperationException("handler failed");

        public BatchResult Result
        {
            get;
        }

        public MultipleHandler()
        {
            Result = BatchResult.Failure(Error);
        }

        ValueTask IHandler<int>.HandleAsync(int message, MessageContext context, CancellationToken cancellationToken)
        {
            return ValueTask.FromException(Error);
        }

        ValueTask IHandler<string>.HandleAsync(string message, MessageContext context, CancellationToken cancellationToken)
        {
            Text = message;
            return default;
        }

        ValueTask<BatchResult> IBatchHandler<int>.HandleAsync(Batch<int> batch, CancellationToken cancellationToken)
        {
            Batch = batch;
            Cancellation = cancellationToken;
            return new(Result);
        }
    }

    private sealed class TestContext(IServiceProvider services) : MessageContext
    {
        public override string MessageId => "test";

        public override MessageType MessageType => new("test", 1);

        public override MessageHeaders Headers => MessageHeaders.Empty;

        public override int Attempt => 1;

        public override IServiceProvider Services
        {
            get;
        } = services;

        public override MessageFeatures Features
        {
            get;
        } = new();

        public override CancellationToken CancellationToken => default;
    }
}
