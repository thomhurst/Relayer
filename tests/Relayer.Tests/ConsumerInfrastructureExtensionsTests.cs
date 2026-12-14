using Microsoft.Extensions.DependencyInjection;
using Relayer.Pipeline;

namespace Relayer.Tests;

public class ConsumerInfrastructureExtensionsTests
{
    [Test]
    public async Task Generated_registration_rejects_unsupported_builder_before_adding_services()
    {
        IConsumerBuilder builder = new UnsupportedBuilder();

        var error = Assert.Throws<ArgumentException>(() => builder.Handler<HandlerDispatchTests.SingleHandler>());

        await Assert.That(error!.GetType()).IsEqualTo(typeof(ArgumentException));
        await Assert.That(error.ParamName).IsEqualTo(nameof(builder));
        await Assert.That(error.Message).Contains(nameof(IConsumerInfrastructure));
        await Assert.That(builder.Services).IsEmpty();
    }

    [Test]
    public async Task AddHandler_rejects_null_builder()
    {
        var registry = new HandlerRegistry();
        new ConsumerBuilder<object>(new ServiceCollection(), registry, "orders").Handler<HandlerDispatchTests.SingleHandler>();
        var descriptor = registry.GetHandler<int, HandlerDispatchTests.SingleHandler>();

        var error = Assert.Throws<ArgumentNullException>(() => ConsumerInfrastructureExtensions.AddHandler(null!, descriptor));

        await Assert.That(error!.ParamName).IsEqualTo("builder");
    }

    private sealed class UnsupportedBuilder : IConsumerBuilder
    {
        public IServiceCollection Services
        {
            get;
        } = new ServiceCollection();

        public IConsumerBuilder ConfigurePipeline(Action<ConsumePipelineBuilder> configure)
        {
            throw new NotSupportedException();
        }

        public IConsumerBuilder Failures(FailureOptions options)
        {
            throw new NotSupportedException();
        }

        public IConsumerBuilder Classify(IFailureClassifier classifier)
        {
            throw new NotSupportedException();
        }

        public IConsumerBuilder Concurrency(int maximum)
        {
            throw new NotSupportedException();
        }

        public IConsumerBuilder Batch(int maxSize, TimeSpan maxWait)
        {
            throw new NotSupportedException();
        }
    }
}
