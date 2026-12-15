using System.Buffers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.TestFixtures;

// Sends with a delivery time need a registered worker that delivers them from the writer's own tables.
public abstract class OutboxSchedulingContractTests
{
    protected const int Lanes = 1;

    protected abstract Task<SchedulingFixture> CreateFixtureAsync();

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Scheduled_send_is_stored_then_delivered_only_once_due(bool ordered)
    {
        await using var fixture = await CreateFixtureAsync();
        var transport = new SchedulingTransport();
        await using var provider = Build(fixture, transport, ordered, services => fixture.AddWorker(services, ordered));
        await ValidateStartupAsync(provider);

        await using (var scope = provider.CreateAsyncScope())
        {
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            await fixture.CommitAsync(scope.ServiceProvider, false, () => sender.SendAsync(new Probe(42), Tomorrow));
            await Assert.That(await fixture.CountScheduledAsync()).IsEqualTo(1L);
        }

        await Assert.That(await fixture.DispatchAsync(provider, ordered)).IsEqualTo(0);
        await Assert.That(transport.Received).IsEmpty();

        await fixture.MakeDueAsync();
        await Assert.That(await fixture.DispatchAsync(provider, ordered)).IsEqualTo(1);
        // The database already held the message until it was due, so the transport must not delay it again.
        await Assert.That(transport.Received).IsEquivalentTo(new[] { ((byte)42, (DateTimeOffset?)null) });
        await Assert.That(await fixture.CountScheduledAsync()).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false, "none")]
    [Arguments(true, "none")]
    [Arguments(false, "other kind")]
    [Arguments(true, "other kind")]
    [Arguments(false, "prefix")]
    [Arguments(true, "prefix")]
    [Arguments(true, "lanes")]
    public async Task Scheduled_send_without_a_matching_worker_names_the_registration(bool ordered, string mismatch)
    {
        await using var fixture = await CreateFixtureAsync();
        // A route that declares its delay already fails at startup.
        await using (var declared = Build(fixture, new(), ordered, AddMismatch))
        {
            await Assert.That(() => ValidateStartupAsync(declared)).Throws<OptionsValidationException>()
                .WithMessageContaining("matching due-row dispatch worker");
        }

        await using var provider = Build(fixture, new(), ordered, AddMismatch, declareDelay: false);
        await ValidateStartupAsync(provider);
        await using var scope = provider.CreateAsyncScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await fixture.CommitAsync(scope.ServiceProvider, false, async () =>
        {
            await Assert.That(async () => await sender.SendAsync(new Probe(1), Tomorrow)).Throws<InvalidOperationException>()
                .WithMessageContaining("Register " + fixture.Registration(ordered));
            // The rejected send leaves the transaction usable.
            await sender.SendAsync(new Probe(2));
        });
        await Assert.That(await fixture.CountAsync(false)).IsEqualTo(1L);
        await Assert.That(await fixture.CountScheduledAsync()).IsEqualTo(0L);

        void AddMismatch(IServiceCollection services)
        {
            switch (mismatch)
            {
                case "other kind":
                    fixture.AddWorker(services, !ordered);
                    break;
                case "prefix":
                    fixture.AddWorker(services, ordered, prefix: "unrelated_");
                    break;
                case "lanes":
                    fixture.AddWorker(services, ordered, lanes: Lanes + 1);
                    break;
                default:
                    break;
            }
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Each_transaction_needs_a_worker_for_its_own_database(bool ordered)
    {
        await using var fixture = await CreateFixtureAsync();
        await using var provider = Build(fixture, new(), ordered, services => fixture.AddWorker(services, ordered));
        await ValidateStartupAsync(provider);
        await using var scope = provider.CreateAsyncScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        await fixture.CommitAsync(scope.ServiceProvider, true, async () =>
            await Assert.That(async () => await sender.SendAsync(new Probe(1), Tomorrow)).Throws<InvalidOperationException>()
                .WithMessageContaining("Register " + fixture.Registration(ordered)));
        await fixture.CommitAsync(scope.ServiceProvider, false, () => sender.SendAsync(new Probe(2), Tomorrow));

        await Assert.That(await fixture.CountAsync(true)).IsEqualTo(0L);
        await Assert.That(await fixture.CountScheduledAsync()).IsEqualTo(1L);
    }

    private static void Tomorrow(SendOptions options)
    {
        options.DeliverAt = DateTimeOffset.UtcNow.AddDays(1);
    }

    private static ServiceProvider Build(SchedulingFixture fixture, SchedulingTransport transport, bool ordered, Action<IServiceCollection> addWorkers,
        bool declareDelay = true)
    {
        var services = new ServiceCollection().AddLogging();
        fixture.AddOutbox(services);
        addWorkers(services);
        services.AddSingleton<ITransport>(transport);
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Probe>("schedule.probe");
            builder.AddTransport<Empty, Empty>("events", native => native.Send<Probe>("orders", route =>
            {
                if (ordered)
                {
                    route.OrderingKey(static _ => "customer");
                }

                route.SendOptions = new()
                {
                    RequiredDeliveryDelay = declareDelay ? TimeSpan.FromDays(1) : null,
                    TransactionRequirement = SendTransactionRequirement.Outbox
                };
            }));
        });
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    // Startup validation runs before any worker starts. The tests then drive the registered worker directly.
    private static async Task ValidateStartupAsync(IServiceProvider provider)
    {
        foreach (var lifecycle in provider.GetServices<IHostedService>().OfType<IHostedLifecycleService>())
        {
            await lifecycle.StartingAsync(default);
        }
    }

    public abstract class SchedulingFixture : IAsyncDisposable
    {
        public abstract void AddOutbox(IServiceCollection services);

        // Null settings match the outbox. The worker always uses the primary database.
        public abstract void AddWorker(IServiceCollection services, bool ordered, string? prefix = null, int lanes = Lanes);

        public abstract string Registration(bool ordered);

        // Runs one unit of work that commits to the primary or the other database.
        public abstract Task CommitAsync(IServiceProvider scope, bool otherDatabase, Func<ValueTask> send);

        public abstract ValueTask<int> DispatchAsync(IServiceProvider provider, bool ordered);

        public abstract Task MakeDueAsync();

        public abstract Task<long> CountAsync(bool otherDatabase);

        public abstract Task<long> CountScheduledAsync();

        public abstract ValueTask DisposeAsync();
    }

    [Message("schedule.probe")]
    public sealed record Probe(byte Value);

    public sealed class Empty;

    private sealed class Serializer : IMessageSerializer
    {
        public string ContentType => "application/test";

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            destination.GetSpan(1)[0] = ((Probe)(object)message!).Value;
            destination.Advance(1);
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            throw new NotSupportedException();
        }
    }

    private sealed class SchedulingTransport : ITransport
    {
        public List<(byte Body, DateTimeOffset? DeliverAt)> Received
        {
            get;
        } = [];

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Received.Add((message.Body.Span[0], message.DeliverAt));
            return default;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return new(new TopologyReport([]));
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return default;
        }
    }
}
