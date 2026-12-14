using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Relayer.InMemory;
using Relayer.Outbox;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Testing.Tests;

public class HarnessTests
{
    private static readonly TimeSpan s_limit = TimeSpan.FromSeconds(10);

    private static TaskCompletionSource Signal()
    {
        return new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    [Test]
    public async Task Logical_send_reads_with_an_explicit_serializer_use_the_original_object()
    {
        await using var fixture = await Fixture.Start();
        var sent = new Probe(42);
        await fixture.Send(sent);
        var observation = fixture.Harness.Sent.Single();

        await Assert.That(observation.Read<Probe>(fixture.Serializer)).IsSameReferenceAs(sent);
        await Assert.That(() => observation.Read<OtherProbe>(fixture.Serializer)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Typed_reads_reject_null_arguments_even_for_a_logical_send()
    {
        await using var fixture = await Fixture.Start();
        var sent = new Probe(42);
        await fixture.Send(sent);
        var observation = fixture.Harness.Sent.Single();

        var missingObservation = await Assert.That(() => fixture.Harness.Read<Probe>(null!)).Throws<ArgumentNullException>();
        await Assert.That(missingObservation?.ParamName).IsEqualTo("observation");

        var missingSerializer = await Assert.That(() => observation.Read<Probe>(null!)).Throws<ArgumentNullException>();
        await Assert.That(missingSerializer?.ParamName).IsEqualTo("serializer");
        await Assert.That(fixture.Harness.Read<Probe>(observation)).IsSameReferenceAs(sent);
    }

    [Test]
    public async Task Typed_queries_filter_mixed_identities_and_keep_owned_results_after_reset()
    {
        await using var fixture = await Fixture.Start();
        var sent = new Probe(42);
        await fixture.Send(sent);

        using (var scope = fixture.Provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new OtherProbe(7));
        }

        await fixture.Idle();
        await Assert.That(fixture.Harness.GetSent<Probe>().Single()).IsSameReferenceAs(sent);
        await Assert.That(fixture.Harness.GetSent<OtherProbe>().Single().Value).IsEqualTo(7);
        var consumed = fixture.Harness.GetConsumed<Probe>();
        var snapshot = fixture.Harness.Consumed.Single(item => item.WireType == "harness.probe;v=1");
        await Assert.That(consumed.Single().Value).IsEqualTo(42);
        await Assert.That(fixture.Harness.GetConsumed<OtherProbe>().Single().Value).IsEqualTo(7);
        await Assert.That(fixture.Harness.GetDispatched<Probe>().Single().Value).IsEqualTo(42);
        fixture.Harness.Reset();
        await Assert.That(fixture.Harness.Sent).IsEmpty();
        await Assert.That(fixture.Harness.Dispatched).IsEmpty();
        await Assert.That(fixture.Harness.Consumed).IsEmpty();
        await fixture.Send(new Probe(99));
        await fixture.Idle();
        await Assert.That(consumed.Single().Value).IsEqualTo(42);
        await Assert.That(fixture.Harness.Read<Probe>(snapshot).Value).IsEqualTo(42);
        await Assert.That(fixture.Harness.GetConsumed<Probe>().Single().Value).IsEqualTo(99);
        await Assert.That(() => fixture.Harness.Read<OtherProbe>(snapshot)).Throws<InvalidOperationException>();
        await Assert.That(() => fixture.Harness.GetSent<string>()).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Consumed_wait_matches_the_original_wire_contract_for_an_accepted_alias()
    {
        Probe? handled = null;
        var services = new ServiceCollection();
        services.AddSingleton(new ProbeControl
        {
            Handle = (message, _) =>
            {
                handled = message;
                return default;
            }
        });
        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("first", transport =>
            {
                transport.Send<OtherProbe>("probes");
                transport.Send<Probe>("probes");
                transport.Consume("probes", consumer => consumer.Handler<ProbeHandler>().Accepts<Probe>("harness.other"));
            });
        });
        services.AddRelayerHarness();

        await using var fixture = new Fixture(services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true }));
        await fixture.StartServices();
        var legacyWait = fixture.Harness.WaitForConsumedAsync<OtherProbe>();
        var currentWait = fixture.Harness.WaitForConsumedAsync<Probe>();

        var legacy = new OtherProbe(1);

        using (var scope = fixture.Provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(legacy);
        }

        await fixture.Idle();
        await Assert.That(handled).IsEqualTo(new Probe(legacy.Value));
        await Assert.That(await legacyWait.WaitAsync(s_limit)).IsEqualTo(legacy);
        await Assert.That(currentWait.IsCompleted).IsFalse();

        var delivery = fixture.Harness.Consumed.Single();
        await Assert.That(fixture.Harness.GetConsumed<OtherProbe>().Single()).IsEqualTo(legacy);
        await Assert.That(fixture.Harness.GetConsumed<Probe>()).IsEmpty();
        await Assert.That(fixture.Harness.Read<OtherProbe>(delivery)).IsEqualTo(legacy);
        await Assert.That(() => fixture.Harness.Read<Probe>(delivery)).Throws<InvalidOperationException>();

        var current = new Probe(2);
        await fixture.Send(current);
        await Assert.That(await currentWait.WaitAsync(s_limit)).IsEqualTo(current);
        await fixture.Idle();

        await Assert.That(fixture.Harness.GetConsumed<Probe>().Single()).IsEqualTo(current);
        await Assert.That(fixture.Harness.GetConsumed<OtherProbe>().Single()).IsEqualTo(legacy);
    }

    [Test]
    public async Task Standalone_harness_requires_registration_for_typed_queries_and_waits_with_empty_history()
    {
        var harness = new RelayerHarness();

        await Assert.That(() => harness.GetConsumed<Probe>()).Throws<InvalidOperationException>()
            .WithMessageContaining("AddRelayerHarness");
        await Assert.That(() => harness.WaitForConsumedAsync<Probe>().WaitAsync(s_limit))
            .Throws<InvalidOperationException>().WithMessageContaining("AddRelayerHarness");
    }

    [Test]
    public async Task Typed_logical_reads_distinguish_payloads_and_tombstones_with_the_same_identity()
    {
        await using var provider = CreateTombstoneProvider(logicalOnly: true);
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var payload = new Probe(42);
        var deletion = Tombstone.For<Probe>("key");
        await sender.SendAsync(payload);
        await sender.SendAsync(deletion);
        var harness = provider.GetRequiredService<RelayerHarness>();
        await Assert.That(harness.GetSent<Probe>().Single()).IsSameReferenceAs(payload);
        await Assert.That(harness.GetSent<Tombstone<Probe>>().Single()).IsEqualTo(deletion);
        await Assert.That(harness.Read<Tombstone<Probe>>(harness.Sent[1])).IsEqualTo(deletion);
        await Assert.That(() => harness.Read<Probe>(harness.Sent[1])).Throws<InvalidOperationException>();
        await Assert.That(() => harness.Read<Tombstone<Probe>>(harness.Sent[0])).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Typed_serialized_reads_preserve_tombstones_and_owned_binary_keys()
    {
        await using var provider = CreateTombstoneProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var transport = provider.GetRequiredService<ITransport>();
        var harness = provider.GetRequiredService<RelayerHarness>();
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var key = new byte[] { 0xff, 0x00, 0x80 };
        var headers = new KeyValuePair<string, WireString>[] { new("ce_type", new("harness.probe;v=1")), new("ce_id", new("deletion")) };
        await sender.SendAsync(new Probe(42));
        await transport.SendAsync(new("probes", default, headers, orderingKey: new WireString(key), isTombstone: true), default);
        var receive = CreateTombstoneReceiver(provider, serializer);
        var body = new ArrayBufferWriter<byte>();
        serializer.Serialize(new Probe(7), body);
        await receive.ProcessAsync(new("probes", body.WrittenMemory, headers));
        await receive.ProcessAsync(new("probes", default, headers, orderingKey: new WireString(key), isTombstone: true));
        var dispatched = harness.Dispatched.Single(item => item.IsTombstone);
        var consumed = harness.Consumed.Single(item => item.IsTombstone);
        Array.Clear(key);
        var expectedKey = new byte[] { 0xff, 0x00, 0x80 };
        await Assert.That(harness.GetDispatched<Probe>().Single().Value).IsEqualTo(42);
        await Assert.That(harness.GetConsumed<Probe>().Single().Value).IsEqualTo(7);
        await Assert.That(harness.GetDispatched<Tombstone<Probe>>().Single().Key.Utf8.Span.SequenceEqual(expectedKey)).IsTrue();
        await Assert.That(harness.GetConsumed<Tombstone<Probe>>().Single().Key.Utf8.Span.SequenceEqual(expectedKey)).IsTrue();
        await Assert.That(() => harness.Read<Probe>(consumed)).Throws<InvalidOperationException>();
        await Assert.That(() => harness.Read<Tombstone<Probe>>(harness.Consumed[0])).Throws<InvalidOperationException>();
        await harness.WaitForIdleAsync().WaitAsync(s_limit);
        harness.Reset();
        await Assert.That(harness.Read<Tombstone<Probe>>(consumed).Key.Utf8.Span.SequenceEqual(expectedKey)).IsTrue();
        await Assert.That(dispatched.Read<Tombstone<Probe>>(serializer).Key.Utf8.Span.SequenceEqual(expectedKey)).IsTrue();
    }

    [Test]
    public async Task Typed_serialized_reads_preserve_text_tombstone_keys_after_reset()
    {
        const string ExpectedKey = "tenant/東京";
        await using var provider = CreateTombstoneProvider();
        var harness = provider.GetRequiredService<RelayerHarness>();
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var receive = CreateTombstoneReceiver(provider, serializer);
        var headers = new KeyValuePair<string, WireString>[] { new("ce_type", new("harness.probe;v=1")), new("ce_id", new("deletion")) };
        var deletion = new OutgoingMessage("probes", default, headers, orderingKey: new WireString(ExpectedKey), isTombstone: true);

        await provider.GetRequiredService<ITransport>().SendAsync(deletion, default);
        await receive.ProcessAsync(deletion);
        await harness.WaitForIdleAsync().WaitAsync(s_limit);

        var dispatched = harness.Dispatched.Single();
        var consumed = harness.Consumed.Single();
        await Assert.That(dispatched.TombstoneKey?.Text).IsEqualTo(ExpectedKey);
        await Assert.That(consumed.TombstoneKey?.Text).IsEqualTo(ExpectedKey);
        await Assert.That(harness.GetDispatched<Tombstone<Probe>>().Single().Key.Text).IsEqualTo(ExpectedKey);
        await Assert.That(harness.GetConsumed<Tombstone<Probe>>().Single().Key.Text).IsEqualTo(ExpectedKey);

        harness.Reset();
        await Assert.That(dispatched.Read<Tombstone<Probe>>(serializer).Key.Text).IsEqualTo(ExpectedKey);
        await Assert.That(harness.Read<Tombstone<Probe>>(consumed).Key.Text).IsEqualTo(ExpectedKey);
    }

    [Test]
    public async Task Reset_clears_send_correlation_when_a_receive_reuses_the_message_id()
    {
        const string MessageId = "replayed";
        await using var provider = CreateTombstoneProvider();
        var harness = provider.GetRequiredService<RelayerHarness>();
        var receive = CreateTombstoneReceiver(provider, provider.GetRequiredService<IMessageSerializer>());
        var headers = new KeyValuePair<string, WireString>[] { new("ce_type", new("harness.probe;v=1")), new("ce_id", new(MessageId)) };
        var message = new OutgoingMessage("probes", default, headers, orderingKey: new WireString("key"), isTombstone: true);

        await provider.GetRequiredService<ITransport>().SendAsync(message, default);
        await receive.ProcessAsync(message);
        await harness.WaitForIdleAsync().WaitAsync(s_limit);

        var original = harness.Consumed.Single();
        await Assert.That(original.MessageId).IsEqualTo(MessageId);
        await Assert.That(original.TransportName).IsEqualTo("tombstones");
        await Assert.That(original.Destination).IsEqualTo("probes");

        harness.Reset();
        await receive.ProcessAsync(message);

        var replay = harness.Consumed.Single();
        await Assert.That(replay.MessageId).IsEqualTo(MessageId);
        await Assert.That(replay.TransportName).IsNull();
        await Assert.That(replay.Destination).IsNull();
    }

    [Test]
    public async Task Typed_tombstone_read_requires_a_native_key()
    {
        await using var provider = CreateTombstoneProvider();
        var transport = provider.GetRequiredService<ITransport>();
        var harness = provider.GetRequiredService<RelayerHarness>();
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        KeyValuePair<string, WireString>[] headers = [new("ce_type", new("harness.probe;v=1")), new("ce_id", new("deletion"))];

        await transport.SendAsync(new("probes", default, headers, isTombstone: true), default);

        var deletion = harness.Dispatched.Single();
        await Assert.That(deletion.IsTombstone).IsTrue();
        await Assert.That(deletion.TombstoneKey).IsNull();
        await Assert.That(() => deletion.Read<Tombstone<Probe>>(serializer)).Throws<InvalidOperationException>();

        await transport.SendAsync(new("probes", default, headers, orderingKey: new WireString("tenant"), isTombstone: true), default);
        await Assert.That(harness.Dispatched[1].Read<Tombstone<Probe>>(serializer).Key.Text).IsEqualTo("tenant");
    }

    private static ReceivePipeline<OutgoingMessage, TombstoneBinding> CreateTombstoneReceiver(
        ServiceProvider provider, IMessageSerializer serializer)
    {
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), serializer, static (_, _, _) => default)
            .Handler(provider.GetRequiredService<HandlerRegistry>().Descriptors.Single(item => item.HandlerType == typeof(ProbeHandler)))
            .Build(1);
        return new ReceivePipeline<OutgoingMessage, TombstoneBinding>(pipeline, new(), 1);
    }

    private static ServiceProvider CreateTombstoneProvider(bool logicalOnly = false)
    {
        var services = new ServiceCollection();
        services.AddSingleton<ProbeControl>();
        services.AddSingleton<ITransport, TombstoneTransport>();
        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();

            if (logicalOnly)
            {
                builder.UseSendMiddleware<LogicalSendOnly>();
            }

            builder.AddTransport<object, object>(TombstoneTransport.TransportName, transport =>
            {
                transport.Send<Probe>("probes");
                transport.Consume("probes", consumer => consumer.Handler<ProbeHandler>());
            });
        });
        services.AddRelayerHarness();
        return services.BuildServiceProvider();
    }

    [Test]
    public async Task Harness_registration_requires_AddRelayer_first()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ProbeControl>();

        await Assert.That(() => services.AddRelayerHarness()).Throws<InvalidOperationException>()
            .WithMessageContaining("after AddRelayer");
    }

    [Test]
    public async Task Harness_registration_rejects_only_unkeyed_non_singleton_transports()
    {
        var keyed = new ServiceCollection();
        keyed.AddKeyedScoped<ITransport, TombstoneTransport>("keyed");
        keyed.AddSingleton<ITransport, TombstoneTransport>();
        keyed.AddRelayer(_ =>
        {
        });
        keyed.AddRelayerHarness();
        var scoped = new ServiceCollection();
        scoped.AddSingleton<ITransport, TombstoneTransport>();
        scoped.AddScoped<ITransport, TombstoneTransport>();
        scoped.AddRelayer(_ =>
        {
        });

        await Assert.That(() => scoped.AddRelayerHarness()).Throws<InvalidOperationException>()
            .WithMessageContaining("singleton ITransport");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Harness_preserves_constructor_selection_for_transport_implementation_types(bool observe)
    {
        var calls = new List<(string Label, string Destination)>();
        var services = new ServiceCollection();
        services.AddSingleton(calls);
        services.AddSingleton(new TransportLabel("configured"));
        services.AddSingleton<ITransport, RecordingTransport>();
        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.AddTransport<object, object>(TombstoneTransport.TransportName, transport => transport.Send<Probe>("probes"));
        });

        if (observe)
        {
            services.AddRelayerHarness();
        }

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(42));

        await Assert.That(calls.Single()).IsEqualTo(("configured", "probes"));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Harness_preserves_build_validation_for_transport_implementation_types(bool observe)
    {
        var services = new ServiceCollection();
        services.AddSingleton<ITransport, RecordingTransport>();
        services.AddRelayer(_ =>
        {
        });

        if (observe)
        {
            services.AddRelayerHarness();
        }

        await Assert.That(() =>
        {
            using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true });
        }).Throws<AggregateException>().WithMessageContaining(nameof(RecordingTransport));
    }

    [Test]
    public async Task Harness_preserves_disposal_of_a_keyed_transport_alias()
    {
        int controlDisposals = await CountAliasDisposalsAsync(observe: false);
#if NET11_0_OR_GREATER
        await Assert.That(controlDisposals).IsEqualTo(1);
#endif
        await Assert.That(await CountAliasDisposalsAsync(observe: true)).IsEqualTo(controlDisposals);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Harness_preserves_ownership_of_transport_singletons(bool callerOwned)
    {
        var services = new ServiceCollection();
        var transport = new TombstoneTransport();

        if (callerOwned)
        {
            services.AddSingleton<ITransport>(transport);
        }
        else
        {
            services.AddSingleton<ITransport>(_ => transport);
        }

        services.AddRelayer(_ =>
        {
        });
        services.AddRelayerHarness();

        await using (var provider = services.BuildServiceProvider())
        {
            var wrapper = (ITransportWrapper)provider.GetRequiredService<ITransport>();
            await Assert.That(wrapper.InnerTransport).IsSameReferenceAs(transport);
        }

        await Assert.That(transport.DisposalCount).IsEqualTo(callerOwned ? 0 : 1);
    }

    private static async Task<int> CountAliasDisposalsAsync(bool observe)
    {
        var services = new ServiceCollection();
        string name = TombstoneTransport.TransportName;
        services.AddKeyedSingleton<TombstoneTransport>(name);
        services.AddSingleton<ITransport>(provider => provider.GetRequiredKeyedService<TombstoneTransport>(name));
        services.AddRelayer(builder => builder.AddTransport<object, object>(name, _ =>
        {
        }));

        if (observe)
        {
            services.AddRelayerHarness();
        }

        TombstoneTransport transport;

        await using (var provider = services.BuildServiceProvider())
        {
            var registered = provider.GetRequiredService<ITransport>();
            transport = provider.GetRequiredKeyedService<TombstoneTransport>(name);
            var inner = observe ? ((ITransportWrapper)registered).InnerTransport : registered;
            await Assert.That(inner).IsSameReferenceAs(transport);
        }

        return transport.DisposalCount;
    }

    private sealed record TransportLabel(string Value);

    private sealed class RecordingTransport : TombstoneTransport
    {
        private readonly List<(string Label, string Destination)> _calls;
        private readonly TransportLabel _label;

        [ActivatorUtilitiesConstructor]
        public RecordingTransport(List<(string Label, string Destination)> calls)
            : this(calls, new("default"))
        {
        }

        public RecordingTransport(List<(string Label, string Destination)> calls, TransportLabel label)
        {
            _calls = calls;
            _label = label;
        }

        public override ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            _calls.Add((_label.Value, message.Destination));
            return default;
        }
    }

    private class TombstoneTransport : ITransport
    {
        internal const string TransportName = "tombstones";

        public string Name => TransportName;

        internal int DisposalCount
        {
            get; private set;
        }

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                Tombstones = true,
                OrderedByKey = true
            };
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return new(new TopologyReport([]));
        }

        public virtual ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return default;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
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
            DisposalCount++;
            return default;
        }
    }

    private readonly struct TombstoneBinding : IMessageBinding<OutgoingMessage>
    {
        public static ReadOnlySequence<byte> GetBody(OutgoingMessage message)
        {
            return new(message.Body);
        }

        public static int? GetDeliveryCount(OutgoingMessage message)
        {
            return 1;
        }

        public static bool IsTombstone(OutgoingMessage message)
        {
            return message.IsTombstone;
        }

        public static WireString? GetTombstoneKey(OutgoingMessage message)
        {
            return message.OrderingKey;
        }

        public static bool TryGetHeader(OutgoingMessage message, string name, out WireString value)
        {
            foreach (var header in message.Headers.Span)
            {
                if (header.Key == name)
                {
                    value = header.Value;
                    return true;
                }
            }

            value = default;
            return false;
        }
    }

    public sealed class LogicalSendOnly : ISendMiddleware
    {
        public ValueTask InvokeAsync(SendContext context, SendDelegate next)
        {
            return default;
        }
    }

    [Test]
    public async Task Typed_queries_skip_raw_and_other_version_bodies_before_deserialization()
    {
        await using var fixture = await Fixture.Create();
        var transport = fixture.Provider.GetServices<ITransport>().Single(item => item.Name == "first");
        await transport.SendAsync(new("probes", "invalid JSON"u8.ToArray()), default);
        await transport.SendAsync(new("probes", "invalid JSON"u8.ToArray(),
            new KeyValuePair<string, WireString>[] { new("ce_type", new("harness.probe;v=2")) }), default);
        await fixture.Send(new Probe(5));
        await Assert.That(fixture.Harness.GetDispatched<Probe>().Single().Value).IsEqualTo(5);
        await Assert.That(fixture.Harness.GetDispatched<OtherProbe>().Count).IsEqualTo(0);
    }

    [Test]
    public async Task Typed_dispatch_reads_require_an_exact_case_match_for_the_wire_name()
    {
        await using var fixture = await Fixture.Create();
        var transport = fixture.Provider.GetServices<ITransport>().Single(item => item.Name == "first");
        await transport.SendAsync(new("probes", "invalid JSON"u8.ToArray(),
            new KeyValuePair<string, WireString>[] { new("ce_type", new("Harness.Probe;v=1")) }), default);
        await fixture.Send(new Probe(5));

        var harness = fixture.Harness;
        var dispatched = harness.Dispatched;
        await Assert.That(dispatched.Count).IsEqualTo(2);
        await Assert.That(dispatched[0].WireType).IsEqualTo("Harness.Probe;v=1");
        await Assert.That(dispatched[1].WireType).IsEqualTo("harness.probe;v=1");
        await Assert.That(harness.GetDispatched<Probe>().Single().Value).IsEqualTo(5);
        await Assert.That(() => harness.Read<Probe>(dispatched[0])).Throws<InvalidOperationException>();
        await Assert.That(harness.Read<Probe>(dispatched[1]).Value).IsEqualTo(5);
    }

    [Test]
    public async Task Typed_reads_use_named_serializers_and_keep_providers_isolated()
    {
        await using var first = await Fixture.Start(serializerMarker: 11);
        await using var second = await Fixture.Start(serializerMarker: 22);
        await Task.WhenAll(first.Send(new Probe(1)), second.Send(new Probe(2)));

        using (var scope = first.Provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new OtherProbe(3));
        }

        await Task.WhenAll(first.Idle(), second.Idle());
        var serializer = (MarkedSerializer)first.Provider.GetMessageSerializer("first");
        var reads = serializer.Reads;
        await Assert.That(first.Harness.GetSent<Probe>().Single().Value).IsEqualTo(1);
        await Assert.That(serializer.Reads).IsEqualTo(reads);
        await Assert.That(first.Harness.GetConsumed<Probe>().Single().Value).IsEqualTo(1);
        await Assert.That(first.Harness.GetDispatched<Probe>().Single().Value).IsEqualTo(1);
        await Assert.That(first.Harness.Read<Probe>(first.Harness.Consumed.Single(item => item.TransportName == "first")).Value).IsEqualTo(1);
        await Assert.That(first.Harness.GetConsumed<OtherProbe>().Single().Value).IsEqualTo(3);
        await Assert.That(second.Harness.GetConsumed<Probe>().Single().Value).IsEqualTo(2);
        await Assert.That(second.Harness.GetDispatched<Probe>().Single().Value).IsEqualTo(2);
    }

    [Test]
    public async Task Round_trip_records_owned_snapshots_and_reset_clears_all_state()
    {
        await using var fixture = await Fixture.Start();
        var harness = fixture.Harness;
        await fixture.Send(new Probe(42));
        await fixture.Idle();

        var sent = harness.Sent;
        var dispatched = harness.Dispatched;
        var consumed = harness.Consumed;
        var snapshot = consumed.Single();
        string? originalId = snapshot.MessageId;
        await Assert.That(originalId).IsNotNull();
        await Assert.That(snapshot.Read<Probe>(fixture.Serializer).Value).IsEqualTo(42);
        await Assert.That(snapshot.TransportName).IsEqualTo("first");
        await AssertOriginalCollections();

        harness.Reset();
        await AssertOriginalCollections();
        await Assert.That(harness.Sent).IsEmpty();
        await Assert.That(harness.Dispatched).IsEmpty();
        await Assert.That(harness.Consumed).IsEmpty();

        await fixture.Send(new Probe(99));
        await fixture.Idle();

        await AssertOriginalCollections();
        await Assert.That(snapshot.Read<Probe>(fixture.Serializer).Value).IsEqualTo(42);
        var second = harness.Consumed.Single();
        await Assert.That(second.Read<Probe>(fixture.Serializer).Value).IsEqualTo(99);
        await Assert.That(second.MessageId).IsNotNull();
        await Assert.That(second.MessageId).IsNotEqualTo(originalId);
        await Assert.That(harness.Sent.Single().MessageId).IsEqualTo(second.MessageId);
        await Assert.That(harness.Dispatched.Single().MessageId).IsEqualTo(second.MessageId);
        await Assert.That(harness.Failed.Count).IsEqualTo(0);
        await Assert.That(harness.DeadLettered.Count).IsEqualTo(0);

        async Task AssertOriginalCollections()
        {
            await Assert.That(sent.Single().MessageId).IsEqualTo(originalId);
            await Assert.That(dispatched.Single().MessageId).IsEqualTo(originalId);
            await Assert.That(consumed.Single().MessageId).IsEqualTo(originalId);
        }
    }

    [Test]
    public async Task Idle_waits_for_handler_and_nested_send_without_sleeping()
    {
        var entered = Signal();
        var release = Signal();
        var control = new ProbeControl
        {
            Handle = async (message, context) =>
        {
            if (message.Value != 1)
            {
                return;
            }

            entered.TrySetResult();
            await release.Task;
            await context.Services.GetRequiredService<ISender>().SendAsync(new Probe(2));
        }
        };
        await using var fixture = await Fixture.Start(control);

        try
        {
            await fixture.Send(new Probe(1));
            await entered.Task.WaitAsync(s_limit);
            var idle = fixture.Harness.WaitForIdleAsync();
            await Assert.That(idle.IsCompleted).IsFalse();
            await Assert.That(() => fixture.Harness.Reset()).Throws<InvalidOperationException>();
            release.TrySetResult();
            await idle.WaitAsync(s_limit);
            await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(2);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Test]
    public async Task Idle_tracks_message_before_receivers_start()
    {
        await using var fixture = await Fixture.Create();
        await fixture.Send(new Probe(1));
        var idle = fixture.Harness.WaitForIdleAsync();
        await Assert.That(idle.IsCompleted).IsFalse();
        await fixture.StartServices();
        await idle.WaitAsync(s_limit);
        await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Poison_failure_and_native_dead_letter_are_recorded_before_idle()
    {
        var error = new InvalidOperationException("poison");
        var secondError = new InvalidOperationException("second poison");
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (message, _) => ValueTask.FromException(message.Value == 1 ? error : secondError)
        }, failures: new()
        {
            RetryDelays = []
        });
        var harness = fixture.Harness;
        await fixture.Send(new Probe(1));
        await fixture.Idle();

        var failed = harness.Failed;
        var deadLettered = harness.DeadLettered;
        string? originalId = harness.Sent.Single().MessageId;
        await Assert.That(originalId).IsNotNull();
        await AssertOriginalCollections();

        harness.Reset();
        await AssertOriginalCollections();
        await Assert.That(harness.Failed).IsEmpty();
        await Assert.That(harness.DeadLettered).IsEmpty();

        await fixture.Send(new Probe(2));
        await fixture.Idle();
        await AssertOriginalCollections();

        string? secondId = harness.Sent.Single().MessageId;
        await Assert.That(secondId).IsNotNull();
        await Assert.That(secondId).IsNotEqualTo(originalId);
        var secondFailure = harness.Failed.Single();
        await Assert.That(secondFailure.Message.MessageId).IsEqualTo(secondId);
        await Assert.That(secondFailure.Error).IsSameReferenceAs(secondError);
        await Assert.That(harness.DeadLettered.Single().Message.MessageId).IsEqualTo(secondId);

        async Task AssertOriginalCollections()
        {
            var failure = failed.Single();
            var deadLetter = deadLettered.Single();
            await Assert.That(failure.Message.MessageId).IsEqualTo(originalId);
            await Assert.That(failure.Error).IsSameReferenceAs(error);
            await Assert.That(deadLetter.Message.MessageId).IsEqualTo(originalId);
            await Assert.That(deadLetter.Error.Reason).IsEqualTo("Processing failed");
            await Assert.That(harness.Read<Probe>(deadLetter.Message).Value).IsEqualTo(1);
        }
    }

    [Test]
    public async Task Manual_native_dead_letter_is_observed_but_does_not_match_waiters()
    {
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (message, context) =>
            {
                var native = context.Features.GetRequired<NativeMessage<InMemoryDelivery>>();

                if (message.Value == 1)
                {
                    native.Message.DeadLetter(new("manual"));
                }
                else
                {
                    native.Message.Complete();
                }

                native.Disposition = Disposition.SettledByHandler;
                return default;
            }
        });
        using var cancellation = new CancellationTokenSource(s_limit);
        var waiting = fixture.Harness.WaitForConsumedAsync<Probe>(cancellationToken: cancellation.Token);
        await fixture.Send(new Probe(1));
        await fixture.Idle();
        await Assert.That(fixture.Harness.DeadLettered.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.DeadLettered[0].Error.Reason).IsEqualTo("manual");

        var afterDeadLetter = fixture.Harness.WaitForConsumedAsync<Probe>(cancellationToken: cancellation.Token);
        await fixture.Send(new Probe(2));
        await Assert.That((await waiting).Value).IsEqualTo(2);
        await Assert.That((await afterDeadLetter).Value).IsEqualTo(2);
    }

    [Test]
    public async Task Harness_dead_letter_snapshot_preserves_text_and_owns_binary_error_headers()
    {
        byte[] errorBytes = [0xFF, 0x00, 0x80];
        KeyValuePair<string, WireString>[] errorHeaders = [new("error", new(errorBytes)), new("reason", new("café"))];
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (_, context) =>
            {
                var native = context.Features.GetRequired<NativeMessage<InMemoryDelivery>>();
                native.Message.DeadLetter(new("manual", headers: errorHeaders));
                native.Disposition = Disposition.SettledByHandler;
                return default;
            }
        });
        await fixture.Send(new Probe(1));
        await fixture.Idle();
        Array.Clear(errorBytes);
        Array.Clear(errorHeaders);

        var headers = fixture.Harness.DeadLettered.Single().Error.Headers;
        await Assert.That(headers.Length).IsEqualTo(2);
        await Assert.That(headers.Span[1].Key).IsEqualTo("reason");
        await Assert.That(headers.Span[1].Value.Text).IsEqualTo("café");

        var error = headers.Span[0];
        await Assert.That(error.Key).IsEqualTo("error");
        await Assert.That(error.Value.Text).IsNull();
        await Assert.That(error.Value.Utf8.Span.SequenceEqual(new byte[] { 0xFF, 0x00, 0x80 })).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Manual_native_settlement_failure_is_observed_once_with_or_without_logging(bool loggingEnabled)
    {
        var logger = new FailureLogger();
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (_, context) =>
        {
            context.Features.GetRequired<NativeMessage<InMemoryDelivery>>().Message.Redeliver(TimeSpan.FromSeconds(1));
            return default;
        }
        }, logging: loggingEnabled ? logger : null, maxRedeliveryDelay: TimeSpan.Zero, failures: new()
        {
            RetryDelays = []
        });
        await fixture.Send(new Probe(1));
        await fixture.Idle();
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(1);
        var failure = fixture.Harness.Failed[0];
        await Assert.That(failure.Operation).IsEqualTo(HarnessOperation.Consume);
        await Assert.That(failure.Error.Message).Contains("MaxRedeliveryDelay");
        await Assert.That(failure.Message.MessageId).IsEqualTo(fixture.Harness.Sent[0].MessageId);
        await Assert.That(logger.Errors.Count).IsEqualTo(loggingEnabled ? 1 : 0);

        if (loggingEnabled)
        {
            await Assert.That(logger.Errors.Single()).IsSameReferenceAs(failure.Error);
        }
    }

    [Test]
    public async Task Traced_settlement_failure_is_not_observed_twice()
    {
        var error = new InvalidOperationException("settlement");
        await using var fixture = await Fixture.Create();
        var provider = fixture.Provider;
        var endpoint = new MessagingEndpoint { System = "test", Destination = "probes" };
        var tracing = provider.GetRequiredService<MessageTracing>();
        var settlement = new MessageOperationTracing(tracing, endpoint, MessagingOperation.Settle, "complete");
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), fixture.Serializer, static (_, _, _) => default)
            .Handler(provider.GetRequiredService<HandlerRegistry>().Descriptors.Single(item => item.HandlerType == typeof(ProbeHandler)))
            .Tracing(tracing, endpoint)
            .Settle(settlement.WrapSettlement(_ => ValueTask.FromException(error))).Build(1);
        var body = new ArrayBufferWriter<byte>();
        fixture.Serializer.Serialize(new Probe(1), body);
        using var context = pipeline.RentContext(new ConsumeMessage
        {
            MessageId = "one",
            MessageType = new("harness.probe", 1),
            Body = new(body.WrittenMemory),
        });
        await Assert.That(async () => await pipeline.ProcessAsync(context)).Throws<InvalidOperationException>();
        await fixture.Idle();
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.Failed[0].Error).IsSameReferenceAs(error);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Shared_destination_preserves_each_routes_envelope_identity(bool outboxBatch)
    {
        var services = new ServiceCollection();
        var outbox = new TestOutbox();

        if (outboxBatch)
        {
            services.AddScoped<IOutboxEnlistment>(_ => outbox);
        }

        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("shared", transport =>
            {
                transport.Send<Probe>("probes");
                transport.Send<OtherProbe>("probes", route => route.SendOptions = new() { HeaderNames = new("custom_") });
            });
        });
        services.AddRelayerHarness();
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await sender.SendAsync(new Probe(1));
        await sender.SendAsync(new OtherProbe(2));

        if (outboxBatch)
        {
            var batch = outbox.Records.Select(record => record.Message).ToArray();
            await provider.GetServices<ITransport>().Single().SendBatchAsync(batch, default);
        }

        var harness = provider.GetRequiredService<RelayerHarness>();
        await Assert.That(harness.Dispatched.Count).IsEqualTo(2);

        for (var i = 0; i < 2; i++)
        {
            await Assert.That(harness.Dispatched[i].MessageId).IsEqualTo(harness.Sent[i].MessageId);
            await Assert.That(harness.Dispatched[i].WireType).IsEqualTo(harness.Sent[i].WireType);
        }

        await Assert.That(harness.Dispatched[0].Read<Probe>(provider.GetRequiredService<IMessageSerializer>()).Value).IsEqualTo(1);
        await Assert.That(harness.Dispatched[1].Read<OtherProbe>(provider.GetRequiredService<IMessageSerializer>()).Value).IsEqualTo(2);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Shared_destination_keeps_partial_identities_separate_and_prefers_a_complete_pair(bool customFirst)
    {
        var services = new ServiceCollection();
        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("shared", transport =>
            {
                if (customFirst)
                {
                    transport.Send<OtherProbe>("probes", route => route.SendOptions = new() { HeaderNames = new("custom_") });
                }

                transport.Send<Probe>("probes");

                if (!customFirst)
                {
                    transport.Send<OtherProbe>("probes", route => route.SendOptions = new() { HeaderNames = new("custom_") });
                }
            });
        });
        services.AddRelayerHarness();
        await using var provider = services.BuildServiceProvider();
        var transport = provider.GetRequiredService<ITransport>();
        var harness = provider.GetRequiredService<RelayerHarness>();
        const string CustomType = "harness.other;v=1";
        KeyValuePair<string, WireString>[] headers =
        [
            new("ce_id", new("default-id")),
            new("custom_type", new(CustomType)),
            new("custom_id", new("custom-id"))
        ];

        await transport.SendAsync(new("probes", default, headers.AsMemory(0, 2)), default);

        var partial = harness.Dispatched.Single();
        await Assert.That(partial.MessageId).IsEqualTo(customFirst ? null : "default-id");
        await Assert.That(partial.WireType).IsEqualTo(customFirst ? CustomType : null);

        await transport.SendAsync(new("probes", default, headers), default);

        await Assert.That(harness.Dispatched.Count).IsEqualTo(2);
        await Assert.That(harness.Dispatched[1].MessageId).IsEqualTo("custom-id");
        await Assert.That(harness.Dispatched[1].WireType).IsEqualTo(CustomType);
    }

    [Test]
    public async Task Publish_subscribe_route_waits_for_every_group()
    {
        var both = Signal();
        var release = Signal();
        var count = 0;
        await using var fixture = await Fixture.Start(new()
        {
            Handle = async (_, _) =>
        {
            if (Interlocked.Increment(ref count) == 2)
            {
                both.TrySetResult();
            }

            await release.Task;
        }
        }, log: true);

        try
        {
            await fixture.Send(new Probe(1));
            await both.Task.WaitAsync(s_limit);
            var idle = fixture.Harness.WaitForIdleAsync();
            await Assert.That(idle.IsCompleted).IsFalse();
            release.TrySetResult();
            await idle.WaitAsync(s_limit);
            await Assert.That(fixture.Harness.Sent.Count).IsEqualTo(1);
            await Assert.That(fixture.Harness.Dispatched.Count).IsEqualTo(1);
            await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(2);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Test]
    public async Task Idle_waits_for_log_group_redelivery_after_another_group_succeeds()
    {
        var clock = new Relayer.Tests.InMemoryTestClock();
        var delay = TimeSpan.FromMinutes(1);
        var firstAttempts = 0;
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (_, context) =>
            {
                if (context.Attempt == 1 && Interlocked.Increment(ref firstAttempts) == 1)
                {
                    var native = context.Features.GetRequired<NativeMessage<InMemoryDelivery>>();
                    native.Message.Redeliver(delay);
                    native.Disposition = Disposition.SettledByHandler;
                }

                return default;
            }
        }, log: true, clock: clock);

        var harness = fixture.Harness;
        using var cancellation = new CancellationTokenSource(s_limit);
        var consumed = harness.WaitForConsumedAsync<Probe>(cancellationToken: cancellation.Token);
        await fixture.Send(new Probe(1));
        await clock.NextTimer();
        await Assert.That((await consumed).Value).IsEqualTo(1);

        var idle = harness.WaitForIdleAsync();
        await Assert.That(idle.IsCompleted).IsFalse();
        await Assert.That(() => harness.Reset()).Throws<InvalidOperationException>();

        clock.Advance(delay);
        await idle.WaitAsync(s_limit);
        var attempts = harness.Consumed.Select(message => message.Attempt).Order().ToArray();
        await Assert.That(attempts).IsEquivalentTo(new[] { 1, 1, 2 });
        await Assert.That(harness.DeadLettered.Count).IsEqualTo(0);
        harness.Reset();
    }

    [Test]
    public async Task Multiple_named_transports_and_parallel_hosts_are_isolated()
    {
        await using var first = await Fixture.Start();
        await using var second = await Fixture.Start();
        await Task.WhenAll(first.Send(new Probe(1)), second.Send(new Probe(2)));

        using (var scope = first.Provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new OtherProbe(3));
        }

        await Task.WhenAll(first.Idle(), second.Idle());
        await Assert.That(first.Harness.Sent.Count).IsEqualTo(2);
        await Assert.That(first.Harness.Dispatched.Select(item => item.TransportName!).Order().ToArray()).IsEquivalentTo(new[] { "first", "second" });
        await Assert.That(first.Harness.Consumed.Count).IsEqualTo(2);
        await Assert.That(second.Harness.Sent.Count).IsEqualTo(1);
        first.Harness.Reset();
        await Assert.That(second.Harness.Consumed.Count).IsEqualTo(1);
        await Assert.That(second.Harness.Consumed[0].Read<Probe>(second.Serializer).Value).IsEqualTo(2);
    }

    [Test]
    public async Task Outbox_enlistment_and_later_native_dispatch_remain_distinct()
    {
        var outbox = new TestOutbox();
        await using var fixture = await Fixture.Start(outbox: outbox);
        using var cycle = fixture.Harness.TrackWork();
        await fixture.Send(new Probe(7));
        await Assert.That(fixture.Harness.Sent.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.Sent[0].UsesOutbox).IsTrue();
        await Assert.That(fixture.Harness.Dispatched.Count).IsEqualTo(0);
        var idle = fixture.Harness.WaitForIdleAsync();
        await Assert.That(idle.IsCompleted).IsFalse();
        var transport = fixture.Provider.GetServices<ITransport>().Single(item => item.Name == "first");
        await transport.SendAsync(outbox.Records.Single().Message, default);
        cycle.Dispose();
        await idle.WaitAsync(s_limit);
        await Assert.That(fixture.Harness.Sent.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.Dispatched.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.Dispatched[0].MessageId).IsEqualTo(fixture.Harness.Sent[0].MessageId);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Outbox_fan_out_reads_each_delivery_with_its_own_transport_serializer(bool deadLetter)
    {
        var outbox = new TestOutbox();
        var services = new ServiceCollection();
        services.AddScoped<IOutboxEnlistment>(_ => outbox);
        services.AddSingleton(new ProbeControl
        {
            Handle = (_, _) => deadLetter ? ValueTask.FromException(new InvalidOperationException("failed")) : default
        });
        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            AddRoute("first", "first-probes", 1);
            AddRoute("second", "second-probes", 2);

            void AddRoute(string name, string destination, byte marker)
            {
                builder.InMemory(name, transport =>
                {
                    transport.UseSerializer(provider => new MarkedSerializer(provider.GetRequiredService<IMessageSerializer>(), marker));
                    transport.Send<Probe>(destination);
                    transport.Consume(destination, consumer =>
                    {
                        consumer.Handler<ProbeHandler>();
                        consumer.Failures(new()
                        {
                            RetryDelays = []
                        });
                    });
                });
            }
        });
        services.AddRelayerHarness();
        await using var fixture = new Fixture(services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true }));
        await fixture.Send(new Probe(7));

        var transports = fixture.Provider.GetServices<ITransport>().ToDictionary(transport => transport.Name);

        foreach (var record in outbox.Records)
        {
            await transports[record.TransportName].SendAsync(record.Message, default);
        }

        var harness = fixture.Harness;
        await Assert.That(harness.Dispatched.Count).IsEqualTo(2);
        string? id = harness.Dispatched[0].MessageId;
        await Assert.That(id).IsNotNull();
        await Assert.That(harness.Dispatched[1].MessageId).IsEqualTo(id);

        await fixture.StartServices();
        await fixture.Idle();

        await Assert.That(harness.Consumed.Count).IsEqualTo(2);
        await Assert.That(harness.GetConsumed<Probe>().Select(probe => probe.Value).ToArray()).IsEquivalentTo(new[] { 7, 7 });
        await CheckRoutesAsync(harness.Consumed);

        if (deadLetter)
        {
            await CheckRoutesAsync(harness.Failed.Select(failure => failure.Message));
            await CheckRoutesAsync(harness.DeadLettered.Select(dead => dead.Message));
        }
        else
        {
            await Assert.That(harness.Failed.Count).IsEqualTo(0);
            var handled = await harness.WaitForConsumedAsync<Probe>().WaitAsync(s_limit);
            await Assert.That(handled.Value).IsEqualTo(7);
        }

        async Task CheckRoutesAsync(IEnumerable<HarnessMessage> observations)
        {
            var byTransport = observations.ToDictionary(observation => observation.TransportName!);
            await Assert.That(byTransport.Count).IsEqualTo(2);
            await Assert.That(byTransport["first"].Destination).IsEqualTo("first-probes");
            await Assert.That(byTransport["second"].Destination).IsEqualTo("second-probes");

            foreach (var observation in byTransport.Values)
            {
                await Assert.That(observation.MessageId).IsEqualTo(id);
                await Assert.That(harness.Read<Probe>(observation).Value).IsEqualTo(7);
            }
        }
    }

    [Test]
    public async Task Cancellation_of_idle_wait_does_not_cancel_shared_work()
    {
        var harness = new RelayerHarness();
        using var work = harness.TrackWork();
        using var cancellation = new CancellationTokenSource();
        var cancelled = harness.WaitForIdleAsync(cancellation.Token);
        var survivor = harness.WaitForIdleAsync();
        cancellation.Cancel();
        await Assert.That(async () => await cancelled).Throws<OperationCanceledException>();
        await Assert.That(survivor.IsCompleted).IsFalse();
        work.Dispose();
        work.Dispose();
        await survivor.WaitAsync(s_limit);
        harness.Reset();
    }

    [Test]
    public async Task Idle_waits_span_overlapping_work_leases()
    {
        var harness = new RelayerHarness();
        using var first = harness.TrackWork();
        var firstWait = harness.WaitForIdleAsync();
        using var second = harness.TrackWork();
        var secondWait = harness.WaitForIdleAsync();

        first.Dispose();

        await Assert.That(firstWait.IsCompleted).IsFalse();
        await Assert.That(secondWait.IsCompleted).IsFalse();
        await Assert.That(() => harness.Reset()).Throws<InvalidOperationException>();

        second.Dispose();

        await Task.WhenAll(firstWait, secondWait).WaitAsync(s_limit);
        harness.Reset();
    }

    [Test]
    public async Task Disposing_an_old_work_lease_again_does_not_complete_a_later_idle_wait()
    {
        var harness = new RelayerHarness();
        using var first = harness.TrackWork();
        first.Dispose();
        await harness.WaitForIdleAsync().WaitAsync(s_limit);

        using var second = harness.TrackWork();
        var idle = harness.WaitForIdleAsync();
        first.Dispose();

        await Assert.That(idle.IsCompleted).IsFalse();
        await Assert.That(() => harness.Reset()).Throws<InvalidOperationException>();

        second.Dispose();
        await idle.WaitAsync(s_limit);
        harness.Reset();
    }

    [Test]
    public async Task Committing_outbox_rows_are_tracked_by_id_and_failed_commits_withdraw_work()
    {
        await using var fixture = await Fixture.Start();
        var instrumentation = fixture.Provider.GetRequiredService<RelayerInstrumentation>();
        var observer = instrumentation.Observer!;
        var fast = Guid.CreateVersion7();
        var pending = Guid.CreateVersion7();
        var rolledBack = Guid.CreateVersion7();

        observer.OutboxSettled(Guid.CreateVersion7());

        using (var commit = new OutboxCommitObservation(observer, [fast, pending]))
        {
            observer.OutboxSettled(fast);
            commit.Commit();
        }

        var idle = fixture.Harness.WaitForIdleAsync();
        observer.OutboxSettled(Guid.CreateVersion7());
        await Assert.That(idle.IsCompleted).IsFalse();
        await Assert.That(() => fixture.Harness.Reset()).Throws<InvalidOperationException>();

        using (new OutboxCommitObservation(observer, [rolledBack]))
        {
            observer.OutboxSettled(pending);
            observer.OutboxSettled(fast);
            await Assert.That(idle.IsCompleted).IsFalse();
        }

        await idle.WaitAsync(s_limit);
        fixture.Harness.Reset();
    }

    [Test]
    public async Task Outbox_row_committed_twice_keeps_harness_busy_until_both_settle()
    {
        await using var fixture = await Fixture.Start();
        var observer = fixture.Provider.GetRequiredService<RelayerInstrumentation>().Observer!;
        var row = Guid.CreateVersion7();

        // Redrive can reinsert a row before its previous settlement is observed.
        observer.OutboxCommitting([row]);
        observer.OutboxCommitting([row]);
        var idle = fixture.Harness.WaitForIdleAsync();
        observer.OutboxSettled(row);
        await Assert.That(idle.IsCompleted).IsFalse();

        observer.OutboxSettled(row);
        await idle.WaitAsync(s_limit);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Caller_owned_instrumentation_outlives_the_provider(bool hosted)
    {
        using var instrumentation = new RelayerInstrumentation();
        using var listener = new MeterListener();
        var measurements = new List<long>();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (ReferenceEquals(instrument.Meter.Scope, instrumentation) && instrument.Name == "relayer.outbox.pending")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, delta, _, _) => measurements.Add(delta));
        listener.Start();

        var services = new ServiceCollection();
        services.AddSingleton(instrumentation);
        services.AddRelayer(_ =>
        {
        });
        services.AddRelayerHarness();
        RelayerHarness harness;

        using (var provider = services.BuildServiceProvider())
        {
            if (hosted)
            {
                // The host resolves its hosted services before any startup callbacks.
                _ = provider.GetServices<IHostedService>().ToArray();
            }

            var resolved = provider.GetRequiredService<RelayerInstrumentation>();

            if (!hosted)
            {
                _ = provider.GetRequiredService<RelayerHarness>();
            }

            await Assert.That(resolved).IsSameReferenceAs(instrumentation);
            resolved.AddOutboxPending(1);
            resolved.AddOutboxPending(-1);
            var rowId = Guid.CreateVersion7();
            resolved.Observer!.OutboxCommitting([rowId]);
            harness = provider.GetRequiredService<RelayerHarness>();
            var idle = harness.WaitForIdleAsync();
            await Assert.That(idle.IsCompleted).IsFalse();
            resolved.ObserveOutboxSettled(rowId);
            await idle.WaitAsync(s_limit);
        }

        instrumentation.AddOutboxPending(1);
        await Assert.That(measurements.ToArray()).IsEquivalentTo(new long[] { 1, -1, 1 });
        await Assert.That(instrumentation.Observer).IsNull();
        await Assert.That(harness.WaitForIdleAsync().IsCompleted).IsTrue();

        using var nextProvider = services.BuildServiceProvider();
        var nextHarness = nextProvider.GetRequiredService<RelayerHarness>();
        var nextRowId = Guid.CreateVersion7();
        instrumentation.Observer!.OutboxCommitting([nextRowId]);
        var nextIdle = nextHarness.WaitForIdleAsync();
        await Assert.That(nextIdle.IsCompleted).IsFalse();
        await Assert.That(harness.WaitForIdleAsync().IsCompleted).IsTrue();
        instrumentation.ObserveOutboxSettled(nextRowId);
        await nextIdle.WaitAsync(s_limit);
    }

    [Test]
    public async Task Failed_harness_attachment_leaves_caller_owned_instrumentation_reusable()
    {
        using var shared = new RelayerInstrumentation();
        using var distinct = new RelayerInstrumentation();
        var services = new ServiceCollection();
        services.AddSingleton(shared);
        services.AddRelayer(_ =>
        {
        });
        services.AddRelayerHarness();

        using (var firstProvider = services.BuildServiceProvider())
        {
            var firstHarness = firstProvider.GetRequiredService<RelayerHarness>();
            var secondServices = new ServiceCollection();
            secondServices.AddSingleton(distinct);
            secondServices.AddSingleton(shared);
            secondServices.AddRelayer(_ =>
            {
            });
            secondServices.AddRelayerHarness();
            using var secondProvider = secondServices.BuildServiceProvider();

            await Assert.That(() => secondProvider.GetRequiredService<RelayerHarness>()).Throws<InvalidOperationException>();
            var sharedRowId = Guid.CreateVersion7();
            shared.Observer!.OutboxCommitting([sharedRowId]);
            var idle = firstHarness.WaitForIdleAsync();
            await Assert.That(idle.IsCompleted).IsFalse();
            shared.ObserveOutboxSettled(sharedRowId);
            await idle.WaitAsync(s_limit);

            var thirdServices = new ServiceCollection();
            thirdServices.AddSingleton(distinct);
            thirdServices.AddRelayer(_ =>
            {
            });
            thirdServices.AddRelayerHarness();
            using var thirdProvider = thirdServices.BuildServiceProvider();
            var thirdHarness = thirdProvider.GetRequiredService<RelayerHarness>();
            var distinctRowId = Guid.CreateVersion7();
            distinct.Observer!.OutboxCommitting([distinctRowId]);
            var thirdIdle = thirdHarness.WaitForIdleAsync();
            await Assert.That(thirdIdle.IsCompleted).IsFalse();
            distinct.ObserveOutboxSettled(distinctRowId);
            await thirdIdle.WaitAsync(s_limit);
        }
    }

    [Test]
    public async Task Disposing_in_memory_transport_completes_idle_for_discarded_messages()
    {
        var clock = new Relayer.Tests.InMemoryTestClock();
        var services = new ServiceCollection();
        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport => transport.Send<Probe>("probes"));
        });
        services.ConfigureAll<InMemoryTransportOptions>(options => options.UseTimeProvider(clock));
        services.AddRelayerHarness();
        RelayerHarness harness;
        Task idle;

        await using (var provider = services.BuildServiceProvider())
        {
            var hosted = provider.GetServices<IHostedService>().OfType<InMemoryHostedService>().Single();
            await hosted.StartAsync(default);

            using (var scope = provider.CreateScope())
            {
                var sender = scope.ServiceProvider.GetRequiredService<ISender>();
                await sender.SendAsync(new Probe(1));
                await sender.SendAsync(new Probe(2), options => options.DeliverAt = clock.GetUtcNow().AddMinutes(1));
            }

            await clock.NextTimer();
            harness = provider.GetRequiredService<RelayerHarness>();
            idle = harness.WaitForIdleAsync();
            await Assert.That(idle.IsCompleted).IsFalse();
            await hosted.StopAsync(default);
            await Assert.That(idle.IsCompleted).IsFalse();
        }

        await idle.WaitAsync(s_limit);
        harness.Reset();
    }

    [Test]
    public async Task Disposing_in_memory_log_releases_receiver_and_partial_fan_out_work()
    {
        var harness = new RelayerHarness();
        await using var transport = new InMemoryTransport("local", new Dictionary<string, InMemoryEndpointOptions>
        {
            ["probes"] = new()
            {
                Capacity = 1,
                Partitions = 3,
                Capabilities = new()
                {
                    ConsumptionModel = ConsumptionModel.Log,
                    OrderedByKey = true,
                    MaxRedeliveryDelay = TimeSpan.FromMinutes(1),
                }
            }
        });
        transport.Observe(harness);
        var fastGroupReachedThird = Signal();
        var slowGroupEntered = Signal();
        var release = Signal();
        transport.RegisterConsumer("probes", (delivery, _) =>
        {
            if (delivery.Position == 2)
            {
                fastGroupReachedThird.SetResult();
            }

            return new(Disposition.Complete);
        }, "fast", concurrency: 3);
        transport.RegisterConsumer("probes", async (_, _) =>
        {
            slowGroupEntered.TrySetResult();
            await release.Task;
            return Disposition.Redeliver(TimeSpan.FromMinutes(1));
        }, "slow", concurrency: 3);
        await transport.StartAsync(default);

        try
        {
            var message = new OutgoingMessage("probes", default, default, orderingKey: new WireString("same"));
            await transport.SendAsync(message, default).AsTask().WaitAsync(s_limit);
            await slowGroupEntered.Task.WaitAsync(s_limit);
            await transport.SendAsync(message, default).AsTask().WaitAsync(s_limit);
            await transport.SendAsync(message, default).AsTask().WaitAsync(s_limit);
            await fastGroupReachedThird.Task.WaitAsync(s_limit);

            // The slow group holds the first delivery and has room to queue only the second.
            var stop = transport.StopAsync(default);
            release.SetResult();
            await stop.WaitAsync(s_limit);
            var idle = harness.WaitForIdleAsync();
            await Assert.That(idle.IsCompleted).IsFalse();

            await transport.DisposeAsync();
            await idle.WaitAsync(s_limit);
            harness.Reset();
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Harness_observes_only_the_effective_instrumentation(bool callerOwned)
    {
        using var shared = new RelayerInstrumentation();
        var firstServices = new ServiceCollection();
        firstServices.AddSingleton(shared);
        firstServices.AddRelayer(_ =>
        {
        });
        firstServices.AddRelayerHarness();
        using var firstProvider = firstServices.BuildServiceProvider();
        var firstHarness = firstProvider.GetRequiredService<RelayerHarness>();

        using RelayerInstrumentation? local = callerOwned ? new() : null;
        var secondServices = new ServiceCollection();
        secondServices.AddSingleton(shared);

        if (local is not null)
        {
            secondServices.AddSingleton(local);
        }
        else
        {
            secondServices.AddSingleton<RelayerInstrumentation>(static _ => new());
        }

        secondServices.AddRelayer(_ =>
        {
        });
        secondServices.AddRelayerHarness();

        using (var secondProvider = secondServices.BuildServiceProvider())
        {
            _ = secondProvider.GetServices<IHostedService>().ToArray();
            var secondHarness = secondProvider.GetRequiredService<RelayerHarness>();
            var effective = secondProvider.GetRequiredService<RelayerInstrumentation>();
            await Assert.That(shared.Observer).IsSameReferenceAs(firstHarness);
            await Assert.That(effective.Observer).IsSameReferenceAs(secondHarness);
        }

        await Assert.That(local?.Observer).IsNull();
        await Assert.That(shared.Observer).IsSameReferenceAs(firstHarness);
    }

    [Test]
    public async Task Idle_wait_stays_pending_when_an_earlier_scheduled_message_arrives_first()
    {
        var clock = new Relayer.Tests.InMemoryTestClock();
        await using var fixture = await Fixture.Start(clock: clock);
        using var scope = fixture.Provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var harness = fixture.Harness;
        var now = clock.GetUtcNow();

        await sender.SendAsync(new Probe(60), options => options.DeliverAt = now.AddHours(1));
        await clock.NextTimer();
        var idle = harness.WaitForIdleAsync();

        await sender.SendAsync(new Probe(1), options => options.DeliverAt = now.AddMinutes(1));
        await clock.NextTimer();
        clock.Advance(TimeSpan.FromMinutes(1));
        var first = await harness.WaitForConsumedAsync<Probe>().WaitAsync(s_limit);
        await Assert.That(first.Value).IsEqualTo(1);
        await clock.NextTimer();
        await Assert.That(idle.IsCompleted).IsFalse();
        await Assert.That(() => harness.Reset()).Throws<InvalidOperationException>();

        clock.Advance(TimeSpan.FromMinutes(59));
        await idle.WaitAsync(s_limit);
        var consumed = harness.GetConsumed<Probe>();
        await Assert.That(consumed.Count).IsEqualTo(2);
        await Assert.That(consumed[0].Value).IsEqualTo(1);
        await Assert.That(consumed[1].Value).IsEqualTo(60);
        harness.Reset();
    }

    [Test]
    public async Task Delayed_native_message_keeps_harness_busy()
    {
        var clock = new Relayer.Tests.InMemoryTestClock();
        await using var fixture = await Fixture.Start(clock: clock);

        using (var scope = fixture.Provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(1), options => options.DeliverAt = clock.GetUtcNow().AddMinutes(1));
        }

        await clock.NextTimer();
        var idle = fixture.Harness.WaitForIdleAsync();
        await Assert.That(idle.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromMinutes(1));
        await idle.WaitAsync(s_limit);
        await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Idle_wait_tracks_scheduled_delivery_across_transport_restart()
    {
        var clock = new Relayer.Tests.InMemoryTestClock();
        await using var fixture = await Fixture.Start(clock: clock);
        var transport = fixture.Provider.GetServices<ITransport>().Single(item => item.Name == "first");
        var delay = TimeSpan.FromMinutes(1);

        using (var scope = fixture.Provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(1), options => options.DeliverAt = clock.GetUtcNow().Add(delay));
        }

        await clock.NextTimer();
        var idle = fixture.Harness.WaitForIdleAsync();
        await Assert.That(idle.IsCompleted).IsFalse();

        await transport.StopAsync(default).WaitAsync(s_limit);
        clock.Advance(delay);
        await Assert.That(idle.IsCompleted).IsFalse();
        await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(0);

        await transport.StartAsync(default).WaitAsync(s_limit);
        await idle.WaitAsync(s_limit);
        await Assert.That(fixture.Harness.GetConsumed<Probe>().Single().Value).IsEqualTo(1);
        fixture.Harness.Reset();
    }

    [Test]
    public async Task Native_batch_dispatch_copies_borrowed_payloads()
    {
        await using var fixture = await Fixture.Start();
        var transport = fixture.Provider.GetServices<ITransport>().Single(item => item.Name == "first");
        var bytes = "{\"Value\":31}"u8.ToArray();
        var id = Guid.CreateVersion7().ToString("D");
        var headers = new KeyValuePair<string, WireString>[] { new("ce_id", new WireString(id)), new("ce_type", new WireString("harness.probe;v=1")) };
        await transport.SendBatchAsync(new OutgoingMessage[] { new("probes", bytes, headers) }, default);
        Array.Fill(bytes, (byte)0);
        Array.Clear(headers);
        await fixture.Idle();
        await Assert.That(fixture.Harness.Dispatched.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.GetDispatched<Probe>().Single().Value).IsEqualTo(31);
        await Assert.That(fixture.Harness.Sent.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Failed_send_releases_work_and_preserves_error()
    {
        await using var fixture = await Fixture.Start();
        using var scope = fixture.Provider.CreateScope();
        await Assert.That(async () => await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(1), options => options.OrderingKey = "unsupported")).Throws<InvalidOperationException>();
        await fixture.Idle();
        await Assert.That(fixture.Harness.Sent.Count).IsEqualTo(0);
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Native_redelivery_keeps_work_pending_until_success()
    {
        var clock = new Relayer.Tests.InMemoryTestClock();
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (_, context) =>
            {
                if (context.Attempt == 1)
                {
                    var native = context.Features.GetRequired<NativeMessage<InMemoryDelivery>>();
                    native.Message.Redeliver(TimeSpan.FromMinutes(1));
                    native.Disposition = Disposition.SettledByHandler;
                }

                return default;
            }
        }, clock: clock);
        using var cancellation = new CancellationTokenSource(s_limit);
        var consumed = fixture.Harness.WaitForConsumedAsync<Probe>(cancellationToken: cancellation.Token);
        await fixture.Send(new Probe(1));
        await clock.NextTimer();
        await Assert.That(consumed.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromMinutes(1));
        await Assert.That((await consumed).Value).IsEqualTo(1);
        await fixture.Idle();
        await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(2);
        await Assert.That(fixture.Harness.Consumed[0].Attempt).IsEqualTo(1);
        await Assert.That(fixture.Harness.Consumed[1].Attempt).IsEqualTo(2);
        await Assert.That(fixture.Harness.DeadLettered.Count).IsEqualTo(0);
    }

    [Test]
    public async Task ReplyAsync_rejects_a_standalone_context_before_resolving_services()
    {
        var names = new HeaderNames();
        var headers = new Dictionary<string, string>
        {
            [names.ReplyTo] = "replies",
            [names.CorrelationId] = "request-1"
        };
        var services = new RecordingServiceProvider();
        var context = new TestMessageContext(new("harness.probe", 1), services, headers);
        var response = new Probe(1);

        await Assert.That(async () => await context.ReplyAsync(response))
            .Throws<InvalidOperationException>().WithMessageContaining("consume pipeline");
        await Assert.That(async () => await context.ReplyAsync(response, CancellationToken.None))
            .Throws<InvalidOperationException>().WithMessageContaining("consume pipeline");
        await Assert.That(services.Lookups).IsEqualTo(0);
    }

    [Test]
    public async Task Test_context_header_lookup_is_case_sensitive_even_with_case_insensitive_input()
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["Tenant"] = "one" };
        await Assert.That(headers["Tenant"]).IsEqualTo("one");
        await Assert.That(headers["tenant"]).IsEqualTo("one");

        var context = new TestMessageContext(new("harness.probe", 1), headers: headers);
        await Assert.That(context.Headers.TryGetValue("Tenant", out var tenant)).IsTrue();
        await Assert.That(tenant.ToString()).IsEqualTo("one");
        await Assert.That(context.Headers.TryGetValue("tenant", out var missing)).IsFalse();
        await Assert.That(missing).IsEqualTo(default(WireString));

        var withoutHeaders = new TestMessageContext(new("harness.probe", 1));
        await Assert.That(withoutHeaders.Headers.TryGetValue("tenant", out var absent)).IsFalse();
        await Assert.That(absent).IsEqualTo(default(WireString));
    }

    [Test]
    public async Task Test_context_supports_headers_services_features_and_handler_invocation()
    {
        var headers = new Dictionary<string, string> { ["tenant"] = "one" };
        var services = new ServiceCollection().AddSingleton(new ProbeControl()).BuildServiceProvider();
        await using var provider = services;
        using var cancellation = new CancellationTokenSource();
        var context = new TestMessageContext(new("harness.probe", 3), provider, headers, "fixed-id", 2, cancellation.Token);
        headers["tenant"] = "two";
        context.Features.Set(new Marker(42));
        var invoked = false;
        MessageType receivedType = default;
        var handler = new ProbeHandler(new()
        {
            Handle = (_, seen) =>
        {
            invoked = ReferenceEquals(context, seen);
            receivedType = seen.MessageType;
            return default;
        }
        });
        await handler.HandleAsync(new Probe(1), context, context.CancellationToken);
        await Assert.That(invoked).IsTrue();
        await Assert.That(receivedType.Name).IsEqualTo("harness.probe");
        await Assert.That(receivedType.Version).IsEqualTo(3);
        await Assert.That(context.Headers.TryGetValue("tenant", out var tenant)).IsTrue();
        await Assert.That(tenant.ToString()).IsEqualTo("one");
        await Assert.That(context.Features.GetRequired<Marker>().Value).IsEqualTo(42);
        await Assert.That(context.MessageId).IsEqualTo("fixed-id");
        await Assert.That(context.Attempt).IsEqualTo(2);
        await Assert.That(context.Services.GetRequiredService<ProbeControl>()).IsNotNull();
        cancellation.Cancel();
        await Assert.That(context.CancellationToken.IsCancellationRequested).IsTrue();
        await Assert.That(() => new TestMessageContext(new("probe", 1), attempt: 0)).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    [Arguments("")]
    [Arguments(" \t ")]
    public async Task Test_context_rejects_blank_message_ids(string messageId)
    {
        var error = await Assert.That(() => new TestMessageContext(new("probe", 1), messageId: messageId))
            .Throws<ArgumentException>();
        await Assert.That(error?.ParamName).IsEqualTo("messageId");
    }

    [Test]
    public async Task Test_context_defaults_to_distinct_uuidv7_ids_attempt_one_and_empty_services()
    {
        var messageType = new MessageType("harness.probe", 1);
        var first = new TestMessageContext(messageType);
        var second = new TestMessageContext(messageType);

        var firstId = Guid.Parse(first.MessageId);
        var secondId = Guid.Parse(second.MessageId);
        await Assert.That(firstId.Version).IsEqualTo(7);
        await Assert.That(secondId.Version).IsEqualTo(7);
        await Assert.That(firstId).IsNotEqualTo(secondId);
        await Assert.That(first.Attempt).IsEqualTo(1);
        await Assert.That(first.Services.GetService(typeof(ProbeControl))).IsNull();
    }

    [Test]
    public async Task Test_context_generates_a_message_id_for_null()
    {
        var context = new TestMessageContext(new("probe", 1), messageId: null);
        await Assert.That(string.IsNullOrWhiteSpace(context.MessageId)).IsFalse();
    }

    [Test]
    public async Task Test_context_accepts_a_native_message_feature()
    {
        var context = new TestMessageContext(new("harness.probe", 1));
        var native = new Marker(7);
        context.Features.Set(new NativeMessage<Marker>(native));
        var feature = context.Features.GetRequired<NativeMessage<Marker>>();
        await Assert.That(feature.Message).IsSameReferenceAs(native);
        await Assert.That(feature.Disposition).IsEqualTo(Disposition.Complete);
    }

    [Test]
    public async Task Test_context_features_are_isolated_between_instances()
    {
        var messageType = new MessageType("harness.probe", 1);
        var first = new TestMessageContext(messageType);
        var second = new TestMessageContext(messageType);
        var firstMarker = new Marker(1);
        var secondMarker = new Marker(2);

        first.Features.Set(firstMarker);
        await Assert.That(second.Features.Get<Marker>()).IsNull();

        second.Features.Set(secondMarker);
        await Assert.That(first.Features.Get<Marker>()).IsSameReferenceAs(firstMarker);
        await Assert.That(second.Features.Get<Marker>()).IsSameReferenceAs(secondMarker);

        first.Features.Clear();
        await Assert.That(first.Features.Get<Marker>()).IsNull();
        await Assert.That(second.Features.Get<Marker>()).IsSameReferenceAs(secondMarker);
    }

    [Test]
    public async Task Registration_rejects_missing_relayer_and_duplicate_harness()
    {
        var services = new ServiceCollection();
        await Assert.That(() => services.AddRelayerHarness()).Throws<InvalidOperationException>();
        services.AddRelayer(_ =>
        {
        });
        services.AddRelayerHarness();
        await Assert.That(() => services.AddRelayerHarness()).Throws<InvalidOperationException>();
    }

    private sealed class RecordingServiceProvider : IServiceProvider
    {
        public int Lookups
        {
            get; private set;
        }

        public object? GetService(Type serviceType)
        {
            Lookups++;
            return null;
        }
    }

    private sealed record Marker(int Value);

    [Test]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task Batch_consumption_records_each_delivery_and_partial_failure(bool handlerFails, bool settlementFails)
    {
        var services = new ServiceCollection();
        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.AddTransport<InMemoryTransportOptions, InMemoryConsumerOptions>("batch", transport =>
                transport.Consume("probes", consumer => consumer.Handler<BatchProbeHandler>().Batch(2, TimeSpan.FromSeconds(1))));
        });
        services.AddRelayerHarness();
        await using var provider = services.BuildServiceProvider();
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var declaration = provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0];
        var descriptor = provider.GetRequiredService<HandlerRegistry>().Descriptors.Single();
        var settlementError = new InvalidOperationException("settlement");
        var pipelineBuilder = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), serializer, static (_, _, _) => default);

        if (!handlerFails)
        {
            pipelineBuilder.Settle(context => settlementFails && context.MessageId == "two"
                ? ValueTask.FromException(settlementError)
                : default);
        }

        var pipeline = pipelineBuilder.BuildBatch(descriptor, declaration);
        var body = new ArrayBufferWriter<byte>();
        serializer.Serialize(new Probe(1), body);
        using var first = pipeline.RentContext(new ConsumeMessage
        {
            MessageId = "one",
            MessageType = new("harness.probe", 1),
            Body = new(body.WrittenMemory),
        });
        int secondValue = handlerFails ? 2 : 3;
        var secondBody = new ArrayBufferWriter<byte>();
        serializer.Serialize(new Probe(secondValue), secondBody);
        using var second = pipeline.RentContext(new ConsumeMessage
        {
            MessageId = "two",
            MessageType = new("harness.probe", 1),
            Body = new(secondBody.WrittenMemory),
        });
        var harness = provider.GetRequiredService<RelayerHarness>();
        using var cancellation = new CancellationTokenSource();
        var firstWait = harness.WaitForConsumedAsync<Probe>(message => message.Value == 1, cancellation.Token);
        var secondWait = harness.WaitForConsumedAsync<Probe>(message => message.Value == secondValue, cancellation.Token);
        var batch = new[] { first, second };

        if (settlementFails)
        {
            await Assert.That(async () => await pipeline.ProcessBatchAsync(batch))
                .Throws<InvalidOperationException>().WithMessage("settlement");
        }
        else
        {
            await pipeline.ProcessBatchAsync(batch);
        }

        await harness.WaitForIdleAsync().WaitAsync(s_limit);
        await Assert.That((await firstWait.WaitAsync(s_limit)).Value).IsEqualTo(1);
        await Assert.That((await harness.WaitForConsumedAsync<Probe>().WaitAsync(s_limit)).Value).IsEqualTo(1);
        await Assert.That(harness.Consumed.Count).IsEqualTo(2);
        await Assert.That(harness.GetConsumed<Probe>().Select(message => message.Value).ToArray())
            .IsEquivalentTo(new[] { 1, secondValue });

        if (!handlerFails && !settlementFails)
        {
            await Assert.That((await secondWait.WaitAsync(s_limit)).Value).IsEqualTo(secondValue);
            await Assert.That(harness.Failed.Count).IsEqualTo(0);
            return;
        }

        await Assert.That(secondWait.IsCompleted).IsFalse();
        cancellation.Cancel();
        await Assert.That(async () => await secondWait).Throws<OperationCanceledException>();
        await Assert.That(harness.Failed.Count).IsEqualTo(1);
        await Assert.That(harness.Failed[0].Message.MessageId).IsEqualTo("two");
        await Assert.That(harness.Read<Probe>(harness.Failed[0].Message).Value).IsEqualTo(secondValue);

        if (settlementFails)
        {
            await Assert.That(harness.Failed[0].Error).IsSameReferenceAs(settlementError);
        }
    }

    [Test]
    public async Task Failed_native_batch_dispatch_preserves_each_failure_and_releases_work()
    {
        await using var fixture = await Fixture.Start();
        var transport = fixture.Provider.GetServices<ITransport>().Single(item => item.Name == "first");
        var first = "first"u8.ToArray();
        var second = "second"u8.ToArray();
        OutgoingMessage[] batch = [new("missing", first), new("missing", second)];

        var error = await Assert.That(async () => await transport.SendBatchAsync(batch, default))
            .Throws<InvalidOperationException>();
        Array.Clear(first);
        Array.Clear(second);
        await fixture.Idle();

        var failures = fixture.Harness.Failed;
        await Assert.That(failures.Count).IsEqualTo(2);

        foreach (var failure in failures)
        {
            await Assert.That(failure.Operation).IsEqualTo(HarnessOperation.Dispatch);
            await Assert.That(failure.Error).IsSameReferenceAs(error);
        }

        await Assert.That(failures[0].Message.Body.Span.SequenceEqual("first"u8)).IsTrue();
        await Assert.That(failures[1].Message.Body.Span.SequenceEqual("second"u8)).IsTrue();
        await Assert.That(fixture.Harness.Dispatched.Count).IsEqualTo(0);
        await Assert.That(fixture.Harness.Sent.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Failed_native_dispatch_preserves_failure_and_releases_work()
    {
        await using var fixture = await Fixture.Start();
        var transport = fixture.Provider.GetServices<ITransport>().Single(item => item.Name == "first");
        await Assert.That(async () => await transport.SendAsync(new("missing", new byte[] { 1 }), default))
            .Throws<InvalidOperationException>();
        await fixture.Idle();
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.Failed[0].Operation).IsEqualTo(HarnessOperation.Dispatch);
        await Assert.That(fixture.Harness.Dispatched.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Wait_for_consumed_stops_at_the_first_matching_recorded_delivery()
    {
        await using var fixture = await Fixture.Start();

        for (var value = 1; value <= 3; value++)
        {
            await fixture.Send(new Probe(value));
            await fixture.Idle();
        }

        var seen = new List<int>();
        var consumed = await fixture.Harness.WaitForConsumedAsync<Probe>(message =>
        {
            seen.Add(message.Value);
            return message.Value > 1;
        }).WaitAsync(s_limit);

        await Assert.That(consumed).IsEqualTo(new Probe(2));
        await Assert.That(seen.Count).IsEqualTo(2);
        await Assert.That(seen[0]).IsEqualTo(1);
        await Assert.That(seen[1]).IsEqualTo(2);
    }

    [Test]
    public async Task Rejected_reset_preserves_consumed_history_until_idle_reset()
    {
        await using var fixture = await Fixture.Start();
        var harness = fixture.Harness;
        await fixture.Send(new Probe(1));
        await fixture.Idle();

        using (harness.TrackWork())
        {
            await Assert.That(() => harness.Reset()).Throws<InvalidOperationException>();
            await Assert.That(harness.GetConsumed<Probe>().Single().Value).IsEqualTo(1);
            var earlier = await harness.WaitForConsumedAsync<Probe>().WaitAsync(s_limit);
            await Assert.That(earlier.Value).IsEqualTo(1);
        }

        await fixture.Idle();
        harness.Reset();
        await Assert.That(harness.GetConsumed<Probe>()).IsEmpty();

        var afterReset = harness.WaitForConsumedAsync<Probe>();
        await Assert.That(afterReset.IsCompleted).IsFalse();
        await fixture.Send(new Probe(2));
        await Assert.That((await afterReset.WaitAsync(s_limit)).Value).IsEqualTo(2);
    }

    [Test]
    public async Task Wait_for_consumed_matches_deliveries_handled_before_and_after_the_call()
    {
        await using var fixture = await Fixture.Start();
        await fixture.Send(new Probe(1));
        await fixture.Idle();
        var earlier = await fixture.Harness.WaitForConsumedAsync<Probe>(message => message.Value == 1).WaitAsync(s_limit);
        await Assert.That(earlier.Value).IsEqualTo(1);
        var later = fixture.Harness.WaitForConsumedAsync<Probe>(message => message.Value == 2);
        await Assert.That(later.IsCompleted).IsFalse();
        await fixture.Send(new Probe(3));
        await fixture.Idle();
        await Assert.That(later.IsCompleted).IsFalse();
        await fixture.Send(new Probe(2));
        await Assert.That((await later.WaitAsync(s_limit)).Value).IsEqualTo(2);
        await fixture.Idle();
        fixture.Harness.Reset();
        var afterReset = fixture.Harness.WaitForConsumedAsync<Probe>();
        await Assert.That(afterReset.IsCompleted).IsFalse();
        await fixture.Send(new Probe(4));
        await Assert.That((await afterReset.WaitAsync(s_limit)).Value).IsEqualTo(4);
    }

    [Test]
    public async Task Reset_preserves_a_pending_wait_for_a_matching_delivery()
    {
        await using var fixture = await Fixture.Start();
        await fixture.Send(new Probe(1));
        await fixture.Idle();

        var expected = new Probe(2);
        var pending = fixture.Harness.WaitForConsumedAsync<Probe>(message => message == expected);
        await Assert.That(pending.IsCompleted).IsFalse();

        fixture.Harness.Reset();
        await Assert.That(pending.IsCompleted).IsFalse();

        await fixture.Send(expected);
        await Assert.That(await pending.WaitAsync(s_limit)).IsEqualTo(expected);
        await fixture.Idle();
        await Assert.That(fixture.Harness.GetConsumed<Probe>().Single()).IsEqualTo(expected);
    }

    [Test]
    public async Task Wait_for_consumed_completes_both_matching_waits_after_the_middle_wait_is_canceled()
    {
        await using var fixture = await Fixture.Start();
        using var cancellation = new CancellationTokenSource();
        var first = fixture.Harness.WaitForConsumedAsync<Probe>();
        var middle = fixture.Harness.WaitForConsumedAsync<Probe>(cancellationToken: cancellation.Token);
        var last = fixture.Harness.WaitForConsumedAsync<Probe>(message => message.Value == 1);

        cancellation.Cancel();
        await Assert.That(async () => await middle.WaitAsync(s_limit)).Throws<OperationCanceledException>();
        await Assert.That(first.IsCompleted).IsFalse();
        await Assert.That(last.IsCompleted).IsFalse();

        var probe = new Probe(1);
        await fixture.Send(probe);
        await Assert.That(await first.WaitAsync(s_limit)).IsEqualTo(probe);
        await Assert.That(await last.WaitAsync(s_limit)).IsEqualTo(probe);
        await fixture.Idle();
        await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Wait_for_consumed_completes_the_next_live_wait_when_a_predicate_throws()
    {
        await using var fixture = await Fixture.Start();
        var probe = new Probe(1);
        var error = new InvalidOperationException("predicate");
        var throwing = fixture.Harness.WaitForConsumedAsync<Probe>(_ => throw error);
        var matching = fixture.Harness.WaitForConsumedAsync<Probe>(message => message.Value == probe.Value);

        await fixture.Send(probe);

        var thrown = await Assert.That(async () => await throwing.WaitAsync(s_limit)).Throws<InvalidOperationException>();
        await Assert.That(thrown).IsSameReferenceAs(error);
        await Assert.That(await matching.WaitAsync(s_limit)).IsEqualTo(probe);

        await fixture.Idle();
        await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(0);
        await Assert.That(fixture.Harness.DeadLettered.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Wait_for_consumed_skips_the_history_predicate_when_already_canceled()
    {
        await using var fixture = await Fixture.Start();
        var probe = new Probe(1);
        await fixture.Send(probe);
        await fixture.Idle();

        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        int calls = 0;
        var wait = fixture.Harness.WaitForConsumedAsync<Probe>(_ =>
        {
            calls++;
            return true;
        }, cancellation.Token);

        var error = await Assert.That(async () => await wait.WaitAsync(s_limit)).Throws<OperationCanceledException>();
        await Assert.That(error!.CancellationToken).IsEqualTo(cancellation.Token);
        await Assert.That(calls).IsZero();

        var recorded = await fixture.Harness.WaitForConsumedAsync<Probe>().WaitAsync(s_limit);
        await Assert.That(recorded).IsEqualTo(probe);
    }

    [Test]
    [Arguments(1, false)]
    [Arguments(2, false)]
    [Arguments(3, false)]
    [Arguments(2, true)]
    public async Task Wait_for_consumed_checks_history_before_deliveries_recorded_during_the_scan(
        int firstMatch, bool cancelDuringHistory)
    {
        await using var fixture = await Fixture.Start();
        await fixture.Send(new Probe(1));
        await fixture.Idle();

        var entered = Signal();
        using var release = new ManualResetEventSlim();
        using var cancellation = new CancellationTokenSource(s_limit);
        var calls = new ConcurrentQueue<int>();
        var wait = Task.Run(() => fixture.Harness.WaitForConsumedAsync<Probe>(message =>
        {
            calls.Enqueue(message.Value);

            if (message.Value == 1)
            {
                entered.SetResult();

                if (!release.Wait(s_limit))
                {
                    throw new TimeoutException("The historical predicate was not released.");
                }
            }

            return message.Value >= firstMatch;
        }, cancellation.Token));

        int callsDuringHistory;

        try
        {
            await entered.Task.WaitAsync(s_limit);
            await fixture.Send(new Probe(2));
            await fixture.Idle();
            await fixture.Send(new Probe(3));
            await fixture.Idle();
            callsDuringHistory = calls.Count;

            if (cancelDuringHistory)
            {
                cancellation.Cancel();
            }
        }
        finally
        {
            release.Set();
        }

        if (cancelDuringHistory)
        {
            await Assert.That(async () => await wait.WaitAsync(s_limit)).Throws<OperationCanceledException>();
        }
        else
        {
            await Assert.That((await wait.WaitAsync(s_limit)).Value).IsEqualTo(firstMatch);
        }

        await Assert.That(callsDuringHistory).IsEqualTo(1);
        await Assert.That(calls.SequenceEqual(Enumerable.Range(1, cancelDuringHistory ? 1 : firstMatch))).IsTrue();
    }

    [Test]
    public async Task Wait_for_consumed_completes_after_an_in_process_retry_succeeds()
    {
        var calls = 0;
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (_, _) =>
            Interlocked.Increment(ref calls) == 1 ? ValueTask.FromException(new InvalidOperationException("transient")) : default
        },
            failures: new()
            {
                RetryDelays = [TimeSpan.Zero]
            });
        var consumed = fixture.Harness.WaitForConsumedAsync<Probe>();
        await fixture.Send(new Probe(1));
        await Assert.That((await consumed.WaitAsync(s_limit)).Value).IsEqualTo(1);
        await Assert.That(calls).IsEqualTo(2);
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Wait_for_consumed_completes_after_an_in_process_retry_requests_completion()
    {
        var calls = 0;
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (_, context) =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                return ValueTask.FromException(new InvalidOperationException("transient"));
            }

            context.Features.Get<ISettlementFeature>()!.Complete();
            return default;
        }
        }, failures: new()
        {
            RetryDelays = [TimeSpan.Zero]
        });
        var consumed = fixture.Harness.WaitForConsumedAsync<Probe>();
        await fixture.Send(new Probe(1));
        await Assert.That((await consumed.WaitAsync(s_limit)).Value).IsEqualTo(1);
        await Assert.That(calls).IsEqualTo(2);
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Wait_for_consumed_ignores_a_requested_dead_letter_that_a_copy_fallback_completes()
    {
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (message, context) =>
        {
            if (message.Value == 1)
            {
                context.Features.Get<ISettlementFeature>()!.DeadLetter("manual");
            }

            return default;
        }
        }, failures: new()
        {
            RetryDelays = [],
            DeadLetterEndpoint = "probes-dead"
        }, nativeDeadLetter: false);
        var deadLettered = fixture.Harness.WaitForConsumedAsync<Probe>(message => message.Value == 1);
        await fixture.Send(new Probe(1));
        // One receiver handles deliveries in order, so the first is settled once the second is handled.
        await fixture.Send(new Probe(2));
        await fixture.Harness.WaitForConsumedAsync<Probe>(message => message.Value == 2).WaitAsync(s_limit);
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(0);
        await Assert.That(deadLettered.IsCompleted).IsFalse();
    }

    [Test]
    public async Task Wait_for_consumed_skips_a_failed_attempt_until_native_redelivery_succeeds()
    {
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (_, context) =>
            context.Attempt == 1 ? ValueTask.FromException(new InvalidOperationException("first")) : default
        },
            failures: new()
            {
                RetryDelays = [],
                RedeliveryDelays = [TimeSpan.Zero]
            });
        var consumed = fixture.Harness.WaitForConsumedAsync<Probe>();
        await fixture.Send(new Probe(1));
        await consumed.WaitAsync(s_limit);
        // The wait completes only after the second attempt, so both attempts are already recorded.
        await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(2);
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Wait_for_consumed_ignores_dead_lettered_and_discarded_deliveries_and_cancels_only_its_wait()
    {
        await using var fixture = await Fixture.Start(new()
        {
            Handle = (message, _) =>
            ValueTask.FromException(message.Value == 1 ? new InvalidOperationException("poison") : new DiscardedProbeException())
        },
            failures: new()
            {
                RetryDelays = []
            },
            classifier: new FailureClassifierBuilder().On<DiscardedProbeException>(FailureAction.Discard).Build());
        using var cancellation = new CancellationTokenSource();
        var consumed = fixture.Harness.WaitForConsumedAsync<Probe>(cancellationToken: cancellation.Token);
        await fixture.Send(new Probe(1));
        await fixture.Send(new Probe(2));
        await fixture.Idle();
        await Assert.That(fixture.Harness.DeadLettered.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(2);
        await Assert.That(consumed.IsCompleted).IsFalse();
        cancellation.Cancel();
        await Assert.That(async () => await consumed).Throws<OperationCanceledException>();
        await Assert.That(fixture.Harness.WaitForIdleAsync().IsCompleted).IsTrue();
    }

    [Test]
    public async Task Wait_for_consumed_stops_scanning_history_when_the_predicate_throws()
    {
        await using var fixture = await Fixture.Start();
        await fixture.Send(new Probe(1));
        await fixture.Idle();
        await fixture.Send(new Probe(2));
        await fixture.Idle();

        var seen = new List<int>();
        var error = new InvalidOperationException("predicate");
        var consumed = fixture.Harness.WaitForConsumedAsync<Probe>(probe =>
        {
            seen.Add(probe.Value);
            return probe.Value == 1 ? throw error : probe.Value == 2;
        });

        var thrown = await Assert.That(async () => await consumed.WaitAsync(s_limit)).Throws<InvalidOperationException>();
        await Assert.That(thrown).IsSameReferenceAs(error);
        await Assert.That(seen).IsEquivalentTo(new[] { 1 });

        var second = await fixture.Harness.WaitForConsumedAsync<Probe>(probe => probe.Value == 2).WaitAsync(s_limit);
        await Assert.That(second.Value).IsEqualTo(2);
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Wait_for_consumed_reports_predicate_failures_to_the_waiter()
    {
        await using var fixture = await Fixture.Start();
        var error = new InvalidOperationException("predicate");
        var consumed = fixture.Harness.WaitForConsumedAsync<Probe>(_ => throw error);
        await fixture.Send(new Probe(1));
        await fixture.Idle();
        await Assert.That(async () => await consumed.WaitAsync(s_limit)).Throws<InvalidOperationException>().WithMessage("predicate");
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Wait_for_consumed_reports_deserialization_failures_only_to_the_waiter()
    {
        var error = new InvalidOperationException("harness read");
        var control = new ProbeControl
        {
            Handle = (_, context) =>
            {
                // The handler already has the decoded message. Fail only the next read of its recorded body.
                var serializer = (MarkedSerializer)context.Services.GetMessageSerializer("first");
                serializer.NextReadError = error;
                return default;
            }
        };
        await using var fixture = await Fixture.Start(control, serializerMarker: 11);
        var firstCalled = false;
        var secondCalled = false;
        var first = fixture.Harness.WaitForConsumedAsync<Probe>(_ => firstCalled = true);
        var second = fixture.Harness.WaitForConsumedAsync<Probe>(_ => secondCalled = true);

        var sent = new Probe(1);
        await fixture.Send(sent);
        await fixture.Idle();

        var both = Task.WhenAll(first, second);
        var thrown = await Assert.That(async () => await both.WaitAsync(s_limit)).Throws<InvalidOperationException>();
        await Assert.That(thrown).IsSameReferenceAs(error);
        var successful = first.IsFaulted ? second : first;
        await Assert.That(await successful).IsEqualTo(sent);
        await Assert.That(firstCalled).IsEqualTo(first.IsCompletedSuccessfully);
        await Assert.That(secondCalled).IsEqualTo(second.IsCompletedSuccessfully);
        await Assert.That(fixture.Harness.Consumed.Count).IsEqualTo(1);
        await Assert.That(fixture.Harness.Failed.Count).IsEqualTo(0);
        await Assert.That(fixture.Harness.DeadLettered.Count).IsEqualTo(0);

        var recorded = await fixture.Harness.WaitForConsumedAsync<Probe>().WaitAsync(s_limit);
        await Assert.That(recorded.Value).IsEqualTo(1);
    }

    private sealed class TestOutbox : IOutboxEnlistment
    {
        public bool IsActive => true;

        public List<OutboxRecord> Records
        {
            get;
        } = [];

        public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var message = record.Message;
            var headers = message.Headers.ToArray();

            for (var i = 0; i < headers.Length; i++)
            {
                headers[i] = new(headers[i].Key, new WireString(headers[i].Value.ToString()));
            }

            Records.Add(record with
            {
                Message = new(message.Destination, message.Body.ToArray(), headers)
            });
            return default;
        }
    }

    [Test]
    public async Task Consumed_history_preserves_the_original_version_and_value_after_an_upcast()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ProbeV2Handler>();
        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.Infrastructure().Upcasters.Add(new ProbeUpgrade());
            builder.InMemory("first", transport =>
            {
                transport.Send<Probe>("probes");
                transport.Send<ProbeV2>("probes");
                transport.Consume("probes", consumer => consumer.Handler<ProbeV2Handler>());
            });
        });
        services.AddRelayerHarness();

        await using var fixture = new Fixture(services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true }));
        await fixture.StartServices();
        var original = new Probe(1);
        await fixture.Send(original);
        await fixture.Idle();

        var handler = fixture.Provider.GetRequiredService<ProbeV2Handler>();
        await Assert.That(handler.Handled).IsEqualTo(new ProbeV2(2));
        var recorded = await fixture.Harness.WaitForConsumedAsync<Probe>().WaitAsync(s_limit);
        await Assert.That(recorded).IsEqualTo(original);

        var waiting = fixture.Harness.WaitForConsumedAsync<ProbeV2>();
        await Assert.That(waiting.IsCompleted).IsFalse();

        var delivery = fixture.Harness.Consumed.Single();
        await Assert.That(fixture.Harness.GetConsumed<Probe>().Single()).IsEqualTo(original);
        await Assert.That(fixture.Harness.GetConsumed<ProbeV2>()).IsEmpty();
        await Assert.That(fixture.Harness.Read<Probe>(delivery)).IsEqualTo(original);
        await Assert.That(() => fixture.Harness.Read<ProbeV2>(delivery)).Throws<InvalidOperationException>();

        var current = new ProbeV2(3);

        using (var scope = fixture.Provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(current);
        }

        await Assert.That(await waiting.WaitAsync(s_limit)).IsEqualTo(current);
        await fixture.Idle();

        await Assert.That(fixture.Harness.GetConsumed<ProbeV2>().Single()).IsEqualTo(current);
        await Assert.That(fixture.Harness.GetConsumed<Probe>().Single()).IsEqualTo(original);
    }

    private sealed class ProbeUpgrade : IUpcaster<Probe, ProbeV2>
    {
        public ProbeV2 Upcast(Probe message)
        {
            return new ProbeV2(message.Value + 1);
        }
    }

    private sealed class Fixture(ServiceProvider provider) : IAsyncDisposable
    {
        internal ServiceProvider Provider => provider;

        internal RelayerHarness Harness => provider.GetRequiredService<RelayerHarness>();

        internal IMessageSerializer Serializer => provider.GetRequiredService<IMessageSerializer>();
        private bool _started;

        internal static Task<Fixture> Create(ProbeControl? control = null, bool log = false,
            TestOutbox? outbox = null, TimeProvider? clock = null, ILoggerFactory? logging = null,
            TimeSpan? maxRedeliveryDelay = null, FailureOptions? failures = null, byte? serializerMarker = null,
            IFailureClassifier? classifier = null, bool nativeDeadLetter = true)
        {
            var services = new ServiceCollection();
            services.AddSingleton(control ?? new ProbeControl());

            if (logging is not null)
            {
                services.AddSingleton(logging);
            }

            if (outbox is not null)
            {
                services.AddScoped<IOutboxEnlistment>(_ => outbox);
            }

            if (classifier is not null)
            {
                services.AddSingleton(classifier);
            }

            services.AddRelayer(builder =>
            {
                builder.AddMessageTypesFromThisAssembly();
                builder.InMemory("first", transport =>
                {
                    transport.Send<Probe>("probes");

                    if (!nativeDeadLetter)
                    {
                        transport.Send<DeadLetteredProbe>("probes-dead");
                    }

                    if (serializerMarker is { } marker)
                    {
                        transport.UseSerializer(provider => new MarkedSerializer(provider.GetRequiredService<IMessageSerializer>(), marker));
                    }

                    transport.Options.Configure(options =>
                    {
                        options.Endpoints["probes"] = new()
                        {
                            Capabilities = new()
                            {
                                ConsumptionModel = log ? ConsumptionModel.Log : ConsumptionModel.Queue,
                                DeadLetter = nativeDeadLetter,
                                MaxDeliveryDelay = TimeSpan.MaxValue,
                                MaxRedeliveryDelay = maxRedeliveryDelay ?? TimeSpan.MaxValue,
                                MaxBatchSize = 100,
                            }
                        };
                    });
                    transport.Consume("probes", consumer =>
                    {
                        consumer.Handler<ProbeHandler>();

                        if (failures is not null)
                        {
                            consumer.Failures(failures);
                        }

                        consumer.Options.Group = log ? "one" : null;
                    });

                    if (log)
                    {
                        transport.Consume("probes", consumer =>
                        {
                            consumer.Handler<ProbeHandler>();

                            if (failures is not null)
                            {
                                consumer.Failures(failures);
                            }

                            consumer.Options.Group = "two";
                        });
                    }
                });
                builder.InMemory("second", transport =>
                {
                    transport.Send<OtherProbe>("other");
                    transport.Consume("other", consumer => consumer.Handler<OtherProbeHandler>());
                });
            });

            if (clock is not null)
            {
                services.ConfigureAll<InMemoryTransportOptions>(options => options.UseTimeProvider(clock));
            }

            services.AddRelayerHarness();
            return Task.FromResult(new Fixture(services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true })));
        }

        internal static async Task<Fixture> Start(ProbeControl? control = null, bool log = false,
            TestOutbox? outbox = null, TimeProvider? clock = null, ILoggerFactory? logging = null, TimeSpan? maxRedeliveryDelay = null, FailureOptions? failures = null, byte? serializerMarker = null,
            IFailureClassifier? classifier = null, bool nativeDeadLetter = true)
        {
            var fixture = await Create(control, log, outbox, clock, logging, maxRedeliveryDelay, failures, serializerMarker, classifier: classifier, nativeDeadLetter: nativeDeadLetter);
            await fixture.StartServices();
            return fixture;
        }

        internal async Task StartServices()
        {
            var hosted = provider.GetServices<IHostedService>().ToArray();

            foreach (var lifecycle in hosted.OfType<IHostedLifecycleService>())
            {
                await lifecycle.StartingAsync(default);
            }

            foreach (var service in hosted)
            {
                await service.StartAsync(default);
            }

            _started = true;
        }

        internal async Task Send(Probe message)
        {
            using var scope = provider.CreateScope();
            await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(message);
        }

        internal Task Idle()
        {
            return Harness.WaitForIdleAsync().WaitAsync(s_limit);
        }

        public async ValueTask DisposeAsync()
        {
            if (_started)
            {
                foreach (var service in provider.GetServices<IHostedService>().Reverse())
                {
                    await service.StopAsync(default);
                }
            }

            await provider.DisposeAsync();
        }
    }

    private sealed class MarkedSerializer(IMessageSerializer inner, byte marker) : IMessageSerializer
    {
        public string ContentType => inner.ContentType;

        public Exception? NextReadError
        {
            get; set;
        }

        public int Reads
        {
            get; private set;
        }

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            destination.GetSpan(1)[0] = marker;
            destination.Advance(1);
            inner.Serialize(message, destination);
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            if (source.FirstSpan[0] != marker)
            {
                throw new InvalidOperationException("Wrong provider's serializer.");
            }

            if (NextReadError is { } error)
            {
                NextReadError = null;
                throw error;
            }

            Reads++;
            return inner.Deserialize<TMessage>(source.Slice(1));
        }
    }

    private sealed class FailureLogger : ILoggerFactory, ILogger
    {
        internal ConcurrentQueue<Exception> Errors
        {
            get;
        } = new();

        public ILogger CreateLogger(string categoryName)
        {
            return this;
        }

        public void AddProvider(ILoggerProvider provider)
        {
            throw new NotSupportedException();
        }

        public bool IsEnabled(LogLevel level)
        {
            return level >= LogLevel.Error;
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull
        {
            return null;
        }

        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? error, Func<TState, Exception?, string> formatter)
        {
            if (error is not null && IsEnabled(level))
            {
                Errors.Enqueue(error);
            }
        }

        public void Dispose()
        {
        }
    }
}

[Message("harness.probe")]
public sealed record Probe(int Value);

[Message("harness.probe", Version = 2)]
public sealed record ProbeV2(int Value);

public sealed class ProbeV2Handler : IHandler<ProbeV2>
{
    public ProbeV2? Handled
    {
        get; private set;
    }

    public ValueTask HandleAsync(ProbeV2 message, MessageContext context, CancellationToken cancellationToken)
    {
        Handled = message;
        return default;
    }
}

[Message("harness.other")]
public sealed record OtherProbe(int Value);

[Message("harness.dead")]
public sealed record DeadLetteredProbe(int Value);

public sealed class DiscardedProbeException : Exception;

public sealed class ProbeControl
{
    public Func<Probe, MessageContext, ValueTask> Handle
    {
        get; init;
    } = static (_, _) => default;
}

public sealed class ProbeHandler(ProbeControl control) : IHandler<Probe>
{
    public ValueTask HandleAsync(Probe message, MessageContext context, CancellationToken cancellationToken)
    {
        return control.Handle(message, context);
    }
}

public sealed class OtherProbeHandler : IHandler<OtherProbe>
{
    public ValueTask HandleAsync(OtherProbe message, MessageContext context, CancellationToken cancellationToken)
    {
        return default;
    }
}

public sealed class BatchProbeHandler : IBatchHandler<Probe>
{
    public ValueTask<BatchResult> HandleAsync(Batch<Probe> batch, CancellationToken cancellationToken)
    {
        if (batch.Items[1].Message.Value == 2)
        {
            batch.Items[1].Fail(new InvalidOperationException("partial"));
        }

        return new(BatchResult.Success);
    }
}
