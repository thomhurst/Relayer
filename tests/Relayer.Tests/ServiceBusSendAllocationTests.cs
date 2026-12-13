using System.Buffers;
using System.Diagnostics;
using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Relayer.AzureServiceBus;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Tests;

public class ServiceBusSendAllocationTests
{
    [Test]
    public async Task Reset_and_missing_header_reads_leave_absent_sections_absent()
    {
        var state = new ServiceBusSendState();
        state.Prepare(new("orders", default, new KeyValuePair<string, WireString>[] { new("custom", new("value")) }), [], []);
        state.Clear();
        var raw = state.Message.GetRawAmqpMessage();
        await Assert.That(raw.ApplicationProperties.Count).IsEqualTo(0);
        await Assert.That(raw.HasSection(AmqpMessageSection.Properties)).IsFalse();

        var empty = new ServiceBusSendState();
        empty.Clear();
        raw = empty.Message.GetRawAmqpMessage();
        var received = ServiceBusReceivedMessage.FromAmqpMessage(raw, new BinaryData(Guid.NewGuid().ToByteArray()));
        await Assert.That(ServiceBusMessageBinding.TryGetHeader(received, "content-type", out _)).IsFalse();
        await Assert.That(ServiceBusMessageBinding.TryGetHeader(received, "missing", out _)).IsFalse();

        foreach (var section in Enum.GetValues<AmqpMessageSection>())
        {
            if (section != AmqpMessageSection.Body)
            {
                await Assert.That(raw.HasSection(section)).IsFalse();
            }
        }
    }

    [Test]
    public async Task Durable_headers_reuse_invariant_text_without_borrowing_row_memory()
    {
        var state = new ServiceBusSendState();
        var buffer = new ArrayBufferWriter<byte>();
        KeyValuePair<string, WireString>[] entries = [];
        string[] names = ["cloudEvents:type", "cloudEvents:source", "cloudEvents:specversion", "content-type"];
        string[] values = ["order;v=1", "/caf\u00e9", "1.0", "application/json"];
        string[] previous = new string[4];

        for (var row = 0; row < 3; row++)
        {
            buffer.Clear();
            var dynamicValue = $"row-{row}";
            var headers = names.Select((name, i) => new KeyValuePair<string, WireString>(name,
                new(row == 1 ? dynamicValue : values[i]))).ToList();
            headers.Add(new("cloudEvents:id", new(dynamicValue)));
            headers.Add(new("custom", new(dynamicValue)));
            DurableOutboxHeaderCodec.Write(buffer, headers.ToArray());
            state.Prepare(new("orders", default, DurableOutboxHeaderCodec.Read(buffer.WrittenMemory, ref entries)), s_subjectHeaders, s_idHeaders);
            var message = state.Message;
            await Assert.That(message.MessageId).IsEqualTo(dynamicValue);
            await Assert.That(message.ApplicationProperties["custom"]).IsEqualTo(dynamicValue);

            for (var i = 0; i < names.Length; i++)
            {
                var text = i == 3 ? message.ContentType : (string)message.ApplicationProperties[names[i]];
                await Assert.That(text).IsEqualTo(row == 1 ? dynamicValue : values[i]);

                if (row == 2)
                {
                    await Assert.That(text).IsSameReferenceAs(previous[i]);
                }

                if (row == 0)
                {
                    previous[i] = text;
                }
            }

            state.Clear();
        }
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Preparation_adds_zero_allocations_over_equivalent_native_message_preparation(bool utf8ContentType, bool tracing)
    {
        using var fixture = new Fixture(utf8ContentType, tracing);
        var state = new ServiceBusSendState();
        var nativeData = new ReadOnlyMemory<byte>[1];
        var native = new ServiceBusMessage(new AmqpAnnotatedMessage(AmqpMessageBody.FromData(nativeData)));
        Measure(fixture, state, native, nativeData, prepare: false, 1000);
        Measure(fixture, state, native, nativeData, prepare: true, 1000);

        var nativePreparation = Measure(fixture, state, native, nativeData, prepare: false, 1000);
        var preparation = Measure(fixture, state, native, nativeData, prepare: true, 1000);
        Console.WriteLine($"Preparation: {preparation / 1000.0} B/send; raw SDK preparation: {nativePreparation / 1000.0} B/send; additional: {(preparation - nativePreparation) / 1000.0} B/send.");

        // D52 attributes SDK-required strings to native-client cost; preparation must add no allocations.
        // A lower preparation total satisfies the contract too: the native baseline can include
        // incidental runtime allocations (CI observed 8 extra bytes across all 1,000 sends).
        await Assert.That(nativePreparation).IsGreaterThan(0L);
        await Assert.That(preparation).IsLessThanOrEqualTo(nativePreparation);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reuse_preserves_changing_envelopes_serializer_types_and_creation_context(bool utf8ContentType)
    {
        using var fixture = new Fixture(utf8ContentType, tracing: true);
        var state = new ServiceBusSendState();
        string? previousId = null;
        string? previousTime = null;

        for (var i = 0; i < 4; i++)
        {
            var outgoing = fixture.Next();
            state.Prepare(outgoing);
            var raw = state.Message.GetRawAmqpMessage();
            // Snapshot through the native encoder before reusing the caller's header buffers.
            var snapshot = AmqpAnnotatedMessage.FromBytes(raw.ToBytes());
            var id = (string)snapshot.ApplicationProperties["cloudEvents:id"]!;
            var time = (string)snapshot.ApplicationProperties["cloudEvents:time"]!;
            var contentType = state.Message.ContentType;
            await Assert.That(contentType).IsEqualTo(i % 2 == 0 ? "application/json" : "application/test");
            await Assert.That(state.Message.ApplicationProperties.ContainsKey("content-type")).IsFalse();
            await Assert.That(id).IsNotEqualTo(previousId);
            await Assert.That(time).IsNotEqualTo(previousTime);

            for (var headerIndex = 0; headerIndex < outgoing.Headers.Length; headerIndex++)
            {
                var header = outgoing.Headers.Span[headerIndex];

                if (header.Key != "content-type")
                {
                    await Assert.That(state.Message.ApplicationProperties[header.Key]).IsEqualTo(header.Value.ToString());
                }
            }

            await Assert.That(snapshot.ApplicationProperties["traceparent"]).IsEqualTo(Fixture.TraceParent);
            await Assert.That(snapshot.ApplicationProperties["tracestate"]).IsEqualTo("vendor=original");
            state.Clear();
            // Caller buffers can be reused after the native send's lease has been released.
            fixture.OverwriteId();
            await Assert.That(snapshot.ApplicationProperties["cloudEvents:id"]).IsEqualTo(id);
            await Assert.That(raw.ApplicationProperties.Count).IsEqualTo(0);
            await Assert.That(raw.Properties.ContentType).IsNull();
            await Assert.That(raw.Body.TryGetData(out var data)).IsTrue();
            await Assert.That(data!.Single().IsEmpty).IsTrue();
            previousId = id;
            previousTime = time;
        }
    }

    private static readonly string[] s_subjectHeaders = ["cloudEvents:type"];
    private static readonly string[] s_idHeaders = ["cloudEvents:id"];

    private static long Measure(Fixture fixture, ServiceBusSendState state, ServiceBusMessage native, ReadOnlyMemory<byte>[] nativeData, bool prepare, int count)
    {
        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < count; i++)
        {
            var outgoing = fixture.Next();

            if (prepare)
            {
                state.Prepare(outgoing, s_subjectHeaders, s_idHeaders);
                state.Clear();
            }
            else
            {
                nativeData[0] = outgoing.Body;

                foreach (var header in outgoing.Headers.Span)
                {
                    if (header.Key == "content-type")
                    {
                        native.ContentType = header.Value.ToString();
                    }
                    else
                    {
                        native.ApplicationProperties[header.Key] = header.Value.ToString();
                    }
                }

                nativeData[0] = default;
                native.ApplicationProperties.Clear();
                native.ContentType = null;
            }
        }

        return GC.GetAllocatedBytesForCurrentThread() - before;
    }

    private sealed class Fixture : IDisposable
    {
        internal const string TraceParent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        private readonly ServiceProvider _provider;
        private readonly string[] _contentTypes;
        private readonly bool _utf8ContentType;
        private readonly SendHeaders _headers = new();
        private readonly MessageEnvelope _envelope = new(new("allocation.order", 1), "/orders", new("cloudEvents:"));
        private readonly ActivityContext _creation;
        private readonly byte[] _body = [42];
        private int _sequence;

        internal Fixture(bool utf8ContentType, bool tracing)
        {
            _utf8ContentType = utf8ContentType;
            _creation = tracing ? ActivityContext.Parse(TraceParent, "vendor=original") : default;
            var services = new ServiceCollection();
            services.AddRelayer(builder =>
            {
                builder.AddMessageTypesFromThisAssembly();
                builder.ServiceBus("json", _ =>
                {
                });
                builder.ServiceBus("custom", bus => bus.UseSerializer(_ => new TestSerializer()));
            });
            _provider = services.BuildServiceProvider();
            _contentTypes = [_provider.GetMessageSerializer("json").ContentType, _provider.GetMessageSerializer("custom").ContentType];
        }

        internal OutgoingMessage Next()
        {
            var sequence = ++_sequence;
            _headers.Clear();
            _envelope.Write<SendHeaders, SendHeaders>(_headers,
                new(new Guid(sequence, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), DateTimeOffset.UnixEpoch.AddTicks(sequence), _creation));
            var contentType = _contentTypes[(sequence - 1) % _contentTypes.Length];

            if (_utf8ContentType)
            {
                SendHeaders.SetHeader(_headers, "content-type", contentType);
            }
            else
            {
                _headers.Add("content-type", new(contentType));
            }

            return new("orders", _body, _headers.Written);
        }

        internal void OverwriteId()
        {
            SendHeaders.SetHeader(_headers, "cloudEvents:id", "overwritten");
        }

        public void Dispose()
        {
            _provider.Dispose();
        }
    }

    private sealed class TestSerializer : IMessageSerializer
    {
        public string ContentType => "application/test";

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            throw new NotSupportedException();
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            throw new NotSupportedException();
        }
    }
}
