using BenchmarkDotNet.Attributes;
using Dekaf.Producer;
using Dekaf.Serialization;
using Relayer.Kafka;
using Relayer.Transports;

namespace Relayer.Benchmarks;

// Compare preparation of the immutable record required by Dekaf's PreserveTraceHeaders option.
[MemoryDiagnoser]
public class KafkaTraceHeaderBenchmarks
{
    private readonly KafkaSendState _state = new();
    private readonly Headers _headers = new(1);
    private OutgoingMessage _message;
    private readonly OutgoingMessage _ordinary = new("orders", default, new KeyValuePair<string, WireString>[]
    {
        new("ce_type", new("order")),
        new("ce_source", new("/orders")),
        new("ce_specversion", new("1.0")),
    });

    [Benchmark]
    public int PrepareOrdinaryHeaders()
    {
        _state.Prepare(_ordinary);
        var count = _state.Headers.Count;
        _state.Clear();
        return count;
    }


    [Params(false, true)]
    public bool Tombstone
    {
        get; set;
    }

    [GlobalSetup]
    public void Setup()
    {
        byte[] parent = "00-1234567890abcdef1234567890abcdef-0123456789abcdef-01"u8.ToArray();
        _message = Tombstone
            ? new("orders", default, new KeyValuePair<string, WireString>[] { new("traceparent", new(parent)) }, new("key"), isTombstone: true)
            : new OutgoingMessage("orders", "value"u8.ToArray(), orderingKey: new("key")).ForOutboxDispatch();
    }

    [Benchmark(Baseline = true)]
    public ProducerMessage<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?> Raw()
    {
        _headers.Clear();

        foreach (var header in _message.Headers.Span)
        {
            _headers.Add(new Header(header.Key, header.Value.Utf8));
        }

        return new()
        {
            Topic = _message.Destination,
            Key = _message.OrderingKey,
            Value = Tombstone ? null : (_message.Body, _headers),
            Headers = _headers,
            PreserveTraceHeaders = true,
        };
    }

    [Benchmark]
    public ProducerMessage<WireString?, (ReadOnlyMemory<byte> Body, Headers Headers)?> Relayer()
    {
        _state.Clear();
        _state.Prepare(_message);
        return _state.Record!;
    }
}
