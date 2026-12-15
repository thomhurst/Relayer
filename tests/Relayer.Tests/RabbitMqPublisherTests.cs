using System.Diagnostics;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using Relayer.RabbitMQ;
using Relayer.Transports;

namespace Relayer.Tests;

public class RabbitMqPublisherTests
{
    [Test]
    public async Task Batch_slots_do_not_reserve_full_boundary_caches()
    {
        var publisher = new RabbitMqPublisher(null!);
        publisher.BatchSlot(0);
        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 1; i <= 1000; i++)
        {
            publisher.BatchSlot(i);
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        // Allows small slot state and list growth, but rejects 256-entry caches per slot.
        await Assert.That(allocated < 2_000_000L).IsTrue();
        GC.KeepAlive(publisher);
    }

    [Test]
    public async Task Native_context_injection_preserves_existing_pairs_and_allows_new_pairs()
    {
        var publisher = new RabbitMqPublisher(null!);
        publisher.Prepare(new("orders", default, new KeyValuePair<string, WireString>[]
        {
            new("traceparent", new("original")),
            new("tracestate", new("original-state")),
        }));
        var headers = publisher.Properties.Headers!;
        headers["tracestate"] = "replacement-state";
        headers["traceparent"] = "replacement";
        await Assert.That(headers["traceparent"]).IsEqualTo("original");
        await Assert.That(headers["tracestate"]).IsEqualTo("original-state");
        publisher.Clear();
        publisher.Prepare(new("orders", default));
        headers = publisher.Properties.Headers!;
        headers["traceparent"] = "new";
        headers["tracestate"] = "new-state";
        await Assert.That(headers["traceparent"]).IsEqualTo("new");
        await Assert.That(headers["tracestate"]).IsEqualTo("new-state");
    }

    [Test]
    [Arguments(false, 5672)]
    [Arguments(true, 5671)]
    public async Task Receive_spans_resolve_the_native_default_port(bool tls, int port)
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);
        var factory = new ConnectionFactory { HostName = "broker" };
        factory.Ssl.Enabled = tls;
        using var process = new RabbitMqReceiveEndpoint(tracing, "orders", factory).Process.Start();
        await Assert.That(process!.GetTagItem("server.address")).IsEqualTo("broker");
        await Assert.That(process.GetTagItem("server.port")).IsEqualTo(port);
    }

    [Test]
    public async Task Metrics_endpoint_is_created_without_message_tracing()
    {
        using var instrumentation = new RelayerInstrumentation();
        var endpoint = new RabbitMqSendEndpoint("orders", new ConnectionFactory(), null, instrumentation,
            static (_, _, _) => ValueTask.CompletedTask, static (_, _) => ValueTask.CompletedTask);
        await Assert.That(endpoint.Telemetry).IsNotNull();
        await Assert.That(endpoint.Tracing).IsNull();
    }

    [Test]
    public async Task Batch_overflow_is_transient_and_keeps_retained_slots_and_awaiters()
    {
        var publisher = new RabbitMqPublisher(null!);
        const int Limit = RabbitMqPublisher.MaxRetainedBatchSlots;
        var retained = publisher.BatchSends(Limit);

        for (var i = 0; i < Limit; i++)
        {
            publisher.BatchSlot(i);
        }

        var last = publisher.BatchSlot(Limit - 1);
        var overflow = publisher.BatchSlot(Limit);
        await Assert.That(ReferenceEquals(overflow, publisher.BatchSlot(Limit))).IsFalse();
        await Assert.That(ReferenceEquals(last, publisher.BatchSlot(Limit - 1))).IsTrue();
        await Assert.That(publisher.BatchSends(Limit + 1).Length).IsEqualTo(Limit + 1);
        await Assert.That(ReferenceEquals(retained, publisher.BatchSends(Limit))).IsTrue();
    }

    [Test]
    public async Task Borrowed_slices_keep_distinct_boxes_until_clear_then_reuse_them_across_lengths()
    {
        var publisher = new RabbitMqPublisher(null!);
        var bytes = "__first_second__"u8.ToArray();
        var headers = new KeyValuePair<string, WireString>[]
        {
            new("first", new(bytes.AsMemory(2, 5))),
            new("second", new(bytes.AsMemory(8, 6))),
        };
        var message = new OutgoingMessage("orders", default, headers);
        publisher.Prepare(message);
        var first = publisher.Properties.Headers!["first"]!;
        var second = publisher.Properties.Headers["second"]!;
        await Assert.That((ReadOnlyMemory<byte>)first).IsEqualTo(headers[0].Value.Utf8);
        await Assert.That((ReadOnlyMemory<byte>)second).IsEqualTo(headers[1].Value.Utf8);
        publisher.Clear();
        await Assert.That((ReadOnlyMemory<byte>)first).IsEqualTo(default(ReadOnlyMemory<byte>));
        await Assert.That((ReadOnlyMemory<byte>)second).IsEqualTo(default(ReadOnlyMemory<byte>));

        headers[0] = new("first", new(new byte[1026].AsMemory(1, 1024)));
        var before = GC.GetAllocatedBytesForCurrentThread();
        publisher.Prepare(message);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
        await Assert.That(ReferenceEquals(first, publisher.Properties.Headers!["first"])).IsTrue();
        await Assert.That((ReadOnlyMemory<byte>)first).IsEqualTo(headers[0].Value.Utf8);
    }

    [Test]
    public async Task Content_type_cache_evicts_oldest_and_decodes_new_values()
    {
        var publisher = new RabbitMqPublisher(null!);
        var headers = new KeyValuePair<string, WireString>[1];
        string? first = null;

        for (var i = 0; i <= RabbitMqPublisher.CacheCapacity; i++)
        {
            headers[0] = new("content-type", new(System.Text.Encoding.UTF8.GetBytes($"application/type-{i}")));
            publisher.Prepare(new("orders", default, headers));

            if (i == 0)
            {
                first = publisher.Properties.ContentType;
            }

            await Assert.That(publisher.Properties.ContentType).IsEqualTo($"application/type-{i}");
            publisher.Clear();
        }

        headers[0] = new("content-type", new("application/type-0"u8.ToArray()));
        publisher.Prepare(new("orders", default, headers));
        await Assert.That(publisher.Properties.ContentType).IsEqualTo(first);
        await Assert.That(ReferenceEquals(first, publisher.Properties.ContentType)).IsFalse();
    }

    [Test]
    public async Task Verified_plugin_accepts_native_timer_upper_bound_and_rejects_larger_delays()
    {
        var endpoint = new RabbitMqSendEndpoint("orders", new ConnectionFactory(), null, null,
            static (_, _, _) => ValueTask.CompletedTask, static (_, _) => ValueTask.CompletedTask)
        {
            DelayedExchange = new("verified.delayed")
        };
        // The plugin accepts positive delays strictly below 2^32 milliseconds.
        var maximum = endpoint.Delay(DateTimeOffset.UtcNow.AddMilliseconds(uint.MaxValue));
        await Assert.That(maximum <= uint.MaxValue && maximum > uint.MaxValue - 1000L).IsTrue();
        await Assert.That(() => endpoint.Delay(DateTimeOffset.UtcNow.AddMilliseconds((long)uint.MaxValue + 60_000)))
            .Throws<NotSupportedException>();
    }

    [Test]
    public async Task Preparing_alternating_utf8_shapes_content_types_and_delays_allocates_nothing_after_warmup()
    {
        var publisher = new RabbitMqPublisher(null!);
        var first = new OutgoingMessage("orders", default, new KeyValuePair<string, WireString>[]
        {
            new("cloudEvents:id", new("__first__"u8.ToArray().AsMemory(2, 5))),
            new("content-type", new("application/json"u8.ToArray())),
        });
        var second = new OutgoingMessage("orders", default, new KeyValuePair<string, WireString>[]
        {
            new("cloudEvents:id", new("__second__"u8.ToArray().AsMemory(2, 6))),
            new("content-type", new("application/octet-stream"u8.ToArray())),
        });

        for (var i = 0; i < 1000; i++)
        {
            publisher.Prepare(i % 2 == 0 ? first : second);
            publisher.ApplyDelay(i);
            publisher.Clear();
        }

        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            publisher.Prepare(i % 2 == 0 ? first : second);
            publisher.ApplyDelay(i);
            publisher.Clear();
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
    }
}
