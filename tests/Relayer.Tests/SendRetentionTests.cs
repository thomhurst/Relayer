using System.Buffers;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Tests;

public class SendRetentionTests
{
    [Test]
    public async Task Completed_burst_retains_at_most_1024_operations_and_preserves_borrowed_messages()
    {
        var sink = new Sink();
        var route = Route(sink);
        var pending = new ValueTask[1100];

        for (var i = 0; i < pending.Length; i++)
        {
            pending[i] = route.SendAsync(i + 1, null, null, default, null);
        }

        await Assert.That(Stored(route).Count).IsEqualTo(0);
        await Assert.That(sink.Messages.Select(message => message.Body.Length).Distinct().Count()).IsEqualTo(pending.Length);
        sink.Completion.SetResult();
        // Native completion must not return an operation before the caller consumes its ValueTask.
        await Assert.That(Stored(route).Count).IsEqualTo(0);

        foreach (var send in pending)
        {
            await send;
        }

        await Assert.That(Stored(route).Count).IsEqualTo(1024);
        sink.Messages.Clear();

        for (var i = 0; i < 256; i++)
        {
            await route.SendAsync(1, null, null, default, null);
        }

        await Assert.That(Stored(route).Count).IsEqualTo(1024);
    }

    [Test]
    public async Task Burst_of_medium_bodies_retains_at_most_64_operations()
    {
        var sink = new Sink();
        var route = Route(sink);
        var pending = Enumerable.Range(0, 100).Select(_ => route.SendAsync(32 * 1024, null, null, default, null)).ToArray();
        sink.Completion.SetResult();

        foreach (var send in pending)
        {
            await send;
        }

        await Assert.That(Stored(route).Count).IsEqualTo(64);
    }

    [Test]
    public async Task Warmed_route_reuses_every_operation_with_1000_in_flight()
    {
        var sink = new Sink();
        var route = Route(sink);
        await Burst();
        var first = Stored(route).ToHashSet(ReferenceEqualityComparer.Instance);
        await Burst();

        await Assert.That(first.Count).IsEqualTo(1000);
        await Assert.That(first.SetEquals(Stored(route))).IsTrue();

        async Task Burst()
        {
            sink.Completion = new();
            var pending = Enumerable.Range(0, 1000).Select(_ => route.SendAsync(1, null, null, default, null)).ToArray();
            await Assert.That(Stored(route).Count).IsEqualTo(0);
            sink.Completion.SetResult();

            foreach (var send in pending)
            {
                await send;
            }
        }
    }

    [Test]
    [Arguments("body")]
    [Arguments("key")]
    [Arguments("headers")]
    [Arguments("tracestate")]
    [Arguments("options")]
    [Arguments("callbacks")]
    public async Task Oversized_storage_is_discarded_after_success_or_failure(string storage)
    {
        var sink = new Sink();
        var route = Route(sink, storage == "key" ? new LargeKey() : null);
        Action<SendOptions>? configure = storage switch
        {
            "headers" => (options =>
            {
                for (var i = 0; i < 100; i++)
                {
                    options.Headers.Add(i.ToString(), "v");
                }
            }),

            "options" => options => options.Headers.EnsureCapacity(1000),
            "callbacks" => (options =>
            {
                for (var i = 0; i < 32; i++)
                {
                    options.ConfigureNative<object>(static _ =>
                    {
                    });
                }
            }),

            _ => null,
        };

        // Only tracestate needs a variable-length UTF-8 buffer owned by the operation.
        var metadata = storage == "tracestate"
            ? MessageEnvelopeMetadata.Create(new ActivityContext(ActivityTraceId.CreateRandom(),
                ActivitySpanId.CreateRandom(), ActivityTraceFlags.Recorded, new string('s', 8192)))
            : default;

        ValueTask SendAsync()
        {
            return route.SendAsync(storage == "body" ? 128 * 1024 : 1, configure, null,
                default, null, default, default, metadata, default);
        }

        var send = SendAsync();
        sink.Completion.SetResult();
        await send;
        await Assert.That(Stored(route).Count).IsEqualTo(0);
        sink.Completion = new();
        send = SendAsync();
        sink.Completion.SetException(new InvalidOperationException("native failure"));
        await Assert.That(async () => await send).Throws<InvalidOperationException>();
        await Assert.That(Stored(route).Count).IsEqualTo(0);
    }

    [Test]
    public async Task Large_route_owned_source_allows_operation_reuse()
    {
        var sink = new Sink();
        sink.Completion.SetResult();
        var route = Route(sink, source: new string('s', 8192));

        await route.SendAsync(1, null, null, default, null);

        await Assert.That(Stored(route).Count).IsEqualTo(1);
    }

    [Test]
    public async Task Large_body_is_collectible_while_route_stays_alive()
    {
        var sink = new Sink();
        sink.Completion.SetResult();
        var route = Route(sink);
        var body = SendLargeBody(route, sink);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        await Assert.That(body.TryGetTarget(out _)).IsFalse();
        await route.SendAsync(1, null, null, default, null);
        await Assert.That(Stored(route).Count).IsEqualTo(1);
        GC.KeepAlive(route);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference<byte[]> SendLargeBody(SendRoute<int> route, Sink sink)
    {
        // The native operation is already complete; this consumes the synchronous send without blocking.
        route.SendAsync(128 * 1024, null, null, default, null).GetAwaiter().GetResult();
        MemoryMarshal.TryGetArray(sink.Messages[0].Body, out var body);
        var reference = new WeakReference<byte[]>(body.Array!);
        sink.Messages.Clear();
        return reference;
    }

    [Test]
    public async Task Sender_burst_drops_overflow_and_clears_attempt_state()
    {
        var pool = new SenderPool(null!);
        pool.Enable();
        var rented = Enumerable.Range(0, 1100).Select(_ => pool.Rent(null, new TenantContext(null!))).ToArray();

        foreach (var sender in rented)
        {
            sender.EndAttempt();
        }

        var reused = Enumerable.Range(0, 1100).Select(_ => pool.Rent(null)).ToArray();
        var original = rented.ToHashSet<object>(ReferenceEqualityComparer.Instance);
        await Assert.That(reused.Count(original.Contains)).IsEqualTo(1024);
        await Assert.That(reused.All(sender => sender.Tenant is null && sender.Outbox is null && sender.AttemptBuffer is null)).IsTrue();

        foreach (var sender in reused)
        {
            sender.EndAttempt();
        }
    }

    private static List<object> Stored(SendRoute<int> route)
    {
        const BindingFlags Flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var pool = typeof(SendRoute<int>).GetField("_operations", Flags)!.GetValue(route)!;
        var slots = (object?[])pool.GetType().GetField("_slots", Flags)!.GetValue(pool)!;
        var overflow = (System.Collections.IEnumerable?)pool.GetType().GetField("_overflow", Flags)!.GetValue(pool);
        return slots.Where(item => item is not null).Cast<object>().Concat(overflow?.Cast<object>() ?? []).ToList();
    }

    private static SendRoute<int> Route(Sink sink, IOrderingKeySelector<int>? key = null, string source = "/tests")
    {
        return new(sink, "orders", new("test.retention", 1), new()
        {
            Source = source
        }, key, new SizedSerializer(),
                    static context => ((ISendOperation)context).DispatchAsync(), new()
                    {
                        OrderedByKey = true
                    });
    }

    private sealed class LargeKey : IOrderingKeySelector<int>
    {
        public WireString? Select(int message, ArrayBufferWriter<byte> buffer)
        {
            buffer.GetSpan(8192).Slice(0, 8192).Clear();
            buffer.Advance(8192);
            return new WireString(buffer.WrittenMemory);
        }
    }

    private sealed class SizedSerializer : IMessageSerializer
    {
        public string ContentType => "application/test";

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            var size = (int)(object)message!;
            destination.GetSpan(size).Slice(0, size).Clear();
            destination.Advance(size);
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            throw new NotSupportedException();
        }
    }

    private sealed class Sink : ITransport
    {
        public TaskCompletionSource Completion = new();
        public readonly List<OutgoingMessage> Messages = [];

        public string Name => "sink";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new();
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Messages.Add(message);
            return new(Completion.Task);
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return ValueTask.FromResult(new TopologyReport([]));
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
            return ValueTask.CompletedTask;
        }
    }
}
