using System.Buffers;
using Microsoft.Extensions.Primitives;
using NATS.Client.Core;
using Relayer.Transports;

namespace Relayer.Nats;

// Native instrumentation injects its context before serialization. The native context-aware
// hook runs before header encoding, so restore stored creation headers here. Keep the payload's
// native generic type unchanged, avoiding larger native request state per publication.
internal sealed class NatsPublishHeaders(bool caseSensitive)
    : NatsHeaders(new Dictionary<string, StringValues>(16, caseSensitive ? StringComparer.Ordinal : StringComparer.OrdinalIgnoreCase)),
      INatsSerializeWithContext<ReadOnlyMemory<byte>>
{
    // Names the subject on which the consumer received a message. Written only to its failure copy.
    internal const string OriginalSubject = "relayer.failure.subject";

    private readonly StringComparison _comparison = caseSensitive ? StringComparison.Ordinal : StringComparison.OrdinalIgnoreCase;
    private int _expectedCount;
    internal bool IsFailureCopy;
    // The stream that must accept a redriven message.
    internal string? ExpectedStream;
    internal StringValues TraceParent;
    internal StringValues TraceState;

    // Publish controls belong to the original send, including headers JetStream can read as a schedule purge.
    internal static bool IsPublishControl(string name)
    {
        return string.Equals(name, "Nats-Msg-Id", StringComparison.OrdinalIgnoreCase) ||
            name.StartsWith("Nats-Expected-", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(name, "Nats-Rollup", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(name, "Nats-TTL", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(name, "Nats-Schedule", StringComparison.OrdinalIgnoreCase) ||
            name.StartsWith("Nats-Schedule-", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(name, "Nats-Scheduler", StringComparison.OrdinalIgnoreCase);
    }

    internal void Prepare(in OutgoingMessage message)
    {
        foreach (var header in message.Headers.Span)
        {
            var value = header.Value.ToString();
            this[header.Key] = value;

            if (header.Key.Equals("traceparent", _comparison))
            {
                TraceParent = value;
            }
            else if (header.Key.Equals("tracestate", _comparison))
            {
                TraceState = value;
            }
        }

        if (message.HasNativeConfigurators)
        {
            message.ApplyNative(this);
            TryGetValue("traceparent", out TraceParent);
            TryGetValue("tracestate", out TraceState);
        }

        _expectedCount = Count;
    }

    public void Serialize(IBufferWriter<byte> writer, ReadOnlyMemory<byte> value)
    {
        NatsRawSerializer<ReadOnlyMemory<byte>>.Default.Serialize(writer, value);
    }

    public void Serialize(IBufferWriter<byte> writer, ReadOnlyMemory<byte> value, in NatsMsgContext context)
    {
        var headers = context.Headers ?? throw new InvalidOperationException("NATS publication requires a headers instance.");
        // Native PublishAsync applies publication options after callbacks. A failure copy is a
        // new publication, so neither deduplication nor the original optimistic checks apply.
        if (IsFailureCopy)
        {
            headers.Remove("Nats-Msg-Id");
            headers.Remove("Nats-Rollup");
            headers.Remove("Nats-Expected-Stream");
            headers.Remove("Nats-Expected-Last-Msg-Id");
            headers.Remove("Nats-Expected-Last-Sequence");
            headers.Remove("Nats-Expected-Last-Subject-Sequence");
            headers.Remove("Nats-Expected-Last-Subject-Sequence-Subject");

            if (ExpectedStream is not null)
            {
                headers["Nats-Expected-Stream"] = ExpectedStream;
            }
        }
        else if (TraceParent.Count == 0 && TraceState.Count == 0 && headers.Count == _expectedCount)
        {
            Serialize(writer, value);
            return;
        }

        if (TraceParent.Count > 0)
        {
            headers["traceparent"] = TraceParent;
        }
        else
        {
            headers.Remove("traceparent");
        }

        if (TraceState.Count > 0)
        {
            headers["tracestate"] = TraceState;
        }
        else
        {
            headers.Remove("tracestate");
        }

        Serialize(writer, value);
    }

    internal void Reset()
    {
        Clear();
        _expectedCount = 0;
        IsFailureCopy = false;
        ExpectedStream = null;
        TraceParent = default;
        TraceState = default;
    }
}
