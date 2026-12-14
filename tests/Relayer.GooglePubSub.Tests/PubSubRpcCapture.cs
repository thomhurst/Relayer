using System.Collections.Concurrent;
using System.Diagnostics;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Grpc.Core.Interceptors;

namespace Relayer.GooglePubSub.Tests;

// gRPC's ActivitySource is process-wide and has no topic tag. Scope sampling to this
// invoker's call initiation, including calls made by the SDK's background workers.
internal sealed class PubSubRpcCapture : Interceptor, IDisposable
{
    private readonly AsyncLocal<bool> _invoking = new();
    private readonly ConcurrentQueue<Activity> _calls = new();
    private readonly ActivityListener _listener;
    private readonly bool _enabled;
    private int _acks;
    private int _streams;

    internal ConcurrentQueue<int> Publishes
    {
        get;
    } = new();

    internal PubSubRpcCapture(bool enabled)
    {
        _enabled = enabled;
        _listener = new()
        {
            ShouldListenTo = source => source.Name == "Grpc.Net.Client",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                _invoking.Value ? ActivitySamplingResult.AllDataAndRecorded : ActivitySamplingResult.None,
            ActivityStarted = activity =>
            {
                if (_invoking.Value)
                {
                    _calls.Enqueue(activity);
                }
            },
        };

        if (enabled)
        {
            ActivitySource.AddActivityListener(_listener);
        }
    }

    public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(TRequest request,
        ClientInterceptorContext<TRequest, TResponse> context, AsyncUnaryCallContinuation<TRequest, TResponse> continuation)
    {
        if (request is PublishRequest publish)
        {
            Publishes.Enqueue(publish.Messages.Count);
        }
        else if (request is AcknowledgeRequest)
        {
            Interlocked.Increment(ref _acks);
        }
        else if (request is not ModifyAckDeadlineRequest { AckDeadlineSeconds: 0 })
        {
            // Only a zero deadline is a nack. Ignore lease extensions and topology.
            return continuation(request, context);
        }

        _invoking.Value = true;

        try
        {
            return continuation(request, context);
        }
        finally
        {
            _invoking.Value = false;
        }
    }

    public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
        ClientInterceptorContext<TRequest, TResponse> context, AsyncDuplexStreamingCallContinuation<TRequest, TResponse> continuation)
    {
        Interlocked.Increment(ref _streams);
        _invoking.Value = true;

        try
        {
            return continuation(context);
        }
        finally
        {
            _invoking.Value = false;
        }
    }

    internal async Task CheckAsync(int messages, int nacks = 0)
    {
        await Assert.That(Publishes.Sum()).IsEqualTo(messages);
        await Assert.That(_streams).IsGreaterThan(0);
        await Assert.That(_acks).IsGreaterThan(0);
        await Assert.That(_calls.Count).IsEqualTo(_enabled ? Publishes.Count + _streams + _acks + nacks : 0);

        if (!_enabled)
        {
            return;
        }

        await CheckPublishesAsync(StatusCode.OK);
        await CheckMethodAsync("Subscriber/StreamingPull", _streams, null);
        await CheckMethodAsync("Subscriber/Acknowledge", _acks, StatusCode.OK);
        await CheckMethodAsync("Subscriber/ModifyAckDeadline", nacks, StatusCode.OK);
    }

    internal Task CheckPublishesAsync(StatusCode status)
    {
        return CheckMethodAsync("Publisher/Publish", Publishes.Count, status);
    }

    private async Task CheckMethodAsync(string method, int expected, StatusCode? status)
    {
        var spans = _calls.Where(span => Equals(span.GetTagItem("grpc.method"), "/google.pubsub.v1." + method)).ToArray();
        await Assert.That(spans.Length).IsEqualTo(expected);

        foreach (var span in spans)
        {
            await Assert.That(span.Kind).IsEqualTo(ActivityKind.Client);
            await Assert.That(span.OperationName).IsEqualTo("Grpc.Net.Client.GrpcOut");

            if (status.HasValue)
            {
                await Assert.That(span.GetTagItem("grpc.status_code")).IsEqualTo(status.Value.ToString("D"));
            }
        }
    }

    public void Dispose()
    {
        _listener.Dispose();
    }
}
