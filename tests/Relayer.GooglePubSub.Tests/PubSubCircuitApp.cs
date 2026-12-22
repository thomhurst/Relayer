using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Threading.Channels;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.Transports;

namespace Relayer.GooglePubSub.Tests;

// One consumer with a circuit breaker, by default one that opens on the first failure, against the session's emulator.
internal sealed class PubSubCircuitApp : IAsyncDisposable
{
    private readonly MeterListener _states = new();

    internal required PubSubBroker Broker
    {
        get; init;
    }

    internal required IHost Host
    {
        get; init;
    }

    internal required string Topic
    {
        get; init;
    }

    internal required string Subscription
    {
        get; init;
    }

    internal required PubSubCircuitControl Control
    {
        get; init;
    }

    // Used instead of Control when the consumer has a batch size.
    internal required PubSubBatchControl Batches
    {
        get; init;
    }

    internal required PubSubCircuitClock Clock
    {
        get; init;
    }

    internal required PubSubCircuitCalls Calls
    {
        get; init;
    }

    internal ConcurrentQueue<int> States
    {
        get;
    } = new();

    internal GooglePubSubTransport Transport => Host.Services.GetRequiredKeyedService<GooglePubSubTransport>("events");

    internal GooglePubSubConsumer Consumer => Transport.Consumers.Single();

    // Creates the topology, so a test can publish before the consumer starts.
    internal static async Task<PubSubCircuitApp> CreateAsync(CancellationToken token, int concurrency = 1, bool ordered = false,
        bool legacyFlowControl = false, Action<SubscriberClient.Settings>? settings = null, Action<IServiceCollection>? services = null,
        int batchSize = 1, TimeSpan batchWait = default, int minimumThroughput = 1)
    {
        var broker = await PubSubBroker.StartAsync(token);
        var name = TestContext.Current!.Isolation.GetIsolatedName("circuit");
        var topic = TopicName.FromProjectTopic("relayer-test", name);
        var deadLetter = TopicName.FromProjectTopic("relayer-test", name + "-dead");
        var subscription = SubscriptionName.FromProjectSubscription("relayer-test", name);
        var control = new PubSubCircuitControl();
        var batches = new PubSubBatchControl();
        var clock = new PubSubCircuitClock();
        var calls = new PubSubCircuitCalls();
        var native = new SubscriberClient.Settings
        {
            FlowControlSettings = new(concurrency * batchSize, null),
            UseLegacyFlowControl = legacyFlowControl,
        };
        settings?.Invoke(native);
        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(control);
        builder.Services.AddSingleton(batches);
        builder.Services.AddSingleton<TimeProvider>(clock);
        services?.Invoke(builder.Services);
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.UseJsonSerializer(PubSubJson.Default);
            relayer.GooglePubSub("events", transport =>
            {
                transport.TopologyMode = TopologyMode.Provision;
                transport.Options.Configure(options =>
                {
                    options.Publisher = broker.Publisher;
                    options.Subscriber = new SubscriberServiceApiClientImpl(new Subscriber.SubscriberClient(broker.Invoker.Intercept(calls)), null, null);
                    options.PublisherSettings.EnableMessageOrdering = true;
                    options.Topics.Add(topic);
                    options.Topics.Add(deadLetter);
                    options.Subscriptions.Add(new()
                    {
                        SubscriptionName = subscription,
                        TopicAsTopicName = topic,
                        EnableMessageOrdering = ordered,
                        AckDeadlineSeconds = 60
                    });
                    options.Subscriptions.Add(new()
                    {
                        Name = subscription + "-dead",
                        TopicAsTopicName = deadLetter
                    });
                });
                transport.Consume(subscription.ToString(), consumer =>
                {
                    consumer.Concurrency(concurrency);
                    consumer.Options.Settings = native;
                    consumer.Options.CircuitBreaker = new()
                    {
                        MinimumThroughput = minimumThroughput,
                        BreakDuration = PubSubCircuitClock.Break
                    };
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = deadLetter.ToString(),
                        RetryDelays = Array.Empty<TimeSpan>()
                    });

                    if (batchSize == 1)
                    {
                        consumer.Handler<PubSubCircuitHandler>();
                    }
                    else
                    {
                        consumer.Batch(batchSize, batchWait).Handler<PubSubBatchHandler>();
                    }
                });
            });
        });
        var app = new PubSubCircuitApp
        {
            Broker = broker,
            Host = builder.Build(),
            Topic = topic.ToString(),
            Subscription = subscription.ToString(),
            Control = control,
            Batches = batches,
            Clock = clock,
            Calls = calls,
        };
        app.ListenForStates();
        await app.Transport.ApplyTopologyAsync(TopologyMode.Provision, token);
        return app;
    }

    private void ListenForStates()
    {
        _states.InstrumentPublished = static (instrument, listener) =>
        {
            if (instrument.Name == "relayer.circuit.state")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _states.SetMeasurementEventCallback<int>((_, state, tags, _) =>
        {
            foreach (var tag in tags)
            {
                // Parallel tests use the same instrument name.
                if (Equals(tag.Value, Subscription))
                {
                    States.Enqueue(state);
                    return;
                }
            }
        });
        _states.Start();
    }

    internal static PubsubMessage Message(string body, string key)
    {
        var message = new PubsubMessage
        {
            Data = ByteString.CopyFromUtf8(body),
            OrderingKey = key
        };
        message.Attributes.Add("ce-id", Guid.NewGuid().ToString());
        message.Attributes.Add("ce-source", "/circuit");
        message.Attributes.Add("ce-specversion", "1.0");
        message.Attributes.Add("ce-type", "tests.pubsub.order;v=1");
        return message;
    }

    internal async Task PublishAsync(CancellationToken token, params (int Value, string Key)[] messages)
    {
        // One publish request accepts one ordering key.
        foreach (var key in messages.GroupBy(static message => message.Key))
        {
            await Broker.Publisher.PublishAsync(Topic, key.Select(static message => Message($$"""{"Value":{{message.Value}}}""", message.Key)), token);
        }
    }

    // The consumer stopped pulling, the broker confirmed a return and the break started.
    internal Task WaitForPauseAsync(int pauses, CancellationToken token)
    {
        return WaitAsync(() => Calls.PullsStopped == pauses && Calls.Returned >= pauses && Clock.IsBreakPending, token);
    }

    // The client ignores a failed acknowledgement request, so report the failure here instead of a missing count.
    internal Task WaitForAcknowledgementsAsync(int count, CancellationToken token)
    {
        return WaitAsync(() => Calls.AcknowledgeFailure is { } failure ? throw failure : Calls.Acknowledged == count, token);
    }

    internal static async Task WaitAsync(Func<bool> condition, CancellationToken token)
    {
        while (!condition())
        {
            await Task.Delay(10, token);
        }
    }

    internal async Task<int> CountDeadLettersAsync(CancellationToken token)
    {
#pragma warning disable CS0612, CS0618 // An empty subscription must answer at once.
        var response = await Broker.Subscriber.PullAsync(new PullRequest
        {
            Subscription = Subscription + "-dead",
            MaxMessages = 100,
            ReturnImmediately = true
        }, token);
#pragma warning restore CS0612, CS0618
        return response.ReceivedMessages.Count;
    }

    public async ValueTask DisposeAsync()
    {
        _states.Dispose();
        // The host's services are unavailable after disposal.
        var consumers = Transport.Consumers;

        try
        {
            await ((IAsyncDisposable)Host).DisposeAsync();
        }
        catch (Exception) when (consumers.Any(static consumer => consumer.Completion is { IsCompleted: true, IsCompletedSuccessfully: false }))
        {
            // The test already asserted the subscriber's failure, which disposal reports again.
        }
        finally
        {
            await Broker.DisposeAsync();
        }
    }
}

// Tests drive only the break timer. No other timer fires.
internal sealed class PubSubCircuitClock : TimeProvider
{
    internal static readonly TimeSpan Break = TimeSpan.FromMinutes(7);
    private readonly ConcurrentQueue<Timer> _timers = new();

    // Longer than any test. It never fires, so only a full batch, a recovery test or a stop ends the collection.
    internal static readonly TimeSpan UntilFull = TimeSpan.FromHours(1);

    private int _batchWaits;

    // The number of times that a batch started to wait for another message.
    internal int BatchWaits => Volatile.Read(ref _batchWaits);

    internal bool IsBreakPending => _timers.Any(static timer => timer.Due == Break);

    // Moves the wall clock only. Circuit timers still fire only through EndBreak.
    internal TimeSpan Offset
    {
        get; set;
    }

    public override DateTimeOffset GetUtcNow()
    {
        return base.GetUtcNow() + Offset;
    }

    internal void EndBreak()
    {
        _timers.Single(static timer => timer.Due == Break).Fire();
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new Timer(this, callback, state)
        {
            Due = dueTime
        };
        _timers.Enqueue(timer);
        return timer;
    }

    private sealed class Timer(PubSubCircuitClock owner, TimerCallback callback, object? state) : ITimer
    {
        internal TimeSpan Due
        {
            get; set;
        }

        internal void Fire()
        {
            Due = Timeout.InfiniteTimeSpan;
            callback(state);
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            Due = dueTime;

            if (dueTime > UntilFull / 2)
            {
                Interlocked.Increment(ref owner._batchWaits);
            }

            return true;
        }

        public void Dispose()
        {
        }

        public ValueTask DisposeAsync()
        {
            return default;
        }
    }
}

// Observes the consumer's real calls to the broker.
internal sealed class PubSubCircuitCalls : Interceptor
{
    private readonly ConcurrentQueue<CancellationToken> _pulls = new();
    private int _acknowledged;
    private Exception? _acknowledgeFailure;
    private int _returned;
    private int _returnedWhilePulling;
    private readonly Lock _returnOrder = new();
    private Task _lastReturn = Task.CompletedTask;

    // MaxOutstandingMessages of each pull stream.
    internal ConcurrentQueue<long> Limits
    {
        get;
    } = new();

    // Acknowledgements confirmed when each pull stream opened.
    internal ConcurrentQueue<int> AcknowledgedAtPull
    {
        get;
    } = new();

    internal Exception? AcknowledgeFailure => Volatile.Read(ref _acknowledgeFailure);

    internal int PullsStopped => _pulls.Count(static pull => pull.IsCancellationRequested);

    internal int Acknowledged => Volatile.Read(ref _acknowledged);

    internal int Returned => Volatile.Read(ref _returned);

    internal int ReturnedWhilePulling => Volatile.Read(ref _returnedWhilePulling);

    public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(TRequest request,
        ClientInterceptorContext<TRequest, TResponse> context, AsyncUnaryCallContinuation<TRequest, TResponse> continuation)
    {
        if (request is AcknowledgeRequest acknowledge)
        {
            var call = continuation(request, context);
            return new(AcknowledgeAsync(call.ResponseAsync, acknowledge.AckIds.Count), call.ResponseHeadersAsync, call.GetStatus, call.GetTrailers, call.Dispose);
        }

        if (request is not ModifyAckDeadlineRequest { AckDeadlineSeconds: 0 } returned)
        {
            return continuation(request, context);
        }

        if (_pulls.Any(static pull => !pull.IsCancellationRequested))
        {
            Interlocked.Increment(ref _returnedWhilePulling);
        }

        // The client sends several return requests at once. The emulator, unlike the service, can then redeliver
        // one ordering key out of order, also without Relayer. Send each request after the previous one completes.
        lock (_returnOrder)
        {
            var response = ReturnAsync(_lastReturn, () => continuation(request, context), returned.AckIds.Count);
            _lastReturn = response;
            return new(response, Task.FromResult(new Metadata()), static () => Status.DefaultSuccess, static () => [], static () =>
            {
            });
        }
    }

    private async Task<T> AcknowledgeAsync<T>(Task<T> response, int count)
    {
        try
        {
            var result = await response;
            Interlocked.Add(ref _acknowledged, count);
            return result;
        }
        // The client retries only this status.
        catch (RpcException failure) when (failure.StatusCode != StatusCode.Unavailable)
        {
            Volatile.Write(ref _acknowledgeFailure,
                new InvalidOperationException($"An acknowledgement request failed after {Acknowledged} acknowledgements.", failure));
            throw;
        }
    }

    private async Task<T> ReturnAsync<T>(Task previous, Func<AsyncUnaryCall<T>> send, int count)
    {
        await previous.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        var result = await send();
        Interlocked.Add(ref _returned, count);
        return result;
    }

    public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
        ClientInterceptorContext<TRequest, TResponse> context, AsyncDuplexStreamingCallContinuation<TRequest, TResponse> continuation)
    {
        AcknowledgedAtPull.Enqueue(Acknowledged);
        _pulls.Enqueue(context.Options.CancellationToken);
        var call = continuation(context);
        return new(new Writer<TRequest>(call.RequestStream, this), call.ResponseStream, call.ResponseHeadersAsync, call.GetStatus, call.GetTrailers, call.Dispose);
    }

    private sealed class Writer<T>(IClientStreamWriter<T> native, PubSubCircuitCalls owner) : IClientStreamWriter<T>
    {
        public WriteOptions? WriteOptions
        {
            get
            {
                return native.WriteOptions;
            }
            set
            {
                native.WriteOptions = value;
            }
        }

        public Task WriteAsync(T message)
        {
            if (message is StreamingPullRequest { Subscription.Length: > 0 } open)
            {
                owner.Limits.Enqueue(open.MaxOutstandingMessages);
            }

            return native.WriteAsync(message);
        }

        public Task CompleteAsync()
        {
            return native.CompleteAsync();
        }
    }
}

public sealed class PubSubCircuitControl
{
    internal Channel<int> Values
    {
        get;
    } = Channel.CreateUnbounded<int>();

    internal Func<int, CancellationToken, ValueTask> Handle
    {
        get; set;
    } = static (_, _) => default;
}

public sealed class PubSubCircuitHandler(PubSubCircuitControl control) : IHandler<PubSubOrder>
{
    public ValueTask HandleAsync(PubSubOrder message, MessageContext context, CancellationToken cancellationToken)
    {
        control.Values.Writer.TryWrite(message.Value);
        return control.Handle(message.Value, cancellationToken);
    }
}
