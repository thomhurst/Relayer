using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.InMemory;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Tests;

public class SendTracingTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task First_identity_and_invalid_parent_win_over_later_duplicates(bool batch)
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var stopped = new List<Activity>();
        using var listener = Listen(tracing, stopped);
        var headers = new KeyValuePair<string, WireString>[]
        {
            new("custom:id", new("first")),
            new("traceparent", default),
            new("custom:id", new("second")),
            new("traceparent", new("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")),
        };
        var message = new OutgoingMessage("orders", new byte[] { 1 }, headers);
        ReadOnlyMemory<KeyValuePair<string, WireString>> sent = default;
        var send = new SendTracing(tracing, new()
        {
            System = "test.native",
            Destination = "orders"
        }, (single, _) =>
        {
            sent = single.Headers;
            return default;
        }, (messages, _) =>
        {
            sent = messages.Span[0].Headers;
            return default;
        }, headerNames: new("custom:"));

        if (batch)
        {
            await send.SendBatchAsync(new[] { message });
        }
        else
        {
            await send.SendAsync(message);
            await Assert.That(stopped.Single().GetTagItem("messaging.message.id")).IsEqualTo("first");
        }

        await Assert.That(sent.Equals(message.Headers)).IsTrue();
        await Assert.That(stopped.Single().Links).IsEmpty();
    }

    [Test]
    public async Task Direct_send_captures_producer_before_serialization_and_restores_ambient()
    {
        using var fixture = new Fixture(new()
        {
            IncludeBodySize = true
        });
        using var ambient = new Activity("request").Start();
        await fixture.Sender.SendWithoutOutboxAsync(fixture.Message);
        var send = fixture.Stopped.Single();
        await Assert.That(send.Kind).IsEqualTo(ActivityKind.Producer);
        await Assert.That(send.ParentSpanId).IsEqualTo(ambient.SpanId);
        await Assert.That(fixture.Serializer.Current).IsSameReferenceAs(send);
        await Assert.That(fixture.Sink.Context.SpanId).IsEqualTo(send.SpanId);
        await Assert.That(send.DisplayName).IsEqualTo("send orders");
        await Assert.That(send.GetTagItem("messaging.system")).IsEqualTo("test.native");
        await Assert.That(send.GetTagItem("server.address")).IsEqualTo("broker");
        await Assert.That(send.GetTagItem("messaging.message.body.size")).IsEqualTo(1);
        await Assert.That(send.GetTagItem("cloudevents.event_type")).IsEqualTo("send.probe;v=1");
        await Assert.That(send.GetTagItem("messaging.batch.message_count")).IsNull();
        await Assert.That(Activity.Current).IsSameReferenceAs(ambient);
    }

    [Test]
    public async Task Pending_send_keeps_span_open_without_leaking_ambient_and_returns_pool_clean()
    {
        using var fixture = new Fixture();
        using var ambient = new Activity("request").Start();
        fixture.Sink.Completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = fixture.Sender.SendWithoutOutboxAsync(fixture.Message);
        await Assert.That(pending.IsCompleted).IsFalse();
        await Assert.That(fixture.Stopped).IsEmpty();
        await Assert.That(Activity.Current).IsSameReferenceAs(ambient);
        fixture.Sink.Completion.SetResult();
        await pending;
        await Assert.That(fixture.Stopped.Count).IsEqualTo(1);
        fixture.Sink.Completion = null;
        await fixture.Sender.SendWithoutOutboxAsync(fixture.Message);
        await Assert.That(fixture.Stopped.Count).IsEqualTo(2);
        await Assert.That(fixture.Stopped[0].SpanId).IsNotEqualTo(fixture.Stopped[1].SpanId);
        await Assert.That(Activity.Current).IsSameReferenceAs(ambient);
    }

    [Test]
    [Arguments("ce_")]
    [Arguments("cloudEvents:")]
    public async Task Raw_send_span_reads_identity_from_the_route_headers(string prefix)
    {
        var names = new HeaderNames(prefix);
        using var fixture = new Fixture(raw: true, headerNames: names);
        await fixture.Sender.SendWithoutOutboxAsync(fixture.Message, options =>
        {
            options.Headers[names.Id] = "legacy-42";
            options.Headers[names.Type] = "legacy.invoice";
            options.Headers[names.Source] = "/legacy";
        });

        var send = fixture.Stopped.Single();
        await Assert.That(send.GetTagItem("messaging.message.id")).IsEqualTo(fixture.Sink.Headers[names.Id]);
        await Assert.That(send.GetTagItem("cloudevents.event_type")).IsEqualTo(fixture.Sink.Headers[names.Type]);
        await Assert.That(send.GetTagItem("cloudevents.event_source")).IsEqualTo(fixture.Sink.Headers[names.Source]);
    }

    [Test]
    public async Task Raw_send_span_omits_missing_identity_headers()
    {
        using var fixture = new Fixture(raw: true);
        await fixture.Sender.SendWithoutOutboxAsync(fixture.Message);

        var send = fixture.Stopped.Single();
        await Assert.That(send.GetTagItem("messaging.message.id")).IsNull();
        await Assert.That(send.GetTagItem("cloudevents.event_type")).IsNull();
        await Assert.That(send.GetTagItem("cloudevents.event_source")).IsNull();
    }

    [Test]
    [Arguments(null)]
    [Arguments("conversation-7")]
    public async Task CloudEvents_send_span_matches_the_identity_and_correlation_headers(string? correlation)
    {
        var names = new HeaderNames();
        using var fixture = new Fixture(source: "/shop");
        await fixture.Sender.SendWithoutOutboxAsync(fixture.Message, options =>
        {
            if (correlation is not null)
            {
                options.Headers[names.CorrelationId] = correlation;
            }
        });

        var send = fixture.Stopped.Single();
        await Assert.That(send.GetTagItem("messaging.message.id")).IsEqualTo(fixture.Sink.Headers[names.Id]);
        await Assert.That(send.GetTagItem("cloudevents.event_source")).IsEqualTo(fixture.Sink.Headers[names.Source]);
        await Assert.That(fixture.Sink.Headers[names.Source]).IsEqualTo("/shop");
        await Assert.That(fixture.Sink.Headers.GetValueOrDefault(names.CorrelationId)).IsEqualTo(correlation);
        await Assert.That(send.GetTagItem("messaging.message.conversation_id")).IsEqualTo(correlation);
    }

    [Test]
    public async Task Request_and_reply_send_spans_state_the_correlation_id_of_the_request()
    {
        var services = new ServiceCollection();
        var handler = new AnswerHandler();
        services.AddSingleton(handler);
        services.AddSingleton<IMessageSerializer, ConversationSerializer>();
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Question>("send.question").Add<Answer>("send.answer");
            builder.InMemory("local", local =>
            {
                local.Request<Question, Answer>("questions", "answers");
                local.Consume("questions", consumer => consumer.Handler<AnswerHandler>());
                local.Send<Answer>("answers");
            });
        });
        await using var provider = services.BuildServiceProvider();
        var stopped = new ConcurrentQueue<Activity>();
        using var listener = Listen(provider.GetRequiredService<MessageTracing>(), stopped.Enqueue);
        var hosted = provider.GetServices<IHostedService>().ToArray();

        try
        {
            foreach (var service in hosted)
            {
                await service.StartAsync(default);
            }

            await using var scope = provider.CreateAsyncScope();
            await scope.ServiceProvider.GetRequiredService<IRequestClient<Question, Answer>>()
                .RequestAsync(new(), TimeSpan.FromSeconds(10));
        }
        finally
        {
            // The reply can arrive before its send span stops. Stopping the host waits for the handler.
            for (var i = hosted.Length - 1; i >= 0; i--)
            {
                await hosted[i].StopAsync(default);
            }
        }

        var request = stopped.Single(activity => activity.OperationName == "send questions");
        var reply = stopped.Single(activity => activity.OperationName == "send answers");
        await Assert.That(handler.Correlation).IsNotNullOrEmpty();
        await Assert.That(request.GetTagItem("messaging.message.conversation_id")).IsEqualTo(handler.Correlation);
        await Assert.That(reply.GetTagItem("messaging.message.conversation_id")).IsEqualTo(handler.Correlation);
    }

    [Test]
    public async Task Raw_external_creation_context_is_preserved_and_linked()
    {
        using var fixture = new Fixture(raw: true);
        var parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        await fixture.Sender.SendWithoutOutboxAsync(fixture.Message, options =>
        {
            options.Headers["traceparent"] = parent;
            options.Headers["tracestate"] = "vendor=value";
        });
        var send = fixture.Stopped.Single();
        await Assert.That(send.Kind).IsEqualTo(ActivityKind.Client);
        await Assert.That(fixture.Sink.Headers["traceparent"]).IsEqualTo(parent);
        await Assert.That(fixture.Sink.Headers["tracestate"]).IsEqualTo("vendor=value");
        await Assert.That(send.Links.Single().Context.SpanId).IsEqualTo(fixture.Sink.Context.SpanId);
    }

    [Test]
    [MatrixDataSource]
    public async Task Raw_send_from_a_handler_has_the_headers_of_a_send_outside_one(
        [Matrix(true, false)] bool listen, [Matrix("none", "state", "parent")] string supplied)
    {
        const string Parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        var configure = (SendOptions options) =>
        {
            if (supplied == "parent")
            {
                options.Headers["traceparent"] = Parent;
            }

            if (supplied != "none")
            {
                options.Headers["tracestate"] = "vendor=value";
            }
        };
        var received = Channel.CreateUnbounded<string[]>();
        var services = new ServiceCollection();
        services.AddScoped(provider => new RawRelayHandler(provider.GetRequiredService<ISender>(), configure));
        services.AddSingleton(new RawProbeHandler(received.Writer));
        services.AddSingleton<IMessageSerializer, ConversationSerializer>();
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Question>("send.question").Add<Probe>("send.probe");
            builder.InMemory("local", local =>
            {
                local.Send<Question>("questions");
                local.Send<Probe>("orders", route => route.SendOptions = new()
                {
                    EnvelopeMode = MessageEnvelopeMode.Raw
                });
                local.Consume("questions", consumer => consumer.Handler<RawRelayHandler>());
                local.Consume("orders", consumer =>
                {
                    consumer.Raw<Probe>();
                    consumer.Handler<RawProbeHandler>();
                });
            });
        });
        await using var provider = services.BuildServiceProvider();
        var stopped = new ConcurrentQueue<Activity>();
        using var listener = listen ? Listen(provider.GetRequiredService<MessageTracing>(), stopped.Enqueue) : null;
        var hosted = provider.GetServices<IHostedService>().ToArray();
        string[] outside, inside;

        try
        {
            foreach (var service in hosted)
            {
                await service.StartAsync(default);
            }

            await using var scope = provider.CreateAsyncScope();
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            await sender.SendAsync(new Probe(), configure);
            outside = await received.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
            await sender.SendAsync(new Question());
            inside = await received.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            // Stopping the host waits for the handlers, so every span has stopped.
            for (var i = hosted.Length - 1; i >= 0; i--)
            {
                await hosted[i].StopAsync(default);
            }
        }

        string[] expected = supplied switch
        {
            "parent" => ["content-type=test/empty", $"traceparent={Parent}", "tracestate=vendor=value"],
            "state" => ["content-type=test/empty", "tracestate=vendor=value"],
            _ => ["content-type=test/empty"],
        };
        await Assert.That(outside).IsEquivalentTo(expected);
        await Assert.That(inside).IsEquivalentTo(expected);

        if (listen)
        {
            var sends = stopped.Where(activity => activity.OperationName == "send orders").ToArray();
            await Assert.That(sends).Count().IsEqualTo(2);
            await Assert.That(sends.All(send => supplied == "parent"
                ? send.Links.Single().Context.SpanId.ToString() == "0123456789abcdef"
                : !send.Links.Any())).IsTrue();
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Flush_adds_the_ambient_context_without_a_listener_unless_the_route_is_raw(bool raw)
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        await using var transport = NativeTransport(tracing);
        using var ambient = new Activity("native consumer").SetIdFormat(ActivityIdFormat.W3C).Start();
        string[] headers = [];
        var options = new SendOptions().ConfigureNative<InMemoryMessage>(message =>
            // The values are borrowed until the send completes.
            headers = [.. message.Headers.ToArray().Select(header => $"{header.Key}={header.Value}")]);
        var buffer = new AttemptSendBuffer();
        buffer.Add(transport, new OutgoingMessage("orders", default, options: options)
        {
            OmitCreationContext = raw
        }, TimeSpan.FromSeconds(30));

        await buffer.FlushAsync(default);

        string[] expected = raw ? [] : [$"traceparent=00-{ambient.TraceId}-{ambient.SpanId}-"];
        await Assert.That(headers.Select(header => header[..^2])).IsEquivalentTo(expected);
    }

    [Test]
    public async Task Raw_context_set_by_middleware_is_linked_before_serialization()
    {
        const string Parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        using var fixture = new Fixture(raw: true, middleware: options => options.Headers["traceparent"] = Parent);
        await fixture.Sender.SendWithoutOutboxAsync(fixture.Message);
        var send = fixture.Stopped.Single();
        await Assert.That(send.Kind).IsEqualTo(ActivityKind.Client);
        await Assert.That(send.Links.Single().Context.SpanId).IsEqualTo(fixture.Sink.Context.SpanId);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Serialization_and_native_failures_are_tagged_logged_and_do_not_leak(bool serialization)
    {
        using var fixture = new Fixture();
        using var ambient = new Activity("request").Start();

        if (serialization)
        {
            fixture.Serializer.Error = new InvalidOperationException("serialize failed");
        }
        else
        {
            fixture.Sink.Error = new InvalidOperationException("native failed");
        }

        await Assert.That(async () => await fixture.Sender.SendWithoutOutboxAsync(fixture.Message)).Throws<InvalidOperationException>();
        var send = fixture.Stopped.Single();
        await Assert.That(send.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(send.GetTagItem("error.type")).IsEqualTo("_OTHER");
        await Assert.That(send.Events).IsEmpty();
        await Assert.That(fixture.Logger.Error).IsSameReferenceAs(serialization ? fixture.Serializer.Error : fixture.Sink.Error);
        await Assert.That(fixture.Logger.Message).Contains(send.TraceId.ToString());
        await Assert.That(fixture.Logger.Message).Contains(send.SpanId.ToString());
        await Assert.That(Activity.Current).IsSameReferenceAs(ambient);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Native_batch_links_create_spans_or_shares_batch_producer_context(bool createSpans)
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions { CreateSpansForBatches = createSpans }), []);
        var stopped = new List<Activity>();
        using var listener = Listen(tracing, stopped);
        await using var transport = NativeTransport(tracing);
        var contexts = new List<ActivityContext>();
        var options = new SendOptions().ConfigureNative<InMemoryMessage>(message => contexts.Add(Read(message.Headers)));
        var messages = new[] { new OutgoingMessage("orders", new byte[] { 1 }, options: options), new("orders", new byte[] { 2 }, options: options) };
        using var ambient = new Activity("request").Start();
        await transport.SendBatchAsync(messages, default);
        var send = stopped.Single(activity => activity.OperationName == "send orders");
        await Assert.That(send.GetTagItem("messaging.batch.message_count")).IsEqualTo(2);
        await Assert.That(send.GetTagItem("messaging.message.id")).IsNull();
        await Assert.That(send.ParentSpanId).IsEqualTo(ambient.SpanId);
        await Assert.That(send.Kind).IsEqualTo(createSpans ? ActivityKind.Client : ActivityKind.Producer);
        await Assert.That(stopped.Count).IsEqualTo(createSpans ? 3 : 1);

        if (createSpans)
        {
            await Assert.That(contexts.Select(context => context.SpanId)).IsEquivalentTo(send.Links.Select(link => link.Context.SpanId));
            await Assert.That(contexts[0].SpanId).IsNotEqualTo(contexts[1].SpanId);
        }
        else
        {
            await Assert.That(contexts.All(context => context.SpanId == send.SpanId)).IsTrue();
            await Assert.That(send.Links).IsEmpty();
        }

        await Assert.That(Activity.Current).IsSameReferenceAs(ambient);
    }

    [Test]
    public async Task Native_core_copy_preserves_byte_headers_and_links_original_context()
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var stopped = new List<Activity>();
        using var listener = Listen(tracing, stopped);
        await using var transport = NativeTransport(tracing);
        var parent = Encoding.UTF8.GetBytes("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01");
        var state = Encoding.UTF8.GetBytes("vendor=value");
        var headers = new[] { new KeyValuePair<string, WireString>("traceparent", new(parent)), new("tracestate", new WireString(state)), new("ce_id", new WireString("original-id")) };
        var seen = new Dictionary<string, string>();
        var options = new SendOptions().ConfigureNative<InMemoryMessage>(native =>
        {
            foreach (var header in native.Headers.Span)
            {
                seen[header.Key] = header.Value.ToString();
            }
        });
        await transport.SendAsync(new("orders", new byte[] { 1 }, headers, options: options), default);
        var send = stopped.Single();
        await Assert.That(send.Kind).IsEqualTo(ActivityKind.Client);
        await Assert.That(seen["ce_id"]).IsEqualTo("original-id");
        await Assert.That(seen["traceparent"]).IsEqualTo(Encoding.UTF8.GetString(parent));
        await Assert.That(seen["tracestate"]).IsEqualTo("vendor=value");
        await Assert.That(send.Links.Single().Context.TraceState).IsEqualTo("vendor=value");
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Batch_preserves_external_context_and_clears_links_between_reuses(bool createSpans)
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions { CreateSpansForBatches = createSpans }), []);
        var stopped = new List<Activity>();
        using var listener = Listen(tracing, stopped);
        await using var transport = NativeTransport(tracing);
        const string Parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        var headers = new[] { new KeyValuePair<string, WireString>("traceparent", new(Parent)) };
        var contexts = new List<ActivityContext>();
        var options = new SendOptions().ConfigureNative<InMemoryMessage>(native => contexts.Add(Read(native.Headers)));
        await transport.SendBatchAsync(new[] { new OutgoingMessage("orders", new byte[] { 1 }, headers, options: options), new("orders", new byte[] { 2 }, options: options) }, default);
        var send = stopped.Single(activity => activity.OperationName == "send orders");
        await Assert.That(send.Kind).IsEqualTo(ActivityKind.Client);
        await Assert.That(send.Links.First().Context.SpanId).IsEqualTo(contexts[0].SpanId);
        await Assert.That(contexts[0].SpanId.ToString()).IsEqualTo("0123456789abcdef");
        await Assert.That(stopped.Count).IsEqualTo(createSpans ? 2 : 1);
        stopped.Clear();
        await transport.SendBatchAsync(new[] { new OutgoingMessage("orders", new byte[] { 3 }, options: options) }, default);
        var next = stopped.Single(activity => activity.OperationName == "send orders");
        await Assert.That(next.Links.Any(link => link.Context.SpanId == contexts[0].SpanId)).IsFalse();
    }

    [Test]
    public async Task Native_cancellation_tags_pending_send_and_restores_ambient()
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var stopped = new List<Activity>();
        using var listener = Listen(tracing, stopped);
        await using var transport = new InMemoryTransport("local", new Dictionary<string, InMemoryEndpointOptions>
        {
            ["orders"] = new() { Capacity = 1 }
        }, tracing: tracing);
        await transport.SendAsync(new("orders", new byte[] { 1 }), default);
        using var ambient = new Activity("request").Start();
        using var cancellation = new CancellationTokenSource();
        var pending = transport.SendAsync(new("orders", new byte[] { 2 }), cancellation.Token);
        await Assert.That(pending.IsCompleted).IsFalse();
        await Assert.That(Activity.Current).IsSameReferenceAs(ambient);
        cancellation.Cancel();
        await Assert.That(async () => await pending).Throws<OperationCanceledException>();
        await Assert.That(stopped.Last().Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(Activity.Current).IsSameReferenceAs(ambient);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Native_batch_failure_logs_once_and_does_not_emit_single_send_spans(bool overrideLogger)
    {
        var applicationLog = new Logger();
        using var factory = new LoggerFactory(applicationLog);
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), [], factory);
        var stopped = new List<Activity>();
        var logger = overrideLogger ? new Logger() : applicationLog;
        using var listener = Listen(tracing, stopped);
        await using var transport = NativeTransport(tracing, overrideLogger ? logger : null);
        var error = new InvalidOperationException("native failed");
        var options = new SendOptions().ConfigureNative<InMemoryMessage>(_ => throw error);
        await Assert.That(async () => await transport.SendBatchAsync(new[] { new OutgoingMessage("orders", new byte[] { 1 }, options: options) }, default))
            .Throws<InvalidOperationException>();
        var send = stopped.Single(activity => activity.OperationName == "send orders");
        await Assert.That(send.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(send.GetTagItem("error.type")).IsEqualTo("_OTHER");
        await Assert.That(logger.Count).IsEqualTo(1);
        await Assert.That(applicationLog.Count).IsEqualTo(overrideLogger ? 0 : 1);
        await Assert.That(logger.Error).IsSameReferenceAs(error);
        await Assert.That(logger.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(logger.EventId.Id).IsEqualTo(2);
        await Assert.That(logger.Message).Contains(send.TraceId.ToString());
        await Assert.That(logger.Message).Contains(send.SpanId.ToString());
    }

    [Test]
    public async Task Mixed_destination_batch_delivers_in_input_order_with_one_send_span_per_message()
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var stopped = new List<Activity>();
        using var listener = Listen(tracing, stopped);
        await using var transport = MixedTransport(tracing, paymentsBatchSize: 4);
        var orders = Receive(transport, "orders");
        var payments = Receive(transport, "payments");
        string[] destinations = ["orders", "payments", "payments", "orders"];
        var messages = destinations.Select((destination, index) => new OutgoingMessage(destination, new[] { (byte)index })).ToArray();

        await transport.SendBatchAsync(messages, default);

        await Assert.That(stopped.Select(span => span.OperationName).SequenceEqual(destinations.Select(destination => $"send {destination}"))).IsTrue();
        await Assert.That(stopped.Select(span => span.GetTagItem("messaging.destination.name")).SequenceEqual(destinations)).IsTrue();
        await Assert.That(stopped.All(span => span.Kind == ActivityKind.Producer)).IsTrue();

        await transport.StartAsync(default);
        await Assert.That(await Next(orders)).IsEqualTo((byte)0);
        await Assert.That(await Next(orders)).IsEqualTo((byte)3);
        await Assert.That(await Next(payments)).IsEqualTo((byte)1);
        await Assert.That(await Next(payments)).IsEqualTo((byte)2);
        await transport.StopAsync(default);
    }

    [Test]
    public async Task Mixed_destination_batch_over_one_destination_limit_accepts_no_message()
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var stopped = new List<Activity>();
        using var listener = Listen(tracing, stopped);
        await using var transport = MixedTransport(tracing, paymentsBatchSize: 1);
        var orders = Receive(transport, "orders");
        var payments = Receive(transport, "payments");
        var messages = new OutgoingMessage[] { new("orders", new byte[] { 1 }), new("payments", new byte[] { 2 }) };

        await Assert.That(async () => await transport.SendBatchAsync(messages, default))
            .Throws<InvalidOperationException>().WithMessage("Endpoint 'payments': batch exceeds MaxBatchSize.");
        await Assert.That(stopped).IsEmpty();

        // A later message arrives first only when the rejected batch left nothing behind.
        await transport.SendAsync(new("orders", new byte[] { 3 }), default);
        await transport.SendAsync(new("payments", new byte[] { 4 }), default);
        await transport.StartAsync(default);
        await Assert.That(await Next(orders)).IsEqualTo((byte)3);
        await Assert.That(await Next(payments)).IsEqualTo((byte)4);
        await transport.StopAsync(default);
    }

    [Test]
    public async Task InMemory_registration_integrates_route_and_native_send_without_duplicate_spans()
    {
        var services = new ServiceCollection();
        var serializer = new ProbeSerializer();
        services.AddSingleton<IMessageSerializer>(serializer);
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Probe>("send.probe");
            builder.InMemory("local", local => local.Send<Probe>("orders"));
        });
        await using var provider = services.BuildServiceProvider();
        var stopped = new List<Activity>();
        using var listener = Listen(provider.GetRequiredService<MessageTracing>(), stopped);
        using var scope = provider.CreateScope();
        var context = default(ActivityContext);
        await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(), options =>
            options.ConfigureNative<InMemoryMessage>(native => context = Read(native.Headers)));
        await Assert.That(stopped.Count).IsEqualTo(1);
        await Assert.That(context.SpanId).IsEqualTo(stopped[0].SpanId);
        await Assert.That(serializer.Current).IsSameReferenceAs(stopped[0]);
        await Assert.That(stopped[0].GetTagItem("messaging.system")).IsEqualTo(InMemoryTransport.MessagingSystem);
    }

    [Test]
    public async Task Async_native_failure_finishes_and_tags_route_span()
    {
        using var fixture = new Fixture();
        fixture.Sink.Completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = fixture.Sender.SendWithoutOutboxAsync(fixture.Message);
        fixture.Sink.Completion.SetException(new InvalidOperationException("async native failed"));
        await Assert.That(async () => await pending).Throws<InvalidOperationException>();
        await Assert.That(fixture.Stopped.Single().Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(fixture.Logger.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Serialized_sends_propagate_ambient_context_without_a_send_span(bool drop)
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.None,
        };

        if (drop)
        {
            ActivitySource.AddActivityListener(listener);
        }

        await using var transport = NativeTransport(tracing);
        using var request = new Activity("request").SetIdFormat(ActivityIdFormat.W3C).Start();
        request.TraceStateString = "tenant=original";
        var contexts = new List<ActivityContext>();
        var options = new SendOptions().ConfigureNative<InMemoryMessage>(message => contexts.Add(Read(message.Headers)));
        var message = new OutgoingMessage("orders", default, options: options);
        const string Parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        KeyValuePair<string, WireString>[] headers = [new("traceparent", new(Parent))];

        await transport.SendAsync(message, default);
        await transport.SendBatchAsync(new[] { new OutgoingMessage("orders", default, headers, options: options), message }, default);

        await Assert.That(contexts[0].TraceId).IsEqualTo(request.TraceId);
        await Assert.That(contexts[0].SpanId).IsEqualTo(request.SpanId);
        await Assert.That(contexts[0].TraceState).IsEqualTo(request.TraceStateString);
        await Assert.That(contexts[1]).IsEqualTo(Read(headers));
        await Assert.That(contexts[2]).IsEqualTo(contexts[0]);
    }

    [Test]
    public async Task Native_no_listener_batch_is_allocation_free_after_warmup()
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        var send = new SendTracing(tracing, new()
        {
            System = "test.native",
            Destination = "orders"
        },
            static (_, _) => default, static (_, _) => default);
        var messages = new[] { new OutgoingMessage("orders", new byte[] { 1 }), new("orders", new byte[] { 2 }) };

        for (var i = 0; i < 100; i++)
        {
            send.SendBatchAsync(messages).GetAwaiter().GetResult();
        }

        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            send.SendBatchAsync(messages).GetAwaiter().GetResult();
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Outbox_create_covers_serialization_and_enlistment_failure(bool serialization)
    {
        var outbox = new Outbox();
        using var fixture = new Fixture(outbox: outbox);
        using var request = new Activity("request").Start();

        if (serialization)
        {
            fixture.Serializer.Error = new InvalidOperationException("serialization failed");
        }
        else
        {
            outbox.Error = new InvalidOperationException("enlistment failed");
        }

        await Assert.That(async () => await fixture.Sender.SendViaOutboxAsync(fixture.Message)).Throws<InvalidOperationException>();
        var create = fixture.Stopped.Single();
        await Assert.That(create.DisplayName).IsEqualTo("create orders");
        await Assert.That(create.Kind).IsEqualTo(ActivityKind.Producer);
        await Assert.That(create.ParentSpanId).IsEqualTo(request.SpanId);
        await Assert.That(create.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(create.GetTagItem("error.type")).IsEqualTo("_OTHER");
        await Assert.That(Activity.Current).IsSameReferenceAs(request);
    }

    [Test]
    public async Task Outbox_preserves_external_creation_context_without_another_create_span()
    {
        var outbox = new Outbox();
        using var fixture = new Fixture(raw: true, outbox: outbox);
        const string Parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        await fixture.Sender.SendViaOutboxAsync(fixture.Message, options =>
        {
            options.Headers["traceparent"] = Parent;
            options.Headers["tracestate"] = "vendor=value";
        });
        await Assert.That(fixture.Stopped).IsEmpty();
        await Assert.That(outbox.Context.SpanId.ToString()).IsEqualTo("0123456789abcdef");
        await Assert.That(outbox.Context.TraceState).IsEqualTo("vendor=value");
    }

    private sealed class Outbox : IOutboxEnlistment
    {
        public bool IsActive => true;
        internal Exception? Error;
        internal ActivityContext Context;

        public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
        {
            Context = Read(record.Message.Headers);
            return Error is null ? default : ValueTask.FromException(Error);
        }
    }

    private static InMemoryTransport NativeTransport(MessageTracing tracing, Logger? logger = null)
    {
        return new("local", new Dictionary<string, InMemoryEndpointOptions> { ["orders"] = new() }, tracing: tracing,
                    loggerFactory: logger is null ? null : new LoggerFactory(logger));
    }

    private static InMemoryTransport MixedTransport(MessageTracing tracing, int paymentsBatchSize)
    {
        return new("local", new Dictionary<string, InMemoryEndpointOptions>
        {
            ["orders"] = new() { Capabilities = new() { MaxBatchSize = 4 } },
            ["payments"] = new() { Capabilities = new() { MaxBatchSize = paymentsBatchSize } }
        }, tracing: tracing);
    }

    private static ChannelReader<byte> Receive(InMemoryTransport transport, string endpoint)
    {
        var bodies = Channel.CreateUnbounded<byte>();
        transport.RegisterConsumer(endpoint, (delivery, _) =>
        {
            bodies.Writer.TryWrite(delivery.Message.Body.Span[0]);
            return new(Disposition.Complete);
        });
        return bodies.Reader;
    }

    private static async Task<byte> Next(ChannelReader<byte> bodies)
    {
        return await bodies.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));
    }

    private static ActivityContext Read(ReadOnlyMemory<KeyValuePair<string, WireString>> headers)
    {
        string? parent = null, state = null;

        foreach (var header in headers.Span)
        {
            if (header.Key == "traceparent")
            {
                parent = header.Value.ToString();
            }

            if (header.Key == "tracestate")
            {
                state = header.Value.ToString();
            }
        }

        ActivityContext.TryParse(parent, state, true, out var context);
        return context;
    }

    private static ActivityListener Listen(MessageTracing tracing, List<Activity> stopped)
    {
        return Listen(tracing, stopped.Add);
    }

    private static ActivityListener Listen(MessageTracing tracing, Action<Activity> stopped)
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = stopped,
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    internal sealed class Fixture : IDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly IServiceScope _scope;
        private readonly ActivityListener? _listener;

        internal List<Activity> Stopped
        {
            get;
        } = [];

        internal ProbeSerializer Serializer
        {
            get;
        } = new();

        internal Logger Logger
        {
            get;
        } = new();

        internal Sink Sink
        {
            get;
        }

        internal ISender Sender
        {
            get;
        }

        internal Probe Message
        {
            get;
        } = new();

        internal Fixture(TracingOptions? options = null, bool raw = false, bool listen = true,
            Action<SendOptions>? middleware = null, IOutboxEnlistment? outbox = null, HeaderNames? headerNames = null,
            string source = "/")
        {
            var services = new ServiceCollection();
            services.AddSingleton<IMessageSerializer>(Serializer);

            if (outbox is not null)
            {
                services.AddSingleton(outbox);
            }

            services.AddSingleton(Options.Create(options ?? new()));
            services.AddSingleton<ITransport>(provider => new Sink(provider.GetRequiredService<MessageTracing>(), Logger, listen));

            if (middleware is not null)
            {
                services.AddSingleton<ISendMiddleware>(new ConfigureMiddleware(middleware));
            }

            services.AddRelayer(builder =>
            {
                builder.Infrastructure().MessageTypes.Add<Probe>("send.probe");
                builder.AddTransport<EmptyOptions, EmptyOptions>("sink", transport =>
                    transport.Send<Probe>("orders", route => route.SendOptions = new()
                    {
                        EnvelopeMode = raw ? MessageEnvelopeMode.Raw : MessageEnvelopeMode.CloudEvents,
                        HeaderNames = headerNames ?? new(),
                        Source = source,
                    }));
            });
            _provider = services.BuildServiceProvider();
            var tracing = _provider.GetRequiredService<MessageTracing>();

            if (listen)
            {
                _listener = Listen(tracing, Stopped);
            }

            _scope = _provider.CreateScope();
            Sender = _scope.ServiceProvider.GetRequiredService<ISender>();
            Sink = (Sink)_provider.GetRequiredService<ITransport>();
        }

        public void Dispose()
        {
            _scope.Dispose();
            _listener?.Dispose();
            _provider.Dispose();
        }
    }

    [Message("send.probe")]
    public sealed class Probe;

    [Message("send.question")]
    public sealed class Question;

    [Message("send.answer")]
    public sealed class Answer;

    public sealed class AnswerHandler : IHandler<Question>
    {
        internal string? Correlation;

        public ValueTask HandleAsync(Question message, MessageContext context, CancellationToken cancellationToken)
        {
            Correlation = context.Headers.TryGetValue(new HeaderNames().CorrelationId, out var correlation) ? correlation.ToString() : null;
            return context.ReplyAsync(new Answer(), cancellationToken);
        }
    }

    public sealed class RawRelayHandler(ISender sender, Action<SendOptions> configure) : IHandler<Question>
    {
        public ValueTask HandleAsync(Question message, MessageContext context, CancellationToken cancellationToken)
        {
            return sender.SendAsync(new Probe(), configure, cancellationToken);
        }
    }

    public sealed class RawProbeHandler(ChannelWriter<string[]> received) : IHandler<Probe>
    {
        public ValueTask HandleAsync(Probe message, MessageContext context, CancellationToken cancellationToken)
        {
            var headers = context.Features.GetRequired<NativeMessage<InMemoryDelivery>>().Message.Message.Headers.ToArray();
            return received.WriteAsync([.. headers.Select(header => $"{header.Key}={header.Value}")], cancellationToken);
        }
    }

    private sealed class ConversationSerializer : IMessageSerializer
    {
        public string ContentType => "test/empty";

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            return Activator.CreateInstance<TMessage>();
        }
    }

    private sealed class EmptyOptions;

    private sealed class ConfigureMiddleware(Action<SendOptions> configure) : ISendMiddleware
    {
        public ValueTask InvokeAsync(SendContext context, SendDelegate next)
        {
            configure(context.Options);
            return next(context);
        }
    }

    internal sealed class ProbeSerializer : IMessageSerializer
    {
        internal Activity? Current;
        internal Exception? Error;

        public string ContentType => "test/probe";

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            Current = Activity.Current;

            if (Error is not null)
            {
                throw Error;
            }

            destination.GetSpan(1)[0] = 42;
            destination.Advance(1);
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            throw new NotSupportedException();
        }
    }

    internal sealed class Sink : ITransport, ITransportSendTracing, IDisposable
    {
        private readonly SendTracing _tracing;
        private readonly bool _capture;
        internal ActivityContext Context;

        internal Dictionary<string, string> Headers
        {
            get;
        } = [];
        internal TaskCompletionSource? Completion;
        internal Exception? Error;

        internal Sink(MessageTracing tracing, ILogger logger, bool capture)
        {
            _capture = capture;
            _tracing = new(tracing, new()
            {
                System = "test.native",
                Destination = "orders",
                ServerAddress = "broker"
            }, SendCore, BatchCore, logger);
        }

        public string Name => "sink";

        public SendTracing GetSendTracing(string destination)
        {
            return _tracing;
        }

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new();
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            return _tracing.SendAsync(message, cancellationToken);
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            return _tracing.SendBatchAsync(messages, cancellationToken);
        }

        private ValueTask SendCore(OutgoingMessage message, CancellationToken cancellationToken)
        {
            if (_capture)
            {
                Context = Read(message.Headers);
                Headers.Clear();

                foreach (var header in message.Headers.Span)
                {
                    Headers[header.Key] = header.Value.ToString();
                }
            }

            if (Error is not null)
            {
                throw Error;
            }

            return Completion is null ? default : new(Completion.Task);
        }

        private ValueTask BatchCore(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            return default;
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

        public void Dispose()
        {
        }
    }

    internal sealed class Logger : ILogger
    {
        internal LogLevel Level;
        internal EventId EventId;
        internal Exception? Error;
        internal string Message = "";
        internal int Count;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull
        {
            return null;
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return true;
        }

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            Level = logLevel;
            EventId = eventId;
            Error = exception;
            Message = formatter(state, exception);
            Count++;
        }
    }

    private sealed class LoggerFactory(Logger logger) : ILoggerFactory
    {
        public ILogger CreateLogger(string categoryName)
        {
            return logger;
        }

        public void AddProvider(ILoggerProvider provider)
        {
            throw new NotSupportedException();
        }

        public void Dispose()
        {
        }
    }
}
