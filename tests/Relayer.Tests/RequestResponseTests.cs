using System.Buffers;
using System.Text;
using System.Threading.Channels;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.AzureServiceBus;
using Relayer.InMemory;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Tests;

[Message("tests.rpc.request")]
public sealed record RpcRequest(int Value);

[Message("tests.rpc.response")]
public sealed record RpcResponse(int Value);

public sealed class RequestEchoHandler : IHandler<RpcRequest>
{
    public ValueTask HandleAsync(RpcRequest message, MessageContext context, CancellationToken cancellationToken)
    {
        return context.ReplyAsync(new RpcResponse(message.Value), cancellationToken);
    }
}

public class RequestResponseTests
{
    private static readonly TimeSpan s_limit = TimeSpan.FromSeconds(10);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task System_deadline_expires_during_send(bool cancellable)
    {
        await using var fixture = new Fixture();
        using var caller = new CancellationTokenSource();
        fixture.Transport.Send = token => new(Task.Delay(Timeout.Infinite, token));
        var request = fixture.Client.RequestAsync(new(1), TimeSpan.FromMilliseconds(20), cancellable ? caller.Token : default);
        await Assert.That(async () => await request.AsTask().WaitAsync(s_limit)).Throws<TimeoutException>()
            .WithMessage("The request exceeded its timeout while sending or waiting for a reply.");
        await Assert.That(caller.IsCancellationRequested).IsFalse();
    }

    [Test]
    public async Task Request_configuration_preserves_native_builders_and_composes_callbacks()
    {
        var services = new ServiceCollection();
        services.AddRelayer(builder => builder.AddTransport<Options, Options>("sink", transport =>
            transport.Request<RpcRequest, RpcResponse>("requests", "replies", request =>
            {
                request.Send(route => route.SendOptions = new() { Source = "/request-route" })
                    .Send(route => route.OrderingKey(message => message.Value));
                request.Replies(consumer => consumer.Options.NativeSetting = "reply-group")
                    .Replies(consumer => consumer.Concurrency(4));
            })));
        await using var provider = services.BuildServiceProvider();
        var transport = provider.GetRequiredService<RelayerConfiguration>().Transports[0];
        await Assert.That(transport.Routes.Count).IsEqualTo(1);
        await Assert.That(transport.Consumers.Count).IsEqualTo(1);
        var route = (RouteDefinition<RpcRequest>)transport.Routes[0];
        var replies = (ConsumerDefinition<Options>)transport.Consumers[0];
        await Assert.That(route.Destination).IsEqualTo("requests");
        await Assert.That(route.SendOptions.Source).IsEqualTo("/request-route");
        await Assert.That(route.GetOrderingKeySelector<int>()!(new RpcRequest(7))).IsEqualTo(7);
        await Assert.That(replies.Source).IsEqualTo("replies");
        await Assert.That(replies.Options.NativeSetting).IsEqualTo("reply-group");
        await Assert.That(replies.Concurrency).IsEqualTo(4);
    }

    [Test]
    public async Task Request_rejects_null_arguments_and_preserves_previous_configuration()
    {
        var services = new ServiceCollection();
        var options = new RequestOptions { MaxPendingRequests = 3 };
        RequestOptions? retainedOptions = null;
        ArgumentNullException? optionsError = null;
        ArgumentNullException? sendError = null;
        ArgumentNullException? repliesError = null;

        services.AddRelayer(builder => builder.AddTransport<Options, Options>("sink", transport =>
            transport.Request<RpcRequest, RpcResponse>("requests", "replies", request =>
            {
                request.Options = options;
                request.Send(route => route.SendOptions = new() { Source = "/request-route" });
                request.Replies(consumer => consumer.Options.NativeSetting = "reply-group");

                optionsError = Assert.Throws<ArgumentNullException>(() => request.Options = null!);
                sendError = Assert.Throws<ArgumentNullException>(() => request.Send(null!));
                repliesError = Assert.Throws<ArgumentNullException>(() => request.Replies(null!));
                retainedOptions = request.Options;
            })));

        await Assert.That(optionsError!.ParamName).IsEqualTo("value");
        await Assert.That(sendError!.ParamName).IsEqualTo("configure");
        await Assert.That(repliesError!.ParamName).IsEqualTo("configure");
        await Assert.That(retainedOptions).IsSameReferenceAs(options);

        await using var provider = services.BuildServiceProvider();
        var transport = provider.GetRequiredService<RelayerConfiguration>().Transports[0];
        var route = (RouteDefinition<RpcRequest>)transport.Routes[0];
        var replies = (ConsumerDefinition<Options>)transport.Consumers[0];
        await Assert.That(route.SendOptions.Source).IsEqualTo("/request-route");
        await Assert.That(replies.Options.NativeSetting).IsEqualTo("reply-group");
    }

    [Test]
    public async Task Duplicate_default_request_clients_are_rejected()
    {
        var services = new ServiceCollection();

        await Assert.That(() => services.AddRelayer(builder => builder.InMemory("local", transport =>
        {
            transport.Request<RpcRequest, RpcResponse>("requests", "replies");
            transport.Request<RpcRequest, RpcResponse>("other-requests", "other-replies");
        }))).Throws<InvalidOperationException>().WithMessage("This request/response pair already has a registration. Declare it once.");
    }

    [Test]
    public async Task Failed_reply_configuration_allows_registration_retry()
    {
        var services = new ServiceCollection();

        void Register(string replyConcurrency)
        {
            services.AddRelayer(builder =>
            {
                builder.AddMessageTypesFromThisAssembly();
                builder.InMemory("local", transport =>
                    transport.Request<RpcRequest, RpcResponse>("requests", "replies", request =>
                        request.Replies(consumer => consumer.Concurrency(int.Parse(replyConcurrency)))));
            });
        }

        await Assert.That(() => Register("invalid")).Throws<FormatException>();
        await Assert.That(services.Any(service => service.ServiceType == typeof(IRequestClient<RpcRequest, RpcResponse>))).IsFalse();

        Register("1");

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        await Assert.That(scope.ServiceProvider.GetServices<IRequestClient<RpcRequest, RpcResponse>>().Count()).IsEqualTo(1);
        var transport = provider.GetRequiredService<RelayerConfiguration>().Transports[0];
        await Assert.That(transport.Routes.Count).IsEqualTo(1);
        await Assert.That(transport.Consumers.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Pending_request_capacity_belongs_to_each_service_provider()
    {
        var services = new ServiceCollection();
        services.AddRelayer(builder => builder.InMemory("local", transport =>
            transport.Request<RpcRequest, RpcResponse>("requests", "replies", request =>
                request.Options = new()
                {
                    MaxPendingRequests = 1
                })));

        await using var firstProvider = services.BuildServiceProvider();
        await using var secondProvider = services.BuildServiceProvider();
        using var firstScope = firstProvider.CreateScope();
        var first = firstScope.ServiceProvider.GetRequiredService<RequestReplies<RpcRequest, RpcResponse>>();
        var second = secondProvider.GetRequiredService<RequestReplies<RpcRequest, RpcResponse>>();

        var firstPending = first.Reserve();
        var secondPending = second.Reserve();
        var firstRoot = firstProvider.GetRequiredService<RequestReplies<RpcRequest, RpcResponse>>();
        await Assert.That(() => firstRoot.Reserve()).Throws<InvalidOperationException>().WithMessageContaining("MaxPendingRequests");

        first.Release(firstPending);
        second.Release(secondPending);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Concurrent_requests_round_trip_with_a_keyed_client_in_either_registration_order(bool keyedFirst)
    {
        var alternate = new AlternateRequestClient();
        using var host = new HostBuilder().ConfigureServices(services =>
        {
            if (keyedFirst)
            {
                services.AddKeyedSingleton<IRequestClient<RpcRequest, RpcResponse>>("alternate", alternate);
            }

            services.AddRelayer(builder =>
            {
                builder.AddMessageTypesFromThisAssembly();
                builder.InMemory("local", transport =>
                {
                    transport.Request<RpcRequest, RpcResponse>("requests", "replies", request =>
                    {
                        request.Options = new()
                        {
                            MaxPendingRequests = 128
                        };
                        request.Send(route => route.SendOptions = new() { Source = "/configured-request" });
                        request.Replies(c => c.Concurrency(4));
                    });
                    transport.Send<RpcResponse>("replies");
                    transport.Consume("requests", c => c.Handler<RequestEchoHandler>().Concurrency(4));
                });
            });

            if (!keyedFirst)
            {
                services.AddKeyedSingleton<IRequestClient<RpcRequest, RpcResponse>>("alternate", alternate);
            }
        }).Build();
        await host.StartAsync();

        try
        {
            using var scope = host.Services.CreateScope();
            var client = scope.ServiceProvider.GetRequiredService<IRequestClient<RpcRequest, RpcResponse>>();
            var keyed = scope.ServiceProvider.GetRequiredKeyedService<IRequestClient<RpcRequest, RpcResponse>>("alternate");
            var requests = Enumerable.Range(0, 64).Select(i => client.RequestAsync(new(i), s_limit).AsTask()).ToArray();
            var responses = await Task.WhenAll(requests).WaitAsync(s_limit);
            await Assert.That(responses.Select(r => r.Value).SequenceEqual(Enumerable.Range(0, 64))).IsTrue();
            await Assert.That(ReferenceEquals(keyed, alternate)).IsTrue();
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Test]
    [Arguments("ce_")]
    [Arguments("cloudEvents:")]
    public async Task Extensions_follow_native_binding_and_duplicate_or_unmatched_replies_settle_normally(string prefix)
    {
        await using var fixture = new Fixture(prefix: prefix);
        var request = fixture.Client.RequestAsync(new(42), s_limit).AsTask();
        var sent = await fixture.Next();
        await Assert.That(sent.Headers[fixture.Names.ReplyTo].ToString()).IsEqualTo("replies");
        var correlation = sent.Headers[fixture.Names.CorrelationId];
        await fixture.Reply(new(correlation.ToString() + " "), 99);
        await Assert.That(request.IsCompleted).IsFalse();
        await fixture.Reply(correlation, 42);
        await Assert.That((await request).Value).IsEqualTo(42);
        await fixture.Reply(correlation, 99);

        // A reply removes its reservation; a new request can use the same bounded capacity.
        var next = fixture.Client.RequestAsync(new(43), s_limit).AsTask();
        var nextSent = await fixture.Next();
        await fixture.Reply(nextSent.Headers[fixture.Names.CorrelationId], 43);
        await Assert.That((await next).Value).IsEqualTo(43);
    }

    [Test]
    [Arguments("ce_")]
    [Arguments("cloudEvents:")]
    public async Task Malformed_replies_leave_the_request_pending_until_the_exact_id_arrives(string prefix)
    {
        await using var fixture = new Fixture(prefix: prefix);
        var request = fixture.Client.RequestAsync(new(42), s_limit).AsTask();
        var sent = await fixture.Next();
        var correlation = sent.Headers[fixture.Names.CorrelationId];
        var id = correlation.ToString();
        var suffix = id[id.IndexOf(':')..];

        await Reject(default, 1);
        await Reject(new(id.Replace(":", "")), 2);
        await Reject(new("x" + suffix), 3);
        await Reject(new("2147483648" + suffix), 4);
        await Reject(new("1" + suffix), 5); // Fixture capacity is one.
        await Reject(new(id.PadRight(49, '0')), 6);

        // A generated GUID can contain only digits.
        var upper = id.ToUpperInvariant();

        if (upper != id)
        {
            await Reject(new(upper), 7);
        }

        await fixture.Reply(correlation, 42);
        await Assert.That((await request).Value).IsEqualTo(42);

        async Task Reject(WireString candidate, int value)
        {
            await fixture.Reply(candidate, value);
            await Assert.That(request.IsCompleted).IsFalse();
        }
    }

    [Test]
    [Arguments(1L)]
    [Arguments(19_000L)]
    [Arguments(TimeSpan.TicksPerSecond)]
    public async Task Deadline_expires_without_sleep_and_late_reply_cannot_complete_reused_slot(long ticks)
    {
        var clock = new InMemoryTestClock();
        await using var fixture = new Fixture(clock);
        var expired = fixture.Client.RequestAsync(new(1), TimeSpan.FromTicks(ticks)).AsTask();
        var first = await fixture.Next();
        clock.Advance(TimeSpan.FromTicks(ticks - 1));
        await Assert.That(expired.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromTicks(1));
        await Assert.That(async () => await expired).Throws<TimeoutException>();
        var current = fixture.Client.RequestAsync(new(2), s_limit).AsTask();
        var second = await fixture.Next();
        await fixture.Reply(first.Headers[fixture.Names.CorrelationId], 100);
        await Assert.That(current.IsCompleted).IsFalse();
        await fixture.Reply(second.Headers[fixture.Names.CorrelationId], 2);
        await Assert.That((await current).Value).IsEqualTo(2);
    }

    [Test]
    public async Task Caller_cancellation_releases_capacity_and_preserves_caller_token()
    {
        await using var fixture = new Fixture();
        using var cancellation = new CancellationTokenSource();
        var request = fixture.Client.RequestAsync(new(1), s_limit, cancellation.Token).AsTask();
        var sent = await fixture.Next();
        cancellation.Cancel();
        var error = await Assert.That(async () => await request).Throws<OperationCanceledException>();
        await Assert.That(error!.CancellationToken).IsEqualTo(cancellation.Token);
        await fixture.Reply(sent.Headers[fixture.Names.CorrelationId], 100);
        var next = fixture.Client.RequestAsync(new(2), s_limit).AsTask();
        var second = await fixture.Next();
        await fixture.Reply(second.Headers[fixture.Names.CorrelationId], 2);
        await Assert.That((await next).Value).IsEqualTo(2);
    }

    [Test]
    public async Task Send_failure_releases_capacity_even_after_a_reply_arrived()
    {
        await using var fixture = new Fixture();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Transport.Send = async token =>
        {
            await release.Task.WaitAsync(token);
            throw new InvalidOperationException("send failed");
        };
        var request = fixture.Client.RequestAsync(new(1), s_limit).AsTask();
        var first = await fixture.Next();
        await fixture.Reply(first.Headers[fixture.Names.CorrelationId], 1);
        release.SetResult();
        await Assert.That(async () => await request).Throws<InvalidOperationException>();
        fixture.Transport.Send = null;
        var next = fixture.Client.RequestAsync(new(2), s_limit).AsTask();
        var second = await fixture.Next();
        await fixture.Reply(second.Headers[fixture.Names.CorrelationId], 2);
        await Assert.That((await next).Value).IsEqualTo(2);
    }

    [Test]
    public async Task Deadline_includes_native_send_and_cancels_its_token()
    {
        var clock = new InMemoryTestClock();
        await using var fixture = new Fixture(clock);
        fixture.Transport.Send = token => new(Task.Delay(Timeout.Infinite, token));
        var request = fixture.Client.RequestAsync(new(1), TimeSpan.FromSeconds(1)).AsTask();
        await fixture.Next();
        clock.Advance(TimeSpan.FromSeconds(1));
        await Assert.That(async () => await request).Throws<TimeoutException>();
        fixture.Transport.Send = null;
        var next = fixture.Client.RequestAsync(new(2), s_limit).AsTask();
        var second = await fixture.Next();
        await fixture.Reply(second.Headers[fixture.Names.CorrelationId], 2);
        await Assert.That((await next).Value).IsEqualTo(2);
    }

    [Test]
    public async Task Bounded_capacity_rejects_excess_requests_without_sending()
    {
        await using var fixture = new Fixture();
        var first = fixture.Client.RequestAsync(new(1), s_limit).AsTask();
        var sent = await fixture.Next();
        await Assert.That(async () => await fixture.Client.RequestAsync(new(2), s_limit)).Throws<InvalidOperationException>();
        await Assert.That(async () => await fixture.Client.RequestAsync(new(2), TimeSpan.FromTicks(1)))
            .Throws<ArgumentOutOfRangeException>();
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
        await fixture.Reply(sent.Headers[fixture.Names.CorrelationId], 1);
        await first;
    }

    [Test]
    [Arguments(0L)]
    [Arguments(-1L)]
    [Arguments(TimeSpan.TicksPerMillisecond - 1)]
    [Arguments((uint.MaxValue - 1L) * TimeSpan.TicksPerMillisecond + 1)]
    public async Task Invalid_timeout_is_rejected_before_sending(long ticks)
    {
        await using var fixture = new Fixture();
        var error = await Assert.That(async () => await fixture.Client.RequestAsync(new(1), TimeSpan.FromTicks(ticks)))
            .Throws<ArgumentOutOfRangeException>();
        await Assert.That(error!.ParamName).IsEqualTo("timeout");
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    [Arguments(TimeSpan.TicksPerMillisecond)]
    [Arguments((uint.MaxValue - 1L) * TimeSpan.TicksPerMillisecond)]
    public async Task Already_cancelled_request_with_valid_timeout_is_not_sent(long ticks)
    {
        await using var fixture = new Fixture();
        await Assert.That(async () => await fixture.Client.RequestAsync(new(1), TimeSpan.FromTicks(ticks), new(true)))
            .Throws<OperationCanceledException>();
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Native_Service_Bus_application_properties_correlate_a_reply()
    {
        await using var fixture = new Fixture(prefix: "cloudEvents:");
        var request = fixture.Client.RequestAsync(new(5), s_limit).AsTask();
        var sent = await fixture.Next();
        var correlation = sent.Headers[fixture.Names.CorrelationId].ToString();
        var native = ServiceBusModelFactory.ServiceBusReceivedMessage(new BinaryData("{\"Value\":5}"), deliveryCount: 1, properties: new Dictionary<string, object>
        {
            ["cloudEvents:id"] = "native-reply",
            ["cloudEvents:type"] = "tests.rpc.response;v=1",
            ["cloudEvents:correlationid"] = correlation,
        });
        var receive = new ReceivePipeline<ProcessMessageEventArgs, ServiceBusMessageBinding>(
            fixture.Pipeline(new ReplyDescriptor<RpcRequest, RpcResponse>()), fixture.Names);
        await receive.ProcessAsync(new ProcessMessageEventArgs(native, new Receiver(), "rpc", default));
        await Assert.That((await request).Value).IsEqualTo(5);
    }

    [Test]
    [Arguments(0)]
    [Arguments(65537)]
    public async Task Invalid_pending_capacity_fails_registration(int capacity)
    {
        await Assert.That(() => new ServiceCollection().AddRelayer(builder =>
            builder.InMemory("local", transport => transport.Request<RpcRequest, RpcResponse>("requests", "replies",
                request => request.Options = new() { MaxPendingRequests = capacity })))).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    [Arguments(null, "replies", "destination")]
    [Arguments("", "replies", "destination")]
    [Arguments(" ", "replies", "destination")]
    [Arguments("requests", null, "replyAddress")]
    [Arguments("requests", "", "replyAddress")]
    [Arguments("requests", " ", "replyAddress")]
    public async Task Invalid_required_address_fails_before_request_configuration(
        string? destination, string? replyAddress, string parameter)
    {
        var configured = false;

        void Register()
        {
            new ServiceCollection().AddRelayer(builder =>
                builder.InMemory("local", transport => transport.Request<RpcRequest, RpcResponse>(
                    destination!, replyAddress!, _ => configured = true)));
        }

        ArgumentException? error = destination is null || replyAddress is null
            ? await Assert.That(Register).ThrowsExactly<ArgumentNullException>()
            : await Assert.That(Register).ThrowsExactly<ArgumentException>();
        await Assert.That(error!.ParamName).IsEqualTo(parameter);
        await Assert.That(configured).IsFalse();
    }

    [Test]
    [Arguments("")]
    [Arguments(" ")]
    public async Task Blank_reply_destination_fails_registration(string destination)
    {
        await Assert.That(() => new ServiceCollection().AddRelayer(builder =>
            builder.InMemory("local", transport => transport.Request<RpcRequest, RpcResponse>("requests", "replies",
                request => request.ReplyDestination = destination)))).Throws<ArgumentException>().WithMessageContaining("ReplyDestination");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Startup_rejects_batched_or_shared_reply_endpoint(bool shared)
    {
        using var host = new HostBuilder().ConfigureServices(services => services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport =>
            {
                transport.Request<RpcRequest, RpcResponse>("requests", "replies",
                    request =>
                    {
                        request.ReplyDestination = "reply-destination";
                        request.Replies(consumer =>
                        {
                            if (!shared)
                            {
                                consumer.Batch(2, TimeSpan.FromSeconds(1));
                            }
                        });
                    });

                if (shared)
                {
                    transport.Consume("replies", consumer => consumer.Handler<RequestEchoHandler>());
                }
            });
        })).Build();
        await Assert.That(async () => await host.StartAsync()).Throws<Microsoft.Extensions.Options.OptionsValidationException>()
            .WithMessageContaining(shared ? "declare exactly one dedicated reply consumer" : "batch replies are unsupported");
    }

    [Test]
    public async Task Startup_rejects_a_reply_type_without_a_registered_message_name()
    {
        using var host = new HostBuilder().ConfigureServices(services => services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport => transport.Request<RpcRequest, UnregisteredResponse>("requests", "replies"));
        })).Build();
        await Assert.That(async () => await host.StartAsync()).Throws<Microsoft.Extensions.Options.OptionsValidationException>()
            .WithMessageContaining($"Request replies on 'replies': register the stable message identity for '{typeof(UnregisteredResponse)}'");
    }

    [Test]
    public async Task Startup_rejects_an_additional_handler_on_the_reply_consumer()
    {
        using var host = new HostBuilder().ConfigureServices(services => services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport =>
                transport.Request<RpcRequest, RpcResponse>("requests", "replies",
                    request => request.Replies(consumer => consumer.Handler<RequestEchoHandler>())));
        })).Build();
        await Assert.That(async () => await host.StartAsync()).Throws<Microsoft.Extensions.Options.OptionsValidationException>()
            .WithMessageContaining("use a dedicated reply consumer without additional handlers");
    }

    [Test]
    [Arguments("requests", null)]
    [Arguments("requests", "replies")]
    [Arguments("reply-source", "requests")]
    public async Task Startup_rejects_request_routes_that_share_a_reply_address(string replySource, string? replyDestination)
    {
        using var host = new HostBuilder().ConfigureServices(services => services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport =>
                transport.Request<RpcRequest, RpcResponse>("requests", replySource,
                    request => request.ReplyDestination = replyDestination));
        })).Build();
        await Assert.That(async () => await host.StartAsync()).Throws<Microsoft.Extensions.Options.OptionsValidationException>()
            .WithMessageContaining("distinct from the request destination");
    }

    [Test]
    [Arguments("REQUESTS", "external-replies")]
    [Arguments("reply-source", "REQUESTS")]
    public async Task Service_Bus_startup_rejects_reply_addresses_that_differ_from_the_request_destination_only_by_case(
        string replySource, string replyDestination)
    {
        await using var provider = new ServiceCollection().AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.ServiceBus("service-bus", transport =>
            {
                transport.TopologyMode = TopologyMode.None;
                transport.Options.Configure(options => options.ConnectionString =
                    "Endpoint=sb://test.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=dGVzdA==");
                transport.Request<RpcRequest, RpcResponse>("requests", replySource,
                    request => request.ReplyDestination = replyDestination);
            });
        }).BuildServiceProvider();

        var validator = provider.GetRequiredService<RelayerConfigurationValidator>();
        await Assert.That(async () => await validator.ValidateAsync()).Throws<Microsoft.Extensions.Options.OptionsValidationException>()
            .WithMessageContaining("distinct from the request destination");
    }

    [Test]
    public async Task In_memory_startup_allows_reply_addresses_that_differ_from_the_request_destination_by_case()
    {
        await using var provider = new ServiceCollection().AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport =>
                transport.Request<RpcRequest, RpcResponse>("requests", "REQUESTS"));
        }).BuildServiceProvider();

        await provider.GetRequiredService<RelayerConfigurationValidator>().ValidateAsync();
    }

    [Test]
    public async Task Startup_rejects_a_request_with_several_routes()
    {
        using var host = new HostBuilder().ConfigureServices(services => services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport =>
            {
                transport.Request<RpcRequest, RpcResponse>("requests", "replies");
                transport.Send<RpcRequest>("audit");
            });
        })).Build();
        await Assert.That(async () => await host.StartAsync()).Throws<Microsoft.Extensions.Options.OptionsValidationException>()
            .WithMessageContaining("requests need exactly one send route");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Startup_rejects_raw_or_outbox_required_request_routes(bool outbox)
    {
        using var host = new HostBuilder().ConfigureServices(services => services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport =>
            {
                transport.Request<RpcRequest, RpcResponse>("requests", "replies", request => request.Send(route => route.SendOptions = new()
                {
                    EnvelopeMode = outbox ? MessageEnvelopeMode.CloudEvents : MessageEnvelopeMode.Raw,
                    TransactionRequirement = outbox ? SendTransactionRequirement.Outbox : SendTransactionRequirement.None,
                }));
            });
        })).Build();
        await Assert.That(async () => await host.StartAsync()).Throws<Microsoft.Extensions.Options.OptionsValidationException>()
            .WithMessageContaining("use CloudEvents and an immediate send route");
    }

    [Test]
    [Arguments("raw", "CloudEvents")]
    [Arguments("single selector destination", "fixed destination")]
    [Arguments("several selector destinations", "fixed destination")]
    [Arguments("several routes", "exactly one send route")]
    public async Task Startup_rejects_an_incompatible_local_reply_route(string configuration, string expectedError)
    {
        using var host = new HostBuilder().ConfigureServices(services => services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport =>
            {
                transport.Request<RpcRequest, RpcResponse>("requests", "reply-source",
                    request => request.ReplyDestination = "replies");
                transport.Consume("requests", consumer => consumer.Handler<RequestEchoHandler>());

                switch (configuration)
                {
                    case "raw":
                        transport.Send<RpcResponse>("replies", route => route.SendOptions = new() { EnvelopeMode = MessageEnvelopeMode.Raw });
                        break;
                    case "single selector destination":
                        transport.Send<RpcResponse>(["replies"], _ => "replies");
                        break;
                    case "several selector destinations":
                        transport.Send<RpcResponse>(["other", "replies"], _ => "replies");
                        break;
                    case "several routes":
                        transport.Send<RpcResponse>("replies");
                        break;
                }
            });

            if (configuration == "several routes")
            {
                builder.InMemory("other", transport => transport.Send<RpcResponse>("replies"));
            }
        })).Build();
        await Assert.That(async () => await host.StartAsync()).Throws<Microsoft.Extensions.Options.OptionsValidationException>()
            .WithMessageContaining(expectedError);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Requester_only_host_starts_without_a_local_reply_route(bool sendResponseElsewhere)
    {
        using var host = new HostBuilder().ConfigureServices(services => services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.InMemory("local", transport =>
            {
                transport.Request<RpcRequest, RpcResponse>("requests", "replies");

                if (sendResponseElsewhere)
                {
                    transport.Send<RpcResponse>("elsewhere", route => route.SendOptions = new() { EnvelopeMode = MessageEnvelopeMode.Raw });
                }
            });
        })).Build();
        await host.StartAsync();
        await host.StopAsync();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reply_rejects_null_arguments_and_allows_a_valid_reply(bool explicitToken)
    {
        ValueTask Reply(MessageContext context, RpcResponse response)
        {
            return explicitToken
                ? context.ReplyAsync(response, CancellationToken.None)
                : context.ReplyAsync(response);
        }

        var response = new RpcResponse(7);
        var contextError = await Assert.That(async () => await Reply(null!, response))
            .Throws<ArgumentNullException>();
        await Assert.That(contextError!.ParamName).IsEqualTo("context");

        await using var fixture = new Fixture();
        using var context = fixture.ReplyContext(CancellationToken.None);
        var responseError = await Assert.That(async () => await Reply(context, null!))
            .Throws<ArgumentNullException>();
        await Assert.That(responseError!.ParamName).IsEqualTo("response");
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();

        await Reply(context, response);
        var sent = await fixture.Next();
        await Assert.That(sent.Headers[fixture.Names.CorrelationId].ToString()).IsEqualTo("test-correlation");
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reply_omission_uses_context_token_but_explicit_None_is_uncancelable(bool explicitNone)
    {
        await using var fixture = new Fixture();
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        using var context = fixture.ReplyContext(cancellation.Token);

        if (explicitNone)
        {
            await context.ReplyAsync(new RpcResponse(7), CancellationToken.None);
            await fixture.Next();
        }
        else
        {
            var error = await Assert.That(async () => await context.ReplyAsync(new RpcResponse(7)))
                .Throws<OperationCanceledException>();
            await Assert.That(error!.CancellationToken).IsEqualTo(cancellation.Token);
            await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reply_preserves_an_explicit_cancellation_token(bool inactiveOutbox)
    {
        await using var fixture = new Fixture(outbox: inactiveOutbox ? new InactiveOutbox() : null);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        using var context = fixture.ReplyContext(CancellationToken.None);
        var error = await Assert.That(async () => await context.ReplyAsync(new RpcResponse(7), cancellation.Token))
            .Throws<OperationCanceledException>();
        await Assert.That(error!.CancellationToken).IsEqualTo(cancellation.Token);
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Reply_uses_scoped_buffer_and_rejects_a_different_destination()
    {
        await using var fixture = new Fixture();
        var request = fixture.Client.RequestAsync(new(7), s_limit).AsTask();
        var sent = await fixture.Next();
        var headers = new Dictionary<string, WireString>(sent.Headers);
        headers[fixture.Names.CorrelationId] = new(Encoding.UTF8.GetBytes(sent.Headers[fixture.Names.CorrelationId].ToString()));
        var pipeline = fixture.Pipeline(new EchoDescriptor(headers, false), durable: true);

        using (var context = pipeline.RentContext(fixture.Message(new RpcRequest(7), headers, "tests.rpc.request")))
        {
            await pipeline.ProcessAsync(context);
        }

        var response = await fixture.Next();
        await Assert.That(response.Headers[fixture.Names.CorrelationId].ToString()).IsEqualTo(sent.Headers[fixture.Names.CorrelationId].ToString());
        await fixture.Reply(response.Headers[fixture.Names.CorrelationId], 7);
        await Assert.That((await request).Value).IsEqualTo(7);
        headers[fixture.Names.ReplyTo] = new("untrusted-destination");
        pipeline = fixture.Pipeline(new EchoDescriptor(headers, false));
        using var rejected = pipeline.RentContext(fixture.Message(new RpcRequest(8), headers, "tests.rpc.request"));
        await Assert.That(async () => await pipeline.ProcessAsync(rejected)).Throws<InvalidOperationException>();
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    [Arguments(MessageEnvelopeMode.Raw, "CloudEvents send route")]
    [Arguments(MessageEnvelopeMode.CloudEvents, "ReplyAsync requires Relayer's scoped ISender")]
    public async Task Responder_without_request_client_rejects_invalid_reply_configuration(
        MessageEnvelopeMode mode, string expectedError)
    {
        var sink = new Sink();
        var replacement = new RecordingSender();
        var services = new ServiceCollection();
        services.AddSingleton<ITransport>(sink);

        if (mode == MessageEnvelopeMode.CloudEvents)
        {
            services.AddScoped<ISender>(_ => replacement);
        }

        services.AddRelayer(builder =>
        {
            builder.AddMessageTypesFromThisAssembly();
            builder.AddTransport<Options, Options>("sink", transport =>
                transport.Send<RpcResponse>("replies", route => route.SendOptions = new() { EnvelopeMode = mode }));
        });

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var headers = new Dictionary<string, WireString>();
        var pipeline = new ConsumePipelineBuilder(
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(),
            provider.GetRequiredService<IMessageSerializer>(),
            static (_, error, _) => ValueTask.FromException(error))
            .Handler(new EchoDescriptor(headers, false)).Build(1);
        headers[pipeline.EnvelopeNames.ReplyTo] = new("replies");
        headers[pipeline.EnvelopeNames.CorrelationId] = new("test-correlation");
        using var context = pipeline.RentContext(new ConsumeMessage
        {
            MessageId = "request",
            MessageType = new("tests.rpc.request", 1),
            Body = ReadOnlySequence<byte>.Empty,
            Headers = new Headers(headers)
        });
        context.SetServices(scope.ServiceProvider);

        await Assert.That(async () => await context.ReplyAsync(new RpcResponse(7)))
            .Throws<InvalidOperationException>().WithMessageContaining(expectedError);
        await Assert.That(replacement.Called).IsFalse();
        await Assert.That(sink.Sent.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    [Arguments(null, "first-request")]
    [Arguments("", "first-request")]
    [Arguments("replies", null)]
    [Arguments("replies", "")]
    public async Task Reply_rejects_missing_or_empty_metadata_then_accepts_a_valid_request(
        string? replyTo, string? correlationId)
    {
        await using var fixture = new Fixture();
        var headers = new Dictionary<string, WireString>();

        if (replyTo is not null)
        {
            headers[fixture.Names.ReplyTo] = new(replyTo);
        }

        if (correlationId is not null)
        {
            headers[fixture.Names.CorrelationId] = new(correlationId);
        }

        var pipeline = fixture.Pipeline(new EchoDescriptor(headers, false));

        using (var rejected = pipeline.RentContext(fixture.Message(new RpcRequest(1), headers, "tests.rpc.request")))
        {
            var error = await Assert.That(async () => await pipeline.ProcessAsync(rejected))
                .Throws<InvalidOperationException>();
            await Assert.That(error!.Message).Contains("no replyto or correlationid");
        }

        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
        headers[fixture.Names.ReplyTo] = new("replies");
        headers[fixture.Names.CorrelationId] = new("second-request");

        using (var valid = pipeline.RentContext(fixture.Message(new RpcRequest(2), headers, "tests.rpc.request")))
        {
            await pipeline.ProcessAsync(valid);
        }

        var response = await fixture.Next();
        await Assert.That(response.Headers[fixture.Names.CorrelationId].ToString()).IsEqualTo("second-request");
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    [Arguments("ce_")]
    [Arguments("cloudEvents:")]
    public async Task Reply_enlists_one_correlated_response_under_the_outgoing_binding(string prefix)
    {
        var outbox = new ActiveOutbox();
        await using var fixture = new Fixture(prefix: prefix, outbox: outbox);
        var headers = new Dictionary<string, WireString>();
        var pipeline = fixture.Pipeline(new EchoDescriptor(headers, false), durable: true);
        headers[pipeline.EnvelopeNames.ReplyTo] = new("replies");
        headers[pipeline.EnvelopeNames.CorrelationId] = new("Request-AbC.42"u8.ToArray());

        using (var context = pipeline.RentContext(fixture.Message(new RpcRequest(7), headers, "tests.rpc.request")))
        {
            await pipeline.ProcessAsync(context);
            await Assert.That(context.ObservedDisposition.Kind).IsEqualTo(DispositionKind.Complete);
        }

        await Assert.That(outbox.Records.Count).IsEqualTo(1);
        var response = outbox.Records[0];
        await Assert.That(response.MessageType).IsEqualTo("tests.rpc.response;v=1");
        await Assert.That(response.Destination).IsEqualTo("replies");
        await Assert.That(response.Headers[prefix + "correlationid"]).IsEqualTo("Request-AbC.42");
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Reply_with_an_inactive_outbox_fails_the_attempt_without_sending()
    {
        await using var fixture = new Fixture(outbox: new InactiveOutbox());
        var headers = new Dictionary<string, WireString>
        {
            [fixture.Names.ReplyTo] = new("replies"),
            [fixture.Names.CorrelationId] = new("test-correlation"),
        };
        var pipeline = fixture.Pipeline(new EchoDescriptor(headers, false), durable: true);
        using var context = pipeline.RentContext(fixture.Message(new RpcRequest(1), headers, "tests.rpc.request"));

        await pipeline.ProcessAsync(context);

        var disposition = context.ObservedDisposition;
        await Assert.That(disposition.Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(disposition.DeadLetter.Description!).Contains("ReplyAsync requires an active outbox transaction");
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
    }

    [Test]
    public async Task Reply_is_discarded_when_handler_fails_after_replying()
    {
        await using var fixture = new Fixture();
        var headers = new Dictionary<string, WireString>
        {
            [fixture.Names.ReplyTo] = new("replies"),
            [fixture.Names.CorrelationId] = new("borrowed-correlation"u8.ToArray()),
        };
        var pipeline = fixture.Pipeline(new EchoDescriptor(headers, true), durable: true);
        using var context = pipeline.RentContext(fixture.Message(new RpcRequest(1), headers, "tests.rpc.request"));
        await pipeline.ProcessAsync(context);
        await Assert.That(context.FailureDisposition!.Value.Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(fixture.Transport.Sent.Reader.TryRead(out _)).IsFalse();
    }

#pragma warning disable RLY001 // The startup test needs a type without a stable identity.
    private sealed record UnregisteredResponse(int Value);
#pragma warning restore RLY001

    private sealed class RecordingSender : ISender
    {
        internal bool Called
        {
            get; private set;
        }

        public ValueTask SendAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default)
        {
            Called = true;
            return default;
        }

        public ValueTask SendAsync<TMessage>(TMessage message, Action<SendOptions> configure, CancellationToken cancellationToken = default)
        {
            Called = true;
            return default;
        }

        public ValueTask SendWithoutOutboxAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default)
        {
            Called = true;
            return default;
        }

        public ValueTask SendWithoutOutboxAsync<TMessage>(TMessage message, Action<SendOptions> configure, CancellationToken cancellationToken = default)
        {
            Called = true;
            return default;
        }

        public ValueTask SendViaOutboxAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default)
        {
            Called = true;
            return default;
        }

        public ValueTask SendViaOutboxAsync<TMessage>(TMessage message, Action<SendOptions> configure, CancellationToken cancellationToken = default)
        {
            Called = true;
            return default;
        }
    }

    private sealed class EchoDescriptor(Dictionary<string, WireString> headers, bool fail) : HandlerDescriptor<RpcRequest>(typeof(RequestEchoHandler)), IHandlerMarker
    {
        public override IHandlerMarker Resolve(IServiceProvider services)
        {
            return this;
        }

        public override async ValueTask DispatchAsync(IHandlerMarker handler, RpcRequest message, MessageContext context, CancellationToken cancellationToken)
        {
            await context.ReplyAsync(new RpcResponse(message.Value), cancellationToken);

            if (fail)
            {
                throw new InvalidOperationException("handler failed");
            }
            // The send must already own borrowed headers before native storage can be reused.
            if (System.Runtime.InteropServices.MemoryMarshal.TryGetArray(headers["ce_correlationid"].Utf8, out var data) && data.Array is not null)
            {
                Array.Clear(data.Array, data.Offset, data.Count);
            }
        }
    }

    private sealed class Fixture : IAsyncDisposable
    {
        internal Sink Transport
        {
            get;
        } = new();

        internal HeaderNames Names
        {
            get;
        }
        private readonly ServiceProvider _provider;
        private readonly IServiceScope _scope;
        private readonly ReceivePipeline<Incoming, Binding> _replies;

        internal IRequestClient<RpcRequest, RpcResponse> Client
        {
            get;
        }

        internal Fixture(TimeProvider? clock = null, string prefix = "ce_", IOutboxEnlistment? outbox = null)
        {
            Names = new(prefix);
            var services = new ServiceCollection();
            services.AddSingleton<ITransport>(Transport);

            if (outbox is not null)
            {
                services.AddScoped(_ => outbox);
            }

            services.AddRelayer(builder =>
            {
                builder.AddMessageTypesFromThisAssembly();
                builder.AddTransport<Options, Options>("sink", transport =>
                {
                    transport.SendDefaults = new()
                    {
                        HeaderNames = Names
                    };
                    transport.Request<RpcRequest, RpcResponse>("requests", "replies", request => request.Options = new() { MaxPendingRequests = 1, TimeProvider = clock ?? TimeProvider.System });
                    transport.Send<RpcResponse>("replies");
                });
            });
            _provider = services.BuildServiceProvider();
            _scope = _provider.CreateScope();
            Client = _scope.ServiceProvider.GetRequiredService<IRequestClient<RpcRequest, RpcResponse>>();
            _replies = new(Pipeline(new ReplyDescriptor<RpcRequest, RpcResponse>()), Names);
        }

        internal DefaultMessageContext ReplyContext(CancellationToken cancellationToken)
        {
            var headers = new Dictionary<string, WireString>
            {
                [Names.ReplyTo] = new("replies"),
                [Names.CorrelationId] = new("test-correlation"),
            };
            var context = Pipeline(new EchoDescriptor(headers, false)).RentContext(
                Message(new RpcRequest(7), headers, "tests.rpc.request"), cancellationToken);
            context.SetServices(_scope.ServiceProvider);
            return context;
        }

        internal ConsumePipeline Pipeline(HandlerDescriptor descriptor, bool durable = false)
        {
            var scopes = _provider.GetRequiredService<IServiceScopeFactory>();
            var types = _provider.GetRequiredService<MessageTypeRegistry>();
            var serializer = _provider.GetRequiredService<IMessageSerializer>();
            var builder = durable
                ? new ConsumePipelineBuilder(scopes, types, serializer, new FailurePipeline(_provider, "sink", "requests", "rpc"))
                : new ConsumePipelineBuilder(scopes, types, serializer, static (_, error, _) => ValueTask.FromException(error));
            return builder.Handler(descriptor).Build(4);
        }

        internal ConsumeMessage Message<T>(T value, Dictionary<string, WireString> headers, string type)
        {
            var buffer = new ArrayBufferWriter<byte>();
            _provider.GetRequiredService<IMessageSerializer>().Serialize(value, buffer);
            return new()
            {
                MessageId = "id",
                MessageType = new(type, 1),
                Body = new(buffer.WrittenMemory),
                Headers = new Headers(headers)
            };
        }

        internal async Task Reply(WireString correlation, int value)
        {
            // Kafka delivers UTF-8 values. Exercise the same lazy representation for both header prefixes.
            var headers = new Dictionary<string, WireString>();

            if (!correlation.IsEmpty)
            {
                headers[Names.CorrelationId] = new(Encoding.UTF8.GetBytes(correlation.ToString()));
            }

            headers[Names.Id] = new("reply-id");
            headers[Names.Type] = new("tests.rpc.response;v=1");
            var message = Message(new RpcResponse(value), headers, "tests.rpc.response");
            var disposition = await _replies.ProcessAsync(new Incoming(message.Body, headers));
            await Assert.That(disposition.Kind).IsEqualTo(DispositionKind.Complete);
        }

        internal async Task<Sent> Next()
        {
            return await Transport.Sent.Reader.ReadAsync().AsTask().WaitAsync(s_limit);
        }

        public async ValueTask DisposeAsync()
        {
            _scope.Dispose();
            await _provider.DisposeAsync();
        }
    }

    private sealed class AlternateRequestClient : IRequestClient<RpcRequest, RpcResponse>
    {
        public ValueTask<RpcResponse> RequestAsync(RpcRequest request, TimeSpan timeout, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }
    }

    private sealed class ActiveOutbox : IOutboxEnlistment
    {
        public bool IsActive => true;

        internal List<(string MessageType, string Destination, Dictionary<string, string> Headers)> Records
        {
            get;
        } = [];

        public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
        {
            var headers = new Dictionary<string, string>();

            foreach (var header in record.Message.Headers.Span)
            {
                headers.Add(header.Key, header.Value.ToString());
            }

            Records.Add((record.MessageType, record.Message.Destination, headers));
            return default;
        }
    }

    private sealed class InactiveOutbox : IOutboxEnlistment
    {
        public bool IsActive => false;

        public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }
    }

    private sealed class Headers(Dictionary<string, WireString> values) : MessageHeaders
    {
        public override bool TryGetValue(string name, out WireString value)
        {
            return values.TryGetValue(name, out value);
        }
    }

    private sealed class Options
    {
        public string? NativeSetting
        {
            get; set;
        }
    }

    private sealed class Receiver : ServiceBusReceiver;

    private sealed record Incoming(ReadOnlySequence<byte> Body, Dictionary<string, WireString> Headers);

    private readonly struct Binding : IMessageBinding<Incoming>
    {
        public static ReadOnlySequence<byte> GetBody(Incoming message)
        {
            return message.Body;
        }

        public static int? GetDeliveryCount(Incoming message)
        {
            return 1;
        }

        public static bool TryGetHeader(Incoming message, string name, out WireString value)
        {
            return message.Headers.TryGetValue(name, out value);
        }
    }

    private sealed record Sent(Dictionary<string, WireString> Headers);

    private sealed class Sink : ITransport
    {
        internal Channel<Sent> Sent
        {
            get;
        } = Channel.CreateUnbounded<Sent>();

        internal Func<CancellationToken, ValueTask>? Send
        {
            get; set;
        }

        public string Name => "sink";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                DeadLetter = true
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            var headers = new Dictionary<string, WireString>();

            foreach (var header in message.Headers.Span)
            {
                headers[header.Key] = new(header.Value.ToString());
            }

            Sent.Writer.TryWrite(new(headers));
            return Send?.Invoke(cancellationToken) ?? default;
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
