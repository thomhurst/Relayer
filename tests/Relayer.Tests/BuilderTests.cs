using Relayer.Transports;
#pragma warning disable RLY004 // These fixtures intentionally declare empty consumers to test configuration validation.
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Relayer.InMemory;
using Relayer.Pipeline;

namespace Relayer.Tests;

public class BuilderTests
{
    [Test]
    public async Task Request_declaration_preserves_route_settings_and_native_reply_options()
    {
        var services = new ServiceCollection();
        Action<RouteBuilder<OrderPlaced>> configureRequest = route =>
        {
            route.OrderingKey(static message => message.OrderId);
            route.SendOptions = new()
            {
                Source = "/requests"
            };
        };
        services.AddRelayer(relayer => relayer.AddTransport<BrokerOptions, ConsumerOptions>("requests", broker =>
            broker.Request<OrderPlaced, OrderCancelled>("orders", "replies",
                request => request
                    .Replies(replies => replies.Options.Group = "requester")
                    .Send(configureRequest))));

        await using var provider = services.BuildServiceProvider();
        var transport = provider.GetRequiredService<RelayerConfiguration>().Transports[0];
        var route = (RouteDefinition<OrderPlaced>)transport.Routes[0];
        var replies = (ConsumerDefinition<ConsumerOptions>)transport.Consumers[0];
        var orderId = Guid.NewGuid();
        await Assert.That(route.Destination).IsEqualTo("orders");
        await Assert.That(route.SendOptions.Source).IsEqualTo("/requests");
        await Assert.That(route.GetOrderingKeySelector<Guid>()!(new OrderPlaced(orderId))).IsEqualTo(orderId);
        await Assert.That(replies.Source).IsEqualTo("replies");
        await Assert.That(replies.Options.Group).IsEqualTo("requester");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Send_defaults_apply_to_later_routes_and_route_overrides_take_precedence(bool replace)
    {
        var services = new ServiceCollection();
        services.AddRelayer(relayer => relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", broker =>
        {
            broker.Send<OrderPlaced>("before");
            broker.SendDefaults = new()
            {
                Source = "/defaults",
                HeaderNames = new("cloudEvents:")
            };
            broker.Send<OrderCancelled>("after", route =>
            {
                if (replace)
                {
                    route.SendOptions = new()
                    {
                        Source = "/override",
                        HeaderNames = new("custom:")
                    };
                }
            });
        }));
        await using var provider = services.BuildServiceProvider();
        var routes = provider.GetRequiredService<RelayerConfiguration>().Transports[0].Routes;
        var before = (RouteDefinition<OrderPlaced>)routes[0];
        var after = (RouteDefinition<OrderCancelled>)routes[1];
        await Assert.That(before.SendOptions.HeaderNames.Id).IsEqualTo("ce_id");
        await Assert.That(after.SendOptions.HeaderNames.Id).IsEqualTo(replace ? "custom:id" : "cloudEvents:id");
        await Assert.That(after.SendOptions.Source).IsEqualTo(replace ? "/override" : "/defaults");
    }

    [Test]
    public async Task Null_send_settings_are_rejected_without_losing_defaults_or_route_overrides()
    {
        var services = new ServiceCollection();
        string? defaultsParameter = null;
        string? overrideParameter = null;
        services.AddRelayer(relayer => relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", broker =>
        {
            broker.SendDefaults = new()
            {
                Source = "/defaults",
                HeaderNames = new("cloudEvents:")
            };
            defaultsParameter = RejectedParameter(() => broker.SendDefaults = null!);

            broker.Send<OrderPlaced>("orders");
            broker.Send<OrderCancelled>("cancellations", route =>
            {
                route.SendOptions = new()
                {
                    Source = "/override",
                    HeaderNames = new("custom:")
                };
                overrideParameter = RejectedParameter(() => route.SendOptions = null!);
            });
        }));

        await Assert.That(defaultsParameter).IsEqualTo("value");
        await Assert.That(overrideParameter).IsEqualTo("value");

        await using var provider = services.BuildServiceProvider();
        var routes = provider.GetRequiredService<RelayerConfiguration>().Transports[0].Routes;
        var orders = (RouteDefinition<OrderPlaced>)routes[0];
        var cancellations = (RouteDefinition<OrderCancelled>)routes[1];
        await Assert.That(orders.SendOptions.Source).IsEqualTo("/defaults");
        await Assert.That(orders.SendOptions.HeaderNames.Id).IsEqualTo("cloudEvents:id");
        await Assert.That(cancellations.SendOptions.Source).IsEqualTo("/override");
        await Assert.That(cancellations.SendOptions.HeaderNames.Id).IsEqualTo("custom:id");
    }

    [Test]
    public async Task Configuration_call_site_preserves_native_types_and_typed_keys()
    {
        var services = new ServiceCollection();
        var orderId = Guid.NewGuid();
        services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", broker =>
            {
                broker.Options.Configure(o => o.Server = "localhost");
                broker.Send<OrderPlaced>("orders", route => route.OrderingKey(m => m.OrderId));
                broker.Consume("orders", consumer =>
                {
                    consumer.Options.Group = "billing";
                    consumer.Handler<OrderHandler>().Concurrency(8).Batch(10, TimeSpan.FromMilliseconds(20));
                });
            });
        });
        await using var provider = services.BuildServiceProvider();
        await Start(provider);
        var configuration = provider.GetRequiredService<RelayerConfiguration>();
        var transport = configuration.Transports[0];
        var route = (RouteDefinition<OrderPlaced>)transport.Routes[0];
        var consumer = (ConsumerDefinition<ConsumerOptions>)transport.Consumers[0];
        await Assert.That(configuration.TopologyMode).IsEqualTo(TopologyMode.Validate);
        await Assert.That(route.Destination).IsEqualTo("orders");
        await Assert.That(route.GetOrderingKeySelector<Guid>()!(new OrderPlaced(orderId))).IsEqualTo(orderId);
        await Assert.That(consumer.Options.Group).IsEqualTo("billing");
        await Assert.That(consumer.Concurrency).IsEqualTo(8);
        await Assert.That(consumer.BatchSize).IsEqualTo(10);
        await Assert.That(consumer.BatchWait).IsEqualTo(TimeSpan.FromMilliseconds(20));
        await using var first = provider.CreateAsyncScope();
        await using var second = provider.CreateAsyncScope();
        await Assert.That(ReferenceEquals(first.ServiceProvider.GetRequiredService<OrderHandler>(),
            second.ServiceProvider.GetRequiredService<OrderHandler>())).IsFalse();
    }

    [Test]
    public async Task Named_options_bind_reload_and_remain_isolated()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Events:Server"] = "first",
            ["Commands:Server"] = "other"
        }).Build();
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", b =>
                b.Options.Bind(configuration.GetSection("Events")));
            relayer.AddTransport<BrokerOptions, ConsumerOptions>("commands", b =>
                b.Options.Bind(configuration.GetSection("Commands")));
        });
        await using var provider = services.BuildServiceProvider();
        await Start(provider);
        var monitor = provider.GetRequiredService<IOptionsMonitor<BrokerOptions>>();
        await Assert.That(monitor.Get("events").Server).IsEqualTo("first");
        await Assert.That(monitor.Get("commands").Server).IsEqualTo("other");
        configuration["Events:Server"] = "changed";
        configuration.Reload();
        await Assert.That(monitor.Get("events").Server).IsEqualTo("changed");
        await Assert.That(monitor.Get("commands").Server).IsEqualTo("other");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Host_start_revalidates_named_options_after_reload(bool concurrent)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?> { ["Events:Server"] = "" });
        builder.Services.Configure<HostOptions>(options => options.ServicesStartConcurrently = concurrent);
        builder.Services.AddRelayer(relayer => relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", broker =>
            broker.Options.Bind(builder.Configuration.GetSection("Events"))
                .Validate(options => options.Server.Length > 0, "Server is required.")));
        builder.Services.AddSingleton<TransportService>();
        builder.Services.AddHostedService(services => services.GetRequiredService<TransportService>());

        using var host = builder.Build();
        var transport = host.Services.GetRequiredService<TransportService>();
        await Assert.That(() => host.StartAsync()).Throws<OptionsValidationException>()
            .WithMessageContaining("Transport 'events': Server is required.");
        await Assert.That(transport.Started).IsFalse();

        builder.Configuration["Events:Server"] = "localhost";
        ((IConfigurationRoot)builder.Configuration).Reload();
        var monitor = host.Services.GetRequiredService<IOptionsMonitor<BrokerOptions>>();
        await Assert.That(monitor.Get("events").Server).IsEqualTo("localhost");

        await host.StartAsync();
        await Assert.That(transport.Started).IsTrue();
        await host.StopAsync();
    }

    [Test]
    public async Task Startup_reports_all_declaration_and_options_errors_together()
    {
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            relayer.TopologyMode = (TopologyMode)123;
            relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", b =>
            {
                b.Options.Validate(_ => false, "server required");
                b.Send<OrderPlaced>("");
                b.Consume("", c => c.Concurrency(0).Batch(0, TimeSpan.FromMilliseconds(-1)));
            });
            relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", b =>
            {
                b.Send<OrderPlaced>("other");
                b.Send<OrderPlaced>("other");
            });
            relayer.AddTransport<OtherBrokerOptions, ConsumerOptions>("commands", b =>
                b.Options.Validate(_ => false, "credentials required"));
        });
        await using var provider = services.BuildServiceProvider();
        OptionsValidationException? failure = null;

        try
        {
            await Start(provider);
        }
        catch (OptionsValidationException error)
        {
            failure = error;
        }

        await Assert.That(failure).IsNotNull();
        var errors = failure!.Message;

        foreach (var expected in new[] { "TopologyMode", "server required", "credentials required", "destination",
                     "stable message identity", "source", "handler", "concurrency", "batch size", "batch wait", "more than once", "only one route" })
        {
            await Assert.That(errors).Contains(expected);
        }
    }

    [Test]
    [Arguments("source", "source must not be blank")]
    [Arguments("destination", "destination must not be blank")]
    [Arguments("duplicate", "Transport 'local' is declared more than once")]
    [Arguments("binding", "Transport 'local': 'ErrorOnUnknownConfiguration' was set")]
    public async Task In_memory_adapter_construction_preserves_declaration_errors(string invalidDeclaration, string expected)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration["Local:Endpoints:orders:Capacity"] = "wrong";
        builder.Services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.InMemory("local", transport =>
            {
                transport.Send<OrderPlaced>(invalidDeclaration == "destination" ? " " : "orders");
                transport.Consume(invalidDeclaration == "source" ? " " : "orders",
                    consumer => consumer.Concurrency(0).Handler<OrderHandler>());

                if (invalidDeclaration == "binding")
                {
                    // Use the runtime binder because generated binding does not support TimeProvider.
                    Action<IConfiguration, object, Action<BinderOptions>> bind = ConfigurationBinder.Bind;
                    transport.Options.Configure(options => bind(builder.Configuration.GetSection("Local"), options,
                        binder => binder.ErrorOnUnknownConfiguration = true));
                }
            });

            if (invalidDeclaration == "duplicate")
            {
                relayer.InMemory("local", _ =>
                {
                });
            }
        });
        using var host = builder.Build();
        var failure = await Assert.That(() => host.StartAsync()).Throws<OptionsValidationException>();
        await Assert.That(failure!.Message).Contains(expected);
        await Assert.That(failure.Message).Contains("concurrency must be at least 1");
    }

    [Test]
    public async Task Validation_runs_before_transport_hosted_services()
    {
        var services = new ServiceCollection();
        services.AddRelayer(relayer => relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", b =>
        {
            services.AddSingleton<IHostedService, TransportService>();
            b.Consume("orders", _ =>
            {
            });
        }));
        await using var provider = services.BuildServiceProvider();
        await Assert.That(provider.GetServices<IHostedService>().First()).IsTypeOf<TopologyStartupService>();
        await Assert.That(async () => await Start(provider)).Throws<OptionsValidationException>();
        await Assert.That(provider.GetServices<IHostedService>().OfType<TransportService>().Single().Started).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Null_ordering_key_selector_preserves_the_configured_key(bool useGuid)
    {
        var services = new ServiceCollection();
        string? parameter = null;
        services.AddRelayer(relayer => relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", broker =>
        {
            broker.Send<OrderPlaced>("orders", route =>
            {
                if (useGuid)
                {
                    route.OrderingKey(static message => message.OrderId);
                    parameter = RejectedParameter(() => route.OrderingKey<Guid>(null!));
                }
                else
                {
                    route.OrderingKey(static message => message.OrderId.ToString("N"));
                    parameter = RejectedParameter(() => route.OrderingKey(null!));
                }
            });
        }));

        await Assert.That(parameter).IsEqualTo("selector");
        await using var provider = services.BuildServiceProvider();
        var built = (RouteDefinition<OrderPlaced>)provider.GetRequiredService<RelayerConfiguration>().Transports[0].Routes[0];
        var order = new OrderPlaced(Guid.NewGuid());

        if (useGuid)
        {
            await Assert.That(built.GetOrderingKeySelector<Guid>()!(order)).IsEqualTo(order.OrderId);
        }
        else
        {
            await Assert.That(built.GetOrderingKeySelector<string>()!(order)).IsEqualTo(order.OrderId.ToString("N"));
        }
    }

    private static string? RejectedParameter(Action configure)
    {
        try
        {
            configure();
            return null;
        }
        catch (ArgumentNullException error)
        {
            return error.ParamName;
        }
    }

    [Test]
    public async Task String_key_and_unconfigured_key_remain_distinct()
    {
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            relayer.AddMessageTypesFromThisAssembly();
            relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", b =>
            {
                b.Send<OrderPlaced>("placed", r => r.OrderingKey(_ => "customer"));
                b.Send<OrderCancelled>("cancelled");
            });
        });
        await using var provider = services.BuildServiceProvider();
        await Start(provider);
        var routes = provider.GetRequiredService<RelayerConfiguration>().Transports[0].Routes;
        var placed = (RouteDefinition<OrderPlaced>)routes[0];
        var cancelled = (RouteDefinition<OrderCancelled>)routes[1];
        await Assert.That(placed.GetOrderingKeySelector<string>()!(new OrderPlaced(Guid.Empty))).IsEqualTo("customer");
        await Assert.That(cancelled.HasOrderingKey).IsFalse();
        await Assert.That(cancelled.GetOrderingKeySelector<Guid>()).IsNull();
        await Assert.That(() => placed.GetOrderingKeySelector<Guid>()).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Consumer_rejects_null_arguments_and_accepts_valid_configuration()
    {
        var services = new ServiceCollection();
        var failures = FailureOptions.None;
        var classifier = new DefaultFailureClassifier();
        string? pipelineParameter = null;
        string? failureParameter = null;
        string? classifierParameter = null;
        services.AddRelayer(relayer => relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", transport =>
            transport.Consume("orders", consumer =>
            {
                pipelineParameter = RejectedParameter(() => consumer.ConfigurePipeline(null!));
                consumer.ConfigurePipeline(_ =>
                {
                });
                failureParameter = RejectedParameter(() => consumer.Failures(null!));
                consumer.Failures(failures);
                classifierParameter = RejectedParameter(() => consumer.Classify(null!));
                consumer.Classify(classifier);
            })));

        await Assert.That(pipelineParameter).IsEqualTo("configure");
        await Assert.That(failureParameter).IsEqualTo("options");
        await Assert.That(classifierParameter).IsEqualTo("classifier");

        await using var provider = services.BuildServiceProvider();
        var registered = provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0];
        await Assert.That(registered.PipelineConfiguration.Count).IsEqualTo(1);
        await Assert.That(registered.Failure).IsSameReferenceAs(failures);
        await Assert.That(registered.FailureClassifier).IsSameReferenceAs(classifier);
    }

    [Test]
    public async Task Captured_builders_cannot_add_declarations_after_registration()
    {
        IRelayerBuilder? root = null;
        TransportBuilder<BrokerOptions, ConsumerOptions>? transport = null;
        ConsumerBuilder<ConsumerOptions>? consumer = null;
        RouteBuilder<OrderPlaced>? route = null;
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            root = relayer;
            relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", b =>
            {
                transport = b;
                b.Send<OrderPlaced>("orders", r =>
                {
                    route = r;
                    r.SendOptions = new()
                    {
                        Source = "/original"
                    };
                });
                b.Consume("orders", c => consumer = c);
            });
        });
        await Assert.That(() => root!.AddTransport<BrokerOptions, ConsumerOptions>("late", _ =>
            {
            }))
            .Throws<InvalidOperationException>();
        await Assert.That(() => transport!.Send<OrderCancelled>("late")).Throws<InvalidOperationException>();
        await Assert.That(() => transport!.SendDefaults = new()).Throws<InvalidOperationException>();
        await Assert.That(() => consumer!.Concurrency(10)).Throws<InvalidOperationException>();
        var serviceCount = root!.Services.Count;
        await Assert.That(() => consumer!.Handler<OrderHandler>()).Throws<InvalidOperationException>();
        await Assert.That(root.Services.Count).IsEqualTo(serviceCount);
        await Assert.That(() => root!.TopologyMode = TopologyMode.None).Throws<InvalidOperationException>();
        await Assert.That(() => route!.OrderingKey(_ => "late")).Throws<InvalidOperationException>();
        await Assert.That(() => route!.SendOptions = new() { Source = "/late" }).Throws<InvalidOperationException>();
        await Assert.That(route!.SendOptions.Source).IsEqualTo("/original");

        await using var provider = services.BuildServiceProvider();
        var registered = provider.GetRequiredService<RelayerConfiguration>().Transports[0].Routes[0];
        await Assert.That(registered.SendOptions.Source).IsEqualTo("/original");
    }

    [Test]
    public async Task Captured_transport_builder_rejects_late_topology_routes_requests_and_serializers()
    {
        TransportBuilder<BrokerOptions, ConsumerOptions> transport = null!;
        new ServiceCollection().AddRelayer(relayer =>
            relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", builder => transport = builder));

        await AssertFrozen(() => transport.TopologyMode = TopologyMode.None);
        await AssertFrozen(() => transport.Send<OrderPlaced>(["late", "later"], static _ => "late"));
        await AssertFrozen(() => transport.Request<OrderPlaced, OrderCancelled>("late", "replies"));
        await AssertFrozen(() => transport.UseSerializer(static _ => throw new NotSupportedException()));
        await AssertFrozen(() => transport.UseSerializerFromServices(static _ => throw new NotSupportedException()));

        static async Task AssertFrozen(Action change)
        {
            await Assert.That(change).Throws<InvalidOperationException>().WithMessage("The transport declaration is frozen.");
        }
    }

    [Test]
    public async Task Invalid_bound_values_are_reported_with_other_transports_errors()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Count"] = "invalid"
        }).Build();
        var services = new ServiceCollection();
        services.AddRelayer(relayer =>
        {
            relayer.AddTransport<NumericOptions, ConsumerOptions>("numeric", b => b.Options.Bind(configuration));
            relayer.AddTransport<BrokerOptions, ConsumerOptions>("other", b =>
                b.Options.Validate(_ => false, "other failure"));
        });
        await using var provider = services.BuildServiceProvider();
        OptionsValidationException? failure = null;

        try
        {
            await Start(provider);
        }
        catch (OptionsValidationException error)
        {
            failure = error;
        }

        await Assert.That(failure).IsNotNull();
        await Assert.That(failure!.Message).Contains("numeric");
        await Assert.That(failure.Message).Contains("other failure");
    }

    [Test]
    public async Task Existing_handler_registration_is_preserved_and_defaults_are_safe()
    {
        var handler = new OrderHandler();
        var services = new ServiceCollection();
        services.AddSingleton(handler);
        services.AddRelayer(relayer => relayer.AddTransport<BrokerOptions, ConsumerOptions>("events", b =>
            b.Consume("orders", c => c.Handler<OrderHandler>().Handler<OrderHandler>())));
        await using var provider = services.BuildServiceProvider();
        await Start(provider);
        var consumer = provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0];
        await Assert.That(consumer.Handlers.Count).IsEqualTo(1);
        await Assert.That(consumer.Concurrency).IsEqualTo(1);
        await Assert.That(consumer.BatchSize).IsEqualTo(1);
        await Assert.That(ReferenceEquals(handler, provider.GetRequiredService<OrderHandler>())).IsTrue();
    }

    private static async Task Start(IServiceProvider provider)
    {
        foreach (var service in provider.GetServices<IHostedService>().OfType<IHostedLifecycleService>())
        {
            await service.StartingAsync(CancellationToken.None);
        }

        foreach (var service in provider.GetServices<IHostedService>())
        {
            await service.StartAsync(CancellationToken.None);
        }
    }

    public sealed class BrokerOptions
    {
        public string Server
        {
            get; set;
        } = "";
    }

    public sealed class OtherBrokerOptions
    {
    }

    public sealed class NumericOptions
    {
        public int Count
        {
            get; set;
        }
    }

    public sealed class ConsumerOptions
    {
        public string Group
        {
            get; set;
        } = "";
    }

    public sealed class OrderHandler : IHandler<OrderPlaced>
    {
        public ValueTask HandleAsync(OrderPlaced message, MessageContext context, CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }

    private sealed class TransportService : IHostedService
    {
        public bool Started
        {
            get; private set;
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            Started = true;
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }
    }
}
