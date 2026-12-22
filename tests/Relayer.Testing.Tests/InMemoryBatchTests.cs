using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Relayer.InMemory;
using Relayer.Pipeline;
using Relayer.Tests;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Testing.Tests;

public class InMemoryBatchTests
{
    private static readonly TimeSpan s_limit = TimeSpan.FromSeconds(10);

    [Test]
    public async Task Queue_zero_wait_batches_the_ready_messages_and_reports_each_one()
    {
        await using var app = App.Create(consumer => consumer.Batch(3, TimeSpan.Zero));
        await app.Send(1, 2, 3, 4, 5);
        await app.Start();
        await app.Idle();

        await Assert.That(app.Batches).IsEquivalentTo(["1,2,3", "4,5"], CollectionOrdering.Matching);
        await Assert.That(app.Harness.GetConsumed<BatchOrder>().Select(order => order.Id)).IsEquivalentTo([1, 2, 3, 4, 5]);
        await Assert.That((await app.Harness.WaitForConsumedAsync<BatchOrder>(order => order.Id == 5).WaitAsync(s_limit)).Id).IsEqualTo(5);
    }

    [Test]
    public async Task Zero_wait_handles_a_message_that_arrives_after_the_consumer_went_idle()
    {
        await using var app = App.Create(consumer => consumer.Batch(3, TimeSpan.Zero));
        await app.Start();

        for (var id = 1; id <= 3; id++)
        {
            await app.Send(id);
            await app.Idle();
        }

        await Assert.That(app.Batches).IsEquivalentTo(["1", "2", "3"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Positive_wait_holds_a_partial_batch_until_its_deadline_and_releases_a_full_one_at_once()
    {
        var clock = new InMemoryTestClock();
        await using var app = App.Create(consumer => consumer.Batch(3, TimeSpan.FromSeconds(5)), clock: clock);
        await app.Send(1, 2, 3);
        await app.Start();
        await app.Idle();
        await Assert.That(app.Batches).IsEquivalentTo(["1,2,3"], CollectionOrdering.Matching);

        await app.Send(4);
        var idle = app.Harness.WaitForIdleAsync();
        await clock.NextTimer();
        clock.Advance(TimeSpan.FromSeconds(4));
        await app.Send(5);
        await clock.NextTimer();
        await Assert.That(idle.IsCompleted).IsFalse();

        // The deadline started with message 4; message 5 did not extend it.
        clock.Advance(TimeSpan.FromSeconds(1));
        await app.Idle();
        await Assert.That(app.Batches.Last()).IsEqualTo("4,5");

        await app.Send(6, 7, 8);
        await app.Idle();
        await Assert.That(app.Batches.Last()).IsEqualTo("6,7,8");
    }

    [Test]
    public async Task Partial_batch_waits_reuse_one_timer_and_an_early_timer_does_not_end_the_batch()
    {
        var clock = new InMemoryTestClock();
        await using var app = App.Create(consumer => consumer.Batch(3, TimeSpan.FromSeconds(5)), clock: clock);
        await app.Start();

        for (var round = 0; round < 3; round++)
        {
            await app.Send(1);
            await clock.NextTimer();
            clock.FireTimersEarly();
            await clock.NextTimer();
            await app.Send(2);
            await clock.NextTimer();
            await app.Send(3);
            await app.Idle();
        }

        await Assert.That(app.Batches).IsEquivalentTo(["1,2,3", "1,2,3", "1,2,3"], CollectionOrdering.Matching);
        // The endpoint's scheduler owns the other timer.
        await Assert.That(clock.TimersCreated).IsLessThanOrEqualTo(2);
    }

    [Test]
    public async Task Stopping_keeps_a_partial_batch_for_the_next_start()
    {
        var clock = new InMemoryTestClock();
        await using var app = App.Create(consumer => consumer.Batch(3, TimeSpan.FromSeconds(5)), clock: clock);
        await app.Send(1, 2);
        await app.Start();
        await clock.NextTimer();
        await app.Stop();
        await Assert.That(app.Batches).IsEmpty();

        await app.Start();
        await app.Send(3);
        await app.Idle();
        await Assert.That(app.Batches).IsEquivalentTo(["1,2,3"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Log_groups_receive_batches_with_key_order_and_commit_each_partition()
    {
        await using var app = App.Create(consumer =>
        {
            consumer.Options.Group = "one";
            consumer.Concurrency(2).Batch(4, TimeSpan.Zero);
        }, log: true, partitions: 2, secondGroup: true);
        await app.Send([.. Enumerable.Range(1, 40)]);
        await app.Start();
        await app.Idle();

        var consumed = app.Harness.GetConsumed<BatchOrder>();
        await Assert.That(consumed.Count).IsEqualTo(80);
        var batches = app.Orders.ToArray();
        await Assert.That(batches.All(batch => batch.Orders.Length <= 4)).IsTrue();
        await Assert.That(batches.Any(batch => batch.Orders.Length > 1)).IsTrue();

        foreach (var key in consumed.GroupBy(order => order.Key))
        {
            foreach (var group in batches.GroupBy(batch => batch.Group))
            {
                var ids = group.SelectMany(batch => batch.Orders).Where(order => order.Key == key.Key).Select(order => order.Id).ToArray();
                await Assert.That(ids).IsEquivalentTo(ids.Order().ToArray(), CollectionOrdering.Matching);
                await Assert.That(ids.Length).IsEqualTo(key.Count() / 2);
            }
        }

        foreach (var group in new[] { "one", "two" })
        {
            var committed = app.Transport.GetCommittedPosition("orders", group, 0) + app.Transport.GetCommittedPosition("orders", group, 1);
            await Assert.That(committed).IsEqualTo(38);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failed_item_retries_alone_and_dead_letters_without_failing_the_batch(bool log)
    {
        await using var app = App.Create(consumer =>
        {
            consumer.Options.Group = log ? "one" : null;
            // A log copies messages to its groups while the receiver runs, so fill the batch by count.
            consumer.Batch(3, TimeSpan.FromMinutes(1)).Failures(new FailureOptions { RetryDelays = [TimeSpan.Zero] });
        }, log, handle: static (batch, _) => FailWhere(batch, static item => item.Message.Id == 2));
        // Resolve first: the listener callback also runs while other tests build their providers.
        var meter = app.Meter;
        using var metrics = new MeterListener();
        var totals = new ConcurrentDictionary<string, long>();
        metrics.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Name is "relayer.dead_lettered" or "relayer.retries" or "messaging.client.consumed.messages" or "messaging.process.duration"
                && instrument.Meter == meter)
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        metrics.SetMeasurementEventCallback<long>((instrument, value, _, _) => totals.AddOrUpdate(instrument.Name, value, (_, total) => total + value));
        metrics.SetMeasurementEventCallback<double>((instrument, _, _, _) => totals.AddOrUpdate(instrument.Name, 1, static (_, total) => total + 1));
        metrics.Start();
        await app.Send(1, 2, 3);
        await app.Start();
        await app.Idle();

        await Assert.That(app.Batches).IsEquivalentTo(["1,2,3", "2"], CollectionOrdering.Matching);
        await Assert.That(app.Harness.Consumed.Count).IsEqualTo(3);
        await Assert.That(app.Harness.Failed.Select(failure => app.Harness.Read<BatchOrder>(failure.Message).Id)).IsEquivalentTo([2, 2]);
        await Assert.That(app.Harness.Read<BatchOrder>(app.Harness.DeadLettered.Single().Message).Id).IsEqualTo(2);
        await Assert.That((await app.Harness.WaitForConsumedAsync<BatchOrder>(order => order.Id == 3).WaitAsync(s_limit)).Id).IsEqualTo(3);
        await Assert.That(app.Harness.WaitForConsumedAsync<BatchOrder>(order => order.Id == 2).IsCompleted).IsFalse();
        await Assert.That(totals["relayer.dead_lettered"]).IsEqualTo(1);
        await Assert.That(totals["messaging.client.consumed.messages"]).IsEqualTo(3);
        await Assert.That(totals["relayer.retries"]).IsEqualTo(1);
        await Assert.That(totals["messaging.process.duration"]).IsEqualTo(1);

        if (log)
        {
            await Assert.That(app.Transport.GetCommittedPosition("orders", "one", 0)).IsEqualTo(2);
        }
    }

    [Test]
    public async Task Log_redelivery_holds_the_partition_and_its_position_until_the_delay_ends()
    {
        var clock = new InMemoryTestClock();
        await using var app = App.Create(consumer =>
        {
            consumer.Options.Group = "one";
            consumer.Batch(3, TimeSpan.FromSeconds(5)).Failures(new FailureOptions { RetryDelays = [], RedeliveryDelays = [TimeSpan.FromSeconds(30)], Jitter = 0 });
        }, log: true, clock: clock, handle: (batch, _) =>
        {
            clock.ForgetTimers();
            return FailWhere(batch, static item => item.Message.Id == 2 && item.Context.Attempt == 1);
        });
        await app.Send(1, 2, 3);
        await app.Start();
        await app.Harness.WaitForConsumedAsync<BatchOrder>(order => order.Id == 3).WaitAsync(s_limit);
        await app.Send(4, 5);
        await clock.NextTimer();
        // Message 3 completed, but message 2 is outstanding.
        await Assert.That(app.Transport.GetCommittedPosition("orders", "one", 0)).IsEqualTo(0);
        await Assert.That(app.Batches).IsEquivalentTo(["1,2,3"], CollectionOrdering.Matching);

        clock.Advance(TimeSpan.FromSeconds(30));
        await app.Idle();
        await Assert.That(app.Batches).IsEquivalentTo(["1,2,3", "2,4,5"], CollectionOrdering.Matching);
        await Assert.That(app.Transport.GetCommittedPosition("orders", "one", 0)).IsEqualTo(4);
        await Assert.That(app.Harness.DeadLettered).IsEmpty();
    }

    [Test]
    public async Task Redelivered_last_message_does_not_move_the_committed_position_back()
    {
        var clock = new InMemoryTestClock();
        await using var app = App.Create(consumer =>
        {
            consumer.Options.Group = "one";
            consumer.Batch(3, TimeSpan.FromSeconds(5)).Failures(new FailureOptions { RetryDelays = [], RedeliveryDelays = [TimeSpan.Zero], Jitter = 0 });
        }, log: true, clock: clock, handle: (batch, _) =>
        {
            clock.ForgetTimers();
            return FailWhere(batch, static item => item.Message.Id == 1 && item.Context.Attempt == 1);
        });
        await app.Send(1, 2, 3);
        await app.Start();
        await app.Harness.WaitForConsumedAsync<BatchOrder>(order => order.Id == 3).WaitAsync(s_limit);
        await clock.NextTimer();
        clock.Advance(TimeSpan.FromSeconds(5));
        await app.Idle();

        await Assert.That(app.Batches).IsEquivalentTo(["1,2,3", "1"], CollectionOrdering.Matching);
        await Assert.That(app.Transport.GetCommittedPosition("orders", "one", 0)).IsEqualTo(2);
    }

    [Test]
    public async Task Queue_redelivery_returns_the_item_to_the_queue_with_its_attempt()
    {
        var clock = new InMemoryTestClock();
        await using var app = App.Create(
            consumer => consumer.Batch(3, TimeSpan.Zero).Failures(new FailureOptions { RetryDelays = [], RedeliveryDelays = [TimeSpan.FromSeconds(30)], Jitter = 0 }),
            clock: clock, handle: static (batch, _) => FailWhere(batch, static item => item.Message.Id == 1 && item.Context.Attempt == 1));
        await app.Send(1, 2);
        await app.Start();
        await app.Harness.WaitForConsumedAsync<BatchOrder>(order => order.Id == 2).WaitAsync(s_limit);
        await app.Send(3);
        await app.Harness.WaitForConsumedAsync<BatchOrder>(order => order.Id == 3).WaitAsync(s_limit);
        await clock.NextTimer();
        clock.Advance(TimeSpan.FromSeconds(30));
        await app.Idle();

        await Assert.That(app.Batches).IsEquivalentTo(["1,2", "3", "1"], CollectionOrdering.Matching);
        await Assert.That(app.Harness.Consumed[^1].Attempt).IsEqualTo(2);
    }

    [Test]
    public async Task Busy_receiver_leaves_later_messages_to_the_others()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var app = App.Create(consumer => consumer.Concurrency(2).Batch(2, TimeSpan.Zero), handle: async (batch, token) =>
        {
            if (batch.Items[0].Message.Id == 1)
            {
                await release.Task.WaitAsync(s_limit, token);
            }
            else
            {
                release.TrySetResult();
            }

            return BatchResult.Success;
        });
        await app.Start();
        await app.Send(1);
        await app.NextBatch();
        await app.Send(2);
        await app.Idle();
        await Assert.That(app.Harness.Failed).IsEmpty();
    }

    [Test]
    public async Task Failure_after_native_settlement_keeps_settled_items_and_restarts_the_others()
    {
        var fail = true;
        await using var app = App.Create(consumer => consumer.Batch(3, TimeSpan.Zero), handle: (batch, _) =>
        {
            if (fail)
            {
                fail = false;
                var native = batch.Items[1].Context.Features.GetRequired<NativeMessage<InMemoryDelivery>>();
                native.Message.Complete();
                native.Disposition = Disposition.SettledByHandler;
                throw new InvalidOperationException("after native settlement");
            }

            return new(BatchResult.Success);
        });
        await app.Send(1, 2, 3);
        await app.Start();
        await Assert.That(async () => await app.Transport.Completion.WaitAsync(s_limit)).Throws<InvalidOperationException>()
            .WithMessageContaining("after native settlement");
        await app.Transport.StartAsync(default);
        await app.Idle();

        await Assert.That(app.Batches).IsEquivalentTo(["1,2,3", "1,3"], CollectionOrdering.Matching);
        await Assert.That(app.Harness.Consumed[^1].Attempt).IsEqualTo(2);
    }

    [Test]
    public async Task Disposal_releases_a_partial_batch()
    {
        var clock = new InMemoryTestClock();
        await using var app = App.Create(consumer => consumer.Batch(3, TimeSpan.FromSeconds(5)), clock: clock);
        await app.Send(1, 2);
        await app.Start();
        await clock.NextTimer();
        await app.Stop();
        await app.Transport.DisposeAsync();
        await app.Idle();
        await Assert.That(app.Batches).IsEmpty();
    }

    [Test]
    [Arguments("missing-batch", "is a batch handler. Add Batch(maxSize, maxWait)")]
    [Arguments("single-handler", "Batch requires exactly one IBatchHandler<TMessage>")]
    [Arguments("capacity", "Raise InMemoryEndpointOptions.Capacity or lower the batch size")]
    [Arguments("middleware", "or use IHandler<TMessage>")]
    public async Task Unsupported_combinations_fail_at_startup_with_the_fix(string combination, string expected)
    {
        await using var app = App.Create(consumer =>
        {
            switch (combination)
            {
                case "single-handler":
                    consumer.Batch(2, TimeSpan.Zero).Handler<SingleOrderHandler>();
                    break;
                case "capacity":
                    consumer.Batch(257, TimeSpan.Zero);
                    break;
                case "middleware":
                    consumer.Batch(2, TimeSpan.Zero).ConfigurePipeline(pipeline => pipeline.Use(new PassThrough()));
                    break;
            }
        });
        await Assert.That(app.Start).Throws<InvalidOperationException>().WithMessageContaining(expected);
    }

    private static ValueTask<BatchResult> FailWhere(Batch<BatchOrder> batch, Func<BatchItem<BatchOrder>, bool> predicate)
    {
        foreach (var item in batch)
        {
            if (predicate(item))
            {
                item.Fail(new InvalidOperationException("rejected"));
            }
        }

        return new(BatchResult.Success);
    }

    private sealed class PassThrough : IConsumeMiddleware
    {
        public ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
        {
            return next(context);
        }
    }

    private sealed class App(ServiceProvider provider, BatchOrderControl control) : IAsyncDisposable
    {
        private bool _started;

        internal RelayerHarness Harness => provider.GetRequiredService<RelayerHarness>();

        internal InMemoryTransport Transport => (InMemoryTransport)ITransportWrapper.Unwrap(provider.GetServices<ITransport>().Single());

        internal ConcurrentQueue<(string Group, BatchOrder[] Orders)> Orders => control.Orders;

        internal string[] Batches => [.. control.Orders.Select(batch => string.Join(',', batch.Orders.Select(order => order.Id)))];

        internal Meter Meter => provider.GetRequiredService<RelayerInstrumentation>().DeadLettered.Meter;

        internal async Task Start()
        {
            _started = true;

            foreach (var service in provider.GetServices<IHostedService>())
            {
                await service.StartAsync(default);
            }
        }

        internal async Task Stop()
        {
            _started = false;

            foreach (var service in provider.GetServices<IHostedService>().Reverse())
            {
                await service.StopAsync(default);
            }
        }

        internal async Task Send(params int[] ids)
        {
            using var scope = provider.CreateScope();
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();

            foreach (var id in ids)
            {
                await sender.SendAsync(new BatchOrder(id, "key-" + id % 5));
            }
        }

        internal Task Idle()
        {
            return Harness.WaitForIdleAsync().WaitAsync(s_limit);
        }

        internal async Task NextBatch()
        {
            await control.Started.Reader.ReadAsync().AsTask().WaitAsync(s_limit);
        }

        public async ValueTask DisposeAsync()
        {
            if (_started)
            {
                await Stop();
            }

            await provider.DisposeAsync();
        }

        internal static App Create(Action<ConsumerBuilder<InMemoryConsumerOptions>> configure, bool log = false, int partitions = 1,
            bool secondGroup = false, TimeProvider? clock = null,
            Func<Batch<BatchOrder>, CancellationToken, ValueTask<BatchResult>>? handle = null)
        {
            var control = new BatchOrderControl(handle ?? ((_, _) => new(BatchResult.Success)));
            var services = new ServiceCollection();
            services.AddSingleton(control);
            services.AddRelayer(builder =>
            {
                builder.AddMessageTypesFromThisAssembly();
                builder.InMemory("local", transport =>
                {
                    transport.Send<BatchOrder>("orders", route =>
                    {
                        if (log)
                        {
                            route.OrderingKey(order => order.Key);
                        }
                    });
                    transport.Options.Configure(options =>
                    {
                        if (clock is not null)
                        {
                            options.UseTimeProvider(clock);
                        }

                        options.Endpoints["orders"] = new()
                        {
                            Partitions = partitions,
                            Capabilities = new()
                            {
                                ConsumptionModel = log ? ConsumptionModel.Log : ConsumptionModel.Queue,
                                OrderedByKey = log,
                                DeadLetter = true,
                                MaxRedeliveryDelay = TimeSpan.MaxValue,
                            },
                        };
                    });
                    transport.Consume("orders", consumer =>
                    {
                        consumer.Handler<BatchOrderHandler>();
                        configure(consumer);
                    });

                    if (secondGroup)
                    {
                        transport.Consume("orders", consumer =>
                        {
                            consumer.Handler<SecondBatchOrderHandler>();
                            configure(consumer);
                            consumer.Options.Group = "two";
                        });
                    }
                });
            });
            services.AddRelayerHarness();
            return new(services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true }), control);
        }
    }
}

[Message("batch.order")]
public sealed record BatchOrder(int Id, string Key);

public sealed class BatchOrderControl(Func<Batch<BatchOrder>, CancellationToken, ValueTask<BatchResult>> handle)
{
    internal ConcurrentQueue<(string Group, BatchOrder[] Orders)> Orders
    {
        get;
    } = new();

    internal Channel<bool> Started
    {
        get;
    } = Channel.CreateUnbounded<bool>();

    internal ValueTask<BatchResult> HandleAsync(string group, Batch<BatchOrder> batch, CancellationToken cancellationToken)
    {
        Orders.Enqueue((group, [.. batch.Items.Select(item => item.Message)]));
        Started.Writer.TryWrite(true);
        return handle(batch, cancellationToken);
    }
}

public sealed class BatchOrderHandler(BatchOrderControl control) : IBatchHandler<BatchOrder>
{
    public ValueTask<BatchResult> HandleAsync(Batch<BatchOrder> batch, CancellationToken cancellationToken)
    {
        return control.HandleAsync("one", batch, cancellationToken);
    }
}

public sealed class SecondBatchOrderHandler(BatchOrderControl control) : IBatchHandler<BatchOrder>
{
    public ValueTask<BatchResult> HandleAsync(Batch<BatchOrder> batch, CancellationToken cancellationToken)
    {
        return control.HandleAsync("two", batch, cancellationToken);
    }
}

public sealed class SingleOrderHandler : IHandler<BatchOrder>
{
    public ValueTask HandleAsync(BatchOrder message, MessageContext context, CancellationToken cancellationToken)
    {
        return default;
    }
}
