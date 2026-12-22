using System.Buffers;
using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Relayer.InMemory;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.TestFixtures;

// Providers own native transactions, their outbox registration and deterministic contention observation.
public abstract class BatchInboxContractTests
{
    private const byte Unreadable = 255;

    protected abstract Task<BatchInboxFixture> CreateFixtureAsync();

    /// <summary>A fixture whose database does not exist, for tests that must not connect.</summary>
    protected abstract BatchInboxFixture CreateUnusedFixture();

    public abstract class BatchInboxFixture : IAsyncDisposable
    {
        public abstract void AddOutbox(IServiceCollection services);

        public abstract ConsumePipelineBuilder AddBoundary(ConsumePipelineBuilder builder, bool inbox = true);

        /// <summary>Whether registering the outbox turns the inbox on without the consumer's option.</summary>
        public virtual bool OutboxEnablesInbox => false;

        public abstract DbTransaction CurrentTransaction(IServiceProvider services);

        public abstract Task SaveOrdersAsync(DbTransaction transaction, Guid[] ids);

        /// <summary>Makes the database end the handler's transaction with an error that the handler catches.</summary>
        public abstract Task EndTransactionAsync(DbTransaction transaction);

        /// <summary>Whether a commit fails after the database ended the transaction, even without outgoing messages.</summary>
        public virtual bool DetectsEndedTransactionWithoutSends => true;

        public abstract string StockTable
        {
            get;
        }

        public abstract Task RejectOutboxRowsAsync(bool reject);

        public abstract Task ExecuteAsync(string sql);

        /// <summary>Counts committed rows without waiting for open transactions.</summary>
        public abstract Task<(long Orders, long Inbox, long Outbox)> ReadStateAsync();

        /// <summary>Records an ID in a transaction that stays open until the result is disposed.</summary>
        public abstract Task<IAsyncDisposable> HoldRecordAsync(Guid id);

        /// <summary>Waits until <paramref name="waiters"/> inbox inserts wait for a lock.</summary>
        public abstract Task WaitForContentionAsync(CancellationToken cancellationToken, int waiters = 1);

        public abstract ValueTask DisposeAsync();
    }

    internal static async Task RunFailingAsync(DbTransaction transaction, string sql)
    {
        await Assert.That(async () => await RunAsync(transaction, sql)).Throws<DbException>();
    }

    internal static async Task RunAsync(DbTransaction transaction, string sql)
    {
        await using var command = transaction.Connection!.CreateCommand();
        command.CommandText = sql;
        command.Transaction = transaction;
        await command.ExecuteNonQueryAsync();
    }

    [Test]
    public async Task Batch_commits_business_changes_records_and_outgoing_messages_together()
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database);
        var ids = Ids(3);
        (long, long, long)? during = null;
        consumer.Control.AfterSave = async (_, _) => during = await database.ReadStateAsync();
        await consumer.DeliverAsync(ids);
        await Assert.That(during).IsEqualTo((0L, 0L, 0L));
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((3L, 3L, 3L));
        await Assert.That(consumer.Errors).IsEmpty();
        await Assert.That(consumer.Control.Batches.Single()).IsEquivalentTo(ids);
    }

    [Test]
    public async Task Duplicates_complete_without_the_handler_and_the_rest_keep_their_order()
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database);
        var ids = Ids(5);
        long duplicates = 0;
        var instrumentation = consumer.Services.GetRequiredService<RelayerInstrumentation>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meter) =>
        {
            if (ReferenceEquals(instrument, instrumentation.Duplicates))
            {
                meter.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref duplicates, value));
        listener.Start();
        await consumer.DeliverAsync([ids[0], ids[2]]);
        // Two were handled earlier and two appear twice here. The IDs are not in key order.
        await consumer.DeliverAsync([ids[4], ids[0], ids[1], ids[4], ids[2], ids[3], ids[1]]);
        await Assert.That(consumer.Control.Batches.Count).IsEqualTo(2);
        await Assert.That(consumer.Control.Batches.Last().SequenceEqual([ids[4], ids[1], ids[3]])).IsTrue();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((5L, 5L, 5L));
        await Assert.That(consumer.Settled.Count).IsEqualTo(9);
        await Assert.That(consumer.Settled.All(static item => item.Kind == DispositionKind.Complete)).IsTrue();
        await Assert.That(duplicates).IsEqualTo(4);

        await consumer.DeliverAsync(ids);
        await Assert.That(consumer.Control.Batches.Count).IsEqualTo(2);
        await Assert.That(consumer.Settled.Count).IsEqualTo(14);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((5L, 5L, 5L));
        await Assert.That(duplicates).IsEqualTo(9);
    }

    [Test]
    [Arguments("item")]
    [Arguments("result")]
    [Arguments("throw")]
    [Arguments("commit")]
    [Arguments("swallowed")]
    [Arguments("dispose")]
    public async Task Failed_batch_stores_nothing_and_every_message_follows_the_failure_policy(string failure)
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database);
        var ids = Ids(4);
        await consumer.DeliverAsync([ids[0]]);
        var error = new ApplicationException("failed");

        if (failure == "commit")
        {
            await database.RejectOutboxRowsAsync(true);
        }

        consumer.Control.Send = failure != "swallowed" || !database.DetectsEndedTransactionWithoutSends;
        consumer.Control.AfterSave = async (batch, services) =>
        {
            switch (failure)
            {
                case "item":
                    batch.Items[1].Fail(error);
                    break;
                case "result":
                    consumer.Control.Result = BatchResult.Failure(error);
                    break;
                case "throw":
                    throw error;
                case "swallowed":
                    await database.EndTransactionAsync(database.CurrentTransaction(services));
                    break;
                case "dispose":
                    await database.CurrentTransaction(services).DisposeAsync();
                    break;
            }
        };
        // The first message was handled earlier, so it completes. The last one repeats the second, so it fails with it.
        await consumer.DeliverAsync([ids[0], ids[1], ids[2], ids[3], ids[1]]);
        await Assert.That(consumer.Errors.Select(static item => item.Id)).IsEquivalentTo([ids[1], ids[2], ids[3], ids[1]]);

        if (failure is "item" or "result" or "throw")
        {
            await Assert.That(consumer.Errors.Any(item => ReferenceEquals(item.Error, error))).IsTrue();
            await Assert.That(consumer.Errors.All(item => ReferenceEquals(item.Error, error) || ReferenceEquals(item.Error.InnerException, error))).IsTrue();
        }

        await Assert.That(await database.ReadStateAsync()).IsEqualTo((1L, 1L, 1L));

        if (failure == "commit")
        {
            await database.RejectOutboxRowsAsync(false);
        }

        consumer.Control.AfterSave = null;
        consumer.Control.Result = BatchResult.Success;
        consumer.Control.Send = true;
        consumer.Errors.Clear();
        await consumer.DeliverAsync(ids);
        await Assert.That(consumer.Errors).IsEmpty();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((4L, 4L, 4L));
    }

    [Test]
    public async Task Failed_batch_retries_in_a_new_transaction()
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database, retries: 1);
        var ids = Ids(3);
        consumer.Control.AfterSave = (batch, _) =>
        {
            if (consumer.Control.Batches.Count == 1)
            {
                batch.Items[2].Fail(new ApplicationException("first attempt"));
            }

            return default;
        };
        await consumer.DeliverAsync([ids[0], ids[1], ids[0], ids[2]]);
        await Assert.That(consumer.Control.Batches.Count).IsEqualTo(2);
        await Assert.That(consumer.Control.Batches.Last()).IsEquivalentTo(ids);
        await Assert.That(consumer.Settled.All(static item => item.Kind == DispositionKind.Complete)).IsTrue();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((3L, 3L, 3L));
    }

    [Test]
    public async Task Poison_message_ends_in_the_dead_letter_queue_and_does_not_block_later_batches()
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database, retries: 1);
        var ids = Ids(3);
        consumer.Control.AfterSave = (batch, _) =>
        {
            foreach (var item in batch)
            {
                if (item.Context.MessageId == ids[0].ToString("D"))
                {
                    item.Fail(new ApplicationException("poison"));
                }
            }

            return default;
        };
        await consumer.DeliverAsync([ids[0], ids[1]]);
        await Assert.That(consumer.Control.Batches.Count).IsEqualTo(2);
        await Assert.That(consumer.Settled.Count).IsEqualTo(2);
        await Assert.That(consumer.Settled.All(static item => item.Kind == DispositionKind.DeadLetter)).IsTrue();
        await consumer.DeliverAsync([ids[2]]);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((1L, 1L, 1L));
    }

    [Test]
    public async Task Circuit_counts_every_rolled_back_message_and_returns_them_when_it_opens()
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database, retries: 1);
        var ids = Ids(4);
        await consumer.DeliverAsync([ids[0]]);
        consumer.Settled.Clear();
        // Three of four messages roll back. Counting only the item that failed would keep the circuit closed.
        using var circuit = new ConsumerCircuit(0.75, 4, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1), TimeProvider.System);
        consumer.UseCircuit(circuit);
        consumer.Control.AfterSave = (batch, _) =>
        {
            batch.Items[0].Fail(new ApplicationException("failed"));
            return default;
        };
        await consumer.DeliverAsync(ids);
        await Assert.That(circuit.State).IsEqualTo(1);
        await Assert.That(consumer.Control.Batches.Count).IsEqualTo(3);
        await Assert.That(consumer.Settled.Select(static item => item.Kind).SequenceEqual([DispositionKind.Complete, DispositionKind.Redeliver, DispositionKind.Redeliver, DispositionKind.Redeliver])).IsTrue();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((1L, 1L, 1L));

        // An open circuit starts no transaction and calls no handler.
        await consumer.DeliverAsync([ids[1]]);
        await Assert.That(consumer.Control.Batches.Count).IsEqualTo(3);
        await Assert.That(consumer.Settled.Last().Kind).IsEqualTo(DispositionKind.Redeliver);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Message_that_cannot_be_read_fails_alone(bool invalidId)
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database);
        // This send bypasses the outbox. The unreadable message must not discard it after the commit.
        consumer.Control.SendDirect = true;
        var ids = Ids(3);
        var bad = invalidId ? "not-a-uuid" : ids[1].ToString("D");
        await consumer.DeliverAsync([(ids[0].ToString("D"), 1), (bad, invalidId ? (byte)1 : Unreadable), (ids[2].ToString("D"), 1)]);
        await Assert.That(consumer.Control.Batches.Single()).IsEquivalentTo([ids[0], ids[2]]);
        await Assert.That(consumer.RawErrors.Single().Id).IsEqualTo(bad);
        await Assert.That(consumer.DirectSends).IsEqualTo(1);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((2L, 2L, 2L));
    }

    [Test]
    public async Task Batch_without_a_readable_message_does_not_open_a_connection()
    {
        await using var database = CreateUnusedFixture();
        await using var consumer = new Consumer(database);
        await consumer.DeliverAsync([("bad", 1), ("worse", 1)]);
        await consumer.DeliverAsync([(Guid.CreateVersion7().ToString("D"), Unreadable)]);
        await Assert.That(consumer.RawErrors.Count).IsEqualTo(3);
        await Assert.That(consumer.Control.Batches).IsEmpty();
    }

    [Test]
    public async Task Requested_dead_letter_rolls_back_the_batch_and_keeps_its_own_outcome()
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database, retries: 1);
        var ids = Ids(3);
        consumer.Control.AfterSave = (batch, _) =>
        {
            foreach (var item in batch)
            {
                if (item.Context.MessageId == ids[1].ToString("D"))
                {
                    item.Context.Features.GetRequired<ISettlementFeature>().DeadLetter("unwanted");
                }
            }

            return default;
        };
        await consumer.DeliverAsync(ids);
        // The others roll back with it, then succeed without it.
        await Assert.That(consumer.Control.Batches.Last()).IsEquivalentTo([ids[0], ids[2]]);
        await Assert.That(consumer.Settled.Single(static item => item.Kind == DispositionKind.DeadLetter).Id).IsEqualTo(ids[1].ToString("D"));
        await Assert.That(consumer.Settled.Count(static item => item.Kind == DispositionKind.Complete)).IsEqualTo(2);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((2L, 2L, 2L));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Overlapping_batches_in_a_different_order_handle_every_message_once(bool firstFails)
    {
        await using var database = await CreateFixtureAsync();
        await using var first = new Consumer(database);
        await using var second = new Consumer(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        first.Control.AfterSave = async (_, _) =>
        {
            entered.SetResult();
            await release.Task.WaitAsync(deadline.Token);

            if (firstFails)
            {
                throw new ApplicationException("rolled back");
            }
        };
        var ids = Ids(4);
        var initial = first.DeliverAsync([ids[0], ids[1], ids[2]], deadline.Token);

        try
        {
            await entered.Task.WaitAsync(deadline.Token);
            var waiting = second.DeliverAsync([ids[3], ids[2], ids[1]], deadline.Token);
            await database.WaitForContentionAsync(deadline.Token);
            await Assert.That(second.Control.Batches).IsEmpty();
            release.SetResult();
            await initial;
            await waiting;
        }
        finally
        {
            release.TrySetResult();
        }

        await Assert.That(second.Control.Batches.Single().SequenceEqual(firstFails ? [ids[3], ids[2], ids[1]] : [ids[3]])).IsTrue();
        await Assert.That(first.Errors.Count).IsEqualTo(firstFails ? 3 : 0);
        await Assert.That(second.Errors).IsEmpty();
        var handled = firstFails ? 3L : 4L;
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((handled, handled, handled));
    }

    [Test]
    public async Task Different_batches_run_their_handlers_at_the_same_time_on_an_empty_inbox()
    {
        await using var database = await CreateFixtureAsync();
        await using var first = new Consumer(database);
        await using var second = new Consumer(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var arrived = 0;
        var together = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        first.Control.AfterSave = second.Control.AfterSave = async (_, _) =>
        {
            if (Interlocked.Increment(ref arrived) == 2)
            {
                together.SetResult();
            }

            await together.Task.WaitAsync(deadline.Token);
        };
        // The keys of the two batches alternate, so a lock on a range or a page of one batch would stop the other.
        var ids = Ids(16);
        await Task.WhenAll(first.DeliverAsync([.. ids.Where(static (_, i) => i % 2 == 0)], deadline.Token),
            second.DeliverAsync([.. ids.Where(static (_, i) => i % 2 == 1)], deadline.Token));
        await Assert.That(first.Errors.Concat(second.Errors)).IsEmpty();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((16L, 16L, 16L));
    }

    [Test]
    public async Task Deadlock_goes_to_the_failure_policy_and_loses_no_message()
    {
        await using var database = await CreateFixtureAsync();
        var stock = database.StockTable;
        await database.ExecuteAsync($"CREATE TABLE {stock} (id int PRIMARY KEY, quantity int NOT NULL); INSERT INTO {stock} VALUES (1, 0), (2, 0)");
        await using var first = new Consumer(database, retries: 1);
        await using var second = new Consumer(database, retries: 1);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var holding = 0;
        var bothHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        first.Control.AfterSave = (_, services) => Update(services, 1, 2);
        second.Control.AfterSave = (_, services) => Update(services, 2, 1);
        await Task.WhenAll(first.DeliverAsync(Ids(2), deadline.Token), second.DeliverAsync(Ids(2), deadline.Token));
        // The database ends one of the two transactions. Its batch runs again.
        await Assert.That(first.Control.Batches.Count + second.Control.Batches.Count).IsEqualTo(3);
        await Assert.That(first.Settled.Concat(second.Settled).Count(static item => item.Kind == DispositionKind.Complete)).IsEqualTo(4);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((4L, 4L, 4L));

        async ValueTask Update(IServiceProvider services, int one, int other)
        {
            var transaction = database.CurrentTransaction(services);
            await RunAsync(transaction, $"UPDATE {stock} SET quantity = quantity + 1 WHERE id = {one}");

            if (Interlocked.Increment(ref holding) == 2)
            {
                bothHold.SetResult();
            }

            await bothHold.Task.WaitAsync(deadline.Token);
            await RunAsync(transaction, $"UPDATE {stock} SET quantity = quantity + 1 WHERE id = {other}");
        }
    }

    [Test]
    public async Task Cancelled_delivery_stops_the_wait_for_another_instance()
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var cancellation = new CancellationTokenSource();
        var ids = Ids(2);
        var held = await database.HoldRecordAsync(ids[1]);
        // Only the deliveries carry this token. The batch call has none.
        var waiting = consumer.DeliverAsync(ids, cancellation.Token, passToBatch: false);
        await database.WaitForContentionAsync(deadline.Token);
        cancellation.Cancel();
        await Assert.That(async () => await waiting.WaitAsync(deadline.Token)).Throws<OperationCanceledException>();
        await Assert.That(consumer.Settled).IsEmpty();
        await Assert.That(consumer.Errors).IsEmpty();
        await held.DisposeAsync();
        await consumer.DeliverAsync(ids);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((2L, 2L, 2L));
    }

    [Test]
    public async Task Inbox_needs_the_option_or_the_outbox_that_implies_it()
    {
        await using var database = await CreateFixtureAsync();
        await using var consumer = new Consumer(database, inbox: false);
        var ids = Ids(2);
        var expected = database.OutboxEnablesInbox ? (2L, 2L, 2L) : (3L, 0L, 3L);
        await consumer.DeliverAsync([ids[0], ids[1], ids[0]]);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(expected);
        consumer.Control.AfterSave = static (batch, _) =>
        {
            batch.Items[0].Fail(new ApplicationException("failed"));
            return default;
        };
        await consumer.DeliverAsync(Ids(2));
        await Assert.That(consumer.Errors.Count).IsEqualTo(2);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(expected);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Boundary_must_be_the_only_middleware(bool transportMiddleware)
    {
        await using var database = CreateUnusedFixture();
        await using var provider = Services(database, new Control());
        var builder = database.AddBoundary(Builder(provider, static (_, error, _) => ValueTask.FromException(error)));
        _ = transportMiddleware ? builder.UseTransportMiddleware(new Middleware()) : builder.Use(new Middleware());
        await Assert.That(() => builder.BuildBatch(Descriptor(provider), Definition(provider)))
            .Throws<InvalidOperationException>().WithMessageContaining("only middleware");
    }

    [Test]
    public async Task In_memory_consumer_runs_the_configured_batch_boundary()
    {
        await using var database = await CreateFixtureAsync();
        var control = new Control { Send = false };
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddSingleton(control);
        services.AddSingleton(database);
        database.AddOutbox(services);
        services.AddRelayer(relayer =>
        {
            relayer.Infrastructure().MessageTypes.Add<Probe>("inbox.batch.probe");
            relayer.InMemory("events", transport =>
            {
                transport.Send<Probe>("orders");
                transport.Consume("orders", consumer =>
                        consumer.Handler<Handler>().Batch(2, TimeSpan.FromSeconds(30))
                            .ConfigurePipeline(pipeline => database.AddBoundary(pipeline)));
            });
        });
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var hosted = provider.GetServices<Microsoft.Extensions.Hosting.IHostedService>().ToArray();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        foreach (var service in hosted)
        {
            await service.StartAsync(deadline.Token);
        }

        await using (var scope = provider.CreateAsyncScope())
        {
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            await sender.SendWithoutOutboxAsync(new Probe(1), cancellationToken: deadline.Token);
            await sender.SendWithoutOutboxAsync(new Probe(2), cancellationToken: deadline.Token);
        }

        while (await database.ReadStateAsync() != (2L, 2L, 0L))
        {
            await Task.Delay(10, deadline.Token);
        }

        foreach (var service in hosted)
        {
            await service.StopAsync(deadline.Token);
        }

        await Assert.That(control.Batches.Single().Length).IsEqualTo(2);
    }

    protected static Guid[] Ids(int count)
    {
        return [.. Enumerable.Range(0, count).Select(static _ => Guid.CreateVersion7())];
    }

    private static ServiceProvider Services(BatchInboxFixture database, Control control)
    {
        var services = new ServiceCollection();
        services.AddSingleton(control);
        services.AddSingleton<Transport>();
        services.AddSingleton<ITransport>(static provider => provider.GetRequiredService<Transport>());
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddSingleton(database);
        database.AddOutbox(services);
        services.AddRelayer(static relayer =>
        {
            relayer.Infrastructure().MessageTypes.Add<Probe>("inbox.batch.probe");
            relayer.AddTransport<Empty, Empty>("events", static transport =>
            {
                transport.Send<Probe>("destination");
                transport.Consume("source", static consumer => consumer.Handler<Handler>().Batch(16, TimeSpan.Zero));
            });
        });
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    private static ConsumePipelineBuilder Builder(IServiceProvider provider, ConsumeFailureDelegate failure)
    {
        return new(provider.GetRequiredService<IServiceScopeFactory>(), provider.GetRequiredService<MessageTypeRegistry>(), new Serializer(), failure);
    }

    private static HandlerDescriptor Descriptor(IServiceProvider provider)
    {
        return provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<Probe, Handler>();
    }

    private static IConsumerDefinition Definition(IServiceProvider provider)
    {
        return provider.GetRequiredService<RelayerConfiguration>().Transports.Single().Consumers.Single();
    }

    protected sealed class Consumer : IAsyncDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly ConsumePipeline _pipeline;

        internal Consumer(BatchInboxFixture database, bool inbox = true, int retries = 0)
        {
            _provider = BatchInboxContractTests.Services(database, Control);
            var options = new FailureOptions
            {
                RetryDelays = Enumerable.Repeat(TimeSpan.Zero, retries).ToArray(),
                Jitter = 0
            };
            var builder = retries == 0
                ? Builder(_provider, (context, error, _) =>
                {
                    RawErrors.Add((context.MessageId, error));
                    return default;
                })
                : new ConsumePipelineBuilder(_provider.GetRequiredService<IServiceScopeFactory>(), _provider.GetRequiredService<MessageTypeRegistry>(),
                    new Serializer(), new FailurePipeline(_provider, "events", "source", "orders", options));
            _pipeline = database.AddBoundary(builder, inbox).Settle(context =>
            {
                Settled.Add((context.MessageId, ((DefaultMessageContext)context).ObservedDisposition.Kind));
                return default;
            }).BuildBatch(Descriptor(_provider), Definition(_provider));
        }

        internal Control Control
        {
            get;
        } = new();

        internal IServiceProvider Services => _provider;

        internal List<(string Id, Exception Error)> RawErrors
        {
            get;
        } = [];

        internal ErrorList Errors => new(RawErrors);

        internal List<(string Id, DispositionKind Kind)> Settled
        {
            get;
        } = [];

        internal int DirectSends => _provider.GetRequiredService<Transport>().Sends;

        internal void UseCircuit(ConsumerCircuit circuit)
        {
            _pipeline.Circuit = circuit;
            _pipeline.CircuitCountsRetryFailuresOnly = true;
        }

        internal Task DeliverAsync(Guid[] ids, CancellationToken cancellationToken = default, bool passToBatch = true)
        {
            return DeliverAsync([.. ids.Select(static id => (id.ToString("D"), (byte)1))], cancellationToken, passToBatch);
        }

        internal async Task DeliverAsync((string Id, byte Body)[] messages, CancellationToken cancellationToken = default, bool passToBatch = true)
        {
            var contexts = messages.Select(message =>
                    _pipeline.RentContext(new ConsumeMessage
                    {
                        MessageType = new("inbox.batch.probe", 1),
                        MessageId = message.Id,
                        Body = new ReadOnlySequence<byte>(new[] { message.Body })
                    }, cancellationToken)).ToArray();

            try
            {
                await _pipeline.ProcessBatchAsync(contexts, passToBatch ? cancellationToken : default);
            }
            finally
            {
                foreach (var context in contexts)
                {
                    context.Dispose();
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _provider.DisposeAsync();
        }
    }

    // Parsed view of the failures of messages that have a valid ID.
    protected sealed class ErrorList(List<(string Id, Exception Error)> errors) : IEnumerable<(Guid Id, Exception Error)>
    {
        internal int Count => errors.Count;

        internal void Clear()
        {
            errors.Clear();
        }

        public IEnumerator<(Guid Id, Exception Error)> GetEnumerator()
        {
            return errors.Select(static item => (Guid.Parse(item.Id), item.Error)).GetEnumerator();
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator()
        {
            return GetEnumerator();
        }
    }

    public sealed class Control
    {
        public ConcurrentQueue<Guid[]> Batches
        {
            get;
        } = [];

        public bool Send = true;
        public bool SendDirect;
        public BatchResult Result = BatchResult.Success;
        public Func<Batch<Probe>, IServiceProvider, ValueTask>? AfterSave;
    }

    public sealed class Handler(IServiceProvider services, BatchInboxFixture database, ISender sender, Control control) : IBatchHandler<Probe>
    {
        public async ValueTask<BatchResult> HandleAsync(Batch<Probe> batch, CancellationToken cancellationToken)
        {
            var ids = batch.Items.Select(static item => Guid.Parse(item.Context.MessageId)).ToArray();
            control.Batches.Enqueue(ids);
            await database.SaveOrdersAsync(database.CurrentTransaction(services), ids);

            if (control.Send)
            {
                foreach (var item in batch)
                {
                    await sender.SendAsync(item.Message, cancellationToken: cancellationToken);
                }
            }

            if (control.SendDirect)
            {
                await sender.SendWithoutOutboxAsync(new Probe(9), cancellationToken: cancellationToken);
            }

            if (control.AfterSave is { } after)
            {
                await after(batch, services);
            }

            return control.Result;
        }
    }

    [Message("inbox.batch.probe")]
    public sealed record Probe(int Value);

    public sealed class Empty;

    private sealed class Middleware : IConsumeMiddleware
    {
        public ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
        {
            return next(context);
        }
    }

    private sealed class Serializer : IMessageSerializer
    {
        public string ContentType => "application/test";

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            destination.GetSpan(1)[0] = 1;
            destination.Advance(1);
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            return source.FirstSpan[0] == Unreadable ? throw new FormatException("Unreadable body") : (TMessage)(object)new Probe(source.FirstSpan[0]);
        }
    }

    private sealed class Transport : ITransport
    {
        public int Sends;

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                DeadLetter = true
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Sends);
            return default;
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
