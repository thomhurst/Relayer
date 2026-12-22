using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Relayer.InMemory;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql.Tests;

public class AdoNetBatchInboxTests
{
    private const byte Unreadable = 255;
    private static readonly PostgreSqlOutboxOptions s_options = new() { Schema = "Case\"Batch", TablePrefix = "ado_" };

    [Test]
    public async Task Batch_commits_business_changes_records_and_outgoing_messages_together()
    {
        await using var database = await Database.StartAsync();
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
        await using var database = await Database.StartAsync();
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
        await using var database = await Database.StartAsync();
        await using var consumer = new Consumer(database);
        var ids = Ids(4);
        await consumer.DeliverAsync([ids[0]]);
        var error = new ApplicationException("failed");

        if (failure == "commit")
        {
            await database.ExecuteAsync($"ALTER TABLE {Table("outbox")} ADD CONSTRAINT reject_rows CHECK (attempts < 0) NOT VALID");
        }

        consumer.Control.Send = failure != "swallowed";
        consumer.Control.AfterSave = async (batch, outbox) =>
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
                    try
                    {
                        await outbox.CurrentTransaction!.Connection!.ExecuteAsync("SELECT 1 / 0");
                    }
                    catch (PostgresException)
                    {
                    }

                    break;
                case "dispose":
                    await outbox.CurrentTransaction!.DisposeAsync();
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

        await database.ExecuteAsync($"ALTER TABLE {Table("outbox")} DROP CONSTRAINT IF EXISTS reject_rows");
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
        await using var database = await Database.StartAsync();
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
        await using var database = await Database.StartAsync();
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
        await using var database = await Database.StartAsync();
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
        await Assert.That(consumer.Settled.Select(static item => item.Kind).SequenceEqual(
            [DispositionKind.Complete, DispositionKind.Redeliver, DispositionKind.Redeliver, DispositionKind.Redeliver])).IsTrue();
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
        await using var database = await Database.StartAsync();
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
        await using var consumer = new Consumer("Host=unused");
        await consumer.DeliverAsync([("bad", 1), ("worse", 1)]);
        await consumer.DeliverAsync([(Guid.CreateVersion7().ToString("D"), Unreadable)]);
        await Assert.That(consumer.RawErrors.Count).IsEqualTo(3);
        await Assert.That(consumer.Control.Batches).IsEmpty();
    }

    [Test]
    public async Task Requested_dead_letter_rolls_back_the_batch_and_keeps_its_own_outcome()
    {
        await using var database = await Database.StartAsync();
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
        await using var database = await Database.StartAsync();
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
    public async Task Deadlock_goes_to_the_failure_policy_and_loses_no_message()
    {
        await using var database = await Database.StartAsync();
        await database.ExecuteAsync("CREATE TABLE stock (id int PRIMARY KEY, quantity int NOT NULL); INSERT INTO stock VALUES (1, 0), (2, 0)");
        await using var first = new Consumer(database, retries: 1);
        await using var second = new Consumer(database, retries: 1);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var holding = 0;
        var bothHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        first.Control.AfterSave = (_, outbox) => Update(outbox, 1, 2);
        second.Control.AfterSave = (_, outbox) => Update(outbox, 2, 1);
        await Task.WhenAll(first.DeliverAsync(Ids(2), deadline.Token), second.DeliverAsync(Ids(2), deadline.Token));
        // PostgreSQL ends one of the two transactions. Its batch runs again.
        await Assert.That(first.Control.Batches.Count + second.Control.Batches.Count).IsEqualTo(3);
        await Assert.That(first.Settled.Concat(second.Settled).Count(static item => item.Kind == DispositionKind.Complete)).IsEqualTo(4);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((4L, 4L, 4L));

        async ValueTask Update(PostgreSqlOutbox outbox, int one, int other)
        {
            var connection = outbox.CurrentTransaction!.Connection!;
            await connection.ExecuteAsync("UPDATE stock SET quantity = quantity + 1 WHERE id = @one", new
            {
                one
            });

            if (Interlocked.Increment(ref holding) == 2)
            {
                bothHold.SetResult();
            }

            await bothHold.Task.WaitAsync(deadline.Token);
            await connection.ExecuteAsync("UPDATE stock SET quantity = quantity + 1 WHERE id = @other", new
            {
                other
            });
        }
    }

    [Test]
    public async Task Cancelled_delivery_stops_the_wait_for_another_instance()
    {
        await using var database = await Database.StartAsync();
        await using var consumer = new Consumer(database);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var cancellation = new CancellationTokenSource();
        var ids = Ids(2);
        await using var connection = await database.Source.OpenConnectionAsync(deadline.Token);
        await using var transaction = await connection.BeginTransactionAsync(deadline.Token);
        await connection.ExecuteAsync($"INSERT INTO {Table("inbox")} (consumer, message_id, processed_at) VALUES ('orders', @id, now())", new
        {
            id = ids[1]
        });
        // Only the deliveries carry this token. The batch call has none.
        var waiting = consumer.DeliverAsync(ids, cancellation.Token, passToBatch: false);
        await database.WaitForContentionAsync(deadline.Token);
        cancellation.Cancel();
        await Assert.That(async () => await waiting.WaitAsync(deadline.Token)).Throws<OperationCanceledException>();
        await Assert.That(consumer.Settled).IsEmpty();
        await Assert.That(consumer.Errors).IsEmpty();
        await transaction.RollbackAsync(deadline.Token);
        await consumer.DeliverAsync(ids);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((2L, 2L, 2L));
    }

    [Test]
    public async Task Inbox_is_opt_in()
    {
        await using var database = await Database.StartAsync();
        await using var consumer = new Consumer(database, inbox: false);
        var ids = Ids(2);
        await consumer.DeliverAsync([ids[0], ids[1], ids[0]]);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((3L, 0L, 3L));
        consumer.Control.AfterSave = static (batch, _) =>
        {
            batch.Items[0].Fail(new ApplicationException("failed"));
            return default;
        };
        await consumer.DeliverAsync(ids);
        await Assert.That(consumer.Errors.Count).IsEqualTo(2);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo((3L, 0L, 3L));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Boundary_must_be_the_only_middleware(bool transportMiddleware)
    {
        await using var source = NpgsqlDataSource.Create("Host=unused");
        await using var provider = Services(new Control());
        var builder = Builder(provider, static (_, error, _) => ValueTask.FromException(error)).PostgreSql(source, "orders", inbox: true);
        _ = transportMiddleware ? builder.UseTransportMiddleware(new Middleware()) : builder.Use(new Middleware());
        await Assert.That(() => builder.BuildBatch(Descriptor(provider), Definition(provider)))
            .Throws<InvalidOperationException>().WithMessageContaining("only middleware");
    }

    [Test]
    public async Task In_memory_consumer_runs_the_configured_batch_boundary()
    {
        await using var database = await Database.StartAsync();
        var control = new Control { Send = false };
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddSingleton(control);
        services.AddRelayerPostgreSqlOutbox(s_options);
        services.AddRelayer(relayer =>
        {
            relayer.Infrastructure().MessageTypes.Add<Probe>("inbox.batch.probe");
            relayer.InMemory("events", transport =>
            {
                transport.Send<Probe>("orders");
                transport.Consume("orders", consumer =>
                        consumer.Handler<Handler>().Batch(2, TimeSpan.FromSeconds(30))
                            .ConfigurePipeline(pipeline => pipeline.PostgreSql(database.Source, "orders", inbox: true)));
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

    private static Guid[] Ids(int count)
    {
        return [.. Enumerable.Range(0, count).Select(static _ => Guid.CreateVersion7())];
    }

    private static string Table(string name)
    {
        return $"\"Case\"\"Batch\".\"ado_{name}\"";
    }

    private static ServiceProvider Services(Control control)
    {
        var services = new ServiceCollection();
        services.AddSingleton(control);
        services.AddSingleton<Transport>();
        services.AddSingleton<ITransport>(static provider => provider.GetRequiredService<Transport>());
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddRelayerPostgreSqlOutbox(s_options);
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

    private sealed class Database(PostgreSqlFixture fixture, NpgsqlDataSource source) : IAsyncDisposable
    {
        internal NpgsqlDataSource Source => source;

        internal static async Task<Database> StartAsync()
        {
            var fixture = new PostgreSqlFixture();

            try
            {
                await fixture.StartAsync();
                var database = new Database(fixture, NpgsqlDataSource.Create(fixture.ConnectionString));
                await database.ExecuteAsync(PostgreSqlOutboxSchema.CreateScript(s_options) + "CREATE TABLE orders (message_id uuid NOT NULL)");
                return database;
            }
            catch
            {
                await fixture.DisposeAsync();
                throw;
            }
        }

        internal async Task ExecuteAsync(string sql)
        {
            await using var command = source.CreateCommand(sql);
            await command.ExecuteNonQueryAsync();
        }

        internal async Task<(long Orders, long Inbox, long Outbox)> ReadStateAsync()
        {
            await using var command = source.CreateCommand(
                $"SELECT (SELECT count(*) FROM orders), (SELECT count(*) FROM {Table("inbox")}), (SELECT count(*) FROM {Table("outbox")})");
            await using var reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
        }

        internal async Task WaitForContentionAsync(CancellationToken cancellationToken)
        {
            while (true)
            {
                await using var command = source.CreateCommand("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO %ado_inbox%' AND datname = current_database()");

                if ((long)(await command.ExecuteScalarAsync(cancellationToken))! > 0)
                {
                    return;
                }

                await Task.Delay(10, cancellationToken);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await source.DisposeAsync();
            await fixture.DisposeAsync();
        }
    }

    private sealed class Consumer : IAsyncDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly ConsumePipeline _pipeline;
        private readonly NpgsqlDataSource? _owned;

        internal Consumer(Database database, bool inbox = true, int retries = 0) : this(database.Source, inbox, retries)
        {
        }

        internal Consumer(string connectionString) : this(NpgsqlDataSource.Create(connectionString), inbox: true, retries: 0)
        {
            _owned = _source;
        }

        private readonly NpgsqlDataSource _source;

        private Consumer(NpgsqlDataSource source, bool inbox, int retries)
        {
            _source = source;
            _provider = AdoNetBatchInboxTests.Services(Control);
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
            _pipeline = builder.PostgreSql(source, "orders", inbox).Settle(context =>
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

            if (_owned is not null)
            {
                await _owned.DisposeAsync();
            }
        }
    }

    // Parsed view of the failures of messages that have a valid ID.
    private sealed class ErrorList(List<(string Id, Exception Error)> errors) : IEnumerable<(Guid Id, Exception Error)>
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
        public Func<Batch<Probe>, PostgreSqlOutbox, ValueTask>? AfterSave;
    }

    public sealed class Handler(PostgreSqlOutbox outbox, ISender sender, Control control) : IBatchHandler<Probe>
    {
        public async ValueTask<BatchResult> HandleAsync(Batch<Probe> batch, CancellationToken cancellationToken)
        {
            var ids = batch.Items.Select(static item => Guid.Parse(item.Context.MessageId)).ToArray();
            control.Batches.Enqueue(ids);
            await outbox.CurrentTransaction!.Connection!.ExecuteAsync("INSERT INTO orders SELECT unnest(@ids)", new
            {
                ids
            });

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
                await after(batch, outbox);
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
