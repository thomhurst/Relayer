using System.Buffers;
using System.Data;
using System.Data.Common;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.PostgreSql.Tests;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.TestFixtures;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer.Tests;

[InheritsTests]
[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public class EntityFrameworkCoreInboxTests(SqlServerFixture server) : InboxContractTests
{
    protected override async Task<InboxFixture> CreateFixtureAsync()
    {
        return await StartAsync();
    }

    [Test]
    [Arguments(false, false, 2)]
    [Arguments(false, true, 1)]
    [Arguments(true, false, 1)]
    public async Task Inbox_is_opt_in_without_outbox_and_automatic_with_same_context(bool outbox, bool inbox, int calls)
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database, outbox: outbox, inbox: inbox);
        var id = Guid.CreateVersion7();
        await consumer.DeliverAsync(id);
        await consumer.DeliverAsync(id);
        await Assert.That(consumer.Invocations).IsEqualTo(calls);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(calls, calls == 1 ? 1 : 0, outbox ? 1 : 0));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Outbox_write_failure_rolls_back_and_redelivery_runs_handler(bool nativeRetries)
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database, retries: nativeRetries);
        await database.Execute("ALTER TABLE [messaging].[in_outbox] ADD CONSTRAINT reject_rows CHECK (attempts < 0)");
        var id = Guid.CreateVersion7();
        await Assert.That(async () => await consumer.DeliverAsync(id)).Throws<SqlException>();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(0, 0, 0));
        await database.Execute("ALTER TABLE [messaging].[in_outbox] DROP CONSTRAINT reject_rows");
        await consumer.DeliverAsync(id);
        await Assert.That(consumer.Invocations).IsEqualTo(2);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Native_strategy_replays_a_transient_failure_in_a_fresh_scope(bool outbox)
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database, outbox: outbox, inbox: !outbox, retries: true);
        var scopes = new List<(IServiceProvider Services, OrdersContext Context)>();
        consumer.AfterSave = context =>
        {
            scopes.Add((context.Services, context.Services.GetRequiredService<OrdersContext>()));
            return scopes.Count == 1 ? ValueTask.FromException(new TimeoutException("Injected transient failure")) : default;
        };
        await consumer.DeliverAsync(Guid.CreateVersion7());
        await Assert.That(scopes.Count).IsEqualTo(2);
        await Assert.That(scopes[0].Services).IsNotSameReferenceAs(scopes[1].Services);
        await Assert.That(scopes[0].Context).IsNotSameReferenceAs(scopes[1].Context);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, outbox ? 1 : 0));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Native_strategy_verifies_an_unknown_commit_without_replaying_the_handler(bool outbox)
    {
        await using var database = await StartAsync();
        var fault = new LostCommitResponse();
        await using var consumer = new Consumer(database, outbox: outbox, inbox: !outbox, retries: true, interceptor: fault, bufferDirectSends: true);
        consumer.AfterSave = static context => context.Services.GetRequiredService<ISender>().SendWithoutOutboxAsync(new Probe(2));
        var settled = 0;
        consumer.Settlement = () =>
        {
            settled++;
            return default;
        };
        await consumer.DeliverAsync(Guid.CreateVersion7());
        await Assert.That(fault.Commits).IsEqualTo(1);
        await Assert.That(consumer.Invocations).IsEqualTo(1);
        await Assert.That(consumer.DirectSends).IsEqualTo(1);
        await Assert.That(settled).IsEqualTo(1);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, outbox ? 1 : 0));
    }

    [Test]
    public async Task Verification_does_not_mistake_another_deliverys_commit_for_the_failed_attempt()
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database, retries: true, interceptor: new FailedCommit(), bufferDirectSends: true);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var disposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        OrdersContext? failedContext = null;
        consumer.AfterSave = async context =>
        {
            if (consumer.Invocations == 1)
            {
                failedContext = context.Services.GetRequiredService<OrdersContext>();
                await context.Services.GetRequiredService<ISender>().SendWithoutOutboxAsync(new Probe(2));
            }
        };
        consumer.Control.OnDispose = async db =>
        {
            // The failed attempt has rolled back here, and its commit is not verified yet.
            if (ReferenceEquals(db, failedContext) && disposed.TrySetResult())
            {
                await resume.Task.WaitAsync(timeout.Token);
            }
        };
        var id = Guid.CreateVersion7();
        var first = consumer.DeliverAsync(id, timeout.Token);

        try
        {
            await disposed.Task.WaitAsync(timeout.Token);
            await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(0, 0, 0));
            await consumer.DeliverAsync(id, timeout.Token);
        }
        finally
        {
            resume.TrySetResult();
            await first;
        }

        await Assert.That(consumer.Invocations).IsEqualTo(2);
        // The rolled-back attempt's direct send must not leave the process.
        await Assert.That(consumer.DirectSends).IsEqualTo(0);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Serializable_deadlock_replays_the_losing_handler_in_a_fresh_scope(bool nativeRetries)
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database, retries: nativeRetries, isolationLevel: IsolationLevel.Serializable);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var bothRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var contexts = new HashSet<OrdersContext>();
        var reads = 0;
        consumer.Control.BeforeSave = async context =>
        {
            var db = context.Services.GetRequiredService<OrdersContext>();
            await Assert.That(db.Database.CurrentTransaction!.GetDbTransaction().IsolationLevel).IsEqualTo(IsolationLevel.Serializable);

            lock (contexts)
            {
                contexts.Add(db);
            }

            await db.Set<Order>().CountAsync(timeout.Token);

            if (Interlocked.Increment(ref reads) == 2)
            {
                bothRead.TrySetResult();
            }

            await bothRead.Task.WaitAsync(timeout.Token);
        };
        await Task.WhenAll(consumer.DeliverAsync(Guid.CreateVersion7(), timeout.Token), consumer.DeliverAsync(Guid.CreateVersion7(), timeout.Token));
        await Assert.That(consumer.Invocations).IsEqualTo(3);
        await Assert.That(contexts.Count).IsEqualTo(3);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(2, 2, 2));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Snapshot_update_conflict_replays_the_handler(bool nativeRetries)
    {
        await using var database = await StartAsync();
        await database.Execute("CREATE TABLE [stock] (id int PRIMARY KEY, quantity int NOT NULL); INSERT INTO [stock] VALUES (1, 10)");
        await using var consumer = new Consumer(database, retries: nativeRetries, isolationLevel: IsolationLevel.Snapshot);
        consumer.AfterSave = async context =>
        {
            if (consumer.Invocations == 1)
            {
                // Commits after this transaction's snapshot, so the next statement conflicts.
                await database.Execute("UPDATE [stock] SET quantity = 20");
            }

            await context.Services.GetRequiredService<OrdersContext>().Database.ExecuteSqlRawAsync("UPDATE [stock] SET quantity = quantity - 1");
        };
        await consumer.DeliverAsync(Guid.CreateVersion7());
        await Assert.That(consumer.Invocations).IsEqualTo(2);
        await Assert.That(await database.Scalar("SELECT CAST(quantity AS bigint) FROM [stock]")).IsEqualTo(19L);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    [MatrixDataSource]
    public async Task Duplicate_waits_then_skips_after_commit_or_runs_after_rollback_at_each_isolation_level(
        [Matrix(IsolationLevel.ReadCommitted, IsolationLevel.RepeatableRead, IsolationLevel.Serializable, IsolationLevel.Snapshot)] IsolationLevel isolationLevel,
        [Matrix(false, true)] bool rollback)
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database, isolationLevel: isolationLevel);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var saved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        consumer.AfterSave = async _ =>
        {
            if (!saved.TrySetResult())
            {
                return;
            }

            await release.Task.WaitAsync(timeout.Token);

            if (rollback)
            {
                throw new InvalidOperationException("Roll back the original.");
            }
        };
        var id = Guid.CreateVersion7();
        var original = consumer.DeliverAsync(id, timeout.Token);
        await saved.Task.WaitAsync(timeout.Token);
        var duplicate = consumer.DeliverAsync(id, timeout.Token);

        try
        {
            await database.WaitForContentionAsync();
            await Assert.That(consumer.Invocations).IsEqualTo(1);
        }
        finally
        {
            release.TrySetResult();

            try
            {
                await original;
            }
            catch (InvalidOperationException error) when (rollback && error.Message == "Roll back the original.")
            {
            }

            await duplicate;
        }

        await Assert.That(consumer.Invocations).IsEqualTo(rollback ? 2 : 1);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    [Arguments(IsolationLevel.ReadCommitted)]
    [Arguments(IsolationLevel.RepeatableRead)]
    [Arguments(IsolationLevel.Serializable)]
    [Arguments(IsolationLevel.Snapshot)]
    public async Task Duplicates_that_both_find_no_inbox_row_run_the_handler_once(IsolationLevel isolationLevel)
    {
        await using var database = await StartAsync();
        // A duplicate key error dooms the transaction when the session has XACT_ABORT ON.
        await using var consumer = new Consumer(database, isolationLevel: isolationLevel, interceptor: new XactAbort());
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var connection = new SqlConnection(database.ConnectionString);
        await connection.OpenAsync(timeout.Token);
        await using var blocker = (SqlTransaction)await connection.BeginTransactionAsync(timeout.Token);

        // A shared key range lets both deliveries check for the row, and holds both at the insert.
        await using (var command = new SqlCommand("SELECT COUNT(*) FROM [messaging].[in_inbox] WITH (HOLDLOCK, INDEX(1))", connection, blocker))
        {
            await command.ExecuteScalarAsync(timeout.Token);
        }

        var id = Guid.CreateVersion7();
        var deliveries = Task.WhenAll(consumer.DeliverAsync(id, timeout.Token), consumer.DeliverAsync(id, timeout.Token));

        try
        {
            await database.WaitForContentionAsync(waiters: 2);
        }
        finally
        {
            await blocker.RollbackAsync(CancellationToken.None);
            await deliveries;
        }

        await Assert.That(consumer.Invocations).IsEqualTo(1);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    [Arguments(IsolationLevel.RepeatableRead)]
    [Arguments(IsolationLevel.Serializable)]
    [Arguments(IsolationLevel.Snapshot)]
    public async Task Different_messages_do_not_wait_for_each_other_at_stricter_isolation_levels(IsolationLevel isolationLevel)
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database, isolationLevel: isolationLevel);
        await AssertDifferentMessagesRunTogetherAsync(database, consumer);
    }

    [Test]
    public async Task Default_isolation_does_not_inherit_a_pooled_connections_previous_level()
    {
        await using var database = await StartAsync();
        var connectionString = new SqlConnectionStringBuilder(database.ConnectionString) { MaxPoolSize = 1 }.ConnectionString;
        var levels = new List<long>();

        foreach (var level in new IsolationLevel?[] { IsolationLevel.Serializable, null })
        {
            await using var consumer = new Consumer(database, isolationLevel: level, connectionString: connectionString);
            consumer.AfterSave = async context => levels.Add(await context.Services.GetRequiredService<OrdersContext>().Database
                .SqlQueryRaw<long>("SELECT CAST(transaction_isolation_level AS bigint) AS Value FROM sys.dm_exec_sessions WHERE session_id = @@SPID").SingleAsync());
            await consumer.DeliverAsync(Guid.CreateVersion7());
        }

        // sys.dm_exec_sessions: 4 is Serializable and 2 is Read Committed.
        await Assert.That(levels[0]).IsEqualTo(4L);
        await Assert.That(levels[1]).IsEqualTo(2L);

        using var pool = new SqlConnection(connectionString);
        SqlConnection.ClearPool(pool);
    }

    [Test]
    public async Task Registration_rejects_configurations_the_boundary_cannot_use()
    {
        // Validation runs at composition; nothing here opens a connection.
        var database = new Database(server);

        foreach (var name in new[] { " ", "orders ", new string('x', 257) })
        {
            await Assert.That(() => new Consumer(database, name)).Throws<ArgumentException>();
        }

        await Assert.That(() => new Consumer(database, outbox: false, inbox: true, configure: static options => options.UseNpgsql("Host=unused")))
            .Throws<InvalidOperationException>().WithMessageContaining("Configure UseSqlServer on this DbContext");
        await Assert.That(() => new Consumer(database, outbox: true, inbox: true))
            .Throws<InvalidOperationException>().WithMessageContaining("Configure schema and prefix on AddRelayerSqlServerOutbox");
    }

    private async Task<Database> StartAsync()
    {
        var database = new Database(server);

        try
        {
            await database.Start();
            return database;
        }
        catch
        {
            await database.DisposeAsync();
            throw;
        }
    }

    private sealed class XactAbort : DbConnectionInterceptor
    {
        public override async Task ConnectionOpenedAsync(DbConnection connection, ConnectionEndEventData eventData,
            CancellationToken cancellationToken = default)
        {
            await using var command = connection.CreateCommand();
            command.CommandText = "SET XACT_ABORT ON";
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    private sealed class FailedCommit : DbTransactionInterceptor
    {
        private int _commits;

        public override ValueTask<InterceptionResult> TransactionCommittingAsync(DbTransaction transaction,
            TransactionEventData eventData, InterceptionResult result, CancellationToken cancellationToken = default)
        {
            return Interlocked.Increment(ref _commits) == 1
                ? throw new TimeoutException("Injected transient commit failure")
                : new(result);
        }
    }

    private sealed class LostCommitResponse : DbTransactionInterceptor
    {
        internal int Commits;

        public override async Task TransactionCommittedAsync(DbTransaction transaction, TransactionEndEventData eventData,
            CancellationToken cancellationToken = default)
        {
            if (++Commits == 1)
            {
                // The database has committed, but the client cannot observe a successful response.
                await eventData.Context!.Database.GetDbConnection().CloseAsync();
                throw new TimeoutException("Injected lost commit response");
            }
        }
    }

    private sealed class Database(SqlServerFixture server) : InboxFixture
    {
        private readonly SqlServerTestDatabase _database = new(server, "efinbox");

        internal static EntityFrameworkCoreOutboxOptions Options => new() { Schema = "messaging", TablePrefix = "in_" };

        internal string ConnectionString => _database.ConnectionString;

        internal async Task Start()
        {
            await _database.Create();
            await _database.Execute($"ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON; {SqlServerOutboxSchema.CreateScript(new()
            {
                Schema = Options.Schema,
                TablePrefix = Options.TablePrefix
            })}; CREATE TABLE [orders] ([Id] uniqueidentifier PRIMARY KEY);");
        }

        internal Task Execute(string sql)
        {
            return _database.Execute(sql);
        }

        internal Task<long> Scalar(string sql)
        {
            return _database.Scalar(sql);
        }

        public override InboxConsumer Consumer(string name = "orders")
        {
            return new Consumer(this, name);
        }

        public override async Task<DurableState> ReadStateAsync()
        {
            // READPAST skips the rows of an open handler transaction instead of waiting for it.
            return new(await Scalar("SELECT COUNT_BIG(*) FROM [orders] WITH (READPAST)"),
                await Scalar("SELECT COUNT_BIG(*) FROM [messaging].[in_inbox] WITH (READPAST)"),
                await Scalar("SELECT COUNT_BIG(*) FROM [messaging].[in_outbox] WITH (READPAST)"));
        }

        public override Task WaitForContentionAsync()
        {
            return WaitForContentionAsync(waiters: 1);
        }

        internal async Task WaitForContentionAsync(int waiters)
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));

            while (await Scalar("""
                SELECT COUNT_BIG(*) FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t
                WHERE r.database_id = DB_ID() AND r.wait_type LIKE 'LCK%' AND t.text LIKE '%in[_]inbox%'
                """) < waiters)
            {
                await Task.Delay(10, deadline.Token);
            }
        }

        public override ValueTask DisposeAsync()
        {
            return _database.DisposeAsync();
        }
    }

    private sealed class Consumer : InboxConsumer
    {
        private readonly ServiceProvider _provider;
        private readonly ConsumePipeline _pipeline;

        internal Consumer(Database database, string name = "orders", bool outbox = true, bool inbox = false, bool retries = false,
            IsolationLevel? isolationLevel = null, IInterceptor? interceptor = null, string? connectionString = null,
            Action<DbContextOptionsBuilder>? configure = null, bool bufferDirectSends = false)
        {
            Control.Outbox = outbox;
            Control.AfterSave = context => AfterSave?.Invoke(context) ?? default;
            var services = new ServiceCollection();
            services.AddSingleton(Control);
            services.AddSingleton<Transport>();
            services.AddSingleton<ITransport>(static provider => provider.GetRequiredService<Transport>());
            services.AddSingleton<IMessageSerializer, Serializer>();

            if (outbox)
            {
                services.AddRelayerSqlServerEntityFrameworkCoreOutbox();
            }

            services.AddDbContext<OrdersContext>((provider, options) =>
            {
                if (configure is not null)
                {
                    configure(options);
                    return;
                }

                options.UseSqlServer(connectionString ?? database.ConnectionString, native =>
                {
                    if (retries)
                    {
                        native.EnableRetryOnFailure(3, TimeSpan.Zero, null);
                    }
                });

                if (outbox)
                {
                    options.AddRelayerSqlServerOutbox(provider, Database.Options);
                }

                if (interceptor is not null)
                {
                    options.AddInterceptors(interceptor);
                }
            });
            services.AddRelayer(relayer =>
            {
                relayer.Infrastructure().MessageTypes.Add<Probe>("efinbox.probe");
                relayer.AddTransport<object, object>("manual-1", transport => transport.Consume("source", consumer => consumer.Handler<Handler>()));
                relayer.AddTransport<Empty, Empty>("events", transport => transport.Send<Probe>("destination"));
            });
            _provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
            var declaration = new ConsumerBuilder<Empty>(new ServiceCollection(), new HandlerRegistry(), "source");
            declaration.SqlServerEntityFrameworkCore<OrdersContext>(name, inbox, inbox ? Database.Options : null, isolationLevel);
            var scopes = _provider.GetRequiredService<IServiceScopeFactory>();
            var messages = _provider.GetRequiredService<MessageTypeRegistry>();
            // The failure pipeline buffers direct sends. Without it, failures reach the test.
            var pipeline = bufferDirectSends
                ? new ConsumePipelineBuilder(scopes, messages, new Serializer(), new FailurePipeline(_provider, "events", "source", "orders", new()))
                : new ConsumePipelineBuilder(scopes, messages, new Serializer(), static (_, error, _) => ValueTask.FromException(error));
            _pipeline = pipeline.Handler(_provider.GetRequiredService<HandlerRegistry>().GetHandler<Probe, Handler>())
                .ConfigureConsumer(_provider, declaration.Build())
                .Settle(_ => Settlement?.Invoke() ?? default).Build();
        }

        internal Control Control
        {
            get;
        } = new();

        public override RelayerInstrumentation Instrumentation => _provider.GetRequiredService<RelayerInstrumentation>();

        public override int Invocations => Control.Invocations;

        public override int DirectSends => _provider.GetRequiredService<Transport>().Sends;

        public override async Task DeliverAsync(Guid messageId, CancellationToken cancellation = default)
        {
            using var context = _pipeline.RentContext(new ConsumeMessage
            {
                MessageType = new("efinbox.probe", 1),
                MessageId = messageId.ToString("D"),
                Body = new ReadOnlySequence<byte>(new byte[] { 1 })
            }, cancellation);
            await _pipeline.ProcessAsync(context);
        }

        public override ValueTask DisposeAsync()
        {
            return _provider.DisposeAsync();
        }
    }

    public sealed class Control
    {
        public int Invocations;
        public bool Outbox;
        public Func<MessageContext, ValueTask>? BeforeSave;
        public Func<MessageContext, ValueTask>? AfterSave;
        public Func<OrdersContext, ValueTask>? OnDispose;
    }

    public sealed class Handler(OrdersContext db, ISender sender, Control control) : IHandler<Probe>
    {
        public async ValueTask HandleAsync(Probe message, MessageContext context, CancellationToken cancellationToken)
        {
            var call = Interlocked.Increment(ref control.Invocations);

            if (control.BeforeSave is { } before)
            {
                await before(context);
            }

            db.Add(new Order { Id = Guid.CreateVersion7() });

            if (control.Outbox)
            {
                await sender.SendAsync(new Probe(call), cancellationToken);
            }

            await db.SaveChangesAsync(cancellationToken);

            if (control.AfterSave is { } after)
            {
                await after(context);
            }
        }
    }

    public sealed class OrdersContext(DbContextOptions<OrdersContext> options, Control control) : DbContext(options)
    {
        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder)
        {
            configurationBuilder.Conventions.Add(static _ => new InitializeRelationalModel());
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Order>().ToTable("orders").HasKey(static order => order.Id);
        }

        public override async ValueTask DisposeAsync()
        {
            await base.DisposeAsync();

            if (control.OnDispose is { } onDispose)
            {
                await onDispose(this);
            }
        }
    }

    public sealed class Order
    {
        public Guid Id
        {
            get; set;
        }
    }

    [Message("efinbox.probe")]
    public sealed record Probe(int Value);

    public sealed class Empty;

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
            return (TMessage)(object)new Probe(1);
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
            Interlocked.Add(ref Sends, messages.Length);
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
    }
}
