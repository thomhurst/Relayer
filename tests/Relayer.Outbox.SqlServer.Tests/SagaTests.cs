using System.Buffers;
using System.Data.Common;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.PostgreSql.Tests;
using Relayer.Pipeline;
using Relayer.Sagas.EntityFrameworkCore;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer.Tests;

[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public class SagaTests(SqlServerFixture server)
{
    private static readonly Guid s_processId = new("018f0000-0000-7000-8000-000000000001");

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task State_inbox_and_sends_commit_together_and_redelivery_skips_transition(bool nativeRetries)
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database, nativeRetries: nativeRetries);
        // READPAST skips the open transaction's rows, so only committed work counts.
        consumer.Control.AfterSave = async _ => await AssertCounts(database, 0, 0, 0);
        var id = Guid.CreateVersion7();
        await consumer.DeliverAsync(id);
        await consumer.DeliverAsync(id);
        await AssertCounts(database, 1, 1, 1);
        await Assert.That(consumer.Control.Transitions).IsEqualTo(1);
        await Assert.That(consumer.DirectSends).IsEqualTo(0);
    }

    [Test]
    [Arguments("handler")]
    [Arguments("cancel")]
    [Arguments("retry")]
    [Arguments("deadletter")]
    [Arguments("outbox")]
    public async Task Failure_after_state_save_rolls_back_entire_transition(string failure)
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database);
        using var cancellation = new CancellationTokenSource();
        consumer.Control.AfterSave = context =>
        {
            switch (failure)
            {
                case "handler":
                    throw new InvalidOperationException("Transition failed after save.");
                case "cancel":
                    cancellation.Cancel();
                    break;
                case "retry":
                    context.Features.GetRequired<ISettlementFeature>().Retry(TimeSpan.Zero);
                    break;
                case "deadletter":
                    context.Features.GetRequired<ISettlementFeature>().DeadLetter("Rejected");
                    break;
            }

            return default;
        };

        if (failure == "outbox")
        {
            await database.Execute("ALTER TABLE [relayer_outbox] ADD CONSTRAINT reject_rows CHECK (attempts < 0)");
        }

        var id = Guid.CreateVersion7();

        switch (failure)
        {
            case "handler":
                await Assert.That(async () => await consumer.DeliverAsync(id)).Throws<InvalidOperationException>();
                break;
            case "cancel":
                await Assert.That(async () => await consumer.DeliverAsync(id, cancellation.Token)).Throws<OperationCanceledException>();
                break;
            case "outbox":
                await Assert.That(async () => await consumer.DeliverAsync(id)).Throws<SqlException>();
                break;
            default:
                await consumer.DeliverAsync(id);
                break;
        }

        await AssertCounts(database, 0, 0, 0);

        if (failure == "outbox")
        {
            await database.Execute("ALTER TABLE [relayer_outbox] DROP CONSTRAINT reject_rows");
        }

        consumer.Control.AfterSave = null;
        await consumer.DeliverAsync(id);
        await AssertCounts(database, 1, 1, 1);
        await Assert.That(consumer.Control.Transitions).IsEqualTo(2);
    }

    [Test]
    [Arguments(false, false, false)]
    [Arguments(true, false, false)]
    [Arguments(true, true, false)]
    [Arguments(false, false, true)]
    [Arguments(true, false, true)]
    public async Task Concurrent_creation_and_updates_retry_whole_transition_without_duplicate_sends(bool existing, bool sendOnly, bool nativeRetries)
    {
        await using var database = await StartAsync();

        if (existing)
        {
            await InsertState(database);
        }

        await using var firstConsumer = new Consumer(database, failureRetries: true, nativeRetries: nativeRetries);
        await using var secondConsumer = new Consumer(database, failureRetries: true, nativeRetries: nativeRetries);
        var firstControl = firstConsumer.Control;
        var secondControl = secondConsumer.Control;
        firstControl.SendOnly = secondControl.SendOnly = sendOnly;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var firstLoaded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondLoaded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstCommitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        firstControl.AfterLoad = async () =>
        {
            firstLoaded.TrySetResult();
            await releaseFirst.Task.WaitAsync(timeout.Token);
        };
        secondControl.AfterLoad = async () =>
        {
            if (secondControl.Contexts.Count == 1)
            {
                secondLoaded.TrySetResult();
                await firstCommitted.Task.WaitAsync(timeout.Token);
            }
        };
        var first = firstConsumer.DeliverAsync(Guid.CreateVersion7(), timeout.Token);
        Task? second = null;

        try
        {
            await firstLoaded.Task.WaitAsync(timeout.Token);
            second = secondConsumer.DeliverAsync(Guid.CreateVersion7(), timeout.Token);
            await secondLoaded.Task.WaitAsync(timeout.Token);
            releaseFirst.TrySetResult();
            await first;
            firstCommitted.TrySetResult();
            await second;
        }
        finally
        {
            releaseFirst.TrySetResult();
            firstCommitted.TrySetResult();
            await Task.WhenAll(first, second ?? Task.CompletedTask);
        }

        await AssertCounts(database, sendOnly ? 0 : 2, 2, 2);
        await Assert.That(await database.Scalar("SELECT COUNT_BIG(*) FROM [processes]")).IsEqualTo(1L);
        await Assert.That(secondControl.Contexts.Count).IsEqualTo(2);
        await Assert.That(secondControl.Contexts[0]).IsNotSameReferenceAs(secondControl.Contexts[1]);
        await Assert.That(secondControl.Errors.Count).IsEqualTo(1);

        if (existing)
        {
            await Assert.That(secondControl.Errors[0]).IsTypeOf<DbUpdateConcurrencyException>();
        }
        else
        {
            // 2627 is SQL Server's primary key violation.
            var error = secondControl.Errors[0] as DbUpdateException;
            await Assert.That((error?.InnerException as SqlException)?.Number).IsEqualTo(2627);
        }

        await Assert.That(firstConsumer.DirectSends + secondConsumer.DirectSends).IsEqualTo(0);
    }

    [Test]
    public async Task Native_strategy_replays_a_transient_failure_with_fresh_state()
    {
        await using var database = await StartAsync();
        await InsertState(database);
        await using var consumer = new Consumer(database, nativeRetries: true);
        var control = consumer.Control;
        control.AfterSave = _ => control.Transitions == 1
            ? ValueTask.FromException(new TimeoutException("Injected transient failure"))
            : default;
        await consumer.DeliverAsync(Guid.CreateVersion7());
        await Assert.That(control.Transitions).IsEqualTo(2);
        await Assert.That(control.Contexts[0]).IsNotSameReferenceAs(control.Contexts[1]);
        await AssertCounts(database, 1, 1, 1);
    }

    [Test]
    public async Task Native_strategy_does_not_repeat_a_transition_whose_commit_response_was_lost()
    {
        await using var database = await StartAsync();
        var fault = new LostCommitResponse();
        await using var consumer = new Consumer(database, nativeRetries: true, interceptor: fault);
        await consumer.DeliverAsync(Guid.CreateVersion7());
        await Assert.That(fault.Commits).IsEqualTo(1);
        await Assert.That(consumer.Control.Transitions).IsEqualTo(1);
        await AssertCounts(database, 1, 1, 1);
    }

    [Test]
    public async Task Timeout_is_scheduled_in_the_transition_transaction()
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database);
        consumer.Control.DeliverAt = DateTimeOffset.UtcNow.AddDays(1);
        consumer.Control.AfterSave = static _ => throw new InvalidOperationException("Transition failed after save.");
        var id = Guid.CreateVersion7();
        await Assert.That(async () => await consumer.DeliverAsync(id)).Throws<InvalidOperationException>();
        await AssertCounts(database, 0, 0, 0);
        consumer.Control.AfterSave = null;
        await consumer.DeliverAsync(id);
        await AssertCounts(database, 1, 1, 1);
        await Assert.That(await database.Scalar("SELECT COUNT_BIG(*) FROM [relayer_outbox] WHERE deliver_at > DATEADD(hour, 23, SYSUTCDATETIME())")).IsEqualTo(1L);
    }

    [Test]
    public async Task Completed_process_is_retained_and_later_messages_do_not_transition()
    {
        await using var database = await StartAsync();
        await using var consumer = new Consumer(database);
        consumer.Control.Complete = true;
        await consumer.DeliverAsync(Guid.CreateVersion7());
        await consumer.DeliverAsync(Guid.CreateVersion7());
        await AssertCounts(database, 1, 2, 1);
        await Assert.That(consumer.Control.Transitions).IsEqualTo(1);
        await Assert.That(await database.Scalar("SELECT COUNT_BIG(*) FROM [processes] WHERE [IsCompleted] = 1")).IsEqualTo(1L);
    }

    // Validation runs at composition; nothing in these tests opens a connection.
    [Test]
    [Arguments("outbox", "Saga consumers require AddRelayerSqlServerOutbox")]
    [Arguments("provider", "Configure UseSqlServer on this DbContext")]
    [Arguments("unmapped", "Map saga state")]
    [Arguments("key", "Saga state requires Id as its sole primary key with ValueGeneratedNever")]
    [Arguments("version", "Property(s => s.Version).IsRowVersion()")]
    [Arguments("binary", "Property(s => s.Version).IsRowVersion()")]
    public async Task Invalid_native_configuration_fails_at_composition(string model, string error)
    {
        var database = new SqlServerTestDatabase(server, "saga");
        await Assert.That(() => new Consumer(database, model)).Throws<InvalidOperationException>().WithMessageContaining(error);
    }

    [Test]
    public async Task Timestamp_synonym_is_accepted_and_an_unusable_consumer_name_is_rejected()
    {
        var database = new SqlServerTestDatabase(server, "saga");
        await using var consumer = new Consumer(database, "timestamp");
        await Assert.That(() => new Consumer(database, name: "process ")).Throws<ArgumentException>();
    }

    private async Task<SqlServerTestDatabase> StartAsync()
    {
        var database = new SqlServerTestDatabase(server, "saga");

        try
        {
            await database.Create();
            await database.Execute(SqlServerOutboxSchema.CreateScript() +
                "; CREATE TABLE [processes] ([Id] uniqueidentifier PRIMARY KEY, [Count] int NOT NULL, [IsCompleted] bit NOT NULL, [Version] rowversion NOT NULL)");
            return database;
        }
        catch
        {
            await database.DisposeAsync();
            throw;
        }
    }

    private static Task InsertState(SqlServerTestDatabase database)
    {
        return database.Execute($"INSERT INTO [processes] ([Id], [Count], [IsCompleted]) VALUES ('{s_processId}', 0, 0)");
    }

    private static async Task AssertCounts(SqlServerTestDatabase database, long state, long inbox, long outbox)
    {
        await Assert.That(await database.Scalar("SELECT CAST(COALESCE(SUM([Count]), 0) AS bigint) FROM [processes] WITH (READPAST)")).IsEqualTo(state);
        await Assert.That(await database.Scalar("SELECT COUNT_BIG(*) FROM [relayer_inbox] WITH (READPAST)")).IsEqualTo(inbox);
        await Assert.That(await database.Scalar("SELECT COUNT_BIG(*) FROM [relayer_outbox] WITH (READPAST)")).IsEqualTo(outbox);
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

    private sealed class Consumer : IAsyncDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly ConsumePipeline _pipeline;

        internal Consumer(SqlServerTestDatabase database, string model = "valid", string name = "process", bool failureRetries = false,
            bool nativeRetries = false, IInterceptor? interceptor = null)
        {
            Control.Model = model;
            var services = new ServiceCollection();
            services.AddSingleton(Control);
            services.AddSingleton<Transport>();
            services.AddSingleton<ITransport>(static provider => provider.GetRequiredService<Transport>());
            services.AddSingleton<IMessageSerializer, Serializer>();
            services.AddRelayerSqlServerEntityFrameworkCoreOutbox();
            // Enables scheduled sends. These tests do not start the host, so the worker never runs.
            services.AddRelayerSqlServerMaintenance("saga", database.ConnectionString);
            services.AddDbContext<Context>((provider, options) =>
            {
                // Each model variant needs its own cached model.
                options.EnableServiceProviderCaching(false);

                if (model == "provider")
                {
                    options.UseNpgsql("Host=unused");
                    return;
                }

                options.UseSqlServer(database.ConnectionString, native =>
                {
                    if (nativeRetries)
                    {
                        native.EnableRetryOnFailure(3, TimeSpan.Zero, null);
                    }
                });

                if (model != "outbox")
                {
                    options.AddRelayerSqlServerOutbox(provider);
                }

                if (interceptor is not null)
                {
                    options.AddInterceptors(interceptor);
                }
            });
            services.AddRelayer(relayer =>
            {
                relayer.Infrastructure().MessageTypes.Add<Probe>("sqlsaga.probe");
                relayer.AddTransport<object, object>("manual-1", transport => transport.Consume("source", consumer => consumer.Handler<Process>()));
                relayer.AddTransport<Empty, Empty>("events", transport => transport.Send<Probe>("destination"));
            });
            _provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

            try
            {
                var declaration = new ConsumerBuilder<Empty>(new ServiceCollection(), new HandlerRegistry(), "source");
                declaration.SqlServerSaga<Context, State>(name);
                declaration.ConfigurePipeline(pipeline => pipeline.Use(new AfterSave(Control)));
                var scopes = _provider.GetRequiredService<IServiceScopeFactory>();
                var messages = _provider.GetRequiredService<MessageTypeRegistry>();
                var pipeline = failureRetries
                    ? new ConsumePipelineBuilder(scopes, messages, new Serializer(),
                        new FailurePipeline(_provider, "events", "source", "process", new()
                        {
                            RetryDelays = new[] { TimeSpan.Zero },
                            Jitter = 0
                        }),
                        new Classifier(Control))
                    : new ConsumePipelineBuilder(scopes, messages, new Serializer(), static (_, error, _) => ValueTask.FromException(error));
                _pipeline = pipeline.Handler(_provider.GetRequiredService<HandlerRegistry>().GetHandler<Probe, Process>())
                    .ConfigureConsumer(_provider, declaration.Build()).Build();
            }
            catch
            {
                _provider.Dispose();
                throw;
            }
        }

        internal Control Control
        {
            get;
        } = new();

        internal int DirectSends => _provider.GetRequiredService<Transport>().Sends;

        internal async Task DeliverAsync(Guid messageId, CancellationToken cancellation = default)
        {
            using var context = _pipeline.RentContext(new ConsumeMessage
            {
                MessageType = new("sqlsaga.probe", 1),
                MessageId = messageId.ToString("D"),
                Body = new ReadOnlySequence<byte>(new byte[] { 1 })
            }, cancellation);
            await _pipeline.ProcessAsync(context);
        }

        public ValueTask DisposeAsync()
        {
            return _provider.DisposeAsync();
        }
    }

    public sealed class State : SqlServerSagaData
    {
        public int Count
        {
            get; set;
        }
    }

    [Message("sqlsaga.probe")]
    public sealed record Probe;

    public sealed class Empty;

    public sealed class Control
    {
        public int Transitions;
        public bool Complete, SendOnly;
        public DateTimeOffset? DeliverAt;
        public string Model = "valid";
        public Func<ValueTask>? AfterLoad;
        public Func<MessageContext, ValueTask>? AfterSave;

        public List<DbContext> Contexts
        {
            get;
        } = [];

        public List<Exception> Errors
        {
            get;
        } = [];
    }

    public sealed class Process(Context database, ISender sender, Control control) : EntityFrameworkCoreSaga<Context, State, Probe>(database)
    {
        protected override async ValueTask<State?> LoadAsync(Probe message, CancellationToken cancellationToken)
        {
            control.Contexts.Add(Database);
            var state = await Database.Set<State>().SingleOrDefaultAsync(s => s.Id == s_processId, cancellationToken);

            if (control.AfterLoad is { } after)
            {
                await after();
            }

            return state;
        }

        protected override State Create(Probe message)
        {
            return new()
            {
                Id = s_processId
            };
        }

        protected override async ValueTask TransitionAsync(State state, Probe message, MessageContext context, CancellationToken cancellationToken)
        {
            control.Transitions++;

            if (!control.SendOnly)
            {
                state.Count++;
            }

            state.IsCompleted = control.Complete;
            await sender.SendAsync(message, options => options.DeliverAt = control.DeliverAt, cancellationToken);
        }
    }

    public sealed class Context(DbContextOptions<Context> options, Control control) : DbContext(options)
    {
        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder)
        {
            configurationBuilder.Conventions.Add(static _ => new InitializeRelationalModel());
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            if (control.Model == "unmapped")
            {
                return;
            }

            var state = modelBuilder.Entity<State>().ToTable("processes");
            state.HasKey(s => s.Id);

            if (control.Model != "key")
            {
                state.Property(s => s.Id).ValueGeneratedNever();
            }

            switch (control.Model)
            {
                case "version":
                    break;
                case "binary":
                    // Generated and checked by EF, but SQL Server does not change it on update.
                    state.Property(s => s.Version).IsConcurrencyToken().ValueGeneratedOnAddOrUpdate().HasColumnType("binary(8)");
                    break;
                case "timestamp":
                    state.Property(s => s.Version).IsRowVersion().HasColumnType("timestamp");
                    break;
                default:
                    state.Property(s => s.Version).IsRowVersion();
                    break;
            }
        }
    }

    private sealed class AfterSave(Control control) : IConsumeMiddleware
    {
        public async ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
        {
            await next(context);

            if (control.AfterSave is { } after)
            {
                await after(context);
            }
        }
    }

    private sealed class Classifier(Control control) : IFailureClassifier
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            control.Errors.Add(exception);
            return FailureAction.Retry;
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
            return (TMessage)(object)new Probe();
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
