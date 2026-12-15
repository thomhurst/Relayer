using System.Buffers;
using System.Data;
using System.Data.Common;
using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.TestFixtures;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql.Tests;

[InheritsTests]
public class AdoNetInboxTests : InboxContractTests
{
    protected override async Task<InboxFixture> CreateFixtureAsync()
    {
        var database = new Database();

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

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Inbox_is_opt_in(bool inbox)
    {
        await using var database = new Database();
        await database.Start();
        await using var consumer = new Consumer(database, "orders", inbox);
        var id = Guid.CreateVersion7();
        await consumer.DeliverAsync(id);
        await consumer.DeliverAsync(id);
        await Assert.That(consumer.Invocations).IsEqualTo(inbox ? 1 : 2);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(inbox ? 1 : 2, inbox ? 1 : 0, inbox ? 1 : 2));
    }

    [Test]
    [Arguments("commit")]
    [Arguments("commit-async")]
    [Arguments("rollback")]
    [Arguments("rollback-async")]
    [Arguments("dispose")]
    [Arguments("dispose-async")]
    public async Task Handler_cannot_complete_the_owned_transaction(string action)
    {
        await using var database = new Database();
        await database.Start();
        await using var consumer = new Consumer(database, "orders");
        consumer.AfterSave = async context =>
        {
            var transaction = context.Services.GetRequiredService<PostgreSqlOutbox>().CurrentTransaction!;

            switch (action)
            {
                case "commit":
                    transaction.Commit();
                    break;
                case "commit-async":
                    await transaction.CommitAsync();
                    break;
                case "rollback":
                    transaction.Rollback();
                    break;
                case "rollback-async":
                    await transaction.RollbackAsync();
                    break;
                case "dispose":
                    transaction.Dispose();
                    break;
                case "dispose-async":
                    await transaction.DisposeAsync();
                    break;
            }
        };
        await Assert.That(async () => await consumer.DeliverAsync(Guid.CreateVersion7())).Throws<InvalidOperationException>();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(0, 0, 0));
    }

    [Test]
    [Arguments("bad")]
    [Arguments("00000000-0000-0000-0000-000000000000")]
    [Arguments("00000000-0000-4000-8000-000000000001")]
    public async Task Invalid_identity_fails_before_opening_database(string id)
    {
        await using var source = NpgsqlDataSource.Create("Host=unused");
        await using var provider = Services();
        var middleware = new PostgreSqlConsumer(source, "orders", true, IsolationLevel.Unspecified, provider.GetRequiredService<RelayerInstrumentation>());
        await Assert.That(async () => await middleware.InvokeAsync(new Context(provider, id), static _ => throw new InvalidOperationException("Handler ran")))
            .Throws<MessageEnvelopeException>();
    }

    [Test]
    public async Task Outbox_failure_rolls_back_inbox_and_business_work()
    {
        await using var database = new Database();
        await database.Start();
        await database.Execute($"ALTER TABLE {Table("outbox")} ADD CONSTRAINT reject_rows CHECK (attempts < 0)");
        await using var consumer = new Consumer(database, "orders");
        var id = Guid.CreateVersion7();
        await Assert.That(async () => await consumer.DeliverAsync(id)).Throws<PostgresException>();
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(0, 0, 0));
        await database.Execute($"ALTER TABLE {Table("outbox")} DROP CONSTRAINT reject_rows");
        await consumer.DeliverAsync(id);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Scope_disposal_cannot_change_committed_outcome(bool duplicate)
    {
        await using var database = new Database();
        await database.Start();
        await using var consumer = new Consumer(database, "orders");
        var id = Guid.CreateVersion7();

        if (duplicate)
        {
            await consumer.DeliverAsync(id);
        }

        consumer.Control.OnDispose = context => context.Features.GetRequired<ISettlementFeature>().Retry(TimeSpan.Zero);
        await Assert.That(async () => await consumer.DeliverAsync(id)).Throws<InvalidOperationException>();
        consumer.Control.OnDispose = null;
        await consumer.DeliverAsync(id);
        await Assert.That(consumer.Invocations).IsEqualTo(1);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    public async Task Consumer_identity_is_exact()
    {
        await using var database = new Database();
        await database.Start();
        var id = Guid.CreateVersion7();

        foreach (var name in new[] { "orders", "Orders", "orders ", "é" })
        {
            await using var consumer = new Consumer(database, name);
            await consumer.DeliverAsync(id);
            await consumer.DeliverAsync(id);
            await Assert.That(consumer.Invocations).IsEqualTo(1);
        }

        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(4, 4, 4));
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Swallowed_sql_error_fails_the_delivery_instead_of_losing_its_work(bool inbox, bool send)
    {
        await using var database = new Database();
        await database.Start();
        await using var consumer = new Consumer(database, "orders", inbox);
        consumer.Control.Send = send;
        consumer.AfterSave = async context =>
        {
            // PostgreSQL aborts the transaction here, and would answer COMMIT with ROLLBACK without an error.
            try
            {
                await Connection(context).ExecuteAsync("SELECT 1 / 0");
            }
            catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.DivisionByZero)
            {
            }
        };
        var settled = 0;
        consumer.Settlement = () =>
        {
            settled++;
            return default;
        };
        var id = Guid.CreateVersion7();
        var failure = await Assert.That(async () => await consumer.DeliverAsync(id)).Throws<PostgresException>();
        await Assert.That(failure!.SqlState).IsEqualTo(PostgresErrorCodes.InFailedSqlTransaction);
        await Assert.That(settled).IsEqualTo(0);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(0, 0, 0));

        consumer.AfterSave = null;
        await consumer.DeliverAsync(id);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, inbox ? 1 : 0, send ? 1 : 0));
    }

    [Test]
    public async Task Handler_can_recover_from_a_sql_error_with_a_savepoint()
    {
        await using var database = new Database();
        await database.Start();
        await using var consumer = new Consumer(database, "orders");
        consumer.Control.Send = false;
        consumer.AfterSave = async context =>
        {
            var connection = Connection(context);
            await connection.ExecuteAsync("SAVEPOINT attempt");
            await Assert.That(async () => await connection.ExecuteAsync("SELECT 1 / 0")).Throws<PostgresException>();
            await connection.ExecuteAsync("ROLLBACK TO SAVEPOINT attempt");
        };
        await consumer.DeliverAsync(Guid.CreateVersion7());
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 0));
    }

    [Test]
    [Arguments(IsolationLevel.ReadCommitted, "read committed")]
    [Arguments(IsolationLevel.RepeatableRead, "repeatable read")]
    [Arguments(IsolationLevel.Serializable, "serializable")]
    public async Task Handler_uses_the_selected_isolation_level(IsolationLevel level, string expected)
    {
        await using var database = new Database();
        await database.Start();
        await using var consumer = new Consumer(database, "orders", isolationLevel: level);
        string? actual = null;
        consumer.AfterSave = async context => actual = await Connection(context).ExecuteScalarAsync<string>("SHOW transaction_isolation");
        var id = Guid.CreateVersion7();
        await consumer.DeliverAsync(id);
        await consumer.DeliverAsync(id);
        await Assert.That(actual).IsEqualTo(expected);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    public async Task Each_tenant_scope_writes_to_its_own_schema()
    {
        await using var database = new Database();
        await database.Start();

        foreach (var schema in new[] { "first", "second" })
        {
            var options = new PostgreSqlOutboxOptions { Schema = schema };
            await database.Execute(PostgreSqlOutboxSchema.CreateScript(options));
        }

        var services = new ServiceCollection();
        services.AddRelayerTenancy();
        services.AddScoped<IOptionsSnapshot<PostgreSqlOutboxOptions>>(static provider =>
        {
            var tenant = provider.GetRequiredService<TenantContext>();
            var id = tenant.Id.ToString();
            var options = new PostgreSqlOutboxOptions { Schema = id, TenantBinding = new(tenant, id) };
            return new Snapshot(options);
        });
        await using var provider = Services(services: services);
        // Builds without a tenant, because one exists only in a delivery scope.
        _ = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), new Serializer(), static (_, error, _) => ValueTask.FromException(error))
            .Handler(provider.GetRequiredService<HandlerRegistry>().GetHandler<Probe, Handler>())
            .PostgreSql(database.Source, "orders", inbox: true).Build();
        var middleware = new PostgreSqlConsumer(database.Source, "orders", true, IsolationLevel.Unspecified,
            provider.GetRequiredService<RelayerInstrumentation>());
        var messageId = Guid.CreateVersion7().ToString("D");
        var calls = 0;

        foreach (var tenant in new[] { "first", "second", "first" })
        {
            await using var scope = provider.CreateAsyncScope();
            scope.ServiceProvider.GetRequiredService<TenantContext>().Id = new(tenant);
            await middleware.InvokeAsync(new Context(scope.ServiceProvider, messageId), _ =>
            {
                calls++;
                return default;
            });
        }

        await Assert.That(calls).IsEqualTo(2);
        await Assert.That(await database.Scalar("SELECT count(*) FROM first.relayer_inbox")).IsEqualTo(1L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM second.relayer_inbox")).IsEqualTo(1L);
    }

    [Test]
    public async Task Missing_outbox_registration_fails_when_the_pipeline_is_built()
    {
        await using var source = NpgsqlDataSource.Create("Host=unused");
        var services = new ServiceCollection();
        services.AddRelayer(static r => r.Infrastructure().MessageTypes.Add<Probe>("inbox.ado.probe"));
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
                provider.GetRequiredService<MessageTypeRegistry>(), new Serializer(), static (_, error, _) => ValueTask.FromException(error))
            .PostgreSql(source, "orders").Build())
            .Throws<InvalidOperationException>().WithMessageContaining("AddRelayerPostgreSqlOutbox");
    }

    [Test]
    public async Task Immediate_failure_retry_uses_a_fresh_scope()
    {
        await using var database = new Database();
        await database.Start();
        await using var consumer = new Consumer(database, "orders", retry: true);
        var scopes = new List<IServiceProvider>();
        consumer.AfterSave = context =>
        {
            scopes.Add(context.Services);
            return context.Attempt == 1 ? ValueTask.FromException(new InvalidOperationException("Retry the unit")) : default;
        };
        var id = Guid.CreateVersion7();
        await consumer.DeliverAsync(id);
        await consumer.DeliverAsync(id);
        await Assert.That(scopes.Count).IsEqualTo(2);
        await Assert.That(scopes[0]).IsNotSameReferenceAs(scopes[1]);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    public async Task Cancellation_while_waiting_for_duplicate_does_not_settle_or_repeat_work()
    {
        await using var database = new Database();
        await database.Start();
        await using var first = new Consumer(database, "orders");
        await using var second = new Consumer(database, "orders");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var cancellation = new CancellationTokenSource();
        first.AfterSave = async _ =>
        {
            entered.SetResult();
            await release.Task.WaitAsync(deadline.Token);
        };
        var settled = 0;
        second.Settlement = () =>
        {
            settled++;
            return default;
        };
        var id = Guid.CreateVersion7();
        var initial = first.DeliverAsync(id, deadline.Token);
        Task? waiting = null;

        try
        {
            await entered.Task.WaitAsync(deadline.Token);
            waiting = second.DeliverAsync(id, cancellation.Token);
            await database.WaitForContentionAsync();
            cancellation.Cancel();
            await Assert.That(async () => await waiting).Throws<OperationCanceledException>();
            await Assert.That(settled).IsEqualTo(0);
            await Assert.That(second.Invocations).IsEqualTo(0);
        }
        finally
        {
            cancellation.Cancel();
            release.TrySetResult();
            await initial;

            if (waiting is not null)
            {
                try
                {
                    await waiting;
                }
                catch (OperationCanceledException)
                {
                }
            }
        }

        await second.DeliverAsync(id);
        await Assert.That(await database.ReadStateAsync()).IsEqualTo(new DurableState(1, 1, 1));
    }

    [Test]
    [Arguments("")]
    [Arguments(" ")]
    [Arguments("\ud800")]
    public async Task Invalid_consumer_names_fail_during_composition(string name)
    {
        await using var source = NpgsqlDataSource.Create("Host=unused");
        await using var provider = Services();
        var builder = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), new Serializer(), static (_, error, _) => ValueTask.FromException(error));
        await Assert.That(() => builder.PostgreSql(source, name, inbox: true)).Throws<ArgumentException>();
        await Assert.That(() => builder.PostgreSql(source, "orders\0", inbox: true)).Throws<ArgumentException>();
    }

    private static DbConnection Connection(MessageContext context)
    {
        return context.Services.GetRequiredService<PostgreSqlOutbox>().CurrentTransaction!.Connection!;
    }

    private static string Table(string name)
    {
        return $"\"Case\"\"Inbox\".\"ado_{name}\"";
    }

    private static ServiceProvider Services(Control? control = null, IServiceCollection? services = null)
    {
        var tenancy = services is not null;
        services ??= new ServiceCollection();
        services.AddSingleton(control ?? new Control());
        services.AddSingleton<Transport>();
        services.AddSingleton<ITransport>(static sp => sp.GetRequiredService<Transport>());
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddScoped<ScopeObserver>();

        if (tenancy)
        {
            services.AddRelayerPostgreSqlOutbox();
        }
        else
        {
            services.AddRelayerPostgreSqlOutbox(Database.Options);
            // The consumer resolves the outbox on every delivery, so this creates the observer for duplicates too.
            services.AddScoped<PostgreSqlOutbox>(static provider =>
            {
                _ = provider.GetRequiredService<ScopeObserver>();
                return new(provider.GetRequiredService<IOptionsSnapshot<PostgreSqlOutboxOptions>>(),
                    provider.GetRequiredService<RelayerInstrumentation>());
            });
        }

        services.AddRelayer(r =>
        {
            r.Infrastructure().MessageTypes.Add<Probe>("inbox.ado.probe");
            new ConsumerBuilder<object>(r.Services, r.Infrastructure().Handlers, "manual").Handler<Handler>();
            r.AddTransport<Empty, Empty>("events", t => t.Send<Probe>("destination"));
        });
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    private sealed class Database : InboxFixture
    {
        internal static PostgreSqlOutboxOptions Options => new() { Schema = "Case\"Inbox", TablePrefix = "ado_" };

        private readonly PostgreSqlFixture _fixture = new();

        internal NpgsqlDataSource Source
        {
            get; private set;
        } = null!;

        internal async Task Start()
        {
            await _fixture.StartAsync();
            Source = NpgsqlDataSource.Create(_fixture.ConnectionString);
            await Execute(PostgreSqlOutboxSchema.CreateScript(Options) + "CREATE TABLE orders (id uuid PRIMARY KEY)");
        }

        internal async Task Execute(string sql)
        {
            await using var command = Source.CreateCommand(sql);
            await command.ExecuteNonQueryAsync();
        }

        internal async Task<long> Scalar(string sql)
        {
            await using var command = Source.CreateCommand(sql);
            return (long)(await command.ExecuteScalarAsync())!;
        }

        public override InboxConsumer Consumer(string name = "orders")
        {
            return new Consumer(this, name);
        }

        public override async Task<DurableState> ReadStateAsync()
        {
            return new(await Scalar("SELECT count(*) FROM orders"), await Scalar($"SELECT count(*) FROM {Table("inbox")}"),
                await Scalar($"SELECT count(*) FROM {Table("outbox")}"));
        }

        public override async Task WaitForContentionAsync()
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));

            while (true)
            {
                await using var command = Source.CreateCommand("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO %ado_inbox%' AND datname = current_database()");

                if ((long)(await command.ExecuteScalarAsync(timeout.Token))! > 0)
                {
                    return;
                }

                await Task.Delay(10, timeout.Token);
            }
        }

        public override async ValueTask DisposeAsync()
        {
            if (Source is not null)
            {
                await Source.DisposeAsync();
            }

            await _fixture.DisposeAsync();
        }
    }

    private sealed class Consumer : InboxConsumer
    {
        private readonly ServiceProvider _provider;
        private readonly ConsumePipeline _pipeline;

        internal Control Control
        {
            get;
        } = new();

        public Consumer(Database database, string name, bool inbox = true, bool retry = false,
            IsolationLevel isolationLevel = IsolationLevel.Unspecified)
        {
            _provider = Services(Control);
            Control.AfterSave = context => AfterSave?.Invoke(context) ?? default;
            var scopes = _provider.GetRequiredService<IServiceScopeFactory>();
            var messages = _provider.GetRequiredService<MessageTypeRegistry>();
            var builder = retry
                ? new ConsumePipelineBuilder(scopes, messages, new Serializer(), new FailurePipeline(_provider, "events", "source", name,
                    new()
                    {
                        RetryDelays = new[] { TimeSpan.Zero },
                        Jitter = 0
                    }))
                : new ConsumePipelineBuilder(scopes, messages, new Serializer(), static (_, error, _) => ValueTask.FromException(error));
            _pipeline = builder.Handler(_provider.GetRequiredService<HandlerRegistry>().GetHandler<Probe, Handler>())
                .PostgreSql(database.Source, name, inbox, isolationLevel)
                .Settle(_ => Settlement?.Invoke() ?? default).Build();
        }

        public override RelayerInstrumentation Instrumentation => _provider.GetRequiredService<RelayerInstrumentation>();

        public override int Invocations => Control.Invocations;

        public override int DirectSends => _provider.GetRequiredService<Transport>().Sends;

        public override async Task DeliverAsync(Guid messageId, CancellationToken cancellation = default)
        {
            using var context = _pipeline.RentContext(new ConsumeMessage
            {
                MessageType = new("inbox.ado.probe", 1),
                MessageId = messageId.ToString("D"),
                Body = new ReadOnlySequence<byte>(new byte[] { 1 })
            }, cancellation);
            // Resolve the observer even on duplicate paths so disposal ordering is exercised.
            Control.Context = context;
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
        public bool Send = true;
        public MessageContext? Context;
        public Func<MessageContext, ValueTask>? AfterSave;
        public Action<MessageContext>? OnDispose;
    }

    public sealed class ScopeObserver(Control control) : IDisposable
    {
        public void Dispose()
        {
            if (control.Context is { } context)
            {
                control.OnDispose?.Invoke(context);
            }
        }
    }

    public sealed class Handler(PostgreSqlOutbox outbox, ISender sender, Control control, ScopeObserver observer) : IHandler<Probe>
    {
        public async ValueTask HandleAsync(Probe message, MessageContext context, CancellationToken cancellationToken)
        {
            _ = observer;
            Interlocked.Increment(ref control.Invocations);
            await outbox.CurrentTransaction!.Connection!.ExecuteAsync("INSERT INTO orders VALUES (gen_random_uuid())");

            if (control.Send)
            {
                await sender.SendAsync(new Probe(1), cancellationToken);
            }

            if (control.AfterSave is { } after)
            {
                await after(context);
            }
        }
    }

    [Message("inbox.ado.probe")]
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

    private sealed class Context(IServiceProvider services, string id) : MessageContext
    {
        public override string MessageId => id;

        public override MessageType MessageType => new("inbox.ado.probe", 1);

        public override MessageHeaders Headers => MessageHeaders.Empty;

        public override int Attempt => 1;

        public override IServiceProvider Services => services;

        public override MessageFeatures Features
        {
            get;
        } = new();

        public override CancellationToken CancellationToken => default;
    }

    private sealed class Snapshot(PostgreSqlOutboxOptions options) : IOptionsSnapshot<PostgreSqlOutboxOptions>
    {
        public PostgreSqlOutboxOptions Value => options;

        public PostgreSqlOutboxOptions Get(string? name)
        {
            return options;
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
