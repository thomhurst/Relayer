using System.Diagnostics.Metrics;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Relayer.Pipeline;
using Relayer.Tests;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer.Tests;

[ClassDataSource<SqlServerFixture>(Shared = SharedType.PerTestSession)]
public sealed class FailureClassificationTests(SqlServerFixture database)
{
    private const byte Healthy = 1;
    private const byte Rejected = 0;

    [Test]
    [MatrixDataSource]
    public async Task Failed_send_follows_the_registered_classifier(
        [Matrix("direct", "maintenance", "ordered")] string mode, [Matrix("Retry", "DeadLetter", "Discard", "none")] string decision)
    {
        var data = await CreateStore();
        var ordered = mode == "ordered";
        var id = Guid.CreateVersion7();
        await Insert(data, id, Rejected, ordered);
        await data.Execute($"UPDATE {data.Table} SET attempts = 3, message_type = 'orders;v=3'");
        FailureAction? action = decision == "none" ? null : Enum.Parse<FailureAction>(decision);
        var observed = new Observation();
        var tenants = new TenantContextPool(1);
        using var instrumentation = new RelayerInstrumentation();
        long pending = 0, poison = 0;
        using var listener = new MeterListener();
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
        {
            if (instrument == instrumentation.OutboxPending)
            {
                Interlocked.Add(ref pending, value);
            }
            else
            {
                Interlocked.Add(ref poison, value);
            }
        });
        listener.EnableMeasurementEvents(instrumentation.OutboxPending);
        listener.EnableMeasurementEvents(instrumentation.OutboxPoison);
        instrumentation.AddOutboxPending(1);
        var transport = new Transport();

        await Dispatch(data, mode, transport, services =>
        {
            services.AddSingleton(instrumentation).AddScoped(_ => tenants.Rent());

            if (action is { } result)
            {
                services.AddScoped<IFailureClassifier>(scope => new ObservingClassifier(observed, result, scope));
            }
        });

        await Assert.That(transport.Singles).IsEqualTo(1);

        if (action is not null)
        {
            await Assert.That(observed.Error).IsTypeOf<RejectedSendException>();
            await Assert.That(observed.Id).IsEqualTo(id.ToString());
            await Assert.That(observed.Type).IsEqualTo(new MessageType("orders", 3));
            await Assert.That(observed.Attempt).IsEqualTo(4);
            await Assert.That(observed.Header).IsEqualTo("");
            await Assert.That(observed.Tenant).IsEqualTo("tenant-é");
            await Assert.That(observed.ScopeMatches).IsTrue();
            await Assert.That(observed.Disposed).IsTrue();
        }

        var retried = action is null or FailureAction.Retry;
        var dead = action == FailureAction.DeadLetter;
        // The attempt limit is one, so a retry that used it up would leave the pending state.
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(retried || (dead && ordered) ? 1L : 0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table} WHERE status = 'pending' AND attempts = 4 AND claim_token IS NULL AND deliver_at > DATEADD(second, 1, SYSUTCDATETIME())"))
            .IsEqualTo(retried ? 1L : 0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table} WHERE status = 'parked' AND attempts = 4 AND claim_token IS NULL"))
            .IsEqualTo(dead && ordered ? 1L : 0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.DeadTable(data.Options)} WHERE attempts = 4 AND last_error LIKE '%RejectedSendException%'")).IsEqualTo(dead ? 1L : 0L);
        // The broker did not accept a discarded message, so history must not report it as sent.
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.SentTable(data.Options)}")).IsEqualTo(0L);
        await Assert.That(pending).IsEqualTo(retried || (dead && ordered) ? 1L : 0L);
        await Assert.That(poison).IsEqualTo(dead ? 1L : 0L);
    }

    [Test]
    [Arguments("direct")]
    [Arguments("maintenance")]
    public async Task Failed_batch_dead_letters_only_the_rejected_message(string mode)
    {
        var data = await CreateStore();
        var rejected = Guid.CreateVersion7();
        await Insert(data, Guid.CreateVersion7(), Healthy);
        await Insert(data, rejected, Rejected);
        await Insert(data, Guid.CreateVersion7(), Healthy);
        var transport = new Transport();
        await Dispatch(data, mode, transport, services => services.AddSingleton(DeadLetterRejected()));
        await Assert.That(transport.Batches).IsEqualTo(1);
        await Assert.That(transport.Singles).IsEqualTo(3);
        await Assert.That(transport.Sent).IsEqualTo(2);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.DeadTable(data.Options)}")).IsEqualTo(1L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.DeadTable(data.Options)} WHERE id = 0x{rejected:N}")).IsEqualTo(1L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.SentTable(data.Options)}")).IsEqualTo(2L);
    }

    [Test]
    [MatrixDataSource]
    public async Task Send_error_after_a_failed_batch_is_logged_only_when_the_message_is_discarded(
        [Matrix("direct", "maintenance")] string mode,
        [Matrix(FailureAction.Retry, FailureAction.DeadLetter, FailureAction.Discard)] FailureAction action)
    {
        var data = await CreateStore();
        var rejected = Guid.CreateVersion7();
        await Insert(data, rejected, Rejected);
        await Insert(data, Guid.CreateVersion7(), Healthy);
        var logs = new LogCapture();
        var transport = new Transport();
        await Dispatch(data, mode, transport, services =>
                services.AddLogging(builder => builder.AddProvider(logs))
                    .AddSingleton<IFailureClassifier>(new CallbackClassifier(() => action)));
        await Assert.That(transport.Batches).IsEqualTo(1);
        await Assert.That(transport.Singles).IsEqualTo(2);
        var entries = logs.Take("Failed", "Discarded");
        await Assert.That(entries.Count).IsEqualTo(action == FailureAction.Discard ? 2 : 1);
        await Assert.That(entries[0].Event).IsEqualTo("Failed");
        await Assert.That(entries[0].Exception).IsTypeOf<TimeoutException>();

        if (action == FailureAction.Discard)
        {
            await Assert.That(entries[1].Event).IsEqualTo("Discarded");
            await Assert.That(entries[1].Level).IsEqualTo(LogLevel.Error);
            await Assert.That(entries[1].Exception).IsTypeOf<RejectedSendException>();
            await Assert.That(entries[1].Message).Contains(rejected.ToString());
        }
    }

    [Test]
    public async Task Discarded_ordered_message_lets_the_same_batch_continue()
    {
        var data = await CreateStore();
        await Insert(data, Guid.CreateVersion7(), Healthy, ordered: true);
        await Insert(data, Guid.CreateVersion7(), Rejected, ordered: true);
        await Insert(data, Guid.CreateVersion7(), Healthy, ordered: true);
        var transport = new Transport();
        await Dispatch(data, "ordered", transport, services =>
                services.AddSingleton<IFailureClassifier>(
                    new FailureClassifierBuilder().On<RejectedSendException>(FailureAction.Discard).Build()));
        await Assert.That(transport.Sent).IsEqualTo(2);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.DeadTable(data.Options)}")).IsEqualTo(0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.SentTable(data.Options)}")).IsEqualTo(2L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Dead_lettered_ordered_message_blocks_its_key_until_it_is_redriven_or_purged(bool purge)
    {
        var data = await CreateStore();
        await Insert(data, Guid.CreateVersion7(), Rejected, ordered: true);
        await Insert(data, Guid.CreateVersion7(), Healthy, ordered: true);
        var transport = new Transport();
        await Dispatch(data, "ordered", transport, services => services.AddSingleton(DeadLetterRejected()));
        await Assert.That(transport.Sent).IsEqualTo(0);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table} WHERE status = 'parked'")).IsEqualTo(1L);

        // The key stays blocked in a later pass.
        await Dispatch(data, "ordered", transport, services => services.AddSingleton(DeadLetterRejected()));
        await Assert.That(transport.Sent).IsEqualTo(0);

        await using var provider = new ServiceCollection().AddRelayerSqlServerDeadLetters("store", ConnectionString, data.Options).BuildServiceProvider();
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("store");
        await Assert.That(purge ? await manager.PurgeAsync("store") : await manager.RedriveAsync("store")).IsEqualTo(1);
        transport.Accepting = true;
        await Dispatch(data, "ordered", transport, services => services.AddSingleton(DeadLetterRejected()));
        await Assert.That(transport.Sent).IsEqualTo(purge ? 1 : 2);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(0L);
    }

    [Test]
    [MatrixDataSource]
    public async Task Failing_classifier_is_logged_and_the_send_is_retried(
        [Matrix("direct", "maintenance", "ordered")] string mode, [Matrix("classify", "create", "undefined")] string fault)
    {
        var data = await CreateStore();
        var ordered = mode == "ordered";
        var rejected = Guid.CreateVersion7();
        // An ordered batch stops at its failed row, so its healthy row comes first.
        await Insert(data, ordered ? Guid.CreateVersion7() : rejected, ordered ? Healthy : Rejected, ordered);
        await Insert(data, ordered ? rejected : Guid.CreateVersion7(), ordered ? Rejected : Healthy, ordered);
        var logs = new LogCapture();
        var transport = new Transport();
        await Dispatch(data, mode, transport, services =>
                services.AddLogging(builder => builder.AddProvider(logs))
                    .AddScoped<IFailureClassifier>(_ => fault == "create" ? throw new InvalidOperationException("classifier failed") : new CallbackClassifier(() => fault == "undefined" ? (FailureAction)42 : throw new InvalidOperationException("classifier failed"))));
        await Assert.That(transport.Sent).IsEqualTo(1);
        await Assert.That(logs.Take("ClassificationFailed").Select(static entry => (entry.Level, entry.Exception?.Message)))
            .IsEquivalentTo([(LogLevel.Error, (string?)(fault == "undefined" ? "IFailureClassifier returned an undefined FailureAction." : "classifier failed"))]);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(1L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table} WHERE id = 0x{rejected:N} AND status = 'pending' AND attempts = 1 AND deliver_at IS NOT NULL AND claim_token IS NULL AND last_error LIKE '%RejectedSendException%'"))
            .IsEqualTo(1L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.DeadTable(data.Options)}")).IsEqualTo(0L);
    }

    [Test]
    [MatrixDataSource]
    public async Task Claim_that_expires_while_classifying_leaves_the_message_for_recovery(
        [Matrix("direct", "maintenance", "ordered")] string mode,
        [Matrix(FailureAction.Retry, FailureAction.DeadLetter, FailureAction.Discard)] FailureAction action)
    {
        var data = await CreateStore();
        var ordered = mode == "ordered";
        await Insert(data, Guid.CreateVersion7(), Rejected, ordered);
        var transport = new Transport();

        async Task Run()
        {
            await Dispatch(data, mode, transport, services => services.AddSingleton<IFailureClassifier>(new CallbackClassifier(() =>
            {
                // The ordered and recovery transactions hold the row, so wait until the server's clock passes their claim.
                using var connection = new SqlConnection(ConnectionString);
                connection.Open();
                using var expire = new SqlCommand(mode == "direct"
                    ? $"UPDATE {data.Table} SET claim_expires_at = DATEADD(day, -1, SYSUTCDATETIME())"
                    : $"WHILE EXISTS (SELECT 1 FROM {data.Table} WITH (NOLOCK) WHERE claim_expires_at > SYSUTCDATETIME()) WAITFOR DELAY '00:00:00.050'", connection);
                expire.ExecuteNonQuery();
                return action;
            })), shortClaims: true);
        }

        if (ordered)
        {
            await Assert.That(Run).Throws<InvalidOperationException>().WithMessageContaining("claim expired");
        }
        else
        {
            await Run();
        }

        await Assert.That(transport.Singles).IsEqualTo(1);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table} WHERE status = 'pending' AND attempts = 0 AND deliver_at IS NULL AND last_error IS NULL")).IsEqualTo(1L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.DeadTable(data.Options)}")).IsEqualTo(0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.SentTable(data.Options)}")).IsEqualTo(0L);
    }

    [Test]
    [Arguments("maintenance")]
    [Arguments("ordered")]
    public async Task Failure_before_the_send_counts_towards_the_attempt_limit(string mode)
    {
        var data = await CreateStore();
        var ordered = mode == "ordered";
        await Insert(data, Guid.CreateVersion7(), Healthy, ordered);
        await data.Execute($"UPDATE {data.Table} SET transport = 'missing'");
        var classified = 0;
        await Dispatch(data, mode, new Transport(), services => services.AddSingleton<IFailureClassifier>(new CallbackClassifier(() =>
        {
            classified++;
            return FailureAction.Discard;
        })));
        await Assert.That(classified).IsEqualTo(0);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table}")).IsEqualTo(ordered ? 1L : 0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.DeadTable(data.Options)} WHERE attempts = 1 AND last_error LIKE '%missing%'")).IsEqualTo(1L);
    }

    [Test]
    [MatrixDataSource]
    public async Task RetrySendFailure_replaces_the_registered_classifier(
        [Matrix("direct", "maintenance", "ordered")] string mode, [Matrix(true, false)] bool retry)
    {
        var data = await CreateStore(_ => retry);
        await Insert(data, Guid.CreateVersion7(), Rejected, mode == "ordered");
        var classified = 0;
        await Dispatch(data, mode, new Transport(), services => services.AddSingleton<IFailureClassifier>(new CallbackClassifier(() =>
        {
            classified++;
            return FailureAction.Discard;
        })));
        await Assert.That(classified).IsEqualTo(0);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {data.Table} WHERE status = 'pending' AND deliver_at IS NOT NULL")).IsEqualTo(retry ? 1L : 0L);
        await Assert.That(await Scalar($"SELECT COUNT_BIG(*) FROM {SqlServerOutboxSchema.DeadTable(data.Options)} WHERE attempts = 1")).IsEqualTo(retry ? 0L : 1L);
    }

    private string ConnectionString => new SqlConnectionStringBuilder(database.ConnectionString) { InitialCatalog = "master" }.ConnectionString;

    // An attempt limit of one shows whether a failed send used it up.
    private async Task<StoreData> CreateStore(Func<Exception, bool>? retrySendFailure = null)
    {
        var data = new StoreData(database, new()
        {
            TablePrefix = TestContext.Current!.Isolation.GetIsolatedName("classify") + "_",
            Lanes = 1,
            MaxDispatchAttempts = 1,
            RetrySendFailure = retrySendFailure,
            RetainSentMessages = true
        });
        await data.Create();
        return data;
    }

    private static IFailureClassifier DeadLetterRejected()
    {
        return new FailureClassifierBuilder().On<RejectedSendException>(FailureAction.DeadLetter).Build();
    }

    // Uses the public registrations, so the workers get their classifier the way an application's workers do.
    private async Task Dispatch(StoreData data, string mode, Transport transport, Action<IServiceCollection> configure,
        bool shortClaims = false)
    {
        var services = new ServiceCollection().AddLogging().AddSingleton<ITransport>(transport);
        configure(services);
        var store = data.Options;

        if (mode == "ordered")
        {
            var options = new SqlServerOrderedDispatchOptions
            {
                TablePrefix = store.TablePrefix,
                Lanes = 1,
                MaxDispatchAttempts = 1,
                RetrySendFailure = store.RetrySendFailure,
                RetainSentMessages = true,
                LeaseDuration = shortClaims ? TimeSpan.FromSeconds(1) : TimeSpan.FromSeconds(30),
                PollInterval = TimeSpan.FromMilliseconds(100)
            };
            services.AddRelayerSqlServerOrderedDispatch("store", ConnectionString, options);

            if (shortClaims)
            {
                // The worker admits sends only in the first quarter of its lease. A stopped clock keeps a slow server from using that up.
                services.AddKeyedSingleton<SqlServerOrderedDispatcher>("store", (provider, _) => new(ConnectionString, options, [transport],
                    NullLogger<SqlServerOrderedDispatcher>.Instance, new StoppedClock(), scopes: provider.GetRequiredService<IServiceScopeFactory>()));
            }
        }
        else if (mode == "maintenance")
        {
            services.AddRelayerSqlServerMaintenance("store", ConnectionString, new SqlServerMaintenanceOptions
            {
                TablePrefix = store.TablePrefix,
                MaxDispatchAttempts = 1,
                RetrySendFailure = store.RetrySendFailure,
                RetainSentMessages = true,
                RecoveryDelay = TimeSpan.Zero,
                ClaimDuration = shortClaims ? TimeSpan.FromSeconds(1) : TimeSpan.FromSeconds(30)
            });
        }
        else
        {
            services.AddRelayerSqlServerDirectDispatch("store", ConnectionString, store);
        }

        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        if (mode == "ordered")
        {
            // Another instance's lease must not hold back this pass.
            await data.Execute($"UPDATE {SqlServerOutboxSchema.OrderedLeaseTable(data.Options)} SET expires_at = DATEADD(second, -1, SYSUTCDATETIME())");
            await provider.GetRequiredKeyedService<SqlServerOrderedDispatcher>("store").DispatchLaneAsync(0, default);
            return;
        }

        if (mode == "maintenance")
        {
            var maintenance = provider.GetRequiredKeyedService<SqlServerMaintenanceWorker>("store");

            try
            {
                await maintenance.SweepAsync();
            }
            finally
            {
                await maintenance.ReleaseAsync();
            }

            return;
        }

        var rows = new OutboxRecord[8];
        var count = await data.Store().ReadPendingAsync(new(null, DateTimeOffset.UtcNow), rows, default);
        var committed = new List<BufferedOutboxMessage>();

        for (var i = 0; i < count; i++)
        {
            committed.Add(new());
            committed[i].Copy(rows[i], 1, unordered: true);
        }

        var worker = provider.GetRequiredKeyedService<SqlServerDirectDispatcher>("store");
        worker.Committed(committed, count);
        await worker.StartAsync(default);
        // Stopping drains the queued commit.
        await worker.StopAsync(default);
    }

    private static async Task Insert(StoreData data, Guid id, byte body, bool ordered = false)
    {
        await data.Insert(id, DateTimeOffset.UtcNow.AddDays(-1), ordered ? 0 : null, orderedHeaders: ordered);
        await data.Execute($"UPDATE {data.Table} SET body = 0x{body:X2}{(ordered ? "" : ", ordering_key = NULL")} WHERE id = 0x{id:N}");
    }

    private async Task<long> Scalar(string sql)
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private sealed class RejectedSendException : Exception;

    private sealed class StoppedClock : TimeProvider
    {
        public override long GetTimestamp()
        {
            return 0;
        }
    }

    private sealed class Observation
    {
        internal Exception? Error;
        internal string? Id;
        internal MessageType Type;
        internal int Attempt;
        internal string? Header;
        internal string? Tenant;
        internal bool ScopeMatches;
        internal bool Disposed;
    }

    private sealed class ObservingClassifier(Observation observed, FailureAction action, IServiceProvider services) : IFailureClassifier, IDisposable
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            observed.Error = exception;
            observed.Id = context.MessageId;
            observed.Type = context.MessageType;
            observed.Attempt = context.Attempt;
            observed.Header = context.Headers.TryGetValue("empty", out var header) ? header.ToString() : null;
            observed.Tenant = context.Services.GetRequiredService<TenantContext>().Id.ToString();
            observed.ScopeMatches = ReferenceEquals(context.Services, services);
            return action;
        }

        public void Dispose()
        {
            observed.Disposed = true;
        }
    }

    private sealed class CallbackClassifier(Func<FailureAction> classify) : IFailureClassifier
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            return classify();
        }
    }

    // Rejects messages by their body. A batch with a rejected message fails without sending anything.
    private sealed class Transport : ITransport
    {
        internal int Batches;
        internal int Singles;
        internal int Sent;
        internal bool Accepting;

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true,
                MaxBatchSize = 8
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Singles++;

            if (!Accepting && message.Body.Span[0] == Rejected)
            {
                throw new RejectedSendException();
            }

            Sent++;
            return ValueTask.CompletedTask;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            Batches++;
            // Differs from the error of a single send, so tests can tell which one was logged.
            throw new TimeoutException("batch failed");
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
            return ValueTask.CompletedTask;
        }
    }
}
