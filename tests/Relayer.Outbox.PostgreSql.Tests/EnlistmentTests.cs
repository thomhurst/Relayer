using System.Buffers;
using System.Data;
using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.ChangeTracking;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.PostgreSql;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql.Tests;

public class EnlistmentTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Ordinary_saves_defer_state_until_a_transaction_can_enlist(bool synchronous)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<EntityFrameworkCoreOutbox>();

        for (var i = 1; i <= 2; i++)
        {
            db.Add(new Order { Id = i });

            if (synchronous)
            {
                db.SaveChanges();
            }
            else
            {
                await db.SaveChangesAsync();
            }

            await Assert.That(outbox.Find(db)).IsNull();
        }

        await using (var empty = await db.Database.BeginTransactionAsync())
        {
            await empty.CommitAsync();
        }

        await Assert.That(outbox.IsActive).IsFalse();
        await using var transaction = await db.Database.BeginTransactionAsync();
        await scope.ServiceProvider.GetRequiredService<ISender>().SendViaOutboxAsync(new Probe(3));
        await transaction.CommitAsync();
        await Assert.That(await database.Count()).IsEqualTo(1);
        await Assert.That(outbox.IsActive).IsFalse();
    }

    [Test]
    public async Task Orders_model_has_relational_metadata_before_first_save()
    {
        var options = new DbContextOptionsBuilder<OrdersContext>()
            .UseNpgsql("Host=unused")
            .EnableServiceProviderCaching(false)
            .Options;
        await using var context = new OrdersContext(options);

        await Assert.That(context.Model.FindRuntimeAnnotationValue(RelationalAnnotationNames.RelationalModel)).IsNotNull();
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task Pooled_outbox_options_reject_root_captured_interceptors(bool factory, bool warmCache)
    {
        if (warmCache)
        {
            var unpooledServices = new ServiceCollection().AddRelayerEntityFrameworkCoreOutbox();
            unpooledServices.AddDbContext<OrdersContext>((sp, options) =>
                options.UseNpgsql("Host=unused").AddRelayerOutbox(sp));
            await using var unpooledProvider = unpooledServices.BuildServiceProvider();
            await using var unpooledScope = unpooledProvider.CreateAsyncScope();
            using var unpooled = unpooledScope.ServiceProvider.GetRequiredService<OrdersContext>();
            // Warm EF's shared internal provider before checking pooled options. Extension.Validate
            // alone does not run again on a cache hit. Neither initialization opens a connection.
            _ = unpooled.Model;
        }

        var services = new ServiceCollection().AddRelayerEntityFrameworkCoreOutbox();

        if (factory)
        {
            services.AddPooledDbContextFactory<OrdersContext>((sp, options) =>
                options.UseNpgsql("Host=unused").AddRelayerOutbox(sp));
        }
        else
        {
            services.AddDbContextPool<OrdersContext>((sp, options) =>
                options.UseNpgsql("Host=unused").AddRelayerOutbox(sp));
        }
        // Without scope validation EF can build the options, but must not silently capture a root coordinator.
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = false });
        await using var scope = provider.CreateAsyncScope();
        await Assert.That(() =>
        {
            using var context = scope.ServiceProvider.GetRequiredService<OrdersContext>();
            _ = context.Model;
        }).Throws<InvalidOperationException>().WithMessageContaining("current ISender scope");
    }

    [Test]
    public async Task Root_provider_cannot_configure_outbox_interceptors_without_scope_validation()
    {
        var services = new ServiceCollection().AddRelayerEntityFrameworkCoreOutbox();
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = false });
        await Assert.That(() => new DbContextOptionsBuilder().UseNpgsql("Host=unused").AddRelayerOutbox(provider))
            .Throws<InvalidOperationException>().WithMessageContaining("current ISender scope");
        await using var scope = provider.CreateAsyncScope();
        var options = new DbContextOptionsBuilder<OrdersContext>().UseNpgsql("Host=unused")
            .AddRelayerOutbox(scope.ServiceProvider);
        using var context = new OrdersContext(options.Options);
        _ = context.Model;
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Implicit_save_change_detection_failure_discards_outbox_on_disposal_or_next_save(bool synchronous, bool disposeSelection)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        using var selection = db.EnlistRelayerOutbox();
        db.Add(new Order { Id = 1 });
        await selection.EnqueueAsync(new Probe(1));

        db.ChangeTracker.DetectingAllChanges += FailChangeDetection;

        if (synchronous)
        {
            await Assert.That(() => db.SaveChanges()).Throws<InvalidOperationException>().WithMessageContaining("Change detection failed");
        }
        else
        {
            await Assert.That(() => db.SaveChangesAsync()).Throws<InvalidOperationException>().WithMessageContaining("Change detection failed");
        }

        db.ChangeTracker.DetectingAllChanges -= FailChangeDetection;

        if (disposeSelection)
        {
            selection.Dispose();
            await Assert.That(db.Database.CurrentTransaction).IsNull();
        }

        db.ChangeTracker.Clear();
        db.Add(new Order { Id = 2 });

        if (synchronous)
        {
            db.SaveChanges();
        }
        else
        {
            await db.SaveChangesAsync();
        }

        await Assert.That(db.Database.CurrentTransaction).IsNull();
        await Assert.That(await database.Scalar("SELECT \"Id\"::bigint FROM orders")).IsEqualTo(2L);
        await Assert.That(await database.Count()).IsEqualTo(0L);

        static void FailChangeDetection(object? sender, DetectChangesEventArgs args)
        {
            throw new InvalidOperationException("Change detection failed.");
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Implicit_saves_and_explicit_commits_are_atomic_and_batched(bool synchronous)
    {
        await using var database = new Database();
        await database.Start();
        await using var schedulerSource = NpgsqlDataSource.Create(database.ConnectionString);
        await using var provider = database.Services(schedulerSource: schedulerSource);
        var tomorrow = DateTimeOffset.UtcNow.AddDays(1);
        var scheduled = DateTimeOffset.FromUnixTimeSeconds(tomorrow.ToUnixTimeSeconds()).AddTicks(9);

        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            // Registration alone must not publish ahead of the business transaction.
            await Assert.That(async () => await sender.SendAsync(new Probe(9)))
                .Throws<InvalidOperationException>().WithMessageContaining("EnlistRelayerOutbox");
            await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(0);
            await Assert.That(await database.Count()).IsEqualTo(0);
            await sender.SendWithoutOutboxAsync(new Probe(9));
            await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(1);
            using var enlistment = db.EnlistRelayerOutbox();
            db.Add(new Order { Id = 1 });
            await enlistment.EnqueueAsync(new Probe(1), o =>
            {
                o.OrderingKey = "café";
                o.DeliverAt = scheduled;
                o.Headers["custom"] = "é";
            });
            await sender.SendViaOutboxAsync(new Probe(2));
            await Assert.That(await database.Count()).IsEqualTo(0L);

            if (synchronous)
            {
                db.SaveChanges();
            }
            else
            {
                await db.SaveChangesAsync();
            }

            await Assert.That(await database.Count()).IsEqualTo(2L);
            await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(1L);
            await Assert.That(await database.Scalar("SELECT count(*) FROM batch_log")).IsEqualTo(1L);

            // An outbox-only save must also create and commit a transaction.
            await sender.SendAsync(new Probe(3));

            if (synchronous)
            {
                db.SaveChanges();
            }
            else
            {
                await db.SaveChangesAsync();
            }
        }

        await using (var scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            await using var transaction = synchronous ? db.Database.BeginTransaction() : await db.Database.BeginTransactionAsync();
            await sender.SendAsync(new Probe(4));
            db.Add(new Order { Id = 2 });

            if (synchronous)
            {
                db.SaveChanges();
            }
            else
            {
                await db.SaveChangesAsync();
            }

            await sender.SendAsync(new Probe(5));

            if (synchronous)
            {
                db.SaveChanges();
            }
            else
            {
                await db.SaveChangesAsync();
            }

            await sender.SendAsync(new Probe(6)); // No final SaveChanges required for these rows.
            await Assert.That(await database.Count()).IsEqualTo(3L);

            if (synchronous)
            {
                transaction.Commit();
            }
            else
            {
                await transaction.CommitAsync();
            }

            await Assert.That(scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>().IsActive).IsFalse();
        }

        await Assert.That(await database.Count()).IsEqualTo(6L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM batch_log")).IsEqualTo(3L);
        await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(1);
        await database.VerifyEnvelope(scheduled.AddTicks(1));
    }

    [Test]
    [Arguments(false, false, 0)]
    [Arguments(false, true, 17)]
    [Arguments(true, false, 17)]
    [Arguments(true, true, 0)]
    public async Task Suppressed_implicit_save_discards_pending_sends(bool synchronous, bool registerLast, int suppressedResult)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var suppress = new SuppressSave(suppressedResult);
        var options = new DbContextOptionsBuilder<OrdersContext>().UseNpgsql(database.ConnectionString);

        if (registerLast)
        {
            options.AddRelayerOutbox(scope.ServiceProvider, Database.Options).AddInterceptors(suppress);
        }
        else
        {
            options.AddInterceptors(suppress).AddRelayerOutbox(scope.ServiceProvider, Database.Options);
        }

        await using var db = new OrdersContext(options.Options);
        using var outbox = db.EnlistRelayerOutbox();
        db.Add(new Order { Id = 1 });
        await outbox.EnqueueAsync(new Probe(1));

        var result = synchronous ? db.SaveChanges() : await db.SaveChangesAsync();

        await Assert.That(result).IsEqualTo(suppressedResult);
        await Assert.That(db.Database.CurrentTransaction).IsNull();
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(0L);
        await Assert.That(await database.Count()).IsEqualTo(0L);

        suppress.Enabled = false;
        result = synchronous ? db.SaveChanges() : await db.SaveChangesAsync();

        await Assert.That(result).IsEqualTo(1);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(1L);
        await Assert.That(await database.Count()).IsEqualTo(0L);

        await outbox.EnqueueAsync(new Probe(2));
        result = synchronous ? db.SaveChanges() : await db.SaveChangesAsync();

        await Assert.That(result).IsEqualTo(0);
        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar($"SELECT get_byte(body, 0)::bigint FROM {Database.Table}")).IsEqualTo(2L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Suppressed_explicit_save_keeps_only_previously_saved_sends(bool synchronous)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var suppress = new SuppressSave(0) { Enabled = false };
        var options = new DbContextOptionsBuilder<OrdersContext>().UseNpgsql(database.ConnectionString)
            .AddRelayerOutbox(scope.ServiceProvider, Database.Options).AddInterceptors(suppress);
        await using var db = new OrdersContext(options.Options);
        db.Database.AutoSavepointsEnabled = false;
        await using var transaction = await db.Database.BeginTransactionAsync();
        using var outbox = db.EnlistRelayerOutbox();
        await outbox.EnqueueAsync(new Probe(1));
        db.Add(new Order { Id = 1 });

        var result = synchronous ? db.SaveChanges() : await db.SaveChangesAsync();
        await Assert.That(result).IsEqualTo(1);

        suppress.Enabled = true;
        await outbox.EnqueueAsync(new Probe(2));
        db.Add(new Order { Id = 2 });

        result = synchronous ? db.SaveChanges() : await db.SaveChangesAsync();
        await Assert.That(result).IsEqualTo(0);

        await transaction.CommitAsync();
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(1L);
        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar($"SELECT get_byte(body, 0)::bigint FROM {Database.Table}")).IsEqualTo(1L);
    }

    [Test]
    public async Task Selection_enqueues_only_uncanceled_messages_and_respects_transaction_boundaries()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();

        using (var abandoned = db.EnlistRelayerOutbox())
        {
            await abandoned.EnqueueAsync(new Probe(1));
        }

        await db.SaveChangesAsync();
        await Assert.That(await database.Count()).IsEqualTo(0L);

        await using var transaction = await db.Database.BeginTransactionAsync();

        using (var selected = db.EnlistRelayerOutbox())
        {
            await Assert.That(async () => await selected.EnqueueAsync(new Probe(2), new CancellationToken(canceled: true)))
                .Throws<OperationCanceledException>();
            await selected.EnqueueAsync(new Probe(3));
        }

        await db.SaveChangesAsync();
        await Assert.That(await database.Count()).IsEqualTo(0L);
        await transaction.CommitAsync();
        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar($"SELECT count(*) FROM {Database.Table} WHERE get_byte(body, 0) = 3")).IsEqualTo(1L);
    }

    [Test]
    public async Task Enqueue_targets_its_context_while_another_selection_is_active()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var orders = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var audit = scope.ServiceProvider.GetRequiredService<AuditContext>();

        using var orderOutbox = orders.EnlistRelayerOutbox();
        var auditOutbox = audit.EnlistRelayerOutbox();

        using (auditOutbox)
        {
            await auditOutbox.EnqueueAsync(new Probe(2));
            await orderOutbox.EnqueueAsync(new Probe(1));
            orders.Add(new Order { Id = 1 });
            await orders.SaveChangesAsync();
        }

        await Assert.That(async () => await auditOutbox.EnqueueAsync(new Probe(3))).Throws<ObjectDisposedException>();
        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar($"SELECT count(*) FROM {Database.Table} WHERE get_byte(body, 0) = 1")).IsEqualTo(1L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(1L);
    }

    [Test]
    public async Task Disposing_an_outer_selection_first_fails_and_keeps_the_inner_owner()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var orders = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var audits = scope.ServiceProvider.GetRequiredService<AuditContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var outbox = scope.ServiceProvider.GetRequiredService<EntityFrameworkCoreOutbox>();

        using var outer = orders.EnlistRelayerOutbox();
        using var inner = audits.EnlistRelayerOutbox();

        await Assert.That(() => outer.Dispose())
            .Throws<InvalidOperationException>().WithMessageContaining("reverse creation order");

        await sender.SendAsync(new Probe(1));
        await orders.SaveChangesAsync();
        await Assert.That(await database.Count()).IsEqualTo(0L);
        await audits.SaveChangesAsync();
        await Assert.That(await database.Count()).IsEqualTo(1L);

        inner.Dispose();
        await Assert.That(outbox.IsActive).IsTrue();
        outer.Dispose();
        await Assert.That(outbox.IsActive).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Automatic_savepoint_rollback_discards_only_sends_since_last_successful_save(bool synchronous)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await using var transaction = synchronous ? db.Database.BeginTransaction() : await db.Database.BeginTransactionAsync();
        await sender.SendAsync(new Probe(1));
        db.Add(new Order { Id = 1 });

        if (synchronous)
        {
            db.SaveChanges();
        }
        else
        {
            await db.SaveChangesAsync();
        }
        // An empty successful save must also establish the next send boundary.
        await sender.SendAsync(new Probe(2));

        if (synchronous)
        {
            db.SaveChanges();
        }
        else
        {
            await db.SaveChangesAsync();
        }

        await sender.SendAsync(new Probe(3));
        db.Add(new Order { Id = -1 });

        if (synchronous)
        {
            await Assert.That(() => db.SaveChanges()).Throws<DbUpdateException>();
        }
        else
        {
            await Assert.That(async () => await db.SaveChangesAsync()).Throws<DbUpdateException>();
        }

        db.ChangeTracker.Clear();
        await sender.SendAsync(new Probe(4));
        db.Add(new Order { Id = 2 });

        if (synchronous)
        {
            db.SaveChanges();
        }
        else
        {
            await db.SaveChangesAsync();
        }

        await sender.SendAsync(new Probe(5)); // Sends after the final save still commit.

        if (synchronous)
        {
            transaction.Commit();
        }
        else
        {
            await transaction.CommitAsync();
        }

        await Assert.That(await database.Count()).IsEqualTo(4L);
        await Assert.That(await database.Scalar($"SELECT count(*) FROM {Database.Table} WHERE get_byte(body, 0) IN (1, 2, 4, 5)")).IsEqualTo(4L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(2L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM batch_log")).IsEqualTo(1L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Manual_savepoint_rollback_and_unrecovered_cancellation_still_reject_commit(bool cancellation)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        await using var transaction = await db.Database.BeginTransactionAsync();
        await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(1));

        if (cancellation)
        {
            // Without an automatic savepoint EF starts the business command before the cancellation is observed.
            db.Database.AutoSavepointsEnabled = false;
            db.Add(new Order { Id = 1 });
            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            await Assert.That(async () => await db.SaveChangesAsync(canceled.Token)).Throws<OperationCanceledException>();
        }
        else
        {
            await transaction.CreateSavepointAsync("manual");
            await transaction.RollbackToSavepointAsync("manual");
        }

        await Assert.That(async () => await transaction.CommitAsync()).Throws<InvalidOperationException>();
        await transaction.RollbackAsync();
        await Assert.That(await database.Count()).IsEqualTo(0L);
    }

    [Test]
    public async Task Pre_canceled_save_keeps_sends_covered_by_the_last_successful_save()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await using var transaction = await db.Database.BeginTransactionAsync();
        await sender.SendAsync(new Probe(1));
        db.Add(new Order { Id = 1 });
        await db.SaveChangesAsync();
        await sender.SendAsync(new Probe(2));
        db.Add(new Order { Id = 2 });

        using (var canceled = new CancellationTokenSource())
        {
            canceled.Cancel();
            // EF fails to create its automatic savepoint, so no command from this save runs.
            await Assert.That(async () => await db.SaveChangesAsync(canceled.Token)).Throws<OperationCanceledException>();
        }

        db.ChangeTracker.Clear();
        await sender.SendAsync(new Probe(3));
        db.Add(new Order { Id = 3 });
        await db.SaveChangesAsync();
        await transaction.CommitAsync();
        await Assert.That(await database.Scalar($"SELECT count(*) FROM {Database.Table} WHERE get_byte(body, 0) IN (1, 3)")).IsEqualTo(2L);
        await Assert.That(await database.Count()).IsEqualTo(2L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(2L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Canceled_save_with_confirmed_native_rollback_can_continue(bool synchronous)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var options = new DbContextOptionsBuilder<OrdersContext>().UseNpgsql(database.ConnectionString)
            .AddRelayerOutbox(scope.ServiceProvider, Database.Options).AddInterceptors(new CancelCommand());
        await using var db = new OrdersContext(options.Options);
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await using var transaction = synchronous ? db.Database.BeginTransaction() : await db.Database.BeginTransactionAsync();
        await sender.SendAsync(new Probe(1));
        db.Add(new Order { Id = 1 });
        // The command cancels without canceling the caller token, so EF can roll back its savepoint.
        if (synchronous)
        {
            await Assert.That(() => db.SaveChanges()).Throws<OperationCanceledException>();
        }
        else
        {
            await Assert.That(async () => await db.SaveChangesAsync()).Throws<OperationCanceledException>();
        }

        db.ChangeTracker.Clear();
        await sender.SendAsync(new Probe(2));
        db.Add(new Order { Id = 2 });

        if (synchronous)
        {
            db.SaveChanges();
        }
        else
        {
            await db.SaveChangesAsync();
        }

        if (synchronous)
        {
            transaction.Commit();
        }
        else
        {
            await transaction.CommitAsync();
        }

        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar($"SELECT get_byte(body, 0)::bigint FROM {Database.Table}")).IsEqualTo(2L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders WHERE \"Id\" = 2")).IsEqualTo(1L);
    }

    private sealed class CancelCommand : DbCommandInterceptor
    {
        private bool _cancel = true;

        public override InterceptionResult<DbDataReader> ReaderExecuting(DbCommand command, CommandEventData eventData,
            InterceptionResult<DbDataReader> result)
        {
            if (_cancel)
            {
                _cancel = false;
                throw new OperationCanceledException("Cancel the first business command.");
            }

            return result;
        }

        public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand command,
            CommandEventData eventData, InterceptionResult<DbDataReader> result, CancellationToken cancellationToken = default)
        {
            return new(ReaderExecuting(command, eventData, result));
        }
    }

    [Test]
    public async Task Recovering_one_context_does_not_discard_another_shared_contexts_sends()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var audits = scope.ServiceProvider.GetRequiredService<AuditContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await using var transaction = await db.Database.BeginTransactionAsync();
        audits.Database.SetDbConnection(db.Database.GetDbConnection());
        await using var joined = await audits.Database.UseTransactionAsync(transaction.GetDbTransaction());

        using (audits.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(1));
        }

        using (db.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(2));
        }

        db.Add(new Order { Id = -1 });
        await Assert.That(async () => await db.SaveChangesAsync()).Throws<DbUpdateException>();
        db.ChangeTracker.Clear();
        await transaction.CommitAsync();
        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar($"SELECT get_byte(body, 0)::bigint FROM {Database.Table}")).IsEqualTo(1L);
    }

    [Test]
    public async Task Rollback_disposal_cancellation_and_failed_saves_never_leak_messages()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        await using (var transaction = await db.Database.BeginTransactionAsync())
        {
            await sender.SendAsync(new Probe(1));
            db.Add(new Order { Id = 1 });
            await db.SaveChangesAsync();
            await transaction.RollbackAsync();
        }

        await using (await db.Database.BeginTransactionAsync())
        {
            await sender.SendAsync(new Probe(2));
        }

        await Assert.That(scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>().IsActive).IsFalse();

        using (db.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(3));
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();
            await Assert.That(async () => await db.SaveChangesAsync(cancellation.Token)).Throws<OperationCanceledException>();
        }

        db.ChangeTracker.Clear();

        using (db.EnlistRelayerOutbox())
        {
            db.Add(new Order { Id = -1 }); // Database CHECK violation.
            await sender.SendAsync(new Probe(4));
            await Assert.That(async () => await db.SaveChangesAsync()).Throws<DbUpdateException>();
        }

        db.ChangeTracker.Clear();
        // Without native automatic savepoint recovery a failed explicit unit still cannot commit.
        db.Database.AutoSavepointsEnabled = false;

        await using (var transaction = await db.Database.BeginTransactionAsync())
        {
            await sender.SendAsync(new Probe(5));
            db.Add(new Order { Id = -2 });
            await Assert.That(async () => await db.SaveChangesAsync()).Throws<DbUpdateException>();
            await Assert.That(async () => await transaction.CommitAsync()).Throws<InvalidOperationException>();
            await transaction.RollbackAsync();
        }

        db.ChangeTracker.Clear();
        await Assert.That(await database.Count()).IsEqualTo(0L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(0L);
        await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(0);
        // Discarded sends never reappear in a later successful unit.
        using (db.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(6));
            await db.SaveChangesAsync();
        }

        await Assert.That(await database.Count()).IsEqualTo(1L);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Rolled_back_explicit_units_can_replay_on_the_same_context(bool synchronous, bool serializationFailure)
    {
        await using var database = new Database();
        await database.Start();
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await using var provider = database.Services(dispatchSource: source, poolContexts: serializationFailure);
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var transport = provider.GetRequiredService<Transport>();

        if (serializationFailure)
        {
            // Raise 40001 only when PostgreSQL executes COMMIT, after the outbox insert.
            await db.Database.ExecuteSqlRawAsync("""
                CREATE FUNCTION fail_order_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'serialization failure at commit' USING ERRCODE = '40001';
                END;
                $$;
                CREATE CONSTRAINT TRIGGER fail_order_commit AFTER INSERT ON orders
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW."Id" = 1)
                    EXECUTE FUNCTION fail_order_commit();
                """);
        }

        DbTransaction? failedTransaction = null;

        await using (var transaction = synchronous
            ? db.Database.BeginTransaction(IsolationLevel.Serializable)
            : await db.Database.BeginTransactionAsync(IsolationLevel.Serializable))
        {
            // Explicit selection must not survive into the retry unit.
            using (db.EnlistRelayerOutbox())
            {
                await sender.SendAsync(new Probe(1));
            }

            if (serializationFailure)
            {
                db.Add(new Order { Id = 1 });

                if (synchronous)
                {
                    db.SaveChanges();
                }
                else
                {
                    await db.SaveChangesAsync();
                }

                var failure = synchronous
                    ? await Assert.That(() => transaction.Commit()).Throws<PostgresException>()
                    : await Assert.That(async () => await transaction.CommitAsync()).Throws<PostgresException>();
                await Assert.That(failure!.SqlState).IsEqualTo(PostgresErrorCodes.SerializationFailure);
            }
            else
            {
                db.Database.AutoSavepointsEnabled = false;
                db.Add(new Order { Id = -1 });

                if (synchronous)
                {
                    await Assert.That(() => db.SaveChanges()).Throws<DbUpdateException>();
                }
                else
                {
                    await Assert.That(async () => await db.SaveChangesAsync()).Throws<DbUpdateException>();
                }

                if (synchronous)
                {
                    await Assert.That(() => transaction.Commit()).Throws<InvalidOperationException>();
                }
                else
                {
                    await Assert.That(async () => await transaction.CommitAsync()).Throws<InvalidOperationException>();
                }
            }

            if (serializationFailure)
            {
                failedTransaction = transaction.GetDbTransaction();

                if (synchronous)
                {
                    await Assert.That(() => transaction.Rollback()).Throws<InvalidOperationException>();
                }
                else
                {
                    await Assert.That(async () => await transaction.RollbackAsync()).Throws<InvalidOperationException>();
                }
            }
            else if (synchronous)
            {
                transaction.Rollback();
            }
            else
            {
                await transaction.RollbackAsync();
            }
        }

        // Rent the original connector before the outbox can observe its disposed transaction.
        // Keep the peer's transaction alive so the retry uses a different connector.
        await using var peerScope = provider.CreateAsyncScope();
        var peer = peerScope.ServiceProvider.GetRequiredService<OrdersContext>();
        await using var peerTransaction = serializationFailure ? await peer.Database.BeginTransactionAsync() : null;

        if (peerTransaction is not null)
        {
            await Assert.That(ReferenceEquals(peerTransaction.GetDbTransaction(), failedTransaction)).IsTrue();
        }

        await Assert.That(scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>().IsActive).IsFalse();
        await Assert.That(await database.Count()).IsEqualTo(0L);
        await Assert.That(transport.Sends).IsEqualTo(0);
        db.ChangeTracker.Clear();

        await using (var retry = synchronous ? db.Database.BeginTransaction() : await db.Database.BeginTransactionAsync())
        {
            db.Add(new Order { Id = 3 });
            await sender.SendAsync(new Probe(2)); // Automatic selection of the new unit.

            if (synchronous)
            {
                db.SaveChanges();
            }
            else
            {
                await db.SaveChangesAsync();
            }

            if (synchronous)
            {
                retry.Commit();
            }
            else
            {
                await retry.CommitAsync();
            }
        }

        await Assert.That(scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>().IsActive).IsFalse();
        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar($"SELECT get_byte(body, 0)::bigint FROM {Database.Table}")).IsEqualTo(2L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders WHERE \"Id\" = 1")).IsEqualTo(0L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders WHERE \"Id\" = 3")).IsEqualTo(1L);
        // Drain the actual commit handoff only after inspecting durable content.
        var worker = provider.GetRequiredKeyedService<PostgreSqlDirectDispatcher>("replay");
        await worker.StartAsync(default);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await worker.StopAsync(timeout.Token);
        await Assert.That(transport.Sends).IsEqualTo(1);
        await Assert.That(transport.Bodies.Single()).IsEquivalentTo(new byte[] { 2 });
        await Assert.That(await database.Count()).IsEqualTo(0L);
    }

    [Test]
    public async Task Multiple_contexts_select_their_owner_and_shared_transactions_use_one_insert()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var orders = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var audits = scope.ServiceProvider.GetRequiredService<AuditContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        using (orders.EnlistRelayerOutbox())
        {
            // Nested selection of the same context must not discard the outer unit's sends.
            using (orders.EnlistRelayerOutbox())
            {
                await sender.SendAsync(new Probe(1));
            }
            // Saving another context must not steal the buffered row.
            await audits.SaveChangesAsync();
            await Assert.That(await database.Count()).IsEqualTo(0L);
            await orders.SaveChangesAsync();
        }

        await using (var first = await orders.Database.BeginTransactionAsync())
        await using (var second = await audits.Database.BeginTransactionAsync())
        {
            await Assert.That(async () => await sender.SendAsync(new Probe(2))).Throws<InvalidOperationException>();

            using (orders.EnlistRelayerOutbox())
            {
                await sender.SendAsync(new Probe(3));
            }

            using (audits.EnlistRelayerOutbox())
            {
                await sender.SendAsync(new Probe(4));
            }

            orders.Add(new Order { Id = 10 });
            audits.Add(new Order { Id = 20 });
            await orders.SaveChangesAsync();
            await audits.SaveChangesAsync();
            await first.CommitAsync();
            await second.RollbackAsync();
        }

        await Assert.That(await database.Count()).IsEqualTo(2L);

        // EF's UseTransaction joins the same native transaction across contexts.
        await using var connection = new NpgsqlConnection(database.ConnectionString);
        await connection.OpenAsync();
        var options = new DbContextOptionsBuilder<AuditContext>();
        options.UseNpgsql(connection).AddRelayerOutbox(scope.ServiceProvider, Database.Options);
        await using var joined = new AuditContext(options.Options);
        orders.Database.SetDbConnection(connection);
        await using var shared = await orders.Database.BeginTransactionAsync();
        await joined.Database.UseTransactionAsync(shared.GetDbTransaction());

        using (orders.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(5));
        }

        using (joined.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(6));
        }

        using (orders.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(7));
        }

        orders.Add(new Order { Id = 30 });
        joined.Add(new Order { Id = 40 });
        await orders.SaveChangesAsync();
        await joined.SaveChangesAsync();
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(1L);
        await shared.CommitAsync();
        await Assert.That(await database.Count()).IsEqualTo(5L);
        await Assert.That(await database.Scalar($"SELECT (string_agg(get_byte(body, 0)::text, ',' ORDER BY seq) = '1,3,5,6,7')::int::bigint FROM {Database.Table}"))
            .IsEqualTo(1L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM batch_log")).IsEqualTo(3L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(3L);
    }

    [Test]
    [Arguments("test_", 7)]
    [Arguments("other_", 32)]
    public async Task Contexts_sharing_a_transaction_reject_different_outbox_settings(string tablePrefix, int lanes)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var orders = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var options = new DbContextOptionsBuilder<AuditContext>();
        options.UseNpgsql(orders.Database.GetDbConnection()).AddRelayerOutbox(scope.ServiceProvider, new()
        {
            Schema = Database.Options.Schema,
            TablePrefix = tablePrefix,
            Lanes = lanes
        });
        await using var audits = new AuditContext(options.Options);
        await using var transaction = await orders.Database.BeginTransactionAsync();
        await audits.Database.UseTransactionAsync(transaction.GetDbTransaction());

        using (orders.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(1));
        }

        using (audits.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(2));
        }

        await orders.SaveChangesAsync();
        await audits.SaveChangesAsync();
        await Assert.That(async () => await transaction.CommitAsync())
            .Throws<InvalidOperationException>().WithMessageContaining("must use identical outbox");

        await transaction.RollbackAsync();
        await Assert.That(await database.Count()).IsEqualTo(0L);
    }

    [Test]
    public async Task Insert_failure_rolls_back_business_data_and_borrowed_storage_is_copied()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>();
        byte[] body = [1, 2, 3];
        byte[] value = "héllo"u8.ToArray();
        byte[] key = "key"u8.ToArray();
        KeyValuePair<string, WireString>[] headers = [new("custom", new WireString(value))];
        var message = new OutgoingMessage("target", body, headers, new WireString(key));
        var record = new OutboxRecord(Guid.CreateVersion7(), "events", "wire.type;v=2", message, DateTimeOffset.UtcNow, TenantId: "tenant-a");

        using (db.EnlistRelayerOutbox())
        {
            await outbox.EnlistAsync(record, default);
            body[0] = 9;
            value[0] = 9;
            key[0] = 9;
            headers[0] = default;
            await db.SaveChangesAsync();
        }

        await using var connection = new NpgsqlConnection(database.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand($"SELECT body, headers, ordering_key, tenant_id, lane FROM {Database.Table}", connection);
        int lane;

        await using (var reader = await command.ExecuteReaderAsync())
        {
            await reader.ReadAsync();
            await Assert.That(reader.GetFieldValue<byte[]>(0).SequenceEqual(new byte[] { 1, 2, 3 })).IsTrue();
            await Assert.That(DecodeHeaders(reader.GetFieldValue<byte[]>(1))[0]).IsEqualTo(new KeyValuePair<string, string>("custom", "héllo"));
            await Assert.That(reader.GetString(2)).IsEqualTo("key");
            await Assert.That(reader.GetString(3)).IsEqualTo("tenant-a");
            lane = reader.GetInt32(4);
        }

        await using var dataSource = NpgsqlDataSource.Create(database.ConnectionString);
        var store = new PostgreSqlOutboxStore(dataSource, new()
        {
            Schema = Database.Options.Schema,
            TablePrefix = Database.Options.TablePrefix
        });
        var rows = new OutboxRecord[1];
        await Assert.That(await store.ReadPendingAsync(new(lane, DateTimeOffset.UtcNow), rows, default)).IsEqualTo(1);
        await Assert.That(rows[0].Id).IsEqualTo(record.Id);
        await Assert.That(rows[0].MessageType).IsEqualTo(record.MessageType);
        await Assert.That(rows[0].TenantId).IsEqualTo("tenant-a");
        await Assert.That(rows[0].Message.Headers.Span[0].Value.ToString()).IsEqualTo("héllo");
        await Assert.That(await store.GetPendingCountAsync(DateTimeOffset.UtcNow, default)).IsEqualTo(1L);
        // Duplicate original identity makes the single INSERT fail. Business data must roll back as well.
        record = record with
        {
            Message = new OutgoingMessage("target", default)
        };

        using (db.EnlistRelayerOutbox())
        {
            await outbox.EnlistAsync(record, default);
            db.Add(new Order { Id = 1 });
            await Assert.That(async () => await db.SaveChangesAsync()).Throws<PostgresException>();
        }

        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(0L);
        await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(0);
    }

    [Test]
    public async Task Large_transaction_uses_one_insert_with_a_fixed_parameter_count()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>();
        await using var transaction = await db.Database.BeginTransactionAsync();
        var record = new OutboxRecord(default, "events", "wire.type;v=1", new("target", new byte[256]), DateTimeOffset.UtcNow);
        // A per-row parameter strategy would exceed PostgreSQL's 65,535 parameter limit.
        for (var i = 0; i < 7000; i++)
        {
            await outbox.EnlistAsync(record with
            {
                Id = Guid.CreateVersion7()
            }, default);
        }

        await transaction.CommitAsync();
        await Assert.That(await database.Count()).IsEqualTo(7000L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM batch_log")).IsEqualTo(1L);

        var state = scope.ServiceProvider.GetRequiredService<EntityFrameworkCoreOutbox>().Find(db)!;
        await Assert.That(state.Rows.Capacity).IsLessThanOrEqualTo(1024);
        await using var next = await db.Database.BeginTransactionAsync();
        await outbox.EnlistAsync(
            record with
            {
                Id = Guid.CreateVersion7()
            },
            default
        );
        await next.CommitAsync();
        await Assert.That(await database.Count()).IsEqualTo(7001L);
    }

    [Test]
    public async Task Invalid_configuration_and_nonpersistable_messages_fail_early()
    {
        var services = new ServiceCollection().AddRelayerEntityFrameworkCoreOutbox();
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        await Assert.That(() => new DbContextOptionsBuilder().AddRelayerOutbox(scope.ServiceProvider,
            new()
            {
                Lanes = 0
            })).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new DbContextOptionsBuilder().AddRelayerOutbox(scope.ServiceProvider,
            new()
            {
                Schema = ""
            })).Throws<ArgumentException>();
        using var context = new DbContext(new DbContextOptionsBuilder().Options);
        await Assert.That(() => context.EnlistRelayerOutbox()).Throws<InvalidOperationException>();

        var options = new DbContextOptionsBuilder<OrdersContext>();
        options.UseNpgsql("Host=unused").AddRelayerOutbox(scope.ServiceProvider);
        using var configured = new OrdersContext(options.Options);
        await Assert.That(() => options.AddRelayerOutbox(scope.ServiceProvider)).Throws<InvalidOperationException>();
        using var enlistment = configured.EnlistRelayerOutbox();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>();
        var record = new OutboxRecord(default, "events", "wire.type;v=1", new("target", default), DateTimeOffset.UtcNow);
        await Assert.That(async () => await outbox.EnlistAsync(record, default)).Throws<InvalidOperationException>();
        var native = new SendOptions();
        native.ConfigureNative<object>(static _ =>
        {
        });
        await Assert.That(async () => await outbox.EnlistAsync(record with { Message = new("target", default, options: native) }, default)).Throws<InvalidOperationException>();
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        await Assert.That(async () => await outbox.EnlistAsync(record, cancellation.Token)).Throws<OperationCanceledException>();
    }

    [Test]
    public async Task Immutable_options_bind_validate_and_reload_for_new_scopes()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Schema"] = "messages",
            ["TablePrefix"] = "orders_",
            ["Lanes"] = "7"
        }).Build();
        var services = new ServiceCollection().AddRelayerEntityFrameworkCoreOutbox(configuration);
        await using var provider = services.BuildServiceProvider();
        using var first = provider.CreateScope();
        var options = first.ServiceProvider.GetRequiredService<IOptionsSnapshot<EntityFrameworkCoreOutboxOptions>>().Value;
        await Assert.That(options.Schema).IsEqualTo("messages");
        await Assert.That(options.TablePrefix).IsEqualTo("orders_");
        await Assert.That(options.Lanes).IsEqualTo(7);
        configuration["Lanes"] = "11";
        configuration.Reload();
        using var second = provider.CreateScope();
        await Assert.That(second.ServiceProvider.GetRequiredService<IOptionsSnapshot<EntityFrameworkCoreOutboxOptions>>().Value.Lanes).IsEqualTo(11);
        await Assert.That(first.ServiceProvider.GetRequiredService<IOptionsSnapshot<EntityFrameworkCoreOutboxOptions>>().Value.Lanes).IsEqualTo(7);
        configuration["Lanes"] = "bad";
        using var invalid = provider.CreateScope();
        await Assert.That(() => invalid.ServiceProvider.GetRequiredService<IOptionsSnapshot<EntityFrameworkCoreOutboxOptions>>().Value)
            .Throws<OptionsValidationException>();
        configuration["Lanes"] = "0";
        using var zero = provider.CreateScope();
        await Assert.That(() => zero.ServiceProvider.GetRequiredService<IOptionsSnapshot<EntityFrameworkCoreOutboxOptions>>().Value)
            .Throws<OptionsValidationException>();
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Disposing_shared_participants_preserves_rows_until_owner_commits(bool synchronous, bool disposeContext)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        await using var connection = new NpgsqlConnection(database.ConnectionString);
        await connection.OpenAsync();
        var orders = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        orders.Database.SetDbConnection(connection);
        var options = new DbContextOptionsBuilder<AuditContext>();
        options.UseNpgsql(connection).AddRelayerOutbox(scope.ServiceProvider, Database.Options);
        await using var joined = new AuditContext(options.Options);
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        await using var transaction = await orders.Database.BeginTransactionAsync();
        var wrapper = await joined.Database.UseTransactionAsync(transaction.GetDbTransaction());

        using (joined.EnlistRelayerOutbox())
        {
            await sender.SendAsync(new Probe(1));
            joined.Add(new Order { Id = 1 });
            await joined.SaveChangesAsync();
        }

        if (disposeContext)
        {
            if (synchronous)
            {
                joined.Dispose();
            }
            else
            {
                await joined.DisposeAsync();
            }
        }
        else
        {
            if (synchronous)
            {
                wrapper!.Dispose();
            }
            else
            {
                await wrapper!.DisposeAsync();
            }

            await Assert.That(() => joined.EnlistRelayerOutbox()).Throws<InvalidOperationException>();
        }
        // Automatic routing must ignore the detached participant without discarding its durable work.
        await sender.SendAsync(new Probe(2));

        if (synchronous)
        {
            transaction.Commit();
        }
        else
        {
            await transaction.CommitAsync();
        }

        await Assert.That(await database.Count()).IsEqualTo(2L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(1L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM batch_log")).IsEqualTo(1L);
        await Assert.That(scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>().IsActive).IsFalse();
        await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(0);
    }

    [Test]
    public async Task Disposed_shared_units_do_not_reappear_when_the_native_transaction_is_reused()
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();
        await db.Database.OpenConnectionAsync();
        var options = new DbContextOptionsBuilder<AuditContext>();
        options.UseNpgsql(db.Database.GetDbConnection()).AddRelayerOutbox(scope.ServiceProvider, Database.Options);
        await using var joined = new AuditContext(options.Options);
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        await using (var abandoned = await db.Database.BeginTransactionAsync())
        {
            await joined.Database.UseTransactionAsync(abandoned.GetDbTransaction());

            using (joined.EnlistRelayerOutbox())
            {
                await sender.SendAsync(new Probe(1));
            }
        }
        // No send or IsActive probe between disposal and the next BeginTransaction.
        await using (var next = await db.Database.BeginTransactionAsync())
        {
            using (db.EnlistRelayerOutbox())
            {
                await sender.SendAsync(new Probe(2));
            }

            await next.CommitAsync();
        }

        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar($"SELECT sum(get_byte(body, 0)) FROM {Database.Table}")).IsEqualTo(2L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Retrying_strategies_require_explicit_transactions_and_retry_complete_units(bool synchronous)
    {
        await using var database = new Database();
        await database.Start();
        await using var provider = database.Services(retries: true);
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersContext>();

        using (db.EnlistRelayerOutbox())
        {
            await scope.ServiceProvider.GetRequiredService<ISender>().SendAsync(new Probe(1));
            db.Add(new Order { Id = 1 });
            var error = synchronous
                ? await Assert.That(() => db.SaveChanges()).Throws<InvalidOperationException>()
                : await Assert.That(async () => await db.SaveChangesAsync()).Throws<InvalidOperationException>();
            await Assert.That(error!.Message).Contains("Relayer outbox");
            await Assert.That(error.Message).Contains("explicit transaction");
        }

        await Assert.That(await database.Count()).IsEqualTo(0L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(0L);
        var attempts = 0;
        var strategy = db.Database.CreateExecutionStrategy();
        await strategy.ExecuteAsync(async () =>
        {
            await using var attemptScope = provider.CreateAsyncScope();
            var attemptDb = attemptScope.ServiceProvider.GetRequiredService<OrdersContext>();
            var sender = attemptScope.ServiceProvider.GetRequiredService<ISender>();
            await using var transaction = synchronous ? attemptDb.Database.BeginTransaction() : await attemptDb.Database.BeginTransactionAsync();
            await sender.SendAsync(new Probe(2));
            attemptDb.Add(new Order { Id = 2 });

            if (synchronous)
            {
                attemptDb.SaveChanges();
            }
            else
            {
                await attemptDb.SaveChangesAsync();
            }

            if (++attempts == 1)
            {
                throw new TimeoutException("Retry this complete unit after rollback.");
            }

            if (synchronous)
            {
                transaction.Commit();
            }
            else
            {
                await transaction.CommitAsync();
            }
        });
        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(await database.Count()).IsEqualTo(1L);
        await Assert.That(await database.Scalar("SELECT count(*) FROM orders")).IsEqualTo(1L);
        await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(0);
    }

    private static List<KeyValuePair<string, string>> DecodeHeaders(byte[] data)
    {
        KeyValuePair<string, WireString>[] entries = [];
        var headers = OutboxHeaderCodec.Read(data, ref entries);
        var result = new List<KeyValuePair<string, string>>(headers.Length);

        foreach (var header in headers.Span)
        {
            result.Add(new(header.Key, header.Value.ToString()));
        }

        return result;
    }

    private sealed class SuppressSave(int suppressedResult) : SaveChangesInterceptor
    {
        public bool Enabled
        {
            get; set;
        } = true;

        public override InterceptionResult<int> SavingChanges(DbContextEventData eventData, InterceptionResult<int> result)
        {
            return Enabled ? InterceptionResult<int>.SuppressWithResult(suppressedResult) : result;
        }

        public override ValueTask<InterceptionResult<int>> SavingChangesAsync(DbContextEventData eventData,
            InterceptionResult<int> result, CancellationToken cancellationToken = default)
        {
            return new(SavingChanges(eventData, result));
        }
    }

    private sealed class Database : IAsyncDisposable
    {
        internal static EntityFrameworkCoreOutboxOptions Options => new() { Schema = "Case\"Schema", TablePrefix = "test_" };
        internal const string Table = "\"Case\"\"Schema\".\"test_outbox\"";
        private readonly PostgreSqlFixture _fixture = new();

        internal string ConnectionString => _fixture.ConnectionString;

        internal async Task Start()
        {
            await _fixture.StartAsync();
            await using var connection = new NpgsqlConnection(ConnectionString);
            await connection.OpenAsync();
            var sql = PostgreSqlOutboxSchema.CreateScript(new()
            {
                Schema = Options.Schema,
                TablePrefix = Options.TablePrefix
            }) + $"""
                CREATE TABLE orders ("Id" integer PRIMARY KEY CHECK ("Id" > 0));
                CREATE TABLE batch_log (id integer);
                CREATE FUNCTION log_batch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO batch_log VALUES (1); RETURN NULL; END; $$;
                CREATE TRIGGER batch_count AFTER INSERT ON {Table} FOR EACH STATEMENT EXECUTE FUNCTION log_batch();
                """;
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync();
        }

        internal ServiceProvider Services(bool retries = false, NpgsqlDataSource? schedulerSource = null, NpgsqlDataSource? dispatchSource = null, bool poolContexts = false)
        {
            var services = new ServiceCollection();

            if (schedulerSource is not null)
            {
                services.AddRelayerPostgreSqlOrderedDispatch("schedule", schedulerSource,
                    new PostgreSqlOrderedDispatchOptions { Schema = Options.Schema, TablePrefix = Options.TablePrefix, Lanes = Options.Lanes });
            }

            if (dispatchSource is not null)
            {
                services.AddLogging();
                services.AddRelayerPostgreSqlDirectDispatch("replay", dispatchSource,
                    new PostgreSqlOutboxOptions { Schema = Options.Schema, TablePrefix = Options.TablePrefix });
            }

            services.AddSingleton<Transport>();
            services.AddSingleton<ITransport>(static sp => sp.GetRequiredService<Transport>());
            services.AddSingleton<IMessageSerializer, Serializer>();
            services.AddRelayerEntityFrameworkCoreOutbox();
            var contextConnectionString = poolContexts
                ? new NpgsqlConnectionStringBuilder(ConnectionString) { Pooling = true }.ConnectionString
                : ConnectionString;
            services.AddDbContext<OrdersContext>((sp, o) => o.UseNpgsql(contextConnectionString, native =>
            {
                if (retries)
                {
                    native.EnableRetryOnFailure(1, TimeSpan.Zero, null);
                }
            }).AddRelayerOutbox(sp, new EntityFrameworkCoreOutboxOptions
            {
                Schema = Options.Schema,
                TablePrefix = Options.TablePrefix,
                Lanes = Options.Lanes,
                DispatchStoreName = dispatchSource is null ? null : "replay"
            }));
            services.AddDbContext<AuditContext>((sp, o) => o.UseNpgsql(ConnectionString).AddRelayerOutbox(sp, Options));
            services.AddRelayer(builder =>
            {
                builder.Infrastructure().MessageTypes.Add<Probe>("outbox.probe");
                builder.AddTransport<Empty, Empty>("events", transport => transport.Send<Probe>("destination"));
            });
            return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        }

        internal Task<long> Count()
        {
            return Scalar($"SELECT count(*) FROM {Table}");
        }

        internal async Task<long> Scalar(string sql)
        {
            await using var connection = new NpgsqlConnection(ConnectionString);
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand(sql, connection);
            return (long)(await command.ExecuteScalarAsync())!;
        }

        internal async Task VerifyEnvelope(DateTimeOffset expectedDelivery)
        {
            await using var connection = new NpgsqlConnection(ConnectionString);
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand($"SELECT id, message_type, headers, body, ordering_key, lane, deliver_at FROM {Table} WHERE ordering_key IS NOT NULL", connection);
            await using var reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            var id = reader.GetGuid(0);
            await Assert.That(id.Version).IsEqualTo(7);
            await Assert.That(reader.GetString(1)).IsEqualTo("outbox.probe;v=1");
            var headers = DecodeHeaders(reader.GetFieldValue<byte[]>(2));
            await Assert.That(headers.Single(x => x.Key == "ce_id").Value).IsEqualTo(id.ToString("D"));
            await Assert.That(headers.Single(x => x.Key == "custom").Value).IsEqualTo("é");
            await Assert.That(reader.GetFieldValue<byte[]>(3)[0]).IsEqualTo((byte)1);
            await Assert.That(reader.GetString(4)).IsEqualTo("café");
            await Assert.That(reader.GetInt32(5) is >= 0 and < 32).IsTrue();
            await Assert.That(reader.GetFieldValue<DateTimeOffset>(6)).IsEqualTo(expectedDelivery);
        }

        public ValueTask DisposeAsync()
        {
            return _fixture.DisposeAsync();
        }
    }

    public sealed class OrdersContext(DbContextOptions<OrdersContext> options) : DbContext(options)
    {
        protected override void ConfigureConventions(ModelConfigurationBuilder configurationBuilder)
        {
            configurationBuilder.Conventions.Add(static _ => new InitializeRelationalModel());
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Order>().ToTable("orders").HasKey(x => x.Id);
        }
    }

    public sealed class AuditContext(DbContextOptions<AuditContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Order>().ToTable("orders").HasKey(x => x.Id);
        }
    }

    public sealed class Order
    {
        public int Id
        {
            get; set;
        }
    }

    [Message("outbox.probe")]
    public sealed record Probe(byte Value);

    public sealed class Empty;

    private sealed class Serializer : IMessageSerializer
    {
        public string ContentType => "application/test";

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            destination.GetSpan(1)[0] = ((Probe)(object)message!).Value;
            destination.Advance(1);
        }

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            throw new NotSupportedException();
        }
    }

    private sealed class Transport : ITransport
    {
        public int Sends
        {
            get; private set;
        }

        public List<byte[]> Bodies
        {
            get;
        } = [];

        public string Name => "events";

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            return new()
            {
                OrderedByKey = true
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Sends++;
            Bodies.Add(message.Body.ToArray());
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
