using System.Data;
using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Pipeline;

namespace Relayer.Outbox.EntityFrameworkCore;

// Provider implementations supply native commands; coordination stays independent of a database client.
internal abstract class OutboxConfiguration : IDbContextOptionsExtension
{
    private DbContextOptionsExtensionInfo? _info;

    public DbContextOptionsExtensionInfo Info => _info ??= new ConfigurationInfo(this);

    public void ApplyServices(IServiceCollection services)
    {
    }

    public void Validate(IDbContextOptions options)
    {
        ValidatePooling(options);
        ValidateProvider(options);
    }

    internal static void ValidatePooling(IDbContextOptions options)
    {
        if (options.FindExtension<CoreOptionsExtension>()?.MaxPoolSize is not null)
        {
            throw new InvalidOperationException("Relayer EF Core integration does not support pooled DbContexts: " +
                "pooled options cannot bind interceptors to the current ISender scope. " +
                "Use AddDbContext instead of AddDbContextPool or AddPooledDbContextFactory.");
        }
    }

    private sealed class ConfigurationInfo(IDbContextOptionsExtension extension) : DbContextOptionsExtensionInfo(extension)
    {
        public override bool IsDatabaseProvider => false;

        public override string LogFragment => "";

        public override int GetServiceProviderHashCode()
        {
            return 0;
        }

        public override void PopulateDebugInfo(IDictionary<string, string> debugInfo)
        {
        }

        // Settings affect commands only; never retain tenant services in a per-store EF provider cache.
        public override bool ShouldUseSameServiceProvider(DbContextOptionsExtensionInfo other)
        {
            return other is ConfigurationInfo;
        }
    }

    internal OutboxTenantBinding? TenantBinding
    {
        get; init;
    }

    internal string Table
    {
        get; init;
    } = null!;

    internal int Lanes
    {
        get; init;
    }

    internal abstract (bool Unordered, bool Ordered) GetScheduling(DbConnection writer);

    // Names the worker registration that a rejected scheduled send needs.
    internal abstract string GetSchedulingGuidance(bool ordered);

    internal abstract void ValidateProvider(DbContext context);

    internal virtual void ValidateWriter(DbContext context)
    {
        ValidateProvider(context);
    }

    internal abstract void ValidateProvider(IDbContextOptions options);

    internal abstract void ValidateTransaction(DbTransaction transaction);

    internal abstract OutboxConfiguration? FindConfiguration(IDbContextOptions options);

    // Reuses the scope's batch when it belongs to this provider, otherwise returns a new one.
    internal abstract IOutboxBatch PrepareBatch(IOutboxBatch? current, DbTransaction transaction);

    internal abstract bool HasTransactionEnded(DbTransaction transaction);

    // Runs after the handler, before the consumer commits. A provider whose commit can succeed without keeping the work
    // makes it fail here.
    internal virtual Task PrepareConsumerCommitAsync(DbTransaction transaction, CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    internal abstract void Committed(List<BufferedOutboxMessage> rows, int count);

    // The DbContext options method that registers this provider's outbox, for error messages.
    internal abstract string RegistrationMethod
    {
        get;
    }

    // The consumer transaction's isolation level when the application does not select one.
    internal virtual IsolationLevel DefaultIsolationLevel => IsolationLevel.Unspecified;

    // The consumer boundary validates its provider before it uses these members.
    internal abstract IExecutionStrategy CreateConflictStrategy(DbContext context);

    // The marker identifies this attempt's inbox row, so that a lost commit response can be verified.
    internal abstract ValueTask<(bool Inserted, ulong Marker)> InsertInboxAsync(SlotPool<DbCommand> commands, DbConnection connection,
        DbTransaction transaction, string consumer, Guid id, bool captureMarker, CancellationToken cancellationToken);

    internal abstract ValueTask<bool> InboxCommitVerifiedAsync(DbConnection connection, string consumer, Guid id,
        ulong marker, CancellationToken cancellationToken);

    // Whether the consumer transaction can surround a batch handler call. Such a provider overrides the two members below.
    internal virtual bool SupportsBatches => false;

    internal virtual InboxBatch CreateInboxBatch(string consumer)
    {
        throw new NotSupportedException();
    }

    internal virtual ValueTask InsertInboxBatchAsync(InboxBatch batch, DbTransaction transaction, CancellationToken cancellationToken)
    {
        throw new NotSupportedException();
    }

    internal static EntityFrameworkCoreConsumerSettings ValidateConsumer(DbContext context, bool inbox,
        OutboxConfiguration fallback, bool explicitOptions, bool requireOutbox)
    {
        fallback.ValidateProvider(context);
        var nativeOptions = context.GetService<IDbContextOptions>();
        ValidatePooling(nativeOptions);
        var outbox = fallback.FindConfiguration(nativeOptions);

        if (outbox is not null && explicitOptions)
        {
            throw new InvalidOperationException($"Configure schema and prefix on {fallback.RegistrationMethod}; the consumer inbox uses that same configuration.");
        }

        if (requireOutbox && outbox is null)
        {
            throw new InvalidOperationException($"Saga consumers require {fallback.RegistrationMethod} on the selected scoped DbContext. State, inbox and outgoing messages must share one transaction.");
        }

        outbox?.TenantBinding?.Validate();
        return new(inbox || outbox is not null, outbox is not null, outbox ?? fallback);
    }
}

internal readonly record struct EntityFrameworkCoreConsumerSettings(bool Inbox, bool Outbox, OutboxConfiguration Configuration);
