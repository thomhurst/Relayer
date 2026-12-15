using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;

namespace Relayer.Outbox.EntityFrameworkCore;

/// <summary>Selects the database context that owns outgoing messages, for every EF Core outbox provider.</summary>
public static class DbContextOutboxExtensions
{
    /// <summary>Selects the context that owns sends before an implicit SaveChanges transaction, or disambiguates explicit transactions.</summary>
    /// <remarks>Await each enqueue before saving or disposing the selection. Disposing the last selection discards unsaved messages outside an explicit transaction.</remarks>
    public static IOutboxSelection EnlistRelayerOutbox(this DbContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (FindInterceptor(context.GetService<IDbContextOptions>()) is { } save)
        {
            return save.Outbox.Select(context, save.Configuration, save.Services);
        }

        throw new InvalidOperationException("Configure this DbContext with its provider's outbox registration, such as UsePostgreSqlOutbox, UseSqlServerOutbox or UseMySqlOutbox, before calling EnlistRelayerOutbox.");
    }

    /// <summary>Returns whether these options have the Relayer outbox interceptors installed.</summary>
    public static bool HasRelayerOutbox(this DbContextOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return FindInterceptor(options) is not null;
    }

    private static OutboxSaveChangesInterceptor? FindInterceptor(IDbContextOptions options)
    {
        if (options.FindExtension<CoreOptionsExtension>()?.Interceptors is { } interceptors)
        {
            foreach (var interceptor in interceptors)
            {
                if (interceptor is OutboxSaveChangesInterceptor save)
                {
                    return save;
                }
            }
        }

        return null;
    }
}
