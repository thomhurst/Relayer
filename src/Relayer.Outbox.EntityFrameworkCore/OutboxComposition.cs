using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Relayer.Outbox.EntityFrameworkCore;

// Shared by the provider builders that compose enlistment with their workers.
internal static class OutboxComposition
{
    internal static EntityFrameworkCoreOutboxOptions CreateWriter(EntityFrameworkCoreOutboxOptions options, string? storeName)
    {
        return new()
        {
            Schema = options.Schema,
            TablePrefix = options.TablePrefix,
            Lanes = options.Lanes,
            DispatchStoreName = storeName,
            LeaseDuration = options.LeaseDuration,
            MaxDispatchAttempts = options.MaxDispatchAttempts
        };
    }

    // A selected context always uses its own settings. The first composed registration supplies
    // defaults for capability validation before a context is selected, unless the app configured them.
    internal static void AddDefaults(IServiceCollection services, EntityFrameworkCoreOutboxOptions writer)
    {
        services.TryAddTransient<IOptionsFactory<EntityFrameworkCoreOutboxOptions>>(provider => new WriterOptionsFactory(writer,
            provider.GetServices<IConfigureOptions<EntityFrameworkCoreOutboxOptions>>(),
            provider.GetServices<IPostConfigureOptions<EntityFrameworkCoreOutboxOptions>>(),
            provider.GetServices<IValidateOptions<EntityFrameworkCoreOutboxOptions>>()));
    }

    // Store settings belong to the writer options; a worker option may only repeat them.
    internal static void RejectStoreSetting<T>(T value, T unset, T store, string parameter, string property)
    {
        if (!EqualityComparer<T>.Default.Equals(value, unset) && !EqualityComparer<T>.Default.Equals(value, store))
        {
            throw new ArgumentException($"Set {property} on EntityFrameworkCoreOutboxOptions; it applies to every worker of the store.", parameter);
        }
    }

    private sealed class WriterOptionsFactory(EntityFrameworkCoreOutboxOptions options,
        IEnumerable<IConfigureOptions<EntityFrameworkCoreOutboxOptions>> setups,
        IEnumerable<IPostConfigureOptions<EntityFrameworkCoreOutboxOptions>> postConfigures,
        IEnumerable<IValidateOptions<EntityFrameworkCoreOutboxOptions>> validations)
        : OptionsFactory<EntityFrameworkCoreOutboxOptions>(setups, postConfigures, validations)
    {
        protected override EntityFrameworkCoreOutboxOptions CreateInstance(string name)
        {
            return CreateWriter(options, options.DispatchStoreName);
        }
    }
}
