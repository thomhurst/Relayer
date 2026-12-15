using System.Globalization;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Relayer.Transports;

namespace Relayer.Outbox.EntityFrameworkCore;

// Registration steps shared by every provider package. Providers supply validation and configuration.
internal static class OutboxRegistration
{
    internal static void AddServices<TValidator>(IServiceCollection services, Func<IServiceProvider, EntityFrameworkCoreOutbox> createOutbox)
        where TValidator : class, IValidateOptions<EntityFrameworkCoreOutboxOptions>, new()
    {
        ArgumentNullException.ThrowIfNull(services);

        if (services.Any(static descriptor => !descriptor.IsKeyedService && descriptor.ServiceType == typeof(IOutboxEnlistment)) &&
            !services.Any(static descriptor => !descriptor.IsKeyedService && descriptor.ServiceType == typeof(EntityFrameworkCoreOutbox)))
        {
            throw new InvalidOperationException("A different IOutboxEnlistment is already registered. Configure one scoped outbox integration.");
        }

        services.TryAddSingleton<RootProvider>(static provider => new(provider));
        services.TryAddScoped(createOutbox);
        services.TryAddScoped<IOutboxEnlistment>(static provider => provider.GetRequiredService<EntityFrameworkCoreOutbox>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<EntityFrameworkCoreOutboxOptions>>(new TValidator()));
        services.AddOptions<EntityFrameworkCoreOutboxOptions>().ValidateOnStart();
    }

    internal static void BindConfiguration(IServiceCollection services, IConfiguration configuration)
    {
        services.AddSingleton(new OutboxConfigurationSection(configuration));
        services.TryAddEnumerable(ServiceDescriptor.Transient<IOptionsFactory<EntityFrameworkCoreOutboxOptions>, OutboxOptionsFactory>());
        services.AddSingleton<IOptionsChangeTokenSource<EntityFrameworkCoreOutboxOptions>>(
            new ConfigurationChangeTokenSource<EntityFrameworkCoreOutboxOptions>(configuration));
    }

    internal static TBuilder AddInterceptors<TBuilder>(TBuilder builder, IServiceProvider services, EntityFrameworkCoreOutboxOptions? options,
        Func<IServiceProvider, EntityFrameworkCoreOutboxOptions, OutboxConfiguration> configure)
        where TBuilder : DbContextOptionsBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(services);
        OutboxConfiguration.ValidatePooling(builder.Options);

        // Pooled options callbacks run at the root before EF adds MaxPoolSize. Reject capturing
        // that provider even when DI scope validation is disabled or EF's provider cache is warm.
        if (ReferenceEquals(services.GetRequiredService<IServiceProvider>(), services.GetRequiredService<RootProvider>().Provider))
        {
            throw new InvalidOperationException("Relayer EF Core interceptors must bind to the current ISender scope, " +
                "not the root service provider. Use AddDbContext instead of AddDbContextPool or AddPooledDbContextFactory " +
                "and configure the Relayer outbox with its scoped provider.");
        }

        if (builder.Options.HasRelayerOutbox())
        {
            throw new InvalidOperationException("The Relayer outbox is already configured on these DbContext options. Configure AddRelayerOutbox, AddRelayerSqlServerOutbox or AddRelayerMySqlOutbox once.");
        }

        options ??= services.GetRequiredService<IOptionsSnapshot<EntityFrameworkCoreOutboxOptions>>().Value;

        if (services.GetService<TenantContext>() is { } tenant)
        {
            if (options.TenantBinding is null)
            {
                throw new InvalidOperationException("Configure TenantBinding on the outbox options in the authorized native DbContext factory when using AddRelayerTenancy.");
            }

            options.TenantBinding.ValidateContext(tenant);
        }

        var outbox = services.GetRequiredService<EntityFrameworkCoreOutbox>();
        var configuration = configure(services, options);

        foreach (var extension in builder.Options.Extensions)
        {
            if (extension.Info.IsDatabaseProvider)
            {
                configuration.Validate(builder.Options);
                break;
            }
        }

        ((IDbContextOptionsBuilderInfrastructure)builder).AddOrUpdateExtension(configuration);
        OutboxSaveChangesInterceptorAggregator.Configure(builder);
        OutboxTransactionInterceptorAggregator.Configure(builder);
        builder.AddInterceptors(new OutboxSaveChangesInterceptor(outbox, configuration, services),
            new OutboxTransactionInterceptor(outbox, configuration));
        return builder;
    }

    private sealed class RootProvider(IServiceProvider provider)
    {
        public IServiceProvider Provider
        {
            get;
        } = provider;
    }

    private sealed record OutboxConfigurationSection(IConfiguration Configuration);

    // The configuration binding generator skips init-only setters; bind scalars without runtime reflection.
    private sealed class OutboxOptionsFactory(IEnumerable<OutboxConfigurationSection> sections,
        IEnumerable<IConfigureOptions<EntityFrameworkCoreOutboxOptions>> setups,
        IEnumerable<IPostConfigureOptions<EntityFrameworkCoreOutboxOptions>> postConfigures,
        IEnumerable<IValidateOptions<EntityFrameworkCoreOutboxOptions>> validations)
        : OptionsFactory<EntityFrameworkCoreOutboxOptions>(setups, postConfigures, validations)
    {
        protected override EntityFrameworkCoreOutboxOptions CreateInstance(string name)
        {
            var options = new EntityFrameworkCoreOutboxOptions();

            foreach (var section in sections)
            {
                var configuration = section.Configuration;
                options = new()
                {
                    Schema = configuration[nameof(options.Schema)] ?? options.Schema,
                    TablePrefix = configuration[nameof(options.TablePrefix)] ?? options.TablePrefix,
                    Lanes = Read(configuration, name, nameof(options.Lanes), options.Lanes),
                    DispatchStoreName = configuration[nameof(options.DispatchStoreName)] ?? options.DispatchStoreName,
                    LeaseDuration = Read(configuration, name, nameof(options.LeaseDuration), options.LeaseDuration),
                    MaxDispatchAttempts = Read(configuration, name, nameof(options.MaxDispatchAttempts), options.MaxDispatchAttempts)
                };
            }

            return options;
        }

        private static T Read<T>(IConfiguration configuration, string name, string key, T fallback) where T : IParsable<T>
        {
            var value = configuration[key];

            if (value is null)
            {
                return fallback;
            }

            if (T.TryParse(value, CultureInfo.InvariantCulture, out var parsed))
            {
                return parsed;
            }

            throw new OptionsValidationException(name, typeof(EntityFrameworkCoreOutboxOptions),
                [$"{key}: '{value}' is invalid."]);
        }
    }
}
