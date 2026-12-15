using Microsoft.Extensions.Options;

namespace Relayer.Outbox.EntityFrameworkCore;

internal abstract class OutboxOptionsValidator : IValidateOptions<EntityFrameworkCoreOutboxOptions>
{
    protected abstract void Validate(EntityFrameworkCoreOutboxOptions options);

    public ValidateOptionsResult Validate(string? name, EntityFrameworkCoreOutboxOptions options)
    {
        try
        {
            Validate(options);
            return ValidateOptionsResult.Success;
        }
        catch (ArgumentException error)
        {
            return ValidateOptionsResult.Fail(error.Message);
        }
    }

    // Rules that do not depend on the database provider.
    internal static void ValidateCommon(EntityFrameworkCoreOutboxOptions options)
    {
        options.TenantBinding?.Validate();

        if (options.Lanes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Lanes must be positive.");
        }

        if (options.DispatchStoreName is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(options.DispatchStoreName);
        }
    }
}
