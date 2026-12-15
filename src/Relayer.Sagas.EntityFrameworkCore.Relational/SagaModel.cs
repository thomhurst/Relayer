using System.Diagnostics.CodeAnalysis;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.Extensions.DependencyInjection;

namespace Relayer.Sagas.EntityFrameworkCore;

// State model checks shared by every provider's saga registration.
internal static class SagaModel
{
    // The members EF Core needs to find a state type in the model.
    internal const DynamicallyAccessedMemberTypes StateMembers = DynamicallyAccessedMemberTypes.PublicConstructors
        | DynamicallyAccessedMemberTypes.NonPublicConstructors | DynamicallyAccessedMemberTypes.PublicFields
        | DynamicallyAccessedMemberTypes.NonPublicFields | DynamicallyAccessedMemberTypes.PublicProperties
        | DynamicallyAccessedMemberTypes.NonPublicProperties | DynamicallyAccessedMemberTypes.Interfaces;
    private const string Version = "Version";

    internal static void Validate<TContext, [DynamicallyAccessedMembers(StateMembers)] TState>(IServiceProvider services,
        Func<IProperty, bool> isNativeVersion, string versionError)
        where TContext : DbContext
        where TState : SagaData
    {
        var entity = services.GetRequiredService<TContext>().Model.FindEntityType(typeof(TState))
            ?? throw new InvalidOperationException($"Map saga state '{typeof(TState)}' in the selected DbContext.");
        var key = entity.FindPrimaryKey();

        if (key is null || key.Properties.Count != 1 || key.Properties[0].Name != nameof(SagaData.Id)
            || key.Properties[0].ValueGenerated != ValueGenerated.Never)
        {
            throw new InvalidOperationException("Saga state requires Id as its sole primary key with ValueGeneratedNever.");
        }

        if (entity.FindProperty(Version) is not { IsConcurrencyToken: true, ValueGenerated: ValueGenerated.OnAddOrUpdate } version
            || !isNativeVersion(version))
        {
            throw new InvalidOperationException(versionError);
        }
    }
}
