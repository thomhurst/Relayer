namespace Relayer.Sagas.EntityFrameworkCore;

/// <summary>Process data using an integer concurrency token that each saga save increases by one.</summary>
/// <remarks>MySQL has no row version that the database generates for every update.</remarks>
public abstract class MySqlSagaData : SagaData, IIncrementedSagaVersion
{
    /// <summary>The concurrency token. Configure Property(s => s.Version).IsConcurrencyToken(), not IsRowVersion().</summary>
    /// <remarks>Increase the column in every update that does not go through a saga, such as a manual SQL correction.</remarks>
    public long Version
    {
        get; private set;
    }
}
