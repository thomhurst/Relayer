namespace Relayer.Sagas.EntityFrameworkCore;

/// <summary>Process data using SQL Server's database-generated rowversion concurrency token.</summary>
public abstract class SqlServerSagaData : SagaData
{
    /// <summary>The native concurrency token. Configure Property(s => s.Version).IsRowVersion().</summary>
    public byte[] Version
    {
        get; set;
    } = [];
}
