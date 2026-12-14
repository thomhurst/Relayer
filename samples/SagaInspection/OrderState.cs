using Relayer.Sagas.EntityFrameworkCore;

namespace SagaInspection;

// Extend the timeout guide's existing state. Customer illustrates data the inspector must never read.
public sealed class OrderState : EntityFrameworkCoreSagaData
{
    public required string Tenant
    {
        get; init;
    }

    public Guid WaitId
    {
        get; set;
    }

    public DateTimeOffset? DueAt
    {
        get; set;
    }

    public int TimeoutCount
    {
        get; set;
    }

    public string? TraceId
    {
        get; set;
    }

    public string? Customer
    {
        get; set;
    }
}
