using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql;

// The consume pipeline already classified a local handler's failure. Only native send failures reach the shared classifier.
internal sealed class PostgreSqlDispatchFailures(IServiceScopeFactory? scopes, ILogger logger)
{
    private readonly OutboxDispatchFailures _sends = new(scopes, logger);

    // The local-delivery wrapper only carries the classified action; record the handler's own failure.
    internal static string Describe(Exception error)
    {
        return OutboxErrorText.Describe(error is PostgreSqlLocalFailure { InnerException: { } inner } ? inner : error);
    }

    internal ValueTask<FailureAction> ClassifyAsync(Exception error, Guid id, string wireType,
        int attempt, string? tenantId, OutgoingMessage message, CancellationToken cancellationToken)
    {
        return error is PostgreSqlLocalFailure local ? new(local.Action) : _sends.ClassifyAsync(error, id, wireType, attempt, tenantId, message, cancellationToken);
    }
}
