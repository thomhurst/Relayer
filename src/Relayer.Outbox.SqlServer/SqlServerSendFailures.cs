using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer;

// Decides what happens to a failed send. An application's RetrySendFailure replaces the registered IFailureClassifier.
internal sealed partial class SqlServerSendFailures(Func<Exception, bool>? retrySendFailure, IServiceScopeFactory? scopes, ILogger logger)
{
    private readonly OutboxDispatchFailures _failures = new(scopes, logger);

    // Null counts the failure against MaxDispatchAttempts.
    internal async ValueTask<FailureAction?> ClassifyAsync(Exception error, Guid id, string wireType,
        int attempt, string? tenantId, OutgoingMessage message, CancellationToken cancellationToken)
    {
        if (retrySendFailure is null)
        {
            return await _failures.ClassifyAsync(error, id, wireType, attempt, tenantId, message, cancellationToken).ConfigureAwait(false);
        }

        try
        {
            return retrySendFailure(error) ? FailureAction.Retry : null;
        }
        catch (Exception classificationError)
        {
            PredicateFailed(logger, classificationError);
            return null;
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "RetrySendFailure threw; recording the original send failure against the poison budget.")]
    private static partial void PredicateFailed(ILogger logger, Exception exception);
}
