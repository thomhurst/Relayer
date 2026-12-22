using System.Globalization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox;

// Applies the registered IFailureClassifier to a failed outbox send, for every store that supports it.
// Classifier scopes and context views exist only on the failed-send path.
internal sealed partial class OutboxDispatchFailures(IServiceScopeFactory? scopes, ILogger logger)
{
    private readonly DefaultFailureClassifier _fallback = new();

    // Claims are compacted and rows are sorted by endpoint, so a failed claim finds its row by ID.
    internal static BufferedOutboxMessage FindRow(List<BufferedOutboxMessage> rows, int count, Guid id)
    {
        for (var i = 0; i < count; i++)
        {
            if (rows[i].Id == id)
            {
                return rows[i];
            }
        }

        throw new InvalidOperationException("The failed claim has no dispatch row.");
    }

    internal async ValueTask<FailureAction> ClassifyAsync(Exception error, Guid id, string wireType,
        int attempt, string? tenantId, OutgoingMessage message, CancellationToken cancellationToken)
    {
        FailureAction? action = null;

        if (scopes is not null)
        {
            // An application error here must not lose the failed attempt or roll back rows already sent in the batch.
            try
            {
                await using var scope = scopes.CreateAsyncScope();
                var services = scope.ServiceProvider;

                if (tenantId is not null && services.GetService<TenantContext>() is { } tenant)
                {
                    tenant.Id = new(tenantId);
                }

                if (services.GetService<IFailureClassifier>() is { } classifier)
                {
                    var classified = classifier.Classify(error, new Context(id, wireType, attempt, message, services, cancellationToken));

                    if (!Enum.IsDefined(classified))
                    {
                        throw new InvalidOperationException("IFailureClassifier returned an undefined FailureAction.");
                    }

                    // Assigned before the scope is disposed, so a disposal error keeps the decision.
                    action = classified;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception classificationError)
            {
                ClassificationFailed(logger, classificationError);
            }
        }

        return action ?? _fallback.Classify(error, new Context(id, wireType, attempt, message, null, cancellationToken));
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Outbox send failure classification threw; recording the original send failure.")]
    private static partial void ClassificationFailed(ILogger logger, Exception exception);

    private sealed class Context(Guid id, string wireType, int attempt, OutgoingMessage message,
        IServiceProvider? services, CancellationToken cancellationToken) : MessageContext
    {
        public override string MessageId => id.ToString();

        public override MessageType MessageType
        {
            get
            {
                var separator = wireType.LastIndexOf(";v=", StringComparison.Ordinal);
                return separator >= 0 && int.TryParse(wireType.AsSpan(separator + 3), NumberStyles.None, CultureInfo.InvariantCulture, out var version)
                    ? new(wireType[..separator], version) : new(wireType, 1);
            }
        }

        public override MessageHeaders Headers
        {
            get;
        } = new HeadersView(message.Headers);

        public override int Attempt => attempt;

        public override IServiceProvider Services => services ?? throw new InvalidOperationException("Dispatch classifier services require a registered IServiceScopeFactory.");

        public override MessageFeatures Features
        {
            get;
        } = new();

        public override CancellationToken CancellationToken => cancellationToken;
    }

    private sealed class HeadersView(ReadOnlyMemory<KeyValuePair<string, WireString>> headers) : MessageHeaders
    {
        public override bool TryGetValue(string name, out WireString value)
        {
            foreach (var header in headers.Span)
            {
                if (header.Key == name)
                {
                    value = header.Value;
                    return true;
                }
            }

            value = default;
            return false;
        }
    }
}
