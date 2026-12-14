using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Relayer;

public sealed class BillingFault
{
    public volatile bool Cleared;
}

internal static class BillingDeadLetters
{
    private const string Queue = "billing-orders";
    private const int Limit = 20;

    internal static void MapBillingDeadLetters(this WebApplication app)
    {
        var token = app.Configuration["BillingManagementToken"];

        if (string.IsNullOrWhiteSpace(token))
        {
            return;
        }

        var manager = app.Services.GetRequiredKeyedService<IDeadLetterManager>("commands");
        var fault = app.Services.GetRequiredService<BillingFault>();
        var expected = Encoding.UTF8.GetBytes($"Bearer {token}");

        app.MapGet("/dead-letters", (HttpContext context) =>
        {
            context.Response.Headers.ContentSecurityPolicy = "frame-ancestors 'none'; default-src 'none'; script-src 'unsafe-inline'; connect-src 'self'";
            return Results.File(Path.Combine(app.Environment.WebRootPath, "billing.html"), "text/html; charset=utf-8");
        });

        var group = app.MapGroup("/dead-letters");
        group.AddEndpointFilter((context, next) =>
        {
            var http = context.HttpContext;
            http.Response.Headers.CacheControl = "no-store";
            var supplied = Encoding.UTF8.GetBytes(http.Request.Headers.Authorization.ToString());
            return CryptographicOperations.FixedTimeEquals(expected, supplied)
                ? next(context)
                : ValueTask.FromResult<object?>(Results.Unauthorized());
        });

        group.MapGet("/messages", async (CancellationToken cancellationToken) =>
        {
            var page = await manager.PeekAsync(Queue, Limit, cancellationToken: cancellationToken);
            return Results.Ok(page.Messages.Select(Describe));
        });

        group.MapPost("/clear-fault", () =>
        {
            fault.Cleared = true;
            return Results.NoContent();
        });

        group.MapPost("/redrive", async (Redrive request, CancellationToken cancellationToken) =>
        {
            if (!request.ConfirmDuplicateRisk ||
                !long.TryParse(request.Sequence, NumberStyles.None, CultureInfo.InvariantCulture, out var sequence) || sequence <= 0)
            {
                return Results.BadRequest();
            }

            var sent = await manager.RedriveAsync(Queue,
                message => message.Features.GetRequired<ServiceBusReceivedMessage>().SequenceNumber == sequence,
                Limit, cancellationToken);
            return Results.Ok(new
            {
                Destination = Queue,
                request.Sequence,
                Sent = sent
            });
        });
    }

    private static object Describe(DeadLetterMessage message)
    {
        var native = message.Features.GetRequired<ServiceBusReceivedMessage>();
        var properties = native.ApplicationProperties;
        ActivityContext.TryParse(properties.GetValueOrDefault("traceparent") as string, null, out var trace);
        return new
        {
            Destination = Queue,
            Sequence = native.SequenceNumber.ToString(CultureInfo.InvariantCulture),
            message.MessageId,
            Reason = native.DeadLetterReason,
            Attempts = properties.GetValueOrDefault(FailureHeaders.Attempts) as string,
            History = ReadHistory(properties.GetValueOrDefault(FailureHeaders.History) as string),
            TraceId = trace == default ? null : trace.TraceId.ToString()
        };
    }

    // Project only attempt metadata. Exception messages and stack traces may include payloads.
    private static Failure[] ReadHistory(string? json)
    {
        if (json is { Length: <= 16384 })
        {
            try
            {
                return JsonSerializer.Deserialize<History>(json)?.Attempts ?? [];
            }
            catch (JsonException)
            {
                // A malformed optional header must not hide the delivery.
            }
        }

        return [];
    }

    private sealed record History(Failure[]? Attempts);

    private sealed record Failure(int Attempt, DateTimeOffset Time, string ExceptionType);

    private sealed record Redrive(string Sequence, bool ConfirmDuplicateRisk);
}
