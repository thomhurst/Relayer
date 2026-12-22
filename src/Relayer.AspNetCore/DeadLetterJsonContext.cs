using System.Text.Json.Serialization;

namespace Relayer.AspNetCore;

internal sealed record MessageSnapshot(string? MessageId, ReadOnlyMemory<byte>? Body);

internal sealed record PageSnapshot(MessageSnapshot[] Messages, string? NextCursor);

internal sealed record OperationResult(int AffectedMessages);

internal sealed record ErrorResponse(string Error);

internal sealed record MaintenanceRequest(string Source, int MaxMessages = 20)
{
    // System.Text.Json calls the setter only when the request includes messageIds.
    public string[]? MessageIds
    {
        get;
        set
        {
            field = value ?? throw new ArgumentException("messageIds cannot be null. Omit it or supply a non-empty array for redrive.");
        }
    }

    // A null cursor would restart at the first message, which a client that follows nextCursor to its end does not expect.
    public string? Cursor
    {
        get;
        set
        {
            field = value ?? throw new ArgumentException("cursor cannot be null. Omit it to redrive from the first message, or supply a nextCursor that GET messages returned.");
        }
    }
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    AllowDuplicateProperties = false, UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(DeadLetterSource[]))]
[JsonSerializable(typeof(PageSnapshot))]
[JsonSerializable(typeof(OperationResult))]
[JsonSerializable(typeof(ErrorResponse))]
[JsonSerializable(typeof(MaintenanceRequest))]
internal sealed partial class DeadLetterJsonContext : JsonSerializerContext;
