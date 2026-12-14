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
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    AllowDuplicateProperties = false, UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(DeadLetterSource[]))]
[JsonSerializable(typeof(PageSnapshot))]
[JsonSerializable(typeof(OperationResult))]
[JsonSerializable(typeof(ErrorResponse))]
[JsonSerializable(typeof(MaintenanceRequest))]
internal sealed partial class DeadLetterJsonContext : JsonSerializerContext;
