using Relayer.Transports;

namespace Relayer.AmazonSqs;

internal static class AwsBatch
{
    private static readonly string[] s_ids = ["0", "1", "2", "3", "4", "5", "6", "7", "8", "9"];

    internal static string EntryId(int index)
    {
        return s_ids[index];
    }

    internal static int GroupEnd(ReadOnlySpan<OutgoingMessage> messages, int start)
    {
        var destination = messages[start].Destination;
        var end = start + 1;

        while (end < messages.Length && messages[end].Destination == destination)
        {
            end++;
        }

        return end;
    }
}
