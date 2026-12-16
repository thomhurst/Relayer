using Amazon.SQS;
using Amazon.SQS.Model;

namespace Relayer.AmazonSqs;

// Maps a native batch delete response to the entries of its request. Entry IDs are single decimal digits, because SQS
// accepts at most ten entries.
internal static class SqsDeleteResults
{
    internal const int MaxEntries = 10;

    // Zero means missing, -1 success, and positive values index Failed from one.
    internal static void Read(DeleteMessageBatchResponse? deleted, Span<int> results)
    {
        results.Clear();

        if (deleted?.Successful is { } successes)
        {
            foreach (var entry in successes)
            {
                if (entry.Id is [>= '0' and <= '9'])
                {
                    results[entry.Id[0] - '0'] = -1;
                }
            }
        }

        if (deleted?.Failed is { } failures)
        {
            for (var i = 0; i < failures.Count; i++)
            {
                var id = failures[i].Id;

                if (id is [>= '0' and <= '9'] && results[id[0] - '0'] <= 0)
                {
                    results[id[0] - '0'] = i + 1;
                }
            }
        }
    }

    internal static Exception? GetError(DeleteMessageBatchResponse? deleted, int result, Exception? requestFailure)
    {
        if (result > 0)
        {
            var entry = deleted!.Failed[result - 1];
            return new AmazonSQSException(entry.Message)
            {
                ErrorCode = entry.Code,
                RequestId = deleted.ResponseMetadata?.RequestId
            };
        }

        if (result == 0 && requestFailure is null)
        {
            return new InvalidOperationException("SQS DeleteMessageBatch omitted the delivery's result; native redelivery remains enabled.");
        }

        return requestFailure;
    }
}
