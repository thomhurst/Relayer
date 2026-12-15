namespace Relayer;

// Shared native batch seam for EF coordination; providers bind the transaction and retain their own reusable storage and commands.
internal interface IOutboxBatch : IDisposable
{
    void AddRange(ReadOnlySpan<BufferedOutboxMessage> rows);

    void Execute();

    ValueTask ExecuteAsync(CancellationToken cancellationToken);
}
