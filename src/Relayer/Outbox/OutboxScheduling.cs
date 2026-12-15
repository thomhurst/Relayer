namespace Relayer.Outbox;

// One hosted worker that delivers future-due rows. Create it only in a registration that installs that worker.
internal abstract class OutboxSchedulingWorker<TConnection>(string schema, string tablePrefix, int? orderedLanes)
    where TConnection : class
{
    internal bool Ordered => orderedLanes is not null;

    internal bool MatchesStore(string writerSchema, string writerTablePrefix, int writerLanes)
    {
        return schema == writerSchema && tablePrefix == writerTablePrefix && (orderedLanes ?? writerLanes) == writerLanes;
    }

    internal abstract bool MatchesDatabase(TConnection writer);
}

// Reports whether registered workers deliver scheduled rows for one writer.
internal sealed class OutboxScheduling<TConnection>(IEnumerable<OutboxSchedulingWorker<TConnection>> workers)
    where TConnection : class
{
    private readonly OutboxSchedulingWorker<TConnection>[] _workers = [.. workers];

    // Startup validation passes no connection. The application chooses the database when it begins a transaction.
    internal (bool Unordered, bool Ordered) GetCapabilities(string schema, string tablePrefix, int lanes, TConnection? writer = null)
    {
        var unordered = false;
        var ordered = false;

        foreach (var worker in _workers)
        {
            if ((worker.Ordered ? ordered : unordered) || !worker.MatchesStore(schema, tablePrefix, lanes) ||
                (writer is not null && !worker.MatchesDatabase(writer)))
            {
                continue;
            }

            if (worker.Ordered)
            {
                ordered = true;
            }
            else
            {
                unordered = true;
            }
        }

        return (unordered, ordered);
    }
}

// Lets a store name the worker registration that a rejected scheduled send needs.
internal interface IOutboxSchedulingGuidance
{
    string? GetSchedulingGuidance(bool ordered);
}
