namespace Relayer.Pipeline;

/// <summary>Reusable bookkeeping for the inbox records of one batch. Each store adds its native insert. It belongs to one consumer.</summary>
internal abstract class InboxBatch
{
    // The attempt's index for each ID. They differ after an invalid ID.
    private readonly List<int> _indexes = [];
    private readonly HashSet<Guid> _first = [];

    /// <summary>The IDs to record, in delivery order. An ID can appear twice.</summary>
    protected List<Guid> Ids
    {
        get;
    } = [];

    /// <summary>The insert adds the IDs that no earlier transaction recorded.</summary>
    protected HashSet<Guid> Inserted
    {
        get;
    } = [];

    internal static Guid ParseMessageId(string messageId)
    {
        if (!Guid.TryParse(messageId, out var id) || id == Guid.Empty || id.Version != 7)
        {
            throw new MessageEnvelopeException("Inbox processing requires the original non-empty UUIDv7 message ID.");
        }

        return id;
    }

    /// <summary>Reads the message IDs. A message without a valid ID fails alone, before the transaction.</summary>
    /// <returns>False when no message is left.</returns>
    internal bool Read(ConsumeBatchAttempt attempt)
    {
        for (var i = 0; i < attempt.Count; i++)
        {
            try
            {
                Ids.Add(ParseMessageId(attempt.GetMessageId(i)));
                _indexes.Add(i);
            }
            catch (MessageEnvelopeException error)
            {
                attempt.Fail(i, error);
            }
        }

        return Ids.Count != 0;
    }

    /// <summary>Keeps duplicates from the handler.</summary>
    internal (int Handled, int Repeats) ExcludeDuplicates(ConsumeBatchAttempt attempt)
    {
        if (Inserted.Count == Ids.Count)
        {
            return default;
        }

        var handled = 0;
        var repeats = 0;

        for (var i = 0; i < Ids.Count; i++)
        {
            if (Inserted.Remove(Ids[i]))
            {
                _first.Add(Ids[i]);
            }
            else if (_first.Contains(Ids[i]))
            {
                attempt.CompleteRepeat(_indexes[i]);
                repeats++;
            }
            else
            {
                attempt.CompleteHandled(_indexes[i]);
                handled++;
            }
        }

        return (handled, repeats);
    }

    internal void Clear()
    {
        Ids.Clear();
        _indexes.Clear();
        Inserted.Clear();
        _first.Clear();
    }
}
