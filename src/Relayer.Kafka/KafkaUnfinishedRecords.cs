using Relayer.Transports;

namespace Relayer.Kafka;

// The records of one native batch that still need an outcome. Dekaf marks a batch as a whole, so a batch that the
// circuit holds keeps the outcome of each record here. Pooled by the consumer, and used only with a circuit breaker.
internal sealed class KafkaUnfinishedRecords(int batchSize)
{
    private readonly int[] _positions = new int[batchSize];
    private int _held;

    internal int Count
    {
        get; private set;
    }

    // The position of an unfinished record in the native batch.
    internal int GetPosition(int index)
    {
        return _positions[index];
    }

    internal void Reset(int count)
    {
        for (var i = 0; i < count; i++)
        {
            _positions[i] = i;
        }

        Count = count;
        _held = 0;
    }

    // Called once per record of an attempt, in order, so a held position never overwrites one that is still to come.
    internal void Settle(int index, in Disposition disposition)
    {
        if (disposition.Kind == DispositionKind.Redeliver)
        {
            _positions[_held++] = _positions[index];
            return;
        }

        KafkaConsumer.EnsureComplete(in disposition);
    }

    // Keeps only the records that the last attempt held. Returns false when every record has a durable outcome.
    internal bool EndAttempt()
    {
        Count = _held;
        _held = 0;
        return Count != 0;
    }
}
