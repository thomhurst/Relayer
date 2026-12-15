using System.Globalization;
using System.Runtime.CompilerServices;
using Amazon.SQS.Model;
using Relayer.Transports;

namespace Relayer.AmazonSqs;

// The batch pipeline's ProcessBatchAsync.
internal delegate ValueTask SqsBatchReceiveDelegate(ReadOnlyMemory<SqsDelivery> deliveries, Memory<Disposition> dispositions,
    CancellationToken cancellationToken);

// Passes one native receive to a batch handler. The pipeline settles the deliveries in order once each has a durable outcome,
// so the completed ones wait here and the last settlement deletes them with one native request inside the process span.
internal sealed class SqsHandlerBatch : ISqsReceiveBatch
{
    private readonly SqsConsumer _owner;
    private readonly SqsBatchReceiveDelegate _receive;
    private readonly SqsDelivery[] _deliveries;
    private readonly Disposition[] _dispositions;
    private readonly DeleteMessageBatchRequestEntry[] _entries;
    private readonly DeleteMessageBatchRequest _delete;
    private List<Exception>? _failures;
    private int _count;
    private int _settled;

    internal SqsHandlerBatch(SqsConsumer owner, SqsBatchReceiveDelegate receive, int size)
    {
        _owner = owner;
        _receive = receive;
        _deliveries = new SqsDelivery[size];
        _dispositions = new Disposition[size];
        _entries = new DeleteMessageBatchRequestEntry[size];

        for (var i = 0; i < size; i++)
        {
            _deliveries[i] = owner.CreateDelivery(this);
            _entries[i] = new()
            {
                Id = i.ToString(CultureInfo.InvariantCulture)
            };
        }

        _delete = new()
        {
            QueueUrl = owner.QueueUrl,
            Entries = new(size)
        };
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask ProcessAsync(ReceiveMessageResponse response, long receivedAt, CancellationToken abort)
    {
        _count = response.Messages.Count;
        _settled = 0;

        try
        {
            for (var i = 0; i < _count; i++)
            {
                _deliveries[i].Prepare(response.Messages[i], receivedAt, response.ResponseMetadata?.RequestId);
            }

            await _receive(_deliveries.AsMemory(0, _count), _dispositions.AsMemory(0, _count), abort).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (abort.IsCancellationRequested)
        {
        }
        catch (Exception error)
        {
            // Deliveries that were not deleted become visible again.
            _owner.ReportProcessingFailure(error);
        }
        finally
        {
            for (var i = 0; i < _count; i++)
            {
                _deliveries[i].Clear();
                _entries[i].ReceiptHandle = null;
            }

            _delete.Entries.Clear();
            _failures = null;
        }
    }

    internal ValueTask SettleAsync(SqsSettlement settlement, SqsDelivery delivery, in Disposition disposition, CancellationToken token)
    {
        var index = _settled++;

        if (disposition.Kind == DispositionKind.Complete)
        {
            _entries[index].ReceiptHandle = delivery.Message.ReceiptHandle;
            _delete.Entries.Add(_entries[index]);
        }
        else if (disposition.Kind != DispositionKind.SettledByHandler)
        {
            return SettleSingleAsync(settlement, delivery, disposition, token);
        }

        return _settled == _count ? CompleteAsync(settlement, token) : default;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SettleSingleAsync(SqsSettlement settlement, SqsDelivery delivery, Disposition disposition, CancellationToken token)
    {
        try
        {
            await settlement.SettleAsync(delivery, disposition, token).ConfigureAwait(false);
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            // The completed deliveries must still be deleted, so report this after the last settlement.
            AddFailure(delivery, error);
        }

        if (_settled == _count)
        {
            await CompleteAsync(settlement, token).ConfigureAwait(false);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask CompleteAsync(SqsSettlement settlement, CancellationToken token)
    {
        if (_delete.Entries.Count > 0)
        {
            await settlement.DeleteBatchAsync(this, _owner.Client, _delete, token).ConfigureAwait(false);
        }

        if (_failures is { } failures)
        {
            throw failures.Count == 1 ? failures[0] : new AggregateException("SQS could not settle several messages of one batch.", failures);
        }
    }

    // Returns whether any entry was not deleted.
    internal bool ReadDeleteResults(DeleteMessageBatchResponse? deleted, Exception? requestFailure)
    {
        Span<int> results = stackalloc int[SqsDeleteResults.MaxEntries];
        SqsDeleteResults.Read(deleted, results);
        var failed = false;

        foreach (var entry in _delete.Entries)
        {
            var index = entry.Id[0] - '0';

            if (SqsDeleteResults.GetError(deleted, results[index], requestFailure) is { } error)
            {
                AddFailure(_deliveries[index], error);
                failed = true;
            }
        }

        return failed;
    }

    // The pipeline attributes a settlement error to the delivery that it settled last, so the error names its own message.
    private void AddFailure(SqsDelivery delivery, Exception error)
    {
        (_failures ??= []).Add(new InvalidOperationException(
            $"SQS could not settle message '{delivery.Message.MessageId}': {error.Message}", error));
    }

    public void Dispose()
    {
        foreach (var delivery in _deliveries)
        {
            delivery.Dispose();
        }
    }
}
