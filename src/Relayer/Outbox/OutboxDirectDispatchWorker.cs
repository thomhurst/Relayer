using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox;

// One commit/recovery dispatch state machine. Providers retain their native row buffers,
// database commands, transactional completion and failure classification.
internal abstract class OutboxDirectDispatchWorker<TBatch> : BackgroundService where TBatch : class
{
    private readonly Channel<TBatch?> _queue;
    private readonly TBatch?[] _pool;
    private readonly int _queueCapacity;
    private readonly int _batchSize;
    private readonly TimeSpan _claimDuration;
    private readonly TimeProvider? _leaseTime;
    protected readonly FrozenDictionary<string, ITransport> _transports;
    private readonly DirectDispatchCapabilityCache _capabilities = new();
    protected readonly OutgoingMessage[] _messages;
    protected readonly OutboxClaim[] _claims;
    protected readonly bool[] _claimed;
    protected readonly DateTimeOffset[] _created;
    protected readonly RelayerInstrumentation? _instrumentation;
    protected readonly ILogger _logger;
    private int _deferredDispatchRequested;

    protected OutboxDirectDispatchWorker(int queueCapacity, int batchSize, TimeSpan claimDuration, IEnumerable<ITransport> transports,
        ILogger logger, RelayerInstrumentation? instrumentation, TimeProvider? leaseTime = null)
    {
        _queueCapacity = queueCapacity;
        _batchSize = batchSize;
        _claimDuration = claimDuration;
        _leaseTime = leaseTime;
        _logger = logger;
        _instrumentation = instrumentation;
        _transports = transports.ToFrozenDictionary(static transport => transport.Name, StringComparer.Ordinal);
        _queue = Channel.CreateBounded<TBatch?>(new BoundedChannelOptions(queueCapacity)
        {
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait
        });
        _pool = new TBatch?[queueCapacity + 1];
        _messages = new OutgoingMessage[batchSize];
        _claims = new OutboxClaim[batchSize];
        _claimed = new bool[batchSize];
        _created = new DateTimeOffset[batchSize];
    }

    protected abstract TBatch CreateBatch();

    protected abstract int Count(TBatch batch);

    protected abstract void Append(TBatch batch, TBatch source);

    protected abstract void Sort(TBatch batch);

    protected abstract void Clear(TBatch batch);

    protected abstract (string Transport, string Destination) Endpoint(TBatch batch, int offset);

    // Preserve partial progress if projecting a row throws: the caller clears every populated slot.
    protected abstract void PrepareGroup(TBatch batch, ref int offset, int limit, ref int count);

    protected abstract void LogFailure(Exception error);

    protected abstract ValueTask<int> SkipInvalidGroupAsync(TBatch batch, int offset, Exception error,
        bool recovery, CancellationToken cancellationToken);

    // Native operations are forwarded unchanged, without another async state machine on the success path.
    protected abstract ValueTask ClaimAsync(int count, DateTimeOffset now, DateTimeOffset expires, bool deferred,
        CancellationToken cancellationToken);

    protected abstract ValueTask<long> CompleteAsync(int offset, int count, CancellationToken cancellationToken);

    // Returns true only when the row was discarded, so nothing in the database keeps the error.
    protected abstract ValueTask<bool> RecordSendFailureAsync(TBatch batch, int index, Exception error,
        CancellationToken cancellationToken, bool propagateDatabaseFailures, bool retryable = true);

    protected virtual void Completed(long count, bool recovery, bool single = false)
    {
        _instrumentation?.AddOutboxPending(-count);
    }

    protected virtual void LocalSettled(Guid rowId)
    {
        _instrumentation?.ObserveOutboxSettled(rowId);
    }

    protected virtual bool HonorConfirmedSingle => false;

    protected virtual bool CheckCancellationBeforeRetry => true;

    // A provider can raise the transport's limit for local rows that it claims together but runs separately.
    protected virtual int GroupLimit(TBatch batch, int offset, ITransport transport, int limit, int batchSize, bool background)
    {
        return limit;
    }

    // Reserves one slot per row and reports how many of the prepared rows may be claimed.
    protected virtual object? EnterGroup(TBatch batch, int offset, int count, ITransport transport, out int admitted)
    {
        admitted = count;
        return null;
    }

    protected virtual void DeferGroup(TBatch batch, int offset, ITransport transport)
    {
    }

    protected virtual ValueTask DispatchDeferredAsync(CancellationToken cancellationToken)
    {
        return default;
    }

    protected void RequestDeferredDispatch()
    {
        if (Interlocked.Exchange(ref _deferredDispatchRequested, 1) == 0)
        {
            // A null entry wakes an idle reader. A full channel already has work to wake it.
            _queue.Writer.TryWrite(null);
        }
    }

    protected virtual ValueTask SendLocalAsync(TBatch batch, int offset, ITransport transport, CancellationToken cancellationToken)
    {
        throw new InvalidOperationException("This dispatcher has no transactional local transport.");
    }

    protected virtual bool RunsLocalInBackground(object admission)
    {
        return false;
    }

    // Takes ownership of one claimed local row, its reserved slot and its settlement. The offset is the row to
    // search from, and moves past the started row.
    protected virtual void StartLocal(TBatch batch, ref int offset, int index, ITransport transport,
        object admission, CancellationToken cancellationToken)
    {
        throw new InvalidOperationException("This dispatcher has no background local transport.");
    }

    protected virtual Task DrainLocalDispatchAsync()
    {
        return Task.CompletedTask;
    }

    protected virtual void ExitGroup(object admission, int slots)
    {
    }

    protected virtual bool CanDispatch(long started, TimeSpan? budget, TimeProvider? timeProvider)
    {
        return true;
    }

    protected TBatch RentBatch()
    {
        for (var i = 0; i < _pool.Length; i++)
        {
            if (Interlocked.Exchange(ref _pool[i], null) is { } batch)
            {
                return batch;
            }
        }

        return CreateBatch();
    }

    // Called after the provider has transferred payload ownership following durable commit.
    protected void Enqueue(TBatch batch)
    {
        var count = Count(batch);

        if (count != 0)
        {
            if (_queue.Writer.TryWrite(batch))
            {
                return;
            }

            try
            {
                OutboxDirectDispatchLog.NotQueued(_logger, count);
            }
            catch (Exception)
            {
                // The transaction already committed. A logging provider cannot change its outcome.
            }
        }

        Return(batch);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // No committing Activity or scoped service travels with a queued batch.
        try
        {
            while (await _queue.Reader.WaitToReadAsync(stoppingToken).ConfigureAwait(false))
            {
                while (_queue.Reader.TryRead(out var batch))
                {
                    try
                    {
                        if (Volatile.Read(ref _deferredDispatchRequested) != 0)
                        {
                            Interlocked.Exchange(ref _deferredDispatchRequested, 0);
                            await DispatchDeferredAsync(stoppingToken).ConfigureAwait(false);
                        }

                        if (batch is not null)
                        {
                            Coalesce(batch, _queueCapacity - 1);
                            await DispatchAsync(batch, stoppingToken, background: true).ConfigureAwait(false);
                        }
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (Exception error)
                    {
                        LogFailure(error);
                    }
                    finally
                    {
                        if (batch is not null)
                        {
                            Return(batch);
                        }
                    }
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            Retire();
            await DrainLocalDispatchAsync().ConfigureAwait(false);
        }
    }

    // Catalog scheduling executes one bounded pass without starting a background task.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask DispatchQueuedAsync(CancellationToken cancellationToken)
    {
        for (var i = 0; i < _queueCapacity && _queue.Reader.TryRead(out var batch); i++)
        {
            if (batch is null)
            {
                continue;
            }

            try
            {
                i += Coalesce(batch, _queueCapacity - i - 1);
                await DispatchAsync(batch, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                Return(batch);
            }
        }
    }

    // Never wait for another commit. Bound both retained rows and notifications drained;
    // a large transaction keeps its existing within-commit dispatch behavior.
    internal int Coalesce(TBatch batch, int notificationLimit)
    {
        var drained = 0;

        while (drained < notificationLimit && Count(batch) < _batchSize &&
            _queue.Reader.TryPeek(out var next) && next is not null && Count(next) <= _batchSize - Count(batch) &&
            _queue.Reader.TryRead(out next) && next is not null)
        {
            try
            {
                Append(batch, next);
            }
            finally
            {
                Return(next);
            }

            drained++;
        }

        return drained;
    }

    internal void Retire()
    {
        _queue.Writer.TryComplete();

        while (_queue.Reader.TryRead(out var batch))
        {
            if (batch is not null)
            {
                Return(batch);
            }
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _queue.Writer.TryComplete();

        try
        {
            if (ExecuteTask is { } task)
            {
                await task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            await base.StopAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    protected async ValueTask DispatchAsync(TBatch batch, CancellationToken cancellationToken,
        bool recovery = false, bool propagateDatabaseFailures = false, TimeSpan? admissionBudget = null,
        TimeProvider? admissionTimeProvider = null, bool background = false, bool deferred = false)
    {
        var started = admissionBudget.HasValue ? (admissionTimeProvider ?? TimeProvider.System).GetTimestamp() : 0;
        Sort(batch);
        var offset = 0;

        while (offset < Count(batch) && CanDispatch(started, admissionBudget, admissionTimeProvider))
        {
            var endpoint = Endpoint(batch, offset);
            ITransport transport;
            int limit;

            try
            {
                if (!_transports.TryGetValue(endpoint.Transport, out transport!))
                {
                    throw new InvalidOperationException($"Outbox row references unregistered transport '{endpoint.Transport}'. Register its named ITransport.");
                }

                limit = GroupLimit(batch, offset, transport,
                    Math.Min(_batchSize, _capabilities.Get(transport, endpoint.Destination).MaxBatchSize), _batchSize, background);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception error)
            {
                LogFailure(error);
                offset = await SkipInvalidGroupAsync(batch, offset, error, recovery, cancellationToken).ConfigureAwait(false);
                continue;
            }

            var count = 0;
            object? admission = null;
            var slots = 0;

            try
            {
                var first = offset;
                PrepareGroup(batch, ref offset, limit, ref count);
                admission = EnterGroup(batch, first, count, transport, out var admitted);

                if (admitted == 0)
                {
                    // Reject one row. Another worker can release a slot before the next row is considered.
                    offset = first + 1;

                    if (background)
                    {
                        DeferGroup(batch, first, transport);
                    }

                    continue;
                }

                if (admitted < count)
                {
                    // Another worker took a slot after the group was sized. The next group retries the remaining rows.
                    offset = first + admitted;
                    Array.Clear(_messages, admitted, count - admitted);
                    Array.Clear(_claims, admitted, count - admitted);
                    count = admitted;
                }

                slots = admission is null ? 0 : admitted;

                var now = DateTimeOffset.UtcNow;
                var expires = now + _claimDuration;
                // PostgreSQL leases use database time; measure age from before the round trip.
                var claimStarted = _leaseTime?.GetTimestamp() ?? 0;
                await ClaimAsync(count, now, expires, deferred, cancellationToken).ConfigureAwait(false);
                var live = CompactClaims(_messages.AsSpan(0, count), _claims.AsSpan(0, count), _claimed.AsSpan(0, count),
                    _created.AsSpan(0, count));

                if (admission is not null && live < slots)
                {
                    // Rows claimed elsewhere must not hold slots while this group's handlers run.
                    ExitGroup(admission, slots - live);
                    slots = live;
                }

                if (live == 0)
                {
                    continue;
                }

                if (ClaimExpired(expires, claimStarted))
                {
                    OutboxDirectDispatchLog.ClaimExpired(_logger, live);
                    continue;
                }

                var running = 0;

                try
                {
                    if (_instrumentation is not null)
                    {
                        var dispatchTime = _leaseTime?.GetUtcNow() ?? DateTimeOffset.UtcNow;

                        for (var i = 0; i < live; i++)
                        {
                            _instrumentation.RecordOutboxDispatchLag(dispatchTime - _created[i]);
                        }
                    }

                    if (admission is not null)
                    {
                        if (background && RunsLocalInBackground(admission))
                        {
                            var row = first;

                            while (running < live)
                            {
                                // A handler runs on this reader until its first await, so recheck before each start.
                                cancellationToken.ThrowIfCancellationRequested();

                                if (running != 0 && ClaimExpired(expires, claimStarted))
                                {
                                    OutboxDirectDispatchLog.ClaimExpired(_logger, live - running);
                                    break;
                                }

                                StartLocal(batch, ref row, running, transport, admission, cancellationToken);
                                running++;
                                slots--;
                            }

                            continue;
                        }

                        await SendLocalAsync(batch, first, transport, cancellationToken).ConfigureAwait(false);
                        Completed(1, recovery);
                        LocalSettled(_claims[0].MessageId);
                        continue;
                    }

                    if (live == 1)
                    {
                        await transport.SendAsync(_messages[0], cancellationToken).ConfigureAwait(false);
                    }
                    else
                    {
                        await transport.SendBatchAsync(_messages.AsMemory(0, live), cancellationToken).ConfigureAwait(false);
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception error)
                {
                    // The consume pipeline already logged a handler failure it handed back for retry or poison.
                    if (error is not ConsumeFailureHandoff)
                    {
                        LogFailure(error);
                    }

                    // Started local rows settle themselves.
                    for (var i = running; i < live; i++)
                    {
                        try
                        {
                            if ((live > 1 || HonorConfirmedSingle) && error is IBatchSendFailure result && result.IsConfirmed(i))
                            {
                                await CompleteSingleAsync(i, recovery, propagateDatabaseFailures, cancellationToken).ConfigureAwait(false);
                                continue;
                            }

                            if (live > 1 && admission is null)
                            {
                                if (CheckCancellationBeforeRetry)
                                {
                                    cancellationToken.ThrowIfCancellationRequested();
                                }

                                if (ClaimExpired(expires, claimStarted))
                                {
                                    continue;
                                }

                                Exception? singleError = null;

                                try
                                {
                                    await transport.SendAsync(_messages[i], cancellationToken).ConfigureAwait(false);
                                }
                                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                                {
                                    throw;
                                }
                                catch (Exception failure)
                                {
                                    singleError = failure;
                                }

                                if (singleError is null)
                                {
                                    // Completion failures must never be classified as failed sends.
                                    await CompleteSingleAsync(i, recovery, propagateDatabaseFailures, cancellationToken).ConfigureAwait(false);
                                    continue;
                                }

                                // Only the batch error is logged so far. Other outcomes keep this error in the row, so an outage does not log every message.
                                if (await RecordSendFailureAsync(batch, i, singleError, cancellationToken, propagateDatabaseFailures).ConfigureAwait(false))
                                {
                                    OutboxDirectDispatchLog.Discarded(_logger, _claims[i].MessageId, singleError);
                                }
                            }
                            else
                            {
                                await RecordSendFailureAsync(batch, i, error, cancellationToken, propagateDatabaseFailures,
                                retryable: admission is null).ConfigureAwait(false);
                            }
                        }
                        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (Exception failure) when (!propagateDatabaseFailures)
                        {
                            LogFailure(failure);
                        }
                    }

                    continue;
                }
                // Successful broker sends never consume attempts or release claims when completion fails.
                try
                {
                    var completed = await CompleteAsync(0, live, cancellationToken).ConfigureAwait(false);
                    Completed(completed, recovery);

                    if (completed != live)
                    {
                        OutboxDirectDispatchLog.Incomplete(_logger, completed, live);
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception error) when (!propagateDatabaseFailures)
                {
                    OutboxDirectDispatchLog.CompletionFailed(_logger, error);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception error) when (!propagateDatabaseFailures)
            {
                LogFailure(error);
            }
            finally
            {
                if (slots != 0)
                {
                    ExitGroup(admission!, slots);
                }

                Array.Clear(_messages, 0, count);
                Array.Clear(_claims, 0, count);
            }
        }
    }

    // Settles one message of a failed batch that the broker accepted. Only the failure path pays for this state machine.
    private async ValueTask CompleteSingleAsync(int index, bool recovery, bool propagateDatabaseFailures,
        CancellationToken cancellationToken)
    {
        try
        {
            var completed = await CompleteAsync(index, 1, cancellationToken).ConfigureAwait(false);
            Completed(completed, recovery, single: true);

            if (completed != 1)
            {
                OutboxDirectDispatchLog.Incomplete(_logger, completed, 1);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception error) when (!propagateDatabaseFailures)
        {
            OutboxDirectDispatchLog.CompletionFailed(_logger, error);
        }
    }

    private bool ClaimExpired(DateTimeOffset expires, long claimStarted)
    {
        return _leaseTime is null ? expires <= DateTimeOffset.UtcNow : _leaseTime.GetElapsedTime(claimStarted) >= _claimDuration;
    }

    internal static int CompactClaims(Span<OutgoingMessage> messages, Span<OutboxClaim> claims, ReadOnlySpan<bool> claimed,
        Span<DateTimeOffset> created = default)
    {
        var live = 0;

        for (var i = 0; i < claimed.Length; i++)
        {
            if (!claimed[i])
            {
                continue;
            }

            if (!created.IsEmpty)
            {
                created[live] = created[i];
            }

            claims[live] = claims[i];
            messages[live++] = messages[i];
        }

        return live;
    }

    protected void Return(TBatch batch)
    {
        Clear(batch);

        for (var i = 0; i < _pool.Length; i++)
        {
            if (Interlocked.CompareExchange(ref _pool[i], batch, null) is null)
            {
                return;
            }
        }
    }
}

internal static partial class OutboxDirectDispatchLog
{
    [LoggerMessage(1, LogLevel.Error, "Direct outbox dispatch queue is full or stopped. {Count} committed rows remain pending; recovery dispatch is required.")]
    internal static partial void NotQueued(ILogger logger, int count);

    [LoggerMessage(3, LogLevel.Error, "Direct outbox completion failed after a successful send. Claims remain held until expiry; recovery may duplicate delivery. Send attempts are unchanged.")]
    internal static partial void CompletionFailed(ILogger logger, Exception exception);

    [LoggerMessage(4, LogLevel.Warning, "Direct outbox completion deleted {Completed} of {Sent} sent rows. Claims expired or changed; recovery may duplicate delivery. Increase ClaimDuration if native send latency exceeds the lease.")]
    internal static partial void Incomplete(ILogger logger, long completed, int sent);

    [LoggerMessage(5, LogLevel.Warning, "Direct outbox claims expired before sending {Count} rows. Rows remain pending for recovery. Increase ClaimDuration if database latency exceeds the lease.")]
    internal static partial void ClaimExpired(ILogger logger, int count);

    [LoggerMessage(6, LogLevel.Error, "Outbox message {MessageId} was discarded by the failure classifier. Its batch failed, and then its own send failed.")]
    internal static partial void Discarded(ILogger logger, Guid messageId, Exception exception);
}
