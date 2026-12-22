using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql;

internal sealed partial class PostgreSqlOrderedDispatcher : BackgroundService, IOrderedLaneWorker
{
    private readonly NpgsqlDataSource _source;
    private readonly PostgreSqlDispatchFailures _failures;
    private readonly PostgreSqlOrderedDispatchOptions _options;
    private readonly TimeSpan _laneTimeout;
    private readonly PostgreSqlLaneCoordinator _coordinator;
    private readonly PostgreSqlOutboxOptions _store;
    private readonly DispatchSlot?[] _slots;
    private readonly DispatchSlot _first;
    private readonly Dictionary<string, ITransport> _transports = new(StringComparer.Ordinal);
    private readonly bool[] _ready;
    private int _nextLane;
    private int _localStop;
    private readonly CancellationTokenSource _idleStop = new();
    private readonly OrderedLaneWake _wake = new();
    private readonly bool _hasLocal;
    private readonly ILogger<PostgreSqlOrderedDispatcher> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly RelayerInstrumentation? _instrumentation;
    private readonly IHostApplicationLifetime? _hostLifetime;

    internal PostgreSqlOrderedDispatcher(NpgsqlDataSource source, PostgreSqlOrderedDispatchOptions options,
        IEnumerable<ITransport> transports, ILogger<PostgreSqlOrderedDispatcher> logger, TimeProvider? timeProvider = null,
        RelayerInstrumentation? instrumentation = null, IServiceScopeFactory? scopes = null,
        IHostApplicationLifetime? hostLifetime = null)
    {
        _failures = new(scopes, logger);
        _source = source;
        _instrumentation = instrumentation;
        _hostLifetime = hostLifetime;
        _options = options;
        _store = options.Validate();
        _laneTimeout = OrderedLaneWorker.HalfLeaseTimeout(options.LeaseDuration);
        _coordinator = new(source, options);
        _slots = new DispatchSlot[Math.Min(4, options.Lanes)];
        _first = _slots[0] = new(source, _store, options);
        _ready = new bool[options.Lanes];
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;

        foreach (var transport in transports)
        {
            if (!_transports.TryAdd(transport.Name, transport))
            {
                throw new InvalidOperationException($"Transport '{transport.Name}' is registered more than once.");
            }
        }

        _hasLocal = _transports.Values.Any(static transport => PostgreSqlLocalTransport.Find(transport) is not null);

        if (_transports.Count == 0)
        {
            throw new InvalidOperationException("Ordered outbox dispatch requires at least one named ITransport adapter.");
        }
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        await PostgreSqlSentSchema.ValidateAsync(_source, _options.RetainSentMessages, _options.Schema,
            _options.TablePrefix, cancellationToken).ConfigureAwait(false);
        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var idleStop = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, _idleStop.Token);
        await OrderedLaneWorker.RunAsync(this, _options.LeaseDuration, _options.PollInterval,
            _timeProvider, stoppingToken, idleStop.Token, _wake, _hostLifetime).ConfigureAwait(false);
    }

    internal bool Matches(string? schema, string prefix)
    {
        return (_options.Schema ?? "public") == (schema ?? "public") && _options.TablePrefix == prefix;
    }

    // Called only after durable commit. Wakes an idle scan when a ready keyed row lands on a lane this instance owns.
    internal void Committed(List<BufferedOutboxMessage> rows, int count)
    {
        var assigned = _coordinator.Assigned;

        for (var i = 0; i < count; i++)
        {
            var row = rows[i];

            if (row.Lane is not { } lane || row.DeliverAt is not null || lane >= assigned.Length || !assigned[lane])
            {
                continue;
            }

            _wake.Signal();
            return;
        }
    }

    int IOrderedLaneWorker.Concurrency => _slots.Length;

    int IOrderedLaneWorker.Lanes => _options.Lanes;

    bool IOrderedLaneWorker.StopRequested => Volatile.Read(ref _localStop) != 0;

    bool IOrderedLaneWorker.IsReady(int lane)
    {
        return _ready[lane];
    }

    bool IOrderedLaneWorker.IsAssigned(int lane)
    {
        return _coordinator.Assigned[lane];
    }

    ValueTask IOrderedLaneWorker.FindReadyAsync(CancellationToken token)
    {
        return _first.Commands.FindReadyAsync(_coordinator.Assigned, _ready, token);
    }

    ValueTask IOrderedLaneWorker.RebalanceAsync(CancellationToken token)
    {
        return _coordinator.RebalanceAsync(token);
    }

    ValueTask<int> IOrderedLaneWorker.DispatchLaneAsync(int lane, int slot, OrderedBatchCancellation cancellation)
    {
        return DispatchLaneAsync(lane, cancellation, slot: slot);
    }

    ValueTask IOrderedLaneWorker.ReleaseAsync(CancellationToken token)
    {
        return _coordinator.ReleaseAsync(token);
    }

    void IOrderedLaneWorker.DispatchFailed(Exception error)
    {
        DispatchFailed(_logger, error);
    }

    void IOrderedLaneWorker.ReleaseFailed(Exception error)
    {
        ReleaseFailed(_logger, error);
    }

    // Reuse native membership, readiness probes and fenced lane transactions in one catalog turn.
    // Pass the turn limit separately so that a stop, unlike an expired turn, still commits the messages already sent.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask DispatchPassAsync(TimeSpan remainingTurn, CancellationToken cancellationToken,
        Action<CancellationTokenSource, TimeSpan>? scheduleTimeout = null, CancellationToken turnToken = default)
    {
        var started = _timeProvider.GetTimestamp();
        await _coordinator.RebalanceAsync(cancellationToken).ConfigureAwait(false);
        await _first.Commands.FindReadyAsync(_coordinator.Assigned, _ready, cancellationToken).ConfigureAwait(false);
        using var deadline = new OrderedBatchDeadline(cancellationToken, turnToken);

        for (var visited = 0; visited < _options.Lanes; visited++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var lane = _nextLane;
            // Advance before dispatch: an expired tenant turn resumes at the following lane.
            _nextLane = (lane + 1) % _options.Lanes;

            if (!_ready[lane] || !_coordinator.Assigned[lane])
            {
                continue;
            }

            var cancellation = deadline.Start(_laneTimeout, scheduleTimeout);

            try
            {
                var remaining = remainingTurn - _timeProvider.GetElapsedTime(started);

                if (remaining <= TimeSpan.Zero)
                {
                    return;
                }

                await DispatchLaneAsync(lane, cancellation, remaining / 2).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception error)
            {
                DispatchFailed(_logger, error);
            }
            finally
            {
                await deadline.ResetAsync().ConfigureAwait(false);
            }
        }
    }

    internal ValueTask ReleaseAsync(CancellationToken cancellationToken)
    {
        return _coordinator.ReleaseAsync(cancellationToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        if (!_hasLocal)
        {
            await base.StopAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        Interlocked.Exchange(ref _localStop, 1);
        // Wake an idle scan without cancelling the token draining active local deliveries.
        await _idleStop.CancelAsync().ConfigureAwait(false);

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

    public override void Dispose()
    {
        base.Dispose();
        _idleStop.Dispose();
        _coordinator.Dispose();

        foreach (var slot in _slots)
        {
            slot?.Commands.Dispose();
        }
    }

    // One connection and lease-row transaction lock per batch. Never run concurrent sends within a lane.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> DispatchLaneAsync(int lane, OrderedBatchCancellation cancellation, TimeSpan? turnAdmissionBudget = null, int slot = 0)
    {
        // Catalog passes use slot zero only. Allocate extra buffers only on concurrent scans.
        var state = _slots[slot] ??= new(_source, _store, _options);
        var rows = state.Rows;
        var started = _timeProvider.GetTimestamp();
        // Reserve half the hard deadline for the final admitted send and its database commit.
        var admissionBudget = _options.LeaseDuration / 4;

        if (turnAdmissionBudget is { } turnBudget && turnBudget < admissionBudget)
        {
            admissionBudget = turnBudget;
        }
        // An at-least-once local row commits this transaction and returns its connection before the handler runs.
        NpgsqlConnection? connection = await _source.OpenConnectionAsync(cancellation.Send).ConfigureAwait(false);
        NpgsqlTransaction? transaction = null;
        var count = 0;
        var sent = 0;
        var committed = 0;
        Guid? poisoned = null;
        var settlementStart = 0;

        try
        {
            transaction = await connection.BeginTransactionAsync(cancellation.Send).ConfigureAwait(false);

            if (!await _coordinator.AcquireAsync(connection, transaction, lane, cancellation.Send).ConfigureAwait(false))
            {
                return 0;
            }

            count = await state.Commands.ReadAsync(connection, transaction, lane, rows, cancellation.Send).ConfigureAwait(false);

            for (var index = 0; index < count && Volatile.Read(ref _localStop) == 0; index++)
            {
                cancellation.Batch.ThrowIfCancellationRequested();

                if (cancellation.StopRequested)
                {
                    break;
                }

                if (_timeProvider.GetElapsedTime(started) >= admissionBudget)
                {
                    break;
                }

                if (transaction is null)
                {
                    // The lease is time-bound, so it survives the detached attempt. Renew it before the next row.
                    connection = await _source.OpenConnectionAsync(cancellation.Send).ConfigureAwait(false);
                    transaction = await connection.BeginTransactionAsync(cancellation.Send).ConfigureAwait(false);

                    if (!await _coordinator.AcquireAsync(connection, transaction, lane, cancellation.Send).ConfigureAwait(false))
                    {
                        break;
                    }
                }

                var row = rows[index];
                var localTransport = _transports.TryGetValue(row.TransportName, out var registered) ? PostgreSqlLocalTransport.Find(registered) : null;
                var localAdmission = localTransport?.TryEnter(row.Message.Destination);

                if (localTransport is not null && localAdmission is null)
                {
                    break;
                }

                try
                {
                    var claim = new OutboxClaim(row.Id, Guid.NewGuid());

                    if (!await state.Commands.ClaimAsync(connection!, transaction, claim, cancellation.Batch).ConfigureAwait(false))
                    {
                        break;
                    }

                    var preparedForSend = false;
                    var nativeSend = false;

                    try
                    {
                        var prepared = Prepare(row, _transports, state.Capabilities);
                        _instrumentation?.RecordOutboxDispatchLag(_timeProvider.GetUtcNow() - row.CreatedAt);

                        if (PostgreSqlLocalTransport.Find(prepared.Transport) is { } local)
                        {
                            local.ValidateStore(_source, _options.Schema, _options.TablePrefix, _options.RetainSentMessages, _options.MaxDispatchAttempts);
                            preparedForSend = true;

                            if (localAdmission!.AtLeastOnce)
                            {
                                // Commit the lease, the claim and earlier completions; the fenced claim settles the row afterwards.
                                await transaction.CommitAsync(cancellation.Batch).ConfigureAwait(false);
                                _instrumentation?.AddOutboxPending(-sent);
                                _instrumentation?.ObserveOutboxSettlements(rows, settlementStart, sent);
                                settlementStart = index;
                                committed += sent;
                                sent = 0;
                                await transaction.DisposeAsync().ConfigureAwait(false);
                                transaction = null;
                                await connection!.DisposeAsync().ConfigureAwait(false);
                                connection = null;
                                await local.ConsumeAsync(prepared.Message, claim, row.Attempts + 1, null, cancellation.Send).ConfigureAwait(false);
                                // The fenced completion already committed: report it now, before the next row can fail the turn.
                                _instrumentation?.AddOutboxPending(-1);
                                _instrumentation?.ObserveOutboxSettled(row.Id);
                                settlementStart = index + 1;
                                committed++;
                                continue;
                            }
                            else
                            {
                                await local.ConsumeAsync(prepared.Message, claim, row.Attempts + 1, transaction, cancellation.Send).ConfigureAwait(false);
                            }
                        }
                        else
                        {
                            preparedForSend = true;
                            nativeSend = true;
                            await prepared.Transport.SendAsync(prepared.Message, cancellation.Send).ConfigureAwait(false);
                        }
                    }
                    catch (Exception error) when (!cancellation.Send.IsCancellationRequested)
                    {
                        // The handler ran but its completion is uncertain: stop the lane instead of recording an attempt.
                        if (error is PostgreSqlLocalCompletionFailure)
                        {
                            throw new InvalidOperationException("An at-least-once ordered local completion failed after the handler ran. The batch remains available for recovery.", error);
                        }

                        // Log before recording the outcome, which can fail. The consume pipeline already logged a handler failure it handed back.
                        if (error is not ConsumeFailureHandoff)
                        {
                            DispatchFailed(_logger, error);
                        }

                        if (transaction is null)
                        {
                            // The claim token fences the failure transition. A lost lease stops the batch after it.
                            connection = await _source.OpenConnectionAsync(cancellation.Batch).ConfigureAwait(false);
                            transaction = await connection.BeginTransactionAsync(cancellation.Batch).ConfigureAwait(false);

                            if (!await _coordinator.AcquireAsync(connection, transaction, lane, cancellation.Batch).ConfigureAwait(false))
                            {
                                index = count;
                            }
                        }

                        FailureAction action;

                        try
                        {
                            action = preparedForSend
                                ? await _failures.ClassifyAsync(error, row.Id, row.MessageType, row.Attempts + 1, row.TenantId, row.Message, cancellation.Send).ConfigureAwait(false)
                                : FailureAction.Retry;
                        }
                        catch (OperationCanceledException) when (cancellation.StopRequested)
                        {
                            await state.Commands.ReleaseClaimAsync(connection!, transaction, claim, cancellation.Batch).ConfigureAwait(false);
                            break;
                        }

                        if (action == FailureAction.Discard)
                        {
                            if (!await state.Commands.DiscardAsync(connection!, transaction, claim, cancellation.Batch).ConfigureAwait(false))
                            {
                                throw new InvalidOperationException("Ordered outbox claim expired while discarding a failed send.", error);
                            }

                            sent++;
                            continue;
                        }

                        if (action is not (FailureAction.Retry or FailureAction.DeadLetter))
                        {
                            throw new InvalidOperationException("The dispatch failure classifier returned an unknown action.");
                        }

                        var permanent = action == FailureAction.DeadLetter;
                        // A consumed local row follows its consumer's retry schedule; preparation failures keep the store budget.
                        var consumer = preparedForSend && !nativeSend ? localAdmission : null;

                        if (!(consumer is not null && !permanent
                                ? await state.Commands.FailLocalAsync(connection!, transaction, claim, PostgreSqlDispatchFailures.Describe(error), consumer.MaxAttempts,
                                    consumer.RedeliveryDelay(row.Attempts + 1), cancellation.Batch).ConfigureAwait(false)
                                : await state.Commands.FailAsync(connection!, transaction, claim, PostgreSqlDispatchFailures.Describe(error), cancellation.Batch, permanent, retryable: nativeSend).ConfigureAwait(false)))
                        {
                            throw new InvalidOperationException("Ordered outbox claim expired while recording a dispatch failure.", error);
                        }

                        if (permanent || (!nativeSend && row.Attempts + 1 >= (consumer?.MaxAttempts ?? _options.MaxDispatchAttempts)))
                        {
                            poisoned = row.Id;
                        }

                        break;
                    }
                    catch (Exception) when (cancellation.StopRequested && transaction is not null)
                    {
                        // The broker did not confirm this message. Leave it ready for the next worker and commit the ones before it.
                        await state.Commands.ReleaseClaimAsync(connection!, transaction, claim, cancellation.Batch).ConfigureAwait(false);
                        break;
                    }

                    // Do not advance to another row after an uncertain completion. Rollback safely permits duplicates.
                    if (PostgreSqlLocalTransport.Find(_transports[row.TransportName]) is null &&
                        !await state.Commands.CompleteAsync(connection!, transaction!, claim, cancellation.Batch).ConfigureAwait(false))
                    {
                        throw new InvalidOperationException("Ordered outbox claim expired after native send. The batch remains available for recovery.");
                    }

                    sent++;
                }
                finally
                {
                    localAdmission?.Exit();
                }
            }

            if (transaction is not null)
            {
                await transaction.CommitAsync(cancellation.Batch).ConfigureAwait(false);
            }

            _instrumentation?.AddOutboxPending(-sent);
            _instrumentation?.ObserveOutboxSettlements(rows, settlementStart, sent);

            if (poisoned is { } parked)
            {
                _instrumentation?.RecordOutboxParked();
                _instrumentation?.ObserveOutboxSettled(parked);
                return committed + sent + 1;
            }

            return committed + sent;
        }
        finally
        {
            Array.Clear(rows);

            if (transaction is not null)
            {
                await transaction.DisposeAsync().ConfigureAwait(false);
            }

            if (connection is not null)
            {
                await connection.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private sealed class DispatchSlot(NpgsqlDataSource source, PostgreSqlOutboxOptions store, PostgreSqlOrderedDispatchOptions options)
    {
        internal readonly PostgreSqlOrderedLane Commands = new(source, store, options.LeaseDuration);
        internal readonly OutboxRecord[] Rows = new OutboxRecord[options.BatchSize];
        internal readonly OrderedDispatchCapabilityCache Capabilities = new();
    }

    internal static (ITransport Transport, OutgoingMessage Message) Prepare(OutboxRecord row,
        Dictionary<string, ITransport> transports,
        OrderedDispatchCapabilityCache capabilities)
    {
        if (!transports.TryGetValue(row.TransportName, out var transport))
        {
            throw new InvalidOperationException($"Outbox row references unknown transport '{row.TransportName}'. Register its named ITransport adapter.");
        }

        if (row.Message.OrderingKey is null)
        {
            throw new InvalidOperationException("An ordered outbox row must contain its original ordering key.");
        }

        _ = capabilities.Get(transport, row.Message.Destination);
        // The database already enforces deliver_at. Do not schedule again in the native client.
        var message = row.Message;
        return (transport, new OutgoingMessage(message.Destination, message.Body, message.Headers, message.OrderingKey).ForOutboxDispatch());
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Ordered outbox dispatch failed; retryable sends retain durable backoff; permanent failures require dead-letter management.")]
    private static partial void DispatchFailed(ILogger logger, Exception error);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not release ordered outbox leases; they expire automatically.")]
    private static partial void ReleaseFailed(ILogger logger, Exception error);
}
