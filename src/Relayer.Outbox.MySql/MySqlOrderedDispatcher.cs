using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MySqlConnector;
using Relayer.Transports;

namespace Relayer.Outbox.MySql;

internal sealed partial class MySqlOrderedDispatcher : BackgroundService, IOrderedLaneWorker
{
    private readonly MySqlDataSource _source;
    private readonly MySqlOrderedDispatchOptions _options;
    private readonly MySqlOutboxOptions _store;
    private readonly MySqlLaneCoordinator _coordinator;
    private readonly MySqlOrderedLane _lane;
    private readonly OutboxDispatchFailures _failures;
    private readonly Dictionary<string, ITransport> _transports = new(StringComparer.Ordinal);
    private readonly OutboxRecord[] _rows;
    private readonly bool[] _ready;
    private readonly OrderedDispatchCapabilityCache _capabilities = new();

    internal OrderedLaneWake Wake
    {
        get;
    } = new();
    private readonly ILogger<MySqlOrderedDispatcher> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly RelayerInstrumentation? _instrumentation;
    private readonly IHostApplicationLifetime? _hostLifetime;

    internal MySqlOrderedDispatcher(MySqlDataSource source, MySqlOrderedDispatchOptions options,
        IEnumerable<ITransport> transports, ILogger<MySqlOrderedDispatcher> logger, TimeProvider? timeProvider = null,
        RelayerInstrumentation? instrumentation = null, IHostApplicationLifetime? hostLifetime = null,
        IServiceScopeFactory? scopes = null)
    {
        MySqlOutboxStore.ValidateDataSource(source);
        _source = source;
        _instrumentation = instrumentation;
        _hostLifetime = hostLifetime;
        _options = options;
        _store = options.Validate();
        _coordinator = new(source, options);
        _lane = new(source, _store, options.LeaseDuration, options.MaxDispatchAttempts);
        _rows = new OutboxRecord[options.BatchSize];
        _ready = new bool[options.Lanes];
        _logger = logger;
        _failures = new(scopes, logger);
        _timeProvider = timeProvider ?? TimeProvider.System;

        foreach (var transport in transports)
        {
            if (!_transports.TryAdd(transport.Name, transport))
            {
                throw new InvalidOperationException($"Transport '{transport.Name}' is registered more than once.");
            }
        }

        if (_transports.Count == 0)
        {
            throw new InvalidOperationException("Ordered outbox dispatch requires at least one named ITransport adapter.");
        }
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        await MySqlSentHistory.ValidateWorkerAsync(_source, _store, cancellationToken).ConfigureAwait(false);
        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        return OrderedLaneWorker.RunAsync(this, _options.LeaseDuration, _options.PollInterval,
            _timeProvider, stoppingToken, stoppingToken, Wake, _hostLifetime);
    }

    internal bool Matches(string prefix)
    {
        return _options.TablePrefix == prefix;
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

            Wake.Signal();
            return;
        }
    }

    public int Lanes => _options.Lanes;

    bool IOrderedLaneWorker.StopRequested => false;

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
        return _lane.FindReadyAsync(_coordinator.Assigned, _ready, token);
    }

    ValueTask IOrderedLaneWorker.RebalanceAsync(CancellationToken token)
    {
        return _coordinator.RebalanceAsync(token);
    }

    ValueTask<int> IOrderedLaneWorker.DispatchLaneAsync(int lane, int slot, OrderedBatchCancellation cancellation)
    {
        return DispatchLaneAsync(lane, cancellation);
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

    public override void Dispose()
    {
        base.Dispose();
        _lane.Dispose();
        _coordinator.Dispose();
    }

    // One connection and lease-row transaction lock per batch. Never run concurrent sends within a lane.
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<int> DispatchLaneAsync(int lane, OrderedBatchCancellation cancellation)
    {
        var started = _timeProvider.GetTimestamp();
        // Reserve half the hard deadline for the final admitted send and its database commit.
        var admissionBudget = _options.LeaseDuration / 4;
        await using var connection = await _source.OpenConnectionAsync(cancellation.Send).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellation.Send).ConfigureAwait(false);

        if (!await _coordinator.AcquireAsync(connection, transaction, lane, cancellation.Send).ConfigureAwait(false))
        {
            return 0;
        }

        var count = 0;
        var sent = 0;
        Guid? poisoned = null;

        try
        {
            count = await _lane.ReadAsync(connection, transaction, lane, _rows, cancellation.Send).ConfigureAwait(false);

            for (var index = 0; index < count; index++)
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

                var row = _rows[index];
                var claim = new OutboxClaim(row.Id, Guid.NewGuid());

                if (!await _lane.ClaimAsync(connection, transaction, claim, cancellation.Batch).ConfigureAwait(false))
                {
                    break;
                }

                var sending = false;

                try
                {
                    if (row.TransportName.Length == 0)
                    {
                        throw new InvalidDataException(row.LastError);
                    }

                    var prepared = Prepare(row, _transports, _capabilities);
                    _instrumentation?.RecordOutboxDispatchLag(_timeProvider.GetUtcNow() - row.CreatedAt);
                    sending = true;
                    await prepared.Transport.SendAsync(prepared.Message, cancellation.Send).ConfigureAwait(false);
                }
                catch (Exception error) when (!cancellation.Send.IsCancellationRequested)
                {
                    DispatchFailed(_logger, error);
                    FailureAction action;

                    try
                    {
                        action = sending
                            ? await _failures.ClassifyAsync(error, row.Id, row.MessageType, row.Attempts + 1, row.TenantId, row.Message, cancellation.Send).ConfigureAwait(false)
                            : FailureAction.Retry;
                    }
                    catch (OperationCanceledException) when (cancellation.StopRequested)
                    {
                        await _lane.ReleaseClaimAsync(connection, transaction, claim, cancellation.Batch).ConfigureAwait(false);
                        break;
                    }

                    if (action == FailureAction.Discard)
                    {
                        if (!await _lane.DiscardAsync(connection, transaction, claim, cancellation.Batch).ConfigureAwait(false))
                        {
                            throw new InvalidOperationException("Ordered outbox claim expired while discarding a failed send.", error);
                        }

                        sent++;
                        continue;
                    }

                    var permanent = action == FailureAction.DeadLetter;
                    var recorded = sending && !permanent
                        ? await _lane.RetryAsync(connection, transaction, claim, OutboxErrorText.Describe(error), cancellation.Batch).ConfigureAwait(false)
                        : await _lane.FailAsync(connection, transaction, claim, OutboxErrorText.Describe(error), cancellation.Batch, permanent).ConfigureAwait(false);

                    if (!recorded)
                    {
                        throw new InvalidOperationException("Ordered outbox claim expired while recording a dispatch failure.", error);
                    }

                    if (permanent || (!sending && row.Attempts + 1 >= _options.MaxDispatchAttempts))
                    {
                        poisoned = row.Id;
                    }

                    break;
                }
                catch (Exception) when (cancellation.StopRequested)
                {
                    // The broker did not confirm this message. Leave it ready for the next worker and commit the ones before it.
                    await _lane.ReleaseClaimAsync(connection, transaction, claim, cancellation.Batch).ConfigureAwait(false);
                    break;
                }

                // Do not advance to another row after an uncertain completion. Rollback safely permits duplicates.
                if (!await _lane.CompleteAsync(connection, transaction, claim, cancellation.Batch).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("Ordered outbox claim expired after native send. The batch remains available for recovery.");
                }

                sent++;
            }

            await transaction.CommitAsync(cancellation.Batch).ConfigureAwait(false);
            _instrumentation?.AddOutboxPending(-sent);
            _instrumentation?.ObserveOutboxSettlements(_rows, 0, sent);

            if (poisoned is { } parked)
            {
                _instrumentation?.RecordOutboxParked();
                _instrumentation?.ObserveOutboxSettled(parked);
                return sent + 1;
            }

            return sent;
        }
        finally
        {
            Array.Clear(_rows);
        }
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

    [LoggerMessage(Level = LogLevel.Error, Message = "Ordered outbox dispatch failed; retried sends keep a durable backoff; a row that is dead-lettered or exhausts its attempts parks its key until you redrive or purge it through IDeadLetterManager.")]
    private static partial void DispatchFailed(ILogger logger, Exception error);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not release ordered outbox leases; they expire automatically.")]
    private static partial void ReleaseFailed(ILogger logger, Exception error);
}
