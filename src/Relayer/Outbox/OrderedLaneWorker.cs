using System.Runtime.CompilerServices;
using Microsoft.Extensions.Hosting;

namespace Relayer;

// Only DispatchLaneAsync can overlap, on distinct lanes and slots. Native row admission, fencing, transactions and
// completion remain in each provider's DispatchLaneAsync implementation.
internal interface IOrderedLaneWorker
{
    int Lanes
    {
        get;
    }

    int Concurrency => 1;

    bool StopRequested
    {
        get;
    }

    bool IsReady(int lane);

    bool IsAssigned(int lane);

    ValueTask FindReadyAsync(CancellationToken cancellationToken);

    ValueTask RebalanceAsync(CancellationToken cancellationToken);

    ValueTask<int> DispatchLaneAsync(int lane, int slot, CancellationToken cancellationToken);

    ValueTask ReleaseAsync(CancellationToken cancellationToken);

    void DispatchFailed(Exception error);

    void ReleaseFailed(Exception error);
}

// Shared ownership cadence, bounded lane traversal, batch deadlines and drain-before-release.
internal static class OrderedLaneWorker
{
    internal static TimeSpan HalfLeaseTimeout(TimeSpan leaseDuration)
    {
        // Divide the original ticks directly so half a tick above a whole millisecond rounds up.
        var (milliseconds, remainingTicks) = Math.DivRem(leaseDuration.Ticks, 2 * TimeSpan.TicksPerMillisecond);
        return TimeSpan.FromMilliseconds(milliseconds + (remainingTicks > 0 ? 1 : 0));
    }

    internal static void ScheduleTimeout(CancellationTokenSource source, TimeSpan delay,
        Action<CancellationTokenSource, TimeSpan>? scheduleTimeout)
    {
        if (scheduleTimeout is null)
        {
            source.CancelAfter(delay);
        }
        else
        {
            scheduleTimeout(source, delay);
        }
    }

    internal static async Task RunAsync(IOrderedLaneWorker worker, TimeSpan leaseDuration, TimeSpan pollInterval,
        TimeProvider timeProvider, CancellationToken stoppingToken, CancellationToken idleToken,
        OrderedLaneWake? wake = null, IHostApplicationLifetime? hostLifetime = null,
        Action<CancellationTokenSource, TimeSpan>? scheduleTimeout = null)
    {
        var laneTimeout = HalfLeaseTimeout(leaseDuration);

        if (!await OutboxHostStartup.WaitAsync(hostLifetime, idleToken).ConfigureAwait(false))
        {
            return;
        }

        var (pollMilliseconds, remainingPollTicks) = Math.DivRem(pollInterval.Ticks, TimeSpan.TicksPerMillisecond);
        var idleDelay = TimeSpan.FromMilliseconds(pollMilliseconds + (remainingPollTicks > 0 ? 1 : 0));

        // Reuse the deadline source across successful batches. Cancellation is an exceptional path.
        var deadlines = new CancellationTokenSource[worker.Concurrency];
        var pending = new ValueTask<int>[deadlines.Length];

        for (var slot = 0; slot < deadlines.Length; slot++)
        {
            deadlines[slot] = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        }

        long? lastRebalance = null;

        try
        {
            while (!stoppingToken.IsCancellationRequested && !worker.StopRequested)
            {
                var madeProgress = false;

                try
                {
                    await RebalanceIfDueAsync().ConfigureAwait(false);
                    await worker.FindReadyAsync(stoppingToken).ConfigureAwait(false);

                    var lane = 0;

                    while (lane < worker.Lanes && !worker.StopRequested && !stoppingToken.IsCancellationRequested)
                    {
                        var count = 0;

                        try
                        {
                            // Drain this group before refreshing membership or reusing any slot.
                            await RebalanceIfDueAsync().ConfigureAwait(false);

                            for (; lane < worker.Lanes && count < pending.Length; lane++)
                            {
                                if (worker.StopRequested || stoppingToken.IsCancellationRequested)
                                {
                                    break;
                                }

                                if (!worker.IsReady(lane) || !worker.IsAssigned(lane))
                                {
                                    continue;
                                }

                                var deadline = deadlines[count];
                                ScheduleTimeout(deadline, laneTimeout, scheduleTimeout);
                                pending[count] = worker.DispatchLaneAsync(lane, count, deadline.Token);
                                count++;
                            }
                        }
                        finally
                        {
                            for (var slot = 0; slot < count; slot++)
                            {
                                try
                                {
                                    madeProgress |= await pending[slot].ConfigureAwait(false) > 0;
                                }
                                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                                {
                                    // Other admitted turns may still be draining native sends.
                                }
                                catch (Exception error)
                                {
                                    worker.DispatchFailed(error);
                                }
                                finally
                                {
                                    pending[slot] = default;
                                    var deadline = deadlines[slot];
                                    deadline.CancelAfter(Timeout.InfiniteTimeSpan);

                                    if (!deadline.TryReset())
                                    {
                                        deadline.Dispose();
                                        deadlines[slot] = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                                    }
                                }
                            }
                        }
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception error)
                {
                    worker.DispatchFailed(error);
                }

                if (!madeProgress)
                {
                    await (wake?.WaitAsync(idleDelay, timeProvider, idleToken) ?? Task.Delay(idleDelay, timeProvider, idleToken)).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (idleToken.IsCancellationRequested)
        {
        }
        finally
        {
            foreach (var deadline in deadlines)
            {
                deadline.Dispose();
            }

            using var cleanup = new CancellationTokenSource();

            try
            {
                ScheduleTimeout(cleanup, laneTimeout, scheduleTimeout);
                await worker.ReleaseAsync(cleanup.Token).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                worker.ReleaseFailed(error);
            }
        }

        [RuntimeAsyncMethodGeneration(false)]
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
        async ValueTask RebalanceIfDueAsync()
        {
            if (lastRebalance is { } last && timeProvider.GetElapsedTime(last) < leaseDuration / 3)
            {
                return;
            }

            var started = timeProvider.GetTimestamp();
            await worker.RebalanceAsync(stoppingToken).ConfigureAwait(false);
            lastRebalance = started;
        }
    }
}
