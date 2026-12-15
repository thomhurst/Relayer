using System.Threading.Channels;

namespace Relayer.Tests;

// Advances only on explicit test actions. Timer arming is observable, so no test sleeps for scheduler startup.
internal sealed class InMemoryTestClock : TimeProvider
{
    private readonly List<TestTimer> _timers = [];
    private readonly Channel<bool> _registered = Channel.CreateUnbounded<bool>();
    private Action? _beforeNextUtcRead;
    private Action? _afterNextUtcRead;
    private Action? _beforeNextTimerArm;
    private int _created;
    private long _ticks = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).Ticks;

    public override DateTimeOffset GetUtcNow()
    {
        Interlocked.Exchange(ref _beforeNextUtcRead, null)?.Invoke();
        var ticks = Interlocked.Read(ref _ticks);
        Interlocked.Exchange(ref _afterNextUtcRead, null)?.Invoke();
        return new(ticks, TimeSpan.Zero);
    }

    public override long GetTimestamp()
    {
        return Interlocked.Read(ref _ticks);
    }

    public override long TimestampFrequency => TimeSpan.TicksPerSecond;

    internal async Task NextTimer()
    {
        await _registered.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }

    // Discards the timers armed so far. Call it from a handler, while its receive loop cannot arm another.
    internal void ForgetTimers()
    {
        while (_registered.Reader.TryRead(out _))
        {
        }
    }

    internal int TimersCreated => Volatile.Read(ref _created);

    internal void BeforeNextUtcRead(Action action)
    {
        Volatile.Write(ref _beforeNextUtcRead, action);
    }

    internal void AfterNextUtcRead(Action action)
    {
        Volatile.Write(ref _afterNextUtcRead, action);
    }

    internal void BeforeNextTimerArm(Action action)
    {
        Volatile.Write(ref _beforeNextTimerArm, action);
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new TestTimer(this, callback, state);
        Interlocked.Increment(ref _created);

        lock (_timers)
        {
            _timers.Add(timer);
        }

        timer.Change(dueTime, period);
        return timer;
    }

    internal void Advance(TimeSpan duration)
    {
        Interlocked.Add(ref _ticks, duration.Ticks);
        TestTimer[] timers;

        lock (_timers)
        {
            timers = _timers.ToArray();
        }

        foreach (var timer in timers)
        {
            timer.Fire();
        }
    }

    // System timers use whole-millisecond ticks and can wake before a precise elapsed-time deadline.
    internal void FireTimersEarly()
    {
        TestTimer[] timers;

        lock (_timers)
        {
            timers = _timers.ToArray();
        }

        foreach (var timer in timers)
        {
            timer.Fire(early: true);
        }
    }

    private sealed class TestTimer(InMemoryTestClock clock, TimerCallback callback, object? state) : ITimer
    {
        private long _due = long.MaxValue;

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            if (period != Timeout.InfiniteTimeSpan)
            {
                throw new NotSupportedException("Tests use one-shot timers only.");
            }

            if (dueTime != Timeout.InfiniteTimeSpan)
            {
                Interlocked.Exchange(ref clock._beforeNextTimerArm, null)?.Invoke();
            }

            Interlocked.Exchange(ref _due, dueTime == Timeout.InfiniteTimeSpan ? long.MaxValue : checked(clock.GetTimestamp() + dueTime.Ticks));

            if (dueTime != Timeout.InfiniteTimeSpan)
            {
                clock._registered.Writer.TryWrite(true);
            }

            return true;
        }

        internal void Fire(bool early = false)
        {
            var due = Interlocked.Read(ref _due);

            if (due != long.MaxValue && (early || due <= clock.GetTimestamp()) &&
                Interlocked.CompareExchange(ref _due, long.MaxValue, due) == due)
            {
                callback(state);
            }
        }

        public void Dispose()
        {
            Interlocked.Exchange(ref _due, long.MaxValue);
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return default;
        }
    }
}
