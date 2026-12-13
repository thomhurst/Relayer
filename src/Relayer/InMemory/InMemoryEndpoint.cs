using System.Runtime.ExceptionServices;
using System.Threading.Channels;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.InMemory;

internal sealed class InMemoryEndpoint
{
    private readonly string _name;
    private readonly string _transportName;
    private readonly SlotPool<InMemoryMessage> _pool;
    private readonly Channel<InMemoryMessage>[] _partitions;
    private readonly Channel<InMemoryMessage>[] _scheduled;
    private readonly ScheduleWake[] _scheduleWake;
    private readonly PriorityQueue<InMemoryMessage, (DateTimeOffset Due, long Sequence)>[] _due;
    private readonly long[] _nextScheduledSequence;
    private readonly Channel<byte> _sendSlots;
    private readonly Dictionary<string, Channel<InMemoryMessage>[]> _groups = new(StringComparer.Ordinal);
    private readonly List<InMemoryReceiver> _receivers = [];
    private readonly FanOut[] _fanOut;
    private readonly int _capacity;
    private readonly InMemoryMessage _wakeup = new(true);
    private readonly InMemoryReadState? _queueReader;
    private int _nextPartition = -1;

    internal TimeProvider Clock
    {
        get;
    }

    internal InMemorySettlementTracing? SettlementTracing
    {
        get;
    }

    internal TransportCapabilities Capabilities
    {
        get;
    }

    internal bool IsUnorderedQueue => Capabilities.ConsumptionModel == ConsumptionModel.Queue && !Capabilities.OrderedByKey;

    internal Channel<InMemoryDeadLetter> DeadLetters
    {
        get;
    } = Channel.CreateUnbounded<InMemoryDeadLetter>();

    internal InMemoryEndpoint(string transportName, string name, InMemoryEndpointOptions options, TimeProvider clock, MessageTracing? tracing = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Capabilities);
        _name = name;
        _transportName = transportName;
        Clock = clock;
        SettlementTracing = tracing is null ? null : new(tracing, name);
        Capabilities = options.Capabilities;

        if (options.Capacity < 1 || options.Partitions < 1 || options.MessagePoolCapacity < 1)
        {
            throw new ArgumentException($"Endpoint '{name}': Capacity, Partitions and MessagePoolCapacity must be positive.", nameof(options));
        }

        if (!Enum.IsDefined(Capabilities.ConsumptionModel) || Capabilities.MaxBatchSize < 1 ||
            Capabilities.MaxDeliveryDelay < TimeSpan.Zero || Capabilities.MaxRedeliveryDelay < TimeSpan.Zero || Capabilities.MaxMessageBytes <= 0)
        {
            throw new ArgumentException($"Endpoint '{name}': invalid TransportCapabilities values.", nameof(options));
        }

        if (Capabilities.Replay || Capabilities.Transactions || Capabilities.PauseResume)
        {
            throw new NotSupportedException($"Endpoint '{name}': in-memory Replay, Transactions and PauseResume are not implemented. Disable these capabilities.");
        }

        if (Capabilities.Tombstones)
        {
            throw new NotSupportedException($"Endpoint '{name}': in-memory endpoints cannot preserve native null values. Disable Tombstones.");
        }

        var sharedQueue = IsUnorderedQueue;

        if (sharedQueue && options.Partitions != 1)
        {
            throw new ArgumentException($"Endpoint '{name}': unordered queues require Partitions = 1. Enable OrderedByKey or use ConsumptionModel.Log.", nameof(options));
        }

        _capacity = options.Capacity;
        _pool = new(options.MessagePoolCapacity, options.MessagePoolCapacity);

        for (var i = 0; i < options.MessagePoolCapacity; i++)
        {
            _pool.TryReturn(new(), i);
        }

        if (sharedQueue && Capabilities.MaxRedeliveryDelay is { } maximum && maximum > TimeSpan.Zero)
        {
            var clockLimit = DateTimeOffset.MaxValue - clock.GetUtcNow();

            if (clockLimit < maximum)
            {
                Capabilities = Capabilities with
                {
                    MaxRedeliveryDelay = clockLimit
                };
            }
        }

        _partitions = CreatePartitions(options.Partitions, sharedQueue);

        if (sharedQueue)
        {
            _queueReader = new(_partitions[0], _wakeup, shared: true);
        }

        _fanOut = new FanOut[options.Partitions];

        for (var i = 0; i < _fanOut.Length; i++)
        {
            _fanOut[i] = new(new(_partitions[i], _wakeup));
        }

        var slots = checked(_capacity * options.Partitions);
        _scheduled = new Channel<InMemoryMessage>[options.Partitions];
        _scheduleWake = new ScheduleWake[options.Partitions];

        for (var i = 0; i < _scheduled.Length; i++)
        {
            // Global admission bounds all data, even when every send chooses this partition.
            // Reserve one additional slot for a coalesced wake-up, including while stopped.
            _scheduled[i] = Channel.CreateBounded<InMemoryMessage>(new BoundedChannelOptions(checked(slots + 1))
            {
                SingleReader = true,
                AllowSynchronousContinuations = false,
            });
            _scheduleWake[i] = new(_scheduled[i].Writer, _wakeup);
        }

        _due = new PriorityQueue<InMemoryMessage, (DateTimeOffset, long)>[options.Partitions];
        _nextScheduledSequence = new long[options.Partitions];

        for (var i = 0; i < _due.Length; i++)
        {
            _due[i] = new();
        }

        _sendSlots = Channel.CreateBounded<byte>(slots);

        for (var i = 0; i < slots; i++)
        {
            _sendSlots.Writer.TryWrite(0);
        }
    }

    private Channel<InMemoryMessage> CreateChannel(bool wakeSlot)
    {
        return Channel.CreateBounded<InMemoryMessage>(new BoundedChannelOptions(checked(_capacity + (wakeSlot ? 1 : 0)))
        {
            FullMode = BoundedChannelFullMode.Wait,
            AllowSynchronousContinuations = false,
        });
    }

    private Channel<InMemoryMessage>[] CreatePartitions(int count, bool wakeSlot = false)
    {
        var result = new Channel<InMemoryMessage>[count];

        for (var i = 0; i < count; i++)
        {
            result[i] = CreateChannel(wakeSlot);
        }

        return result;
    }

    internal void Register(InMemoryReceiveDelegate receive, string? group, int concurrency)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(concurrency, 1);
        var ordered = Capabilities.OrderedByKey || Capabilities.ConsumptionModel == ConsumptionModel.Log;

        if (ordered && concurrency != _partitions.Length)
        {
            throw new InvalidOperationException($"Endpoint '{_name}': ordered delivery requires Concurrency({_partitions.Length}), one receiver per partition.");
        }

        Channel<InMemoryMessage>[] channels;

        if (Capabilities.ConsumptionModel == ConsumptionModel.Log)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(group);
            channels = CreatePartitions(_partitions.Length);

            if (!_groups.TryAdd(group, channels))
            {
                throw new InvalidOperationException($"Endpoint '{_name}': group '{group}' already has receivers. Configure it in one consumer declaration.");
            }
        }
        else
        {
            if (group is not null)
            {
                throw new InvalidOperationException($"Endpoint '{_name}': Group is available only for ConsumptionModel.Log.");
            }

            if (ordered && _receivers.Count != 0)
            {
                throw new InvalidOperationException($"Endpoint '{_name}': declare one ordered queue consumer to preserve key order.");
            }

            channels = _partitions;
        }

        for (var i = 0; i < concurrency; i++)
        {
            _receivers.Add(new(this, _queueReader ?? new(channels[ordered ? i : 0], _wakeup), receive, group, ordered ? i : 0));
        }
    }

    internal long GetCommittedPosition(string group, int partition)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(partition);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(partition, _partitions.Length);

        foreach (var receiver in _receivers)
        {
            if (receiver.Group == group && receiver.Partition == partition)
            {
                return receiver.CommittedPosition;
            }
        }

        throw new InvalidOperationException($"Endpoint '{_name}': unknown group '{group}'.");
    }

    internal ValueTask<byte> ReserveAsync(CancellationToken cancellationToken)
    {
        return _sendSlots.Reader.ReadAsync(cancellationToken);
    }

    internal SendTracing? SendTracing
    {
        get; set;
    }

    internal IRelayerObserver? Observer
    {
        get; set;
    }

    internal (string TransportName, string Source) ReceiveEndpoint => (_transportName, _name);

    internal InMemoryMessage Rent()
    {
        Observer?.WorkStarted();

        if (_pool.TryRent() is { } message)
        {
            message.References = 1;
            return message;
        }

        return new()
        {
            References = 1
        };
    }

    internal void Release(InMemoryMessage message)
    {
        if (Interlocked.Decrement(ref message.References) != 0)
        {
            return;
        }

        message.Clear();
        _pool.TryReturn(message);
        _sendSlots.Writer.TryWrite(0);
        Observer?.WorkCompleted();
    }

    internal void ValidateSend(InMemoryMessage message)
    {
        if (Capabilities.MaxMessageBytes is { } maximum && message.Size > maximum)
        {
            throw new InvalidOperationException($"Endpoint '{_name}': native body, headers and key exceed MaxMessageBytes ({maximum}).");
        }

        if (message.OrderingKey is not null && !Capabilities.OrderedByKey)
        {
            throw new InvalidOperationException($"Endpoint '{_name}': OrderedByKey is unavailable.");
        }

        if (message.DeliverAt is { } due && due > Clock.GetUtcNow() &&
            (Capabilities.MaxDeliveryDelay is not { } limit || due - Clock.GetUtcNow() > limit))
        {
            throw new InvalidOperationException($"Endpoint '{_name}': DeliverAt exceeds MaxDeliveryDelay or native scheduling is unavailable.");
        }

        message.Partition = _partitions.Length == 1 ? 0
            : message.OrderingKey is { } key ? (int)(Hash(key) % (uint)_partitions.Length)
            : (int)((uint)Interlocked.Increment(ref _nextPartition) % (uint)_partitions.Length);
    }

    private static uint Hash(WireString key)
    {
        var hash = 2166136261u;
        // Normalize both representations without allocating a decoded string.
        if (key.Text is { } text)
        {
            foreach (var character in text.EnumerateRunes())
            {
                hash = unchecked((hash ^ (uint)character.Value) * 16777619);
            }
        }
        else
        {
            var utf8 = key.Utf8.Span;

            while (!utf8.IsEmpty)
            {
                System.Text.Rune.DecodeFromUtf8(utf8, out var character, out var consumed);
                hash = unchecked((hash ^ (uint)character.Value) * 16777619);
                utf8 = utf8[Math.Max(consumed, 1)..];
            }
        }

        return hash;
    }

    internal ValueTask EnqueueAsync(InMemoryMessage message, CancellationToken cancellationToken)
    {
        return GetWriter(message).WriteAsync(message, cancellationToken);
    }

    internal void EnqueueNativeRedelivery(InMemoryMessage message)
    {
        // The active delivery holds its admission credit. Both channels reserve a separate wake-up slot.
        if (!GetWriter(message).TryWrite(message))
        {
            throw new InvalidOperationException("In-memory queue admission capacity was exceeded.");
        }
    }

    private ChannelWriter<InMemoryMessage> GetWriter(InMemoryMessage message)
    {
        return message.DeliverAt is { } due && due > Clock.GetUtcNow()
            ? _scheduled[message.Partition].Writer
            : _partitions[message.Partition].Writer;
    }

    internal void Start(List<Task> tasks, CancellationToken stop, CancellationToken abort)
    {
        _queueReader?.Prepare();
        // A full partition must not suspend scheduled delivery to independent partitions.
        for (var i = 0; i < _partitions.Length; i++)
        {
            var partition = i;
            tasks.Add(Task.Run(() => ScheduleAsync(partition, stop), CancellationToken.None));
        }

        if (Capabilities.ConsumptionModel == ConsumptionModel.Log && _groups.Count != 0)
        {
            var groups = _groups.Values.ToArray(); // Frozen once at first start; no per-message discovery.

            for (var i = 0; i < _partitions.Length; i++)
            {
                var partition = i;
                tasks.Add(Task.Run(() => FanOutAsync(partition, groups, stop), CancellationToken.None));
            }
        }

        foreach (var receiver in _receivers)
        {
            tasks.Add(Task.Run(() => receiver.RunAsync(stop, abort), CancellationToken.None));
        }
    }

    private async Task ScheduleAsync(int partition, CancellationToken stop)
    {
        var scheduled = _scheduled[partition];
        var due = _due[partition];
        var wake = _scheduleWake[partition];
        var timer = Clock.CreateTimer(static state => ((ScheduleWake)state!).Wake(), wake,
            Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        await using var timerLifetime = timer.ConfigureAwait(false);
        using var registration = stop.UnsafeRegister(static state => ((ScheduleWake)state!).Wake(), wake);
        var timerArmed = false;

        try
        {
            while (!stop.IsCancellationRequested)
            {
                // Sample before draining so schedules accepted during the clock read can compete for dispatch.
                var now = Clock.GetUtcNow();

                // Admission credits bound all retained messages, including the heap and group queues.
                while (scheduled.Reader.TryRead(out var incoming))
                {
                    if (incoming.IsWakeup)
                    {
                        wake.Consumed();
                    }
                    else
                    {
                        due.Enqueue(incoming, (incoming.DeliverAt!.Value, _nextScheduledSequence[partition]++));
                    }
                }
                // Stop's wake-up may have been consumed by the drain above.
                if (stop.IsCancellationRequested)
                {
                    break;
                }

                if (due.TryPeek(out var message, out var at))
                {
                    if (at.Due <= now)
                    {
                        await _partitions[partition].Writer.WriteAsync(message, stop).ConfigureAwait(false);
                        due.Dequeue();
                        continue;
                    }

                    // A schedule may have arrived after the pre-drain clock sample.
                    var delay = at.Due - Clock.GetUtcNow();

                    if (delay <= TimeSpan.Zero)
                    {
                        continue;
                    }

                    timer.Change(delay > TimeSpan.FromDays(1) ? TimeSpan.FromDays(1) : delay, Timeout.InfiniteTimeSpan);
                    timerArmed = true;

                    // The relative timer may start after the absolute deadline has already passed.
                    if (Clock.GetUtcNow() >= at.Due)
                    {
                        continue;
                    }
                }
                else if (timerArmed)
                {
                    timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                    timerArmed = false;
                }
                // Non-cancellable channel waits reuse the channel's operation. Timer and stop share
                // a sentinel wake-up, so neither needs a per-message cancellation registration.
                await scheduled.Reader.WaitToReadAsync().ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }
    }

    private async Task FanOutAsync(int partition, Channel<InMemoryMessage>[][] groups, CancellationToken stop)
    {
        var state = _fanOut[partition];
        using var registration = state.Reader.RegisterStop(stop);

        try
        {
            while (!stop.IsCancellationRequested)
            {
                if (state.Pending is null)
                {
                    state.Pending = await state.Reader.ReadAsync(stop).ConfigureAwait(false);

                    if (state.Reader.IsWakeup(state.Pending, stop))
                    {
                        state.Pending = null;
                        continue;
                    }

                    state.Pending.Position = state.NextPosition++;
                    state.Pending.References = groups.Length;
                    state.NextGroup = 0;
                }

                if (stop.IsCancellationRequested)
                {
                    break;
                }

                while (state.NextGroup < groups.Length)
                {
                    await groups[state.NextGroup][partition].Writer.WriteAsync(state.Pending, stop).ConfigureAwait(false);
                    state.NextGroup++;
                }

                state.Pending = null;
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }
    }

    internal DateTimeOffset? ValidateSettlement(Disposition disposition)
    {
        if (disposition.Kind is not (DispositionKind.Complete or DispositionKind.Redeliver or DispositionKind.DeadLetter))
        {
            throw new InvalidOperationException($"Endpoint '{_name}': settlement requires an explicit Complete, Redeliver or DeadLetter decision.");
        }

        if (disposition.Kind == DispositionKind.Redeliver)
        {
            if (Capabilities.MaxRedeliveryDelay is not { } maximum || disposition.Delay > maximum)
            {
                throw new InvalidOperationException($"Endpoint '{_name}': Redeliver exceeds MaxRedeliveryDelay or native redelivery is unavailable.");
            }

            if (disposition.Delay > TimeSpan.Zero && IsUnorderedQueue)
            {
                var now = Clock.GetUtcNow();

                if (disposition.Delay > DateTimeOffset.MaxValue - now)
                {
                    throw new InvalidOperationException($"Endpoint '{_name}': Redeliver exceeds the clock's remaining UTC range. Shorten the delay.");
                }

                return now.Add(disposition.Delay);
            }
        }

        if (disposition.Kind == DispositionKind.DeadLetter && !Capabilities.DeadLetter)
        {
            throw new InvalidOperationException($"Endpoint '{_name}': native DeadLetter is unavailable. Configure a core failure executor with a durable fallback.");
        }

        return null;
    }

    internal void Dispose()
    {
        // Reject waiting sends before releasing the admission credits of discarded messages.
        _sendSlots.Writer.TryComplete();

        foreach (var scheduled in _scheduled)
        {
            Drain(scheduled);
        }

        foreach (var due in _due)
        {
            foreach (var item in due.UnorderedItems)
            {
                Release(item.Element);
            }

            due.Clear();
        }

        foreach (var partition in _partitions)
        {
            Drain(partition);
        }

        foreach (var group in _groups.Values)
        {
            foreach (var partition in group)
            {
                Drain(partition);
            }
        }

        foreach (var receiver in _receivers)
        {
            receiver.Dispose();
        }

        foreach (var state in _fanOut)
        {
            if (state.Pending is { } pending)
            {
                // The channels and receivers own the references for groups already reached.
                for (int group = state.NextGroup; group < _groups.Count; group++)
                {
                    Release(pending);
                }

                state.Pending = null;
            }
        }

        while (_pool.TryRent() is not null)
        {
        }

        DeadLetters.Writer.TryComplete();
    }

    private void Drain(Channel<InMemoryMessage> channel)
    {
        channel.Writer.TryComplete();

        while (channel.Reader.TryRead(out var message))
        {
            if (!message.IsWakeup)
            {
                Release(message);
            }
        }
    }

    private sealed class FanOut(InMemoryReadState reader)
    {
        internal InMemoryReadState Reader
        {
            get;
        } = reader;
        internal InMemoryMessage? Pending;
        internal int NextGroup;
        internal long NextPosition;
    }

    private sealed class ScheduleWake(ChannelWriter<InMemoryMessage> writer, InMemoryMessage wakeup)
    {
        private int _written;

        internal void Consumed()
        {
            Interlocked.Exchange(ref _written, 0);
        }

        // Sentinels never own an admission credit. Preserve coalescing across stop/restart.
        internal void Wake()
        {
            if (Interlocked.Exchange(ref _written, 1) == 0)
            {
                writer.TryWrite(wakeup);
            }
        }
    }
}

internal sealed class InMemoryReceiver(InMemoryEndpoint endpoint, InMemoryReadState reader,
    InMemoryReceiveDelegate receive, string? group, int partition)
{
    private InMemoryMessage? _pending;
    private bool _manual;
    private Disposition _settlement;
    private DateTimeOffset? _settlementRedeliveryAt;
    private ReadOnlyMemory<KeyValuePair<string, WireString>> _redeliveryHeaders;

    internal ReadOnlyMemory<KeyValuePair<string, WireString>> RedeliveryHeaders =>
        _redeliveryHeaders.IsEmpty ? _pending!.RedeliveryHeaders : _redeliveryHeaders;
    private Exception? _loggedSettlementError;
    private long _committed = -1;
    private TimeSpan _retryDelay;
    private long _retryStarted;

    internal string? Group
    {
        get;
    } = group;

    internal int Partition
    {
        get;
    } = partition;

    internal string PartitionId
    {
        get;
    } = partition.ToString(System.Globalization.CultureInfo.InvariantCulture);

    internal int Attempt
    {
        get; private set;
    } = 1;

    internal long CommittedPosition => Interlocked.Read(ref _committed);

    internal DispositionKind SettlementKind => _manual ? _settlement.Kind : DispositionKind.Unset;

    internal void Settle(Disposition disposition)
    {
        using var activity = endpoint.SettlementTracing?.Start(disposition, PartitionId, _pending);

        try
        {
            if (_pending is null || _manual)
            {
                throw new InvalidOperationException("This native delivery is not active or has already been settled.");
            }

            _settlementRedeliveryAt = endpoint.ValidateSettlement(disposition);
            _settlement = disposition;
            _manual = true;
        }
        catch (Exception error)
        {
            if (endpoint.SettlementTracing?.Fail(activity, error, _pending) == true)
            {
                _loggedSettlementError = error;
            }

            throw;
        }
    }

    internal bool TryConsumeLoggedSettlementError(Exception error)
    {
        if (!ReferenceEquals(_loggedSettlementError, error))
        {
            return false;
        }

        _loggedSettlementError = null;
        return true;
    }

    internal async Task RunAsync(CancellationToken stop, CancellationToken abort)
    {
        using var registration = reader.RegisterStop(stop);

        try
        {
            while (!stop.IsCancellationRequested)
            {
                if (_pending is null)
                {
                    _pending = await reader.ReadAsync(stop).ConfigureAwait(false);

                    if (reader.IsWakeup(_pending, stop))
                    {
                        _pending = null;
                        continue;
                    }

                    Attempt = _pending.QueueAttempt;
                }

                if (stop.IsCancellationRequested)
                {
                    break;
                }

                while (_retryDelay > TimeSpan.Zero)
                {
                    var clock = endpoint.Clock;
                    var remaining = _retryDelay - clock.GetElapsedTime(_retryStarted);

                    if (remaining <= TimeSpan.Zero)
                    {
                        _retryDelay = TimeSpan.Zero;
                        break;
                    }

                    var delay = remaining > TimeSpan.FromDays(1) ? TimeSpan.FromDays(1) : remaining;

                    if (clock == TimeProvider.System)
                    {
                        // Round up so a fractional remainder cannot become a synchronous busy loop.
                        delay = TimeSpan.FromMilliseconds(Math.Ceiling(delay.TotalMilliseconds));
                    }
                    else if (delay.Ticks % TimeSpan.TicksPerMillisecond != 0)
                    {
                        await WaitForCustomTimerAsync(clock, delay, stop).ConfigureAwait(false);
                        continue;
                    }

                    await Task.Delay(delay, clock, stop).ConfigureAwait(false);
                }

                _manual = false;
                var delivery = new InMemoryDelivery(this, _pending);
                Disposition disposition;
                Exception? receiveError = null;

                try
                {
                    disposition = await receive(delivery, abort).ConfigureAwait(false);
                }
                catch (Exception error)
                {
                    if (!_manual)
                    {
                        Attempt++;
                        throw;
                    }

                    // Keep the borrowed message alive through the callback, then honor its accepted settlement.
                    receiveError = error;
                    disposition = Disposition.SettledByHandler;
                }
                finally
                {
                    _loggedSettlementError = null;
                }

                if (_manual)
                {
                    if (disposition.Kind != DispositionKind.SettledByHandler)
                    {
                        receiveError = new InvalidOperationException("Return SettledByHandler after manually settling InMemoryDelivery.");
                    }

                    disposition = _settlement;
                }
                else if (disposition.Kind == DispositionKind.SettledByHandler)
                {
                    throw new InvalidOperationException("SettledByHandler requires successful native settlement through InMemoryDelivery.");
                }

                var redeliveryAt = _manual ? _settlementRedeliveryAt : endpoint.ValidateSettlement(disposition);

                if (disposition.Kind == DispositionKind.Redeliver)
                {
                    if (!disposition.Headers.IsEmpty)
                    {
                        _redeliveryHeaders = disposition.Headers;
                    }

                    Attempt++;

                    if (endpoint.IsUnorderedQueue)
                    {
                        _pending.RedeliveryHeaders = RedeliveryHeaders;
                        _redeliveryHeaders = default;
                        _pending.QueueAttempt = Attempt;
                        _pending.DeliverAt = redeliveryAt ?? endpoint.Clock.GetUtcNow();

                        if (_manual)
                        {
                            endpoint.EnqueueNativeRedelivery(_pending);
                        }
                        else
                        {
                            await endpoint.EnqueueAsync(_pending, abort).ConfigureAwait(false);
                        }

                        _pending = null;
                    }
                    else
                    {
                        // Keep the ordered partition head until its monotonic redelivery deadline.
                        _retryDelay = disposition.Delay;

                        if (_retryDelay > TimeSpan.Zero)
                        {
                            _retryStarted = endpoint.Clock.GetTimestamp();
                        }
                    }
                }
                else
                {
                    if (disposition.Kind == DispositionKind.DeadLetter)
                    {
                        endpoint.DeadLetters.Writer.TryWrite(new(delivery, disposition.DeadLetter));
                        endpoint.Observer?.DeadLettered(delivery, disposition.DeadLetter, endpoint.ReceiveEndpoint);
                    }

                    Interlocked.Exchange(ref _committed, _pending.Position);
                    endpoint.Release(_pending);
                    _pending = null;
                    _redeliveryHeaders = default;
                    Attempt = 1;
                }

                if (receiveError is not null)
                {
                    ExceptionDispatchInfo.Throw(receiveError);
                }
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested || abort.IsCancellationRequested)
        {
        }
    }

    private static async Task WaitForCustomTimerAsync(TimeProvider clock, TimeSpan delay, CancellationToken stop)
    {
        stop.ThrowIfCancellationRequested();

        // Task.Delay truncates fractional milliseconds before it calls the custom provider.
        var elapsed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ITimer timer;

        using (ExecutionContext.IsFlowSuppressed() ? default : ExecutionContext.SuppressFlow())
        {
            timer = clock.CreateTimer(static state => ((TaskCompletionSource)state!).TrySetResult(),
                elapsed, delay, Timeout.InfiniteTimeSpan);
        }

        using (timer)
        {
            await elapsed.Task.WaitAsync(stop).ConfigureAwait(false);
        }
    }

    internal void Dispose()
    {
        if (_pending is { } pending)
        {
            _pending = null;
            endpoint.Release(pending);
        }

        _redeliveryHeaders = default;
        _loggedSettlementError = null;
    }
}

// One cancellation registration per loop, rather than one allocating channel read per message.
// A shared queue relays one wake-up to all readers. Admission leaves one channel slot for this wake-up.
internal sealed class InMemoryReadState(Channel<InMemoryMessage> channel, InMemoryMessage wakeup, bool shared = false)
{
    private int _wakeWritten;

    internal void Prepare()
    {
        // All previous loops have stopped. Remove the relayed wake-up before the next run.
        // Admission counts the data being rotated, so concurrent sends cannot take its channel slot.
        var count = channel.Reader.Count;

        for (var i = 0; i < count && channel.Reader.TryRead(out var message); i++)
        {
            if (!message.IsWakeup && !channel.Writer.TryWrite(message))
            {
                throw new InvalidOperationException("In-memory queue admission capacity was exceeded.");
            }
        }

        _wakeWritten = 0;
    }

    internal CancellationTokenRegistration RegisterStop(CancellationToken stop)
    {
        if (!shared)
        {
            _wakeWritten = 0;
        }

        return stop.UnsafeRegister(static state => ((InMemoryReadState)state!).Wake(), this);
    }

    private void Wake()
    {
        // Never depend on an individual reader's state: another reader may consume its wake-up.
        if (Interlocked.Exchange(ref _wakeWritten, 1) == 0)
        {
            channel.Writer.TryWrite(wakeup);
        }
    }

    internal ValueTask<InMemoryMessage> ReadAsync(CancellationToken stop)
    {
        stop.ThrowIfCancellationRequested();
        // Return the channel's source directly. A pooled async wrapper can still allocate when workers migrate.
        return channel.Reader.ReadAsync();
    }

    internal bool IsWakeup(InMemoryMessage message, CancellationToken stop)
    {
        if (!message.IsWakeup)
        {
            return false;
        }

        if (shared && stop.IsCancellationRequested)
        {
            channel.Writer.TryWrite(wakeup);
        }

        return true;
    }
}
