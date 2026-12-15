using System.Collections.Concurrent;
using System.Runtime.CompilerServices;

namespace Relayer;

/// <summary>Owns idle references; callers own creation, reset and disposal of overflow items.</summary>
/// <remarks>The first page is scanned, which is cheapest at low concurrency. Items beyond it use a queue, so the
/// cost of renting and returning does not grow with the number of items in use.</remarks>
internal sealed class SlotPool<T> where T : class
{
    // Only typed return methods write these slots. Object storage keeps Interlocked intrinsic
    // in shared generic code; Unsafe.As on rent is safe by that ownership invariant.
    private readonly object?[] _slots;
    private readonly int _overflowCapacity;
    private ConcurrentQueue<T>? _overflow;
    private int _overflowCount;

    internal SlotPool(int pageSize = 64, int capacity = int.MaxValue)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(pageSize, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);
        _slots = new object?[Math.Min(pageSize, capacity)];
        _overflowCapacity = capacity - _slots.Length;
    }

    internal T? TryRent()
    {
        var slots = _slots;

        for (var i = 0; i < slots.Length; i++)
        {
            // Plain reads skip unavailable slots without taking the cache line exclusively.
            if (Volatile.Read(ref slots[i]) is not null &&
                Interlocked.Exchange(ref slots[i], null) is { } item)
            {
                return Unsafe.As<T>(item);
            }
        }

        if (Volatile.Read(ref _overflow) is { } overflow && overflow.TryDequeue(out var queued))
        {
            Interlocked.Decrement(ref _overflowCount);
            return queued;
        }

        return null;
    }

    internal bool TryReturn(T item)
    {
        return TryReturnToPage(item) || TryReturnToOverflow(item);
    }

    /// <summary>Retains the item only in the first page, for items too large to keep at full capacity.</summary>
    internal bool TryReturnToPage(T item)
    {
        var slots = _slots;

        for (var i = 0; i < slots.Length; i++)
        {
            if (Volatile.Read(ref slots[i]) is null &&
                Interlocked.CompareExchange(ref slots[i], item, null) is null)
            {
                return true;
            }
        }

        return false;
    }

    private bool TryReturnToOverflow(T item)
    {
        if (_overflowCapacity == 0)
        {
            return false;
        }

        // Reserve before enqueueing so concurrent returns cannot exceed the capacity.
        if (Interlocked.Increment(ref _overflowCount) > _overflowCapacity)
        {
            Interlocked.Decrement(ref _overflowCount);
            return false;
        }

        var overflow = Volatile.Read(ref _overflow);

        if (overflow is null)
        {
            var added = new ConcurrentQueue<T>();
            overflow = Interlocked.CompareExchange(ref _overflow, added, null) ?? added;
        }

        overflow.Enqueue(item);
        return true;
    }

    // Indexed owners use one fixed page so slot identity remains stable through a batch.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal T? TryRent(ref int cursor)
    {
        System.Diagnostics.Debug.Assert(_overflowCapacity == 0, "Indexed rentals require one fixed page.");
        var slots = _slots;
        var start = Volatile.Read(ref cursor);

        for (var offset = 0; offset < slots.Length; offset++)
        {
            var index = start + offset;

            if (index >= slots.Length)
            {
                index -= slots.Length;
            }

            if (Volatile.Read(ref slots[index]) is null ||
                Interlocked.Exchange(ref slots[index], null) is not { } item)
            {
                continue;
            }

            Volatile.Write(ref cursor, index + 1 == slots.Length ? 0 : index + 1);
            return Unsafe.As<T>(item);
        }

        return null;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryReturn(T item, int index)
    {
        System.Diagnostics.Debug.Assert(_overflowCapacity == 0, "Indexed returns require one fixed page.");
        return index >= 0 && Interlocked.CompareExchange(ref _slots[index], item, null) is null;
    }
}
