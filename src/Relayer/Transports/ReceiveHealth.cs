namespace Relayer.Transports;

internal static class ReceiveHealth
{
    // Health is best effort. A callback without a free slot still processes its delivery.
    internal static int Activate(long[] active, TimeProvider clock)
    {
        var ticks = clock.GetUtcNow().UtcTicks;

        for (var i = 0; i < active.Length; i++)
        {
            if (Volatile.Read(ref active[i]) == 0 && Interlocked.CompareExchange(ref active[i], ticks, 0) == 0)
            {
                return i;
            }
        }

        return -1;
    }
}
