namespace Relayer.Tests;

public sealed class MaintenanceLeaseTests
{
    [Test]
    [Arguments(0, 249, false)]
    [Arguments(0, 250, true)]
    [Arguments(0, 1000, true)]
    [Arguments(1, 0, true)]
    public async Task Only_fast_empty_passes_keep_the_acquisition_deadline(int count, int elapsedMilliseconds, bool renew)
    {
        var result = OutboxMaintenanceWorker.ShouldRenew(count, TimeSpan.FromMilliseconds(elapsedMilliseconds), TimeSpan.FromSeconds(1));
        await Assert.That(result).IsEqualTo(renew);
    }
}
