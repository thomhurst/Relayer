using Relayer.TestFixtures;

namespace Relayer.Tests;

public class ModularMonolithSampleTests
{
    [Test]
    public async Task Checkout_prints_an_invoice_and_exits_successfully()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var output = await SampleProcess.RunAsync("ModularMonolith", timeout.Token);
        await Assert.That(output).Contains("Invoice created for order-1 (customer-1)");
    }
}
