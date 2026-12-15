using NATS.Client.Core;

namespace Relayer.Nats.Tests;

public class NatsServerEndpointTests
{
    [Test]
    [Arguments("nats://broker.example:4222", "broker.example", 4222)]
    [Arguments("nats://broker.example", "broker.example", 4222)]
    [Arguments("broker.example:5222", "broker.example", 5222)]
    [Arguments("tls://broker.example", "broker.example", 4222)]
    [Arguments("ws://broker.example", "broker.example", 80)]
    [Arguments("wss://broker.example", "broker.example", 443)]
    [Arguments("nats://[::1]:4222", "::1", 4222)]
    [Arguments("nats://user:secret@broker.example:4222", "broker.example", 4222)]
    public async Task One_configured_server_is_reported_without_credentials(string url, string address, int port)
    {
        await Assert.That(NatsServerEndpoint.From(new NatsOpts { Url = url })).IsEqualTo(new NatsServerEndpoint(address, port));
    }

    [Test]
    [Arguments("nats://one.example:4222,nats://two.example:4222")]
    [Arguments("nats://not a host")]
    public async Task A_server_list_or_invalid_url_reports_no_server(string url)
    {
        await Assert.That(NatsServerEndpoint.From(new NatsOpts { Url = url })).IsEqualTo(default(NatsServerEndpoint));
    }
}
