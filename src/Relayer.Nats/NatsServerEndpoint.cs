using NATS.Client.Core;

namespace Relayer.Nats;

/// <summary>The configured NATS server, or no values when the URL does not identify exactly one.</summary>
internal readonly record struct NatsServerEndpoint(string? Address, int? Port)
{
    // Mirrors the client's internal NatsUri defaults. The client can fail over to a server it discovers
    // in the same cluster, so this names the configured endpoint rather than the connected node.
    internal static NatsServerEndpoint From(NatsOpts options)
    {
        var url = options.Url;

        if (url.Contains(','))
        {
            return default;
        }

        if (!url.Contains("://", StringComparison.Ordinal))
        {
            url = "nats://" + url;
        }

        if (!Uri.TryCreate(url, UriKind.Absolute, out var uri))
        {
            // The client reports the invalid URL when it connects.
            return default;
        }

        var host = uri.DnsSafeHost;
        return new(host.Length == 0 ? "localhost" : host, uri.Port == -1 ? 4222 : uri.Port);
    }
}
