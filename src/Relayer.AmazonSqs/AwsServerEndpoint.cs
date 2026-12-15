using Amazon.Runtime;
using Endpoint = Amazon.Runtime.Endpoints.Endpoint;

namespace Relayer.AmazonSqs;

/// <summary>The host and port a native AWS client sends requests to, or no values when the client does not report them.</summary>
internal readonly record struct AwsServerEndpoint(string? Address, int? Port)
{
    internal static AwsServerEndpoint Resolve(IAmazonService client, Func<AmazonWebServiceRequest, Endpoint?> resolve, AmazonWebServiceRequest request)
    {
        Endpoint? endpoint;

        try
        {
            endpoint = resolve(request);
        }
        catch (Exception)
        {
            // Telemetry must not stop startup. A wrapper or test double may not implement this call,
            // and the first native request reports a real endpoint configuration error.
            return default;
        }

        if (!Uri.TryCreate(endpoint?.URL, UriKind.Absolute, out var uri))
        {
            return default;
        }

        // The SDK switches regional endpoints to HTTP after resolution, so the resolved URL still has the HTTPS port.
        var usesHttp = uri.IsDefaultPort && client.Config is { UseHttp: true, ServiceURL: null or "" };
        return new(uri.DnsSafeHost, usesHttp ? 80 : uri.Port);
    }
}
