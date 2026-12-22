using System.Collections.Frozen;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging;
using Relayer.Transports;

namespace Relayer.AmazonSqs;

internal sealed partial class SqsSendTransport : ITransport, ITransportSendTracing
{
    private readonly IAmazonSQS _client;
    private readonly bool _ownsClient;
    private readonly FrozenDictionary<string, Endpoint> _endpoints;
    private readonly TimeProvider _time;
    private readonly ILogger? _logger;
    private readonly SlotPool<SqsSendState> _singles = new(pageSize: 32, capacity: 256);
    private readonly SqsOperationPool _operations = new();
    private int _disposed;

    internal IAmazonSQS Client => _client;

    internal AwsServerEndpoint Server
    {
        get;
    }

    internal bool HasDeclaredQueues => _endpoints.Count > 0;

    internal List<SqsConsumer> Consumers
    {
        get;
    } = [];

    internal bool HealthTracking
    {
        get; private set;
    }

    internal string GetUrl(string endpoint)
    {
        return GetEndpoint(endpoint).Url ?? throw new InvalidOperationException("Resolve SQS queue URLs before receiving.");
    }

    internal void EnableHealthTracking()
    {
        HealthTracking = true;

        foreach (var consumer in Consumers)
        {
            consumer.TrackHealth = true;
        }
    }

    internal async Task CheckConnectivityAsync(CancellationToken token)
    {
        foreach (var endpoint in _endpoints.Values)
        {
            var url = endpoint.Url ?? (await _client.GetQueueUrlAsync(endpoint.Declaration.QueueName, token).ConfigureAwait(false)).QueueUrl;
            await _client.GetQueueAttributesAsync(new GetQueueAttributesRequest { QueueUrl = url, AttributeNames = ["QueueArn"] }, token).ConfigureAwait(false);
        }
    }

    internal async Task ValidateRedriveAsync(string source, int longestNativeRedeliveryRun, CancellationToken token)
    {
        var actual = await _client.GetQueueAttributesAsync(new GetQueueAttributesRequest
        {
            QueueUrl = GetUrl(source),
            AttributeNames = ["RedrivePolicy"]
        }, token).ConfigureAwait(false);

        if (actual.Attributes?.TryGetValue("RedrivePolicy", out var policy) != true || string.IsNullOrWhiteSpace(policy))
        {
            return;
        }

        using var json = JsonDocument.Parse(policy);
        var count = json.RootElement.GetProperty("maxReceiveCount");
        var maximum = count.ValueKind == JsonValueKind.String ? int.Parse(count.GetString()!, CultureInfo.InvariantCulture) : count.GetInt32();

        if (maximum <= longestNativeRedeliveryRun)
        {
            throw new InvalidOperationException($"SQS consumer '{source}': native RedrivePolicy.maxReceiveCount must be at least {longestNativeRedeliveryRun + 1} to allow {longestNativeRedeliveryRun} consecutive visibility retries and one receive to schedule a replacement or copy failure metadata. Disable redrive or increase maxReceiveCount.");
        }
    }

    internal static void ValidateDeclarations(string name, AmazonSqsTransportOptions options, IEnumerable<string> destinations)
    {
        ArgumentNullException.ThrowIfNull(options.Sqs);
        var names = new HashSet<string>(StringComparer.Ordinal);

        foreach (var queue in options.Queues)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(queue.QueueName);

            if (!names.Add(queue.QueueName))
            {
                throw new InvalidOperationException($"SQS transport '{name}': duplicate queue '{queue.QueueName}'.");
            }

            var fifo = queue.QueueName.EndsWith(".fifo", StringComparison.Ordinal);
            var declaresFifo = queue.Attributes?.TryGetValue("FifoQueue", out var value) == true && value == "true";

            if (fifo != declaresFifo)
            {
                throw new InvalidOperationException($"SQS queue '{queue.QueueName}': the .fifo suffix and native FifoQueue=true declaration must agree.");
            }
        }

        foreach (var destination in destinations)
        {
            if (!names.Contains(destination))
            {
                throw new InvalidOperationException($"SQS transport '{name}': destination '{destination}' needs a native CreateQueueRequest declaration.");
            }
        }
    }

    // Resolve bindings before constructing an owned client, so invalid declarations cannot leak it.
    internal static IReadOnlyDictionary<string, string> ResolveIdentityHeaders(IReadOnlyList<IRouteDefinition> routes, string endpointDescription = "SQS FIFO queue")
    {
        var headers = new Dictionary<string, string>(StringComparer.Ordinal);

        foreach (var route in routes)
        {
            if (!route.Destination.EndsWith(".fifo", StringComparison.Ordinal) ||
                route.SendOptions.EnvelopeMode != MessageEnvelopeMode.CloudEvents)
            {
                continue;
            }

            var identityHeader = route.SendOptions.HeaderNames.Id;

            if (headers.TryGetValue(route.Destination, out var existing) && existing != identityHeader)
            {
                throw new InvalidOperationException($"{endpointDescription} '{route.Destination}': CloudEvents routes must use the same HeaderNames identity binding. Configure matching HeaderNames for every route to this queue.");
            }

            headers[route.Destination] = identityHeader;
        }

        return headers;
    }

    internal SqsSendTransport(string name, IAmazonSQS client, bool ownsClient, AmazonSqsTransportOptions options,
        MessageTracing? tracing = null, ILoggerFactory? logging = null, IReadOnlyDictionary<string, string>? identityHeaders = null,
        TimeProvider? time = null)
    {
        Name = name;
        _client = client;
        _ownsClient = ownsClient;
        _time = time ?? TimeProvider.System;
        _logger = logging?.CreateLogger<SqsSendTransport>();

        if (tracing is not null)
        {
            Server = AwsServerEndpoint.Resolve(client, client.DetermineServiceOperationEndpoint, new SendMessageRequest());
        }

        var endpoints = new Dictionary<string, Endpoint>(StringComparer.Ordinal);

        foreach (var declaration in options.Queues)
        {
            var endpoint = new Endpoint(declaration, identityHeaders?.GetValueOrDefault(declaration.QueueName) ?? "ce_id");

            if (tracing is not null)
            {
                endpoint.Tracing = new(tracing, new()
                {
                    System = "aws_sqs",
                    Destination = declaration.QueueName,
                    ServerAddress = Server.Address,
                    ServerPort = Server.Port
                },
                    SendCoreAsync, SendBatchCoreAsync, _logger);
            }

            endpoints.Add(declaration.QueueName, endpoint);
        }

        _endpoints = endpoints.ToFrozenDictionary(StringComparer.Ordinal);
    }

    public string Name
    {
        get;
    }

    private Endpoint GetEndpoint(string destination)
    {
        return _endpoints.TryGetValue(destination, out var endpoint) ? endpoint
                : throw new InvalidOperationException($"SQS transport '{Name}': undeclared destination '{destination}'.");
    }

    internal string GetIdentityHeader(string destination)
    {
        return GetEndpoint(destination).IdentityHeader;
    }

    public TransportCapabilities GetCapabilities(string endpoint)
    {
        return GetEndpoint(endpoint).Capabilities;
    }

    public SendTracing? GetSendTracing(string destination)
    {
        return GetEndpoint(destination).Tracing;
    }

    public async ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
    {
        Check(cancellationToken);

        if (mode == TopologyMode.None)
        {
            return new([]);
        }

        if (mode is not (TopologyMode.Validate or TopologyMode.Provision))
        {
            throw new ArgumentOutOfRangeException(nameof(mode));
        }

        var differences = new List<string>();
        var capabilitiesRefreshed = false;

        foreach (var endpoint in _endpoints.Values)
        {
            try
            {
                endpoint.Url = (await _client.GetQueueUrlAsync(endpoint.Declaration.QueueName, cancellationToken).ConfigureAwait(false)).QueueUrl;
            }
            catch (QueueDoesNotExistException)
            {
                if (mode == TopologyMode.Validate)
                {
                    differences.Add($"Missing SQS queue '{endpoint.Declaration.QueueName}'. Provision it outside the application or use Provision explicitly.");
                    continue;
                }

                endpoint.Url = (await _client.CreateQueueAsync(endpoint.Declaration, cancellationToken).ConfigureAwait(false)).QueueUrl;
                // AWS requires a one-second wait after CreateQueue before using the new queue.
                await Task.Delay(TimeSpan.FromSeconds(1), cancellationToken).ConfigureAwait(false);
            }

            var actual = await _client.GetQueueAttributesAsync(new GetQueueAttributesRequest
            {
                QueueUrl = endpoint.Url,
                AttributeNames = ["All"],
            }, cancellationToken).ConfigureAwait(false);

            if (endpoint.Declaration.Attributes is { } expected)
            {
                foreach (var attribute in expected)
                {
                    string? value = actual.Attributes?.GetValueOrDefault(attribute.Key);

                    if (value is null || !AttributeEquals(attribute.Key, attribute.Value, value))
                    {
                        string detail = attribute.Key is "DelaySeconds" or "MaximumMessageSize" or "MessageRetentionPeriod"
                            or "ReceiveMessageWaitTimeSeconds" or "VisibilityTimeout" or "KmsDataKeyReusePeriodSeconds"
                            ? $" (expected '{attribute.Value}', observed '{value ?? "missing"}')"
                            : "";
                        differences.Add($"SQS queue '{endpoint.Declaration.QueueName}': {attribute.Key} differs{detail}. Reconcile it through infrastructure configuration; Relayer never modifies or deletes existing queues.");
                    }
                }
            }

            if (endpoint.Declaration.Tags is { Count: > 0 } tags)
            {
                var actualTags = await _client.ListQueueTagsAsync(new ListQueueTagsRequest { QueueUrl = endpoint.Url }, cancellationToken).ConfigureAwait(false);

                foreach (var tag in tags)
                {
                    if (actualTags.Tags?.TryGetValue(tag.Key, out var value) != true || value != tag.Value)
                    {
                        differences.Add($"SQS queue '{endpoint.Declaration.QueueName}': declared tag '{tag.Key}' differs. Reconcile it through infrastructure configuration.");
                    }
                }
            }

            if (actual.Attributes?.TryGetValue("MaximumMessageSize", out var maximum) == true)
            {
                endpoint.Capabilities = endpoint.Capabilities with
                {
                    MaxMessageBytes = long.Parse(maximum, CultureInfo.InvariantCulture)
                };
                capabilitiesRefreshed = true;
            }
        }

        return new(differences)
        {
            CapabilitiesRefreshed = capabilitiesRefreshed
        };
    }

    private static bool AttributeEquals(string name, string expected, string actual)
    {
        if (name is not ("Policy" or "RedrivePolicy" or "RedriveAllowPolicy"))
        {
            return expected == actual;
        }

        using var expectedJson = JsonDocument.Parse(expected);
        using var actualJson = JsonDocument.Parse(actual);
        return JsonElement.DeepEquals(expectedJson.RootElement, actualJson.RootElement);
    }

    public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        return GetEndpoint(message.Destination).Tracing is { } tracing ? tracing.SendAsync(message, cancellationToken) : SendCoreAsync(message, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendCoreAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        Check(cancellationToken);
        var endpoint = GetEndpoint(message.Destination);
        var url = GetResolvedUrl(endpoint, message.Destination);
        ValidateMessage(message, endpoint);
        var state = _singles.TryRent() ?? new SqsSendState("0");
        var activity = message.SendActivity;
        Enrich(activity, url, null);

        try
        {
            var size = state.Prepare(message, url, endpoint.Fifo, endpoint.IdentityHeader, _time);
            ValidateSize(endpoint, size);
            cancellationToken.ThrowIfCancellationRequested();

            endpoint.Tracing?.RecordNativeSend();
            var duration = endpoint.Tracing?.StartNativeSend() ?? default;
            var failed = true;

            try
            {
                var response = await _client.SendMessageAsync(state.Request, cancellationToken).ConfigureAwait(false);
                failed = false;
                Enrich(activity, url, response.ResponseMetadata?.RequestId);
            }
            finally
            {
                duration.Complete(failed);
            }
        }
        catch (AmazonSQSException error)
        {
            Enrich(activity, url, error.RequestId);
            throw;
        }
        finally
        {
            state.Clear();
            _singles.TryReturn(state);
        }
    }

    public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        try
        {
            Check(cancellationToken);

            if (messages.IsEmpty)
            {
                return default;
            }

            var end = AwsBatch.GroupEnd(messages.Span, 0);
            return end == messages.Length
                ? SendGroupAsync(messages, cancellationToken)
                : SendGroupsAsync(messages, end, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }
        catch (Exception error)
        {
            return ValueTask.FromException(error);
        }
    }

    private ValueTask SendGroupAsync(ReadOnlyMemory<OutgoingMessage> group, CancellationToken cancellationToken)
    {
        var tracing = GetEndpoint(group.Span[0].Destination).Tracing;
        return tracing is null ? SendBatchCoreAsync(group, cancellationToken) : tracing.SendBatchAsync(group, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendGroupsAsync(ReadOnlyMemory<OutgoingMessage> messages, int end, CancellationToken cancellationToken)
    {
        var start = 0;

        while (true)
        {
            try
            {
                await SendGroupAsync(messages.Slice(start, end - start), cancellationToken).ConfigureAwait(false);
            }
            catch (AmazonSqsBatchException error)
            {
                error.GroupOffset = start;
                throw;
            }

            if (end == messages.Length)
            {
                return;
            }

            start = end;
            end = AwsBatch.GroupEnd(messages.Span, start);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendBatchCoreAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
    {
        Check(cancellationToken);

        if (messages.IsEmpty)
        {
            return;
        }

        var endpoint = GetEndpoint(messages.Span[0].Destination);
        var url = GetResolvedUrl(endpoint, messages.Span[0].Destination);
        var state = _operations.Rent();
        var count = 0;
        var bytes = 0;
        var batchStart = 0;
        var hasPortableTimers = false;
        state.Batch.QueueUrl = url;

        try
        {
            var i = 0;

            while (true)
            {
                var size = 0;

                while (i < messages.Length)
                {
                    Check(cancellationToken);
                    ValidateMessage(messages.Span[i], endpoint);

                    if (count == 10)
                    {
                        break;
                    }

                    var pending = state.Messages[count];
                    state.Used = count + 1;
                    size = pending.Prepare(messages.Span[i], url, endpoint.Fifo, endpoint.IdentityHeader, _time);
                    ValidateSize(endpoint, size);

                    if (count > 0 && bytes + size > 1_048_576)
                    {
                        break;
                    }

                    state.AddEntry(count++);
                    hasPortableTimers |= messages.Span[i].DeliverAt.HasValue;
                    bytes += size;
                    i++;
                }

                var activity = messages.Span[batchStart].SendActivity;
                Enrich(activity, state.Batch.QueueUrl, null);

                if (hasPortableTimers && !endpoint.Fifo)
                {
                    RefreshTimers(state, messages.Span[batchStart..]);
                }

                cancellationToken.ThrowIfCancellationRequested();

                endpoint.Tracing?.RecordNativeSend(state.Batch.Entries.Count);
                var duration = endpoint.Tracing?.StartNativeSend() ?? default;
                var failed = true;

                try
                {
                    var response = await _client.SendMessageBatchAsync(state.Batch, cancellationToken).ConfigureAwait(false);
                    Enrich(activity, state.Batch.QueueUrl, response.ResponseMetadata?.RequestId);

                    if (response.Failed is { Count: > 0 })
                    {
                        throw new AmazonSqsBatchException(response, batchStart);
                    }

                    failed = false;
                }
                catch (AmazonSQSException error)
                {
                    Enrich(activity, state.Batch.QueueUrl, error.RequestId);
                    throw;
                }
                finally
                {
                    duration.Complete(failed);
                }

                if (i == messages.Length)
                {
                    return;
                }

                for (var j = 0; j < count; j++)
                {
                    state.Messages[j].Clear();
                }

                state.Batch.Entries.Clear();
                batchStart = i;
                bytes = 0;
                hasPortableTimers = false;

                if (state.Used > count)
                {
                    // Carry the prepared entry across a byte boundary without repeating its callback.
                    (state.Messages[0], state.Messages[count]) = (state.Messages[count], state.Messages[0]);
                    state.AddEntry(0);
                    hasPortableTimers = messages.Span[i].DeliverAt.HasValue;
                    bytes = size;
                    i++;
                    count = 1;
                }
                else
                {
                    count = 0;
                }

                state.Used = count;
            }
        }
        finally
        {
            _operations.Return(state);
        }
    }

    private void RefreshTimers(SqsOperationState state, ReadOnlySpan<OutgoingMessage> outgoing)
    {
        // Earlier byte flushes and intervening preparation can age a prepared entry.
        var entries = state.Batch.Entries;
        var now = _time.GetUtcNow();

        for (var i = 0; i < entries.Count; i++)
        {
            if (outgoing[i].DeliverAt is { } deliverAt)
            {
                entries[i].DelaySeconds = SqsSendState.CalculateDelaySeconds(deliverAt - now, fifo: false);
            }
        }
    }

    private static void Enrich(Activity? activity, string url, string? requestId)
    {
        activity?.SetTag("aws.sqs.queue.url", url);

        if (requestId is not null)
        {
            activity?.SetTag("aws.request_id", requestId);
        }
    }

    private string GetResolvedUrl(Endpoint endpoint, string destination)
    {
        return endpoint.Url ?? throw new InvalidOperationException($"SQS transport '{Name}': start the host or apply topology before sending to '{destination}'.");
    }

    private static void ValidateMessage(OutgoingMessage message, Endpoint endpoint)
    {
        if (message.IsTombstone)
        {
            throw new NotSupportedException("SQS does not support native tombstones.");
        }

        if (message.OrderingKey is not null && !endpoint.Fifo)
        {
            throw new NotSupportedException("SQS ordering keys require a FIFO queue.");
        }
    }

    private static void ValidateSize(Endpoint endpoint, int size)
    {
        if (size > (endpoint.Capabilities.MaxMessageBytes ?? 1_048_576))
        {
            throw new InvalidOperationException($"SQS message for '{endpoint.Declaration.QueueName}' exceeds the native message byte limit, including attributes.");
        }
    }

    private void Check(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();
    }

    internal async Task ResolveUrlsAsync(CancellationToken cancellationToken)
    {
        Check(cancellationToken);
        // None skips topology validation/provisioning, but the native send API still requires queue URLs.
        foreach (var endpoint in _endpoints.Values)
        {
            if (endpoint.Url is null)
            {
                endpoint.Url = (await _client.GetQueueUrlAsync(endpoint.Declaration.QueueName, cancellationToken).ConfigureAwait(false)).QueueUrl;
            }
        }
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await ResolveUrlsAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            foreach (var consumer in Consumers)
            {
                await consumer.StartAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch
        {
            var rollback = StopAsync(cancellationToken);

            try
            {
                await rollback.ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // The original startup failure is reported after the drain aborts.
            }
            catch (Exception error)
            {
                if (_logger is { } logger)
                {
                    // Awaiting the task rethrows only the first consumer's error.
                    StartupRollbackFailed(logger, rollback.Exception ?? error, Name);
                }
            }

            throw;
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "SQS transport {Transport} failed to stop consumers after a startup failure.")]
    private static partial void StartupRollbackFailed(ILogger logger, Exception exception, string transport);

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return Task.WhenAll(Consumers.Select(consumer => consumer.StopAsync(cancellationToken)));
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            await Task.WhenAll(Consumers.Select(static consumer => consumer.DisposeAsync().AsTask())).ConfigureAwait(false);
        }
        finally
        {
            if (_ownsClient)
            {
                _client.Dispose();
            }
        }
    }

    private sealed class Endpoint
    {
        internal Endpoint(CreateQueueRequest declaration, string identityHeader)
        {
            Declaration = declaration;
            IdentityHeader = identityHeader;
            Fifo = declaration.QueueName.EndsWith(".fifo", StringComparison.Ordinal);
            Capabilities = new()
            {
                OrderedByKey = Fifo,
                MaxBatchSize = 10,
                // Visibility rounds up to whole seconds and must stay below the receive deadline.
                MaxRedeliveryDelay = TimeSpan.FromSeconds(SqsSettlement.MaxVisibilitySeconds - 1),
                MaxDeliveryDelay = Fifo ? null : TimeSpan.FromMinutes(15)
            };
        }

        internal CreateQueueRequest Declaration
        {
            get;
        }

        internal bool Fifo
        {
            get;
        }

        internal string IdentityHeader
        {
            get;
        }

        internal string? Url
        {
            get; set;
        }

        internal TransportCapabilities Capabilities
        {
            get; set;
        }

        internal SendTracing? Tracing
        {
            get; set;
        }
    }
}
