using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.RabbitMQ;

internal sealed partial class RabbitMqNativeTransport : ITransport
{
    private readonly ConnectionFactory _factory;
    private readonly RabbitMqTopology _topology;
    // Startup, topology and shutdown only. No per-message synchronization is introduced here.
    private readonly SemaphoreSlim _lifecycle = new(1, 1);
    // An expired stop can bypass _lifecycle. Serialize its invalidation with publisher installation.
    private readonly Lock _admission = new();
    private long _stopVersion;
    private int _activeStops;
    private IConnection? _connection;
    private bool _disposed;

    internal RabbitMqTransportOptions Options => _options;

    internal List<RabbitMqConsumer> Consumers
    {
        get;
    } = [];

    internal bool HealthTracking
    {
        get; set;
    }

    internal bool IsConnected => _connection?.IsOpen == true;

    // Dead-letter management opens its own channels on this connection and never closes it.
    internal IConnection Connection => _connection ?? throw new InvalidOperationException($"RabbitMQ transport '{Name}' is not connected. Start the application host before managing dead letters.");

    public string Name
    {
        get;
    }

    internal static RabbitMqNativeTransport Resolve(IServiceProvider provider, string name)
    {
        var transport = provider.GetServices<ITransport>().Single(item => item.Name == name);
        return (RabbitMqNativeTransport)ITransportWrapper.Unwrap(transport);
    }

    public TransportCapabilities GetCapabilities(string endpoint)
    {
        if (_endpoints.Count == 0)
        {
            return RabbitMqCapabilities.GetCapabilities(endpoint);
        }

        var destination = Endpoint(endpoint);

        if (!_initialized && _options.DelayedExchanges.ContainsKey(destination.Exchange.Value))
        {
            throw new InvalidOperationException("RabbitMQ delayed exchange capabilities are not initialized. Start the application host before resolving send routes.");
        }

        return destination.Capabilities;
    }

    public async ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
    {
        if (!Enum.IsDefined(mode))
        {
            throw new ArgumentOutOfRangeException(nameof(mode));
        }

        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (mode == TopologyMode.None)
            {
                return new([]);
            }

            _connection ??= await _factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
            return await _topology.ApplyAsync(_connection, mode, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await ConnectAsync(cancellationToken).ConfigureAwait(false);
        await StartConsumersAsync(cancellationToken).ConfigureAwait(false);
    }

    // Opens the connection and publisher channels so sending works before the consumers start.
    internal async Task ConnectAsync(CancellationToken cancellationToken)
    {
        long version;

        lock (_admission)
        {
            if (_activeStops != 0)
            {
                throw new InvalidOperationException($"RabbitMQ transport '{Name}' is stopping.");
            }

            version = _stopVersion;
        }

        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (_publishers is not null)
            {
                return;
            }

            var connection = _connection;

            if (connection is null)
            {
                connection = await _factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);

                bool interrupted;

                lock (_admission)
                {
                    interrupted = version != _stopVersion;

                    if (!interrupted)
                    {
                        _connection = connection;
                    }
                }

                if (interrupted)
                {
                    await connection.DisposeAsync().ConfigureAwait(false);
                    throw new InvalidOperationException($"RabbitMQ transport '{Name}' is not connected. Stop interrupted startup.");
                }
            }

            var publishers = System.Threading.Channels.Channel.CreateBounded<RabbitMqPublisher>(
                new System.Threading.Channels.BoundedChannelOptions(_publisherCount)
                {
                    AllowSynchronousContinuations = false
                });

            try
            {
                for (var i = 0; i < _publisherCount; i++)
                {
                    publishers.Writer.TryWrite(new(await connection.CreateChannelAsync(
                        _publisherChannelOptions, cancellationToken).ConfigureAwait(false)));
                }

                lock (_admission)
                {
                    if (version != _stopVersion)
                    {
                        throw new InvalidOperationException($"RabbitMQ transport '{Name}' is not connected. Stop interrupted startup.");
                    }

                    Volatile.Write(ref _publishers, publishers);
                }
            }
            catch
            {
                while (publishers.Reader.TryRead(out var publisher))
                {
                    await publisher.Channel.DisposeAsync().ConfigureAwait(false);
                }

                throw;
            }
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    internal async Task StartConsumersAsync(CancellationToken cancellationToken)
    {
        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var connection = _connection ?? throw new InvalidOperationException($"RabbitMQ transport '{Name}' is not connected.");

            try
            {
                foreach (var consumer in Consumers)
                {
                    consumer.TrackHealth = HealthTracking;
                    await consumer.StartAsync(connection, cancellationToken).ConfigureAwait(false);
                }
            }
            catch
            {
                // Roll back every consumer even when the token has expired; report the start failure.
                var rollback = StopAllConsumersAsync(cancellationToken);

                try
                {
                    await rollback.ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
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
        finally
        {
            _lifecycle.Release();
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "RabbitMQ transport {Transport} failed to stop consumers after a startup failure.")]
    private static partial void StartupRollbackFailed(ILogger logger, Exception exception, string transport);

    // Stops and drains the consumers but keeps publishing. An expired token still stops them: each consumer aborts
    // in-flight work on it and cancels its native subscription.
    internal async Task StopConsumersAsync(CancellationToken cancellationToken)
    {
        var entered = await EnterStopAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            await StopAllConsumersAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (entered)
            {
                _lifecycle.Release();
            }
        }
    }

    // An expired token still closes the consumers, the publishers and the connection.
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        var entered = await EnterStopAsync(cancellationToken).ConfigureAwait(false);

        lock (_admission)
        {
            _stopVersion++;
            _activeStops++;
        }

        try
        {
            await CloseAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            lock (_admission)
            {
                _activeStops--;
            }

            if (entered)
            {
                _lifecycle.Release();
            }
        }
    }

    private async ValueTask<bool> EnterStopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    // Starts native cancellation on every channel before waiting for any consumer to drain, then waits for every
    // channel to finish cleanup. The task keeps the errors in registration order.
    private Task StopAllConsumersAsync(CancellationToken cancellationToken)
    {
        return Task.WhenAll(Consumers.Select(consumer => consumer.StopAsync(cancellationToken)));
    }

    public async ValueTask DisposeAsync()
    {
        await _lifecycle.WaitAsync().ConfigureAwait(false);

        try
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            try
            {
                await CloseAsync().ConfigureAwait(false);
            }
            finally
            {
                foreach (var consumer in Consumers)
                {
                    consumer.DisposeCancellation();
                }
            }
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    private async ValueTask CloseAsync(CancellationToken cancellationToken = default)
    {
        System.Threading.Channels.Channel<RabbitMqPublisher>? publishers = null;
        var connection = _connection;

        try
        {
            await StopAllConsumersAsync(cancellationToken).ConfigureAwait(false);
            publishers = Interlocked.Exchange(ref _publishers, null);

            if (publishers is not null)
            {
                // Stop admission first. Drain borrowed channels before disposing the connection.
                for (var i = 0; i < _publisherCount; i++)
                {
                    var publisher = await publishers.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                    await publisher.Channel.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
        finally
        {
            publishers ??= Interlocked.Exchange(ref _publishers, null);
            publishers?.Writer.TryComplete();
            _connection = null;

            if (connection is not null)
            {
                await connection.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
