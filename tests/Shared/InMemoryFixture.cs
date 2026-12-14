using Microsoft.Extensions.Logging;
using Relayer.InMemory;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Conformance.Tests;

internal sealed class InMemoryFixture : ITransportConformanceFixture<InMemoryDelivery>, ITransportShutdownConformanceFixture
{
    private readonly InMemoryTransport _transport;
    private readonly ILoggerFactory _loggerFactory;
    private readonly bool _log;
    private int _completed;

    internal Func<Task>? AfterDeadLetterRead
    {
        get; init;
    }

    internal Func<ValueTask>? AfterDisposal
    {
        get; init;
    }

    internal bool StoppedBeforeDisposal
    {
        get; private set;
    }

    internal bool Disposed
    {
        get; private set;
    }

    public ConformanceLogCapture Logs
    {
        get;
    } = new();

    internal InMemoryFixture(MessageTracing? tracing, bool log = false, TransportCapabilities? capabilities = null, int capacity = 256)
    {
        _log = log;
        _loggerFactory = LoggerFactory.Create(builder => builder.SetMinimumLevel(LogLevel.Warning).AddProvider(Logs));
        _transport = new("conformance", new Dictionary<string, InMemoryEndpointOptions>
        {
            [Destination] = new()
            {
                Capacity = capacity,
                Partitions = capabilities is null ? 2 : 1,
                Capabilities = capabilities ?? new()
                {
                    ConsumptionModel = log ? ConsumptionModel.Log : ConsumptionModel.Queue,
                    OrderedByKey = true,
                    DeadLetter = true,
                    MaxDeliveryDelay = TimeSpan.FromMinutes(1),
                    MaxRedeliveryDelay = TimeSpan.FromMinutes(1),
                },
            },
        }, tracing: tracing, loggerFactory: _loggerFactory);
    }

    public ITransport Transport => _transport;

    public string Destination => "conformance";

    public string MessagingSystem => "relayer.inmemory";

    public string SettlementOperation => "complete";

    public HeaderNames HeaderNames
    {
        get;
    } = new();

    public void RegisterConsumer(Func<InMemoryDelivery, CancellationToken, ValueTask<Disposition>> receive)
    {
        _transport.RegisterConsumer(Destination, (delivery, token) => receive(delivery, token), _log ? "conformance" : null, 2);
    }

    public ValueTask SettleAsync(InMemoryDelivery incoming, Disposition disposition, CancellationToken cancellationToken)
    {
        switch (disposition.Kind)
        {
            case DispositionKind.Complete:
                incoming.Complete();
                Interlocked.Increment(ref _completed);
                break;
            case DispositionKind.Redeliver:
                incoming.Redeliver(disposition.Delay);
                break;
            case DispositionKind.DeadLetter:
                incoming.DeadLetter(disposition.DeadLetter);
                break;
            default:
                throw new InvalidOperationException("Unexpected conformance disposition.");
        }

        return default;
    }

    public async ValueTask<ConformanceDeadLetter> ReadDeadLetterAsync(CancellationToken cancellationToken)
    {
        var dead = await _transport.DeadLetters(Destination).ReadAsync(cancellationToken);

        if (AfterDeadLetterRead is { } afterRead)
        {
            await afterRead();
        }

        return new(dead.Body, dead.Headers.ToArray().ToDictionary(header => header.Key, header => header.Value.ToString()),
            dead.Error.Reason, dead.Error.Description);
    }

    public Task DisconnectAsync(CancellationToken cancellationToken)
    {
        return _transport.StopAsync(cancellationToken);
    }

    public Task ReconnectAsync(CancellationToken cancellationToken)
    {
        return _transport.StartAsync(cancellationToken);
    }

    public ValueTask VerifySettlementAsync(CancellationToken cancellationToken)
    {
        return VerifyCompletionsAsync(2, cancellationToken);
    }

    public ValueTask VerifyShutdownAsync(CancellationToken cancellationToken)
    {
        return VerifyCompletionsAsync(1, cancellationToken);
    }

    private ValueTask VerifyCompletionsAsync(int expected, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        // Completion is the production native-loop task; it includes handler execution and settlement.
        var completed = Volatile.Read(ref _completed);

        if (!_transport.Completion.IsCompletedSuccessfully || completed != expected)
        {
            throw new InvalidOperationException($"Expected {expected} in-memory completions after drain, observed {completed}.");
        }

        return ValueTask.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        StoppedBeforeDisposal = _transport.Completion.IsCompletedSuccessfully;

        try
        {
            await _transport.DisposeAsync();
            Disposed = true;
        }
        finally
        {
            _loggerFactory.Dispose();
        }

        if (AfterDisposal is { } afterDisposal)
        {
            await afterDisposal();
        }
    }
}
