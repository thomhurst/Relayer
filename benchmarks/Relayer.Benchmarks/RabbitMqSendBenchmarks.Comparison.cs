using System.Diagnostics;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;

namespace Relayer.Benchmarks;

public partial class RabbitMqSendBenchmarks
{
    // One fresh process per sample. Keep the verifier idle during measurement.
    public async Task CompareAsync(string sender,
        Func<Uri, string, DirectJsonOrder, Task<Func<ValueTask>>>? createSender = null)
    {
        const int Warmup = 100;
        const int Count = 1000;
        var factory = new ConnectionFactory
        {
            Uri = new Uri(Environment.GetEnvironmentVariable("RELAYER_RABBITMQ_URI")
                ?? throw new InvalidOperationException("Set RELAYER_RABBITMQ_URI to a disposable broker.")),
            AutomaticRecoveryEnabled = false
        };
        await using var verifier = await factory.CreateConnectionAsync();
        await using var reader = await verifier.CreateChannelAsync();
        _queue = "comparison-" + Guid.NewGuid().ToString("N");
        await reader.QueueDeclareAsync(_queue, durable: true, exclusive: false, autoDelete: false);

        try
        {
            var start = Stopwatch.GetTimestamp();
            ConfigureJson(factory);
            Func<ValueTask> send;

            if (createSender is not null)
            {
                send = await createSender(factory.Uri, _queue, _json.Order);
            }
            else if (sender == "native")
            {
                _connection = await factory.CreateConnectionAsync();
                _channel = await _connection.CreateChannelAsync(new(true, true));
                send = RawJsonSingle;
            }
            else
            {
                await _json.StartAsync();
                send = RelayerJsonSingle;
            }

            await send();
            var firstConfirmMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;

            for (var i = 0; i < Warmup; i++)
            {
                await send();
            }

            using var process = Process.GetCurrentProcess();
            var ticks = new long[Count];
            var cpu = process.TotalProcessorTime;
            var allocated = GC.GetTotalAllocatedBytes(true);
            start = Stopwatch.GetTimestamp();

            for (var i = 0; i < Count; i++)
            {
                var before = Stopwatch.GetTimestamp();
                await send();
                ticks[i] = Stopwatch.GetTimestamp() - before;
            }

            var elapsed = Stopwatch.GetElapsedTime(start);
            allocated = GC.GetTotalAllocatedBytes(true) - allocated;
            process.Refresh();
            cpu = process.TotalProcessorTime - cpu;
            var workingSetBytes = process.WorkingSet64;
            var delivered = await VerifyAsync(reader, 1 + Warmup + Count, createSender is null);
            Array.Sort(ticks);

            double LatencyUs(int percentile)
            {
                return ticks[Count * percentile / 100 - 1] * 1e6 / Stopwatch.Frequency;
            }

            Console.WriteLine(JsonSerializer.Serialize(new
            {
                sender,
                count = Count,
                warmup = Warmup,
                delivered,
                duplicates = 0,
                firstConfirmMs,
                messagesPerSecond = Count / elapsed.TotalSeconds,
                p50Us = LatencyUs(50),
                p95Us = LatencyUs(95),
                p99Us = LatencyUs(99),
                allocatedBytesPerSend = (double)allocated / Count,
                cpuSecondsPerMillion = cpu.TotalSeconds * 1e6 / Count,
                workingSetBytes,
                runtime = Environment.Version.ToString()
            }));
        }
        finally
        {
            await Cleanup();
            await reader.QueueDeleteAsync(_queue, ifUnused: false, ifEmpty: false);

            if (sender == "masstransit")
            {
                await reader.ExchangeDeleteAsync(_queue, ifUnused: true);
            }
        }
    }

    private async Task<int> VerifyAsync(IChannel reader, int expected, bool cloudEvents)
    {
        var ids = new HashSet<string>();
        var body = _json.Serialize();

        while (await reader.BasicGetAsync(_queue, autoAck: true) is { } delivery)
        {
            var properties = delivery.BasicProperties;
            var id = cloudEvents
                ? properties.Headers?["cloudEvents:id"] is byte[] bytes ? Encoding.UTF8.GetString(bytes) : null
                : properties.MessageId;

            if (!properties.Persistent || properties.ContentType != _json.ContentType ||
                !delivery.Body.Span.SequenceEqual(body.Span) ||
                string.IsNullOrEmpty(id) || !ids.Add(id))
            {
                throw new InvalidDataException($"Invalid or duplicate delivery after {ids.Count} distinct messages.");
            }
        }

        if (ids.Count != expected)
        {
            throw new InvalidDataException($"Expected {expected} deliveries, got {ids.Count}.");
        }

        return ids.Count;
    }
}
