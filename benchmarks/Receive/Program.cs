using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;
using RabbitMQ.Client;
using Receive;
using Relayer;

var receiver = args.Single();
var uri = new Uri(Environment.GetEnvironmentVariable("RELAYER_RABBITMQ_URI")!);
var queue = "receive-" + Guid.NewGuid().ToString("N");
var factory = new ConnectionFactory { Uri = uri };
await using var connection = await factory.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync(new(true, true));
await channel.QueueDeclareAsync(queue, true, false, false);

try
{
    for (var i = 1; i <= Sample.Total; i++)
    {
        var id = Guid.NewGuid().ToString();
        var properties = new BasicProperties
        {
            Persistent = true,
            MessageId = id,
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>
            {
                ["cloudEvents:id"] = id,
                ["cloudEvents:type"] = "benchmarks.rabbit-receive;v=1",
                [Rebus.Messages.Headers.Type] = typeof(Payload).AssemblyQualifiedName,
                [Rebus.Messages.Headers.ContentType] = "application/json;charset=utf-8"
            }
        };
        var body = JsonSerializer.SerializeToUtf8Bytes(new Payload(i), PayloadJson.Default.Payload);
        await channel.BasicPublishAsync("", queue, true, properties, body);
    }

    var sample = new Sample();
    await new Consumers(uri, queue, sample).RunAsync(receiver).WaitAsync(TimeSpan.FromMinutes(1));
    var state = await channel.QueueDeclarePassiveAsync(queue);

    if (state.ConsumerCount != 0 || state.MessageCount != 0)
    {
        throw new InvalidOperationException("The consumer did not settle the full backlog.");
    }

    sample.Report(receiver);
}
finally
{
    await channel.QueueDeleteAsync(queue, false, false);
}

namespace Receive
{
    [Message("benchmarks.rabbit-receive")]
    public sealed record Payload(int Value);

    [JsonSerializable(typeof(Payload))]
    internal partial class PayloadJson : JsonSerializerContext;

    public sealed class Sample
    {
        private const int Warmup = 101;
        private const int Count = 1000;
        internal const int Total = Warmup + Count;
        private readonly TaskCompletionSource _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly long[] _intervals = new long[Count];
        private readonly Process _process = Process.GetCurrentProcess();
        private readonly long _cold = Stopwatch.GetTimestamp();
        private long _previous;
        private long _start;
        private long _allocated;
        private TimeSpan _cpu;
        private double _firstHandlerMs;
        private long _workingSet;
        private int _delivered;

        internal Task Done => _done.Task;

        internal void Record(Payload message)
        {
            var now = Stopwatch.GetTimestamp();
            var index = ++_delivered;

            // One FIFO consumer, no retries. Even a duplicate replacing a missing ID fails.
            if (index > Total || message.Value != index)
            {
                _done.TrySetException(new InvalidOperationException($"Expected ID {index}, received {message.Value}."));
                return;
            }

            if (index == 1)
            {
                _firstHandlerMs = Stopwatch.GetElapsedTime(_cold, now).TotalMilliseconds;
            }

            if (index == Warmup)
            {
                _cpu = _process.TotalProcessorTime;
                _allocated = GC.GetTotalAllocatedBytes(true);
                _previous = _start = Stopwatch.GetTimestamp();
            }
            else if (index > Warmup)
            {
                _intervals[index - Warmup - 1] = now - _previous;
                _previous = now;
            }

            if (index == Total)
            {
                _allocated = GC.GetTotalAllocatedBytes(true) - _allocated;
                _process.Refresh();
                _cpu = _process.TotalProcessorTime - _cpu;
                _workingSet = _process.WorkingSet64;
                _done.TrySetResult();
            }
        }

        internal void Report(string receiver)
        {
            if (_delivered != Total || !Done.IsCompletedSuccessfully)
            {
                throw new InvalidOperationException("Invalid delivery count.");
            }

            Array.Sort(_intervals);

            double Percentile(int p)
            {
                return _intervals[Count * p / 100 - 1] * 1e6 / Stopwatch.Frequency;
            }

            Console.WriteLine(JsonSerializer.Serialize(new
            {
                receiver,
                delivered = _delivered,
                duplicates = 0, // Strict sequence validation rejects every duplicate before reporting.
                messagesPerSecond = Count / Stopwatch.GetElapsedTime(_start, _previous).TotalSeconds,
                p50Us = Percentile(50),
                p95Us = Percentile(95),
                p99Us = Percentile(99),
                allocatedBytesPerReceive = (double)_allocated / Count,
                cpuSecondsPerMillion = _cpu.TotalSeconds * 1e6 / Count,
                workingSetBytes = _workingSet,
                firstHandlerMs = _firstHandlerMs
            }));
        }
    }
}
