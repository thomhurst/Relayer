using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;
using Npgsql;
using OutboxComparison;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

const int Warmup = 100;
const int Count = 1000;
const int Total = 1 + Warmup + Count;
var sender = args.Single();
var queue = "outbox_" + Guid.NewGuid().ToString("N");
var factory = new ConnectionFactory
{
    Uri = new Uri(Environment.GetEnvironmentVariable("RELAYER_RABBITMQ_URI")!),
    AutomaticRecoveryEnabled = false
};
var database = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("RELAYER_POSTGRES"));
await using var admin = new NpgsqlConnection(database.ConnectionString);
await admin.OpenAsync();
await using var connection = await factory.CreateConnectionAsync();
await using var reader = await connection.CreateChannelAsync();
await using var create = new NpgsqlCommand($"CREATE DATABASE {queue}", admin);
await create.ExecuteNonQueryAsync();

try
{
    database.Database = queue;
    await using var source = NpgsqlDataSource.Create(database.ConnectionString);
    await reader.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false);

    if (sender != "relayer")
    {
        await reader.ExchangeDeclareAsync(queue, sender == "cap" ? "topic" : "fanout", durable: true);
        await reader.QueueBindAsync(queue, queue, queue);
    }

    var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    var deliveries = Channel.CreateUnbounded<(long Time, bool Persistent, byte[] Body)>();
    var consumer = new AsyncEventingBasicConsumer(reader);
    consumer.ReceivedAsync += (_, delivery) =>
    {
        deliveries.Writer.TryWrite((Stopwatch.GetTimestamp(), delivery.BasicProperties.Persistent, delivery.Body.ToArray()));
        return Task.CompletedTask;
    };
    consumer.UnregisteredAsync += (_, _) =>
    {
        stopped.TrySetResult();
        return Task.CompletedTask;
    };
    var tag = await reader.BasicConsumeAsync(queue, autoAck: true, consumer);
    var orders = Enumerable.Range(1, Total).Select(id => new Order(id)).ToArray();
    var expected = orders.Select(order => JsonSerializer.SerializeToUtf8Bytes(order)).ToArray();
    var cold = Stopwatch.GetTimestamp();
    var writers = new Writers(sender, database.ConnectionString, source, factory, queue);
    using var host = await writers.StartAsync();

    async Task<(long Commit, long Delivery)> SendAsync(int index)
    {
        var committed = await writers.WriteAsync(host.Services, orders[index]);
        var arrival = await deliveries.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));

        if (!arrival.Persistent || !arrival.Body.AsSpan().SequenceEqual(expected[index]))
        {
            throw new InvalidDataException($"Expected persistent order {index + 1}, got {System.Text.Encoding.UTF8.GetString(arrival.Body)}.");
        }

        return (committed, arrival.Time);
    }

    var first = await SendAsync(0);

    // Disposing an uncommitted transaction must leave neither an order nor a delivery.
    await writers.WriteAsync(host.Services, new Order(0), commit: false);

    for (var i = 1; i <= Warmup; i++)
    {
        await SendAsync(i);
    }

    using var process = Process.GetCurrentProcess();
    var commits = new long[Count];
    var deliveriesSeen = new long[Count];
    var cpu = process.TotalProcessorTime;
    var allocated = GC.GetTotalAllocatedBytes(true);
    var start = Stopwatch.GetTimestamp();

    for (var i = 0; i < Count; i++)
    {
        var before = Stopwatch.GetTimestamp();
        var result = await SendAsync(i + Warmup + 1);
        commits[i] = result.Commit - before;
        deliveriesSeen[i] = result.Delivery - before;
    }

    var elapsed = Stopwatch.GetElapsedTime(start);
    allocated = GC.GetTotalAllocatedBytes(true) - allocated;
    process.Refresh();
    cpu = process.TotalProcessorTime - cpu;
    var workingSetBytes = process.WorkingSet64;
    await host.StopAsync();
    await reader.BasicCancelAsync(tag);
    await stopped.Task.WaitAsync(TimeSpan.FromSeconds(5));

    if (deliveries.Reader.TryRead(out _) || await reader.MessageCountAsync(queue) != 0)
    {
        throw new InvalidDataException("Extra messages after shutdown.");
    }

    await using var check = source.CreateCommand($"SELECT count(*) = {Total} AND min(id) = 1 AND max(id) = {Total} FROM orders");

    if (await check.ExecuteScalarAsync() is not true)
    {
        throw new InvalidDataException("Unexpected committed orders.");
    }

    Array.Sort(commits);
    Array.Sort(deliveriesSeen);

    static double Percentile(long[] ticks, int rank)
    {
        return ticks[Count * rank / 100 - 1] * 1e6 / Stopwatch.Frequency;
    }

    Console.WriteLine(JsonSerializer.Serialize(new
    {
        sender,
        count = Count,
        warmup = Warmup,
        delivered = Total,
        duplicates = 0,
        firstCommitMs = Stopwatch.GetElapsedTime(cold, first.Commit).TotalMilliseconds,
        firstDeliveryMs = Stopwatch.GetElapsedTime(cold, first.Delivery).TotalMilliseconds,
        messagesPerSecond = Count / elapsed.TotalSeconds,
        commitP50Us = Percentile(commits, 50),
        commitP95Us = Percentile(commits, 95),
        commitP99Us = Percentile(commits, 99),
        deliveryP50Us = Percentile(deliveriesSeen, 50),
        deliveryP95Us = Percentile(deliveriesSeen, 95),
        deliveryP99Us = Percentile(deliveriesSeen, 99),
        allocatedBytesPerSend = (double)allocated / Count,
        cpuSecondsPerMillion = cpu.TotalSeconds * 1e6 / Count,
        workingSetBytes,
        runtime = Environment.Version.ToString()
    }));
}
finally
{
    await using var drop = new NpgsqlCommand($"DROP DATABASE {queue} WITH (FORCE)", admin);
    await drop.ExecuteNonQueryAsync();
    await reader.QueueDeleteAsync(queue, ifUnused: false, ifEmpty: false);

    if (sender != "relayer")
    {
        await reader.ExchangeDeleteAsync(queue);
    }
}
