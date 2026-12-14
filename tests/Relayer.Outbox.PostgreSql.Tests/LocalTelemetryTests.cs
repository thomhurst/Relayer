using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Relayer.Testing;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql.Tests;

[ClassDataSource<PostgreSqlLocalSessionFixture>(Shared = SharedType.PerTestSession)]
public class LocalTelemetryTests(PostgreSqlLocalSessionFixture server)
{
    private const ActivitySamplingResult Recorded = ActivitySamplingResult.AllDataAndRecorded;

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Local_operations_and_SQL_have_separate_owners(bool nativeMetrics, bool relayerMetrics)
    {
        foreach (var nativeTracing in new[] { false, true })
        {
            foreach (var sampling in new ActivitySamplingResult?[] { null, ActivitySamplingResult.None, Recorded })
            {
                await Check(nativeTracing, sampling);
                await CheckRejectedBatch(nativeTracing, nativeMetrics, sampling, relayerMetrics);
            }
        }

        async Task Check(bool nativeTracing, ActivitySamplingResult? sampling)
        {
            await using var database = server.CreateDatabase();
            using var capture = new Capture(nativeTracing, nativeMetrics);
            var suite = new TransportConformanceSuite<PostgreSqlLocalDelivery, PostgreSqlLocalMessageBinding>((tracing, _) =>
            {
                RespectSampling(tracing, sampling);
                return LocalTransportConformanceTests.CreateFixture(tracing, database, capture.CreateSource);
            });

            var result = await suite.RunTelemetryAsync(TransportConformanceCase.TracePropagation, sampling, relayerMetrics);
            await Assert.That(result.Result.Skipped).IsFalse();
            await Assert.That(result.Spans.Count).IsEqualTo(sampling == Recorded ? 3 : 0);

            foreach (var span in result.Spans)
            {
                await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Unset);
                await Assert.That(span.GetTagItem("messaging.destination.name")).IsEqualTo("work");
                await Assert.That(span.OperationName).IsEqualTo($"{span.GetTagItem("messaging.operation.name")} work");
            }

            var points = result.Measurements;
            await Assert.That(points.Count).IsEqualTo(relayerMetrics ? 4 : 0);

            if (relayerMetrics)
            {
                await CheckMessages(points, 1, 1);
                var pending = points.Single(p => p.Instrument.Name == "relayer.outbox.pending");
                await Assert.That(pending.Instrument is UpDownCounter<long>).IsTrue();
                await Assert.That(pending.Instrument.Unit).IsEqualTo("{message}");
                await Assert.That(pending.Value).IsEqualTo(1);
            }

            await capture.CheckSql(nativeTracing, nativeMetrics, result.Spans);
        }
    }

    private static void RespectSampling(MessageTracing tracing, ActivitySamplingResult? sampling)
    {
        // TUnit's HTML reporter can override a drop decision. Detach only this fixture's source.
        if (sampling != Recorded && tracing.Source.CreateActivity("probe", ActivityKind.Internal) is { } probe)
        {
            probe.Dispose();
            tracing.Source.Dispose();
        }
    }

    private async Task CheckRejectedBatch(bool nativeTracing, bool nativeMetrics, ActivitySamplingResult? sampling, bool relayerMetrics)
    {
        await using var database = server.CreateDatabase();
        await database.StartAsync();
        using var capture = new Capture(nativeTracing, nativeMetrics);
        await using var source = capture.CreateSource(database.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);

        await using (var command = source.CreateCommand("CREATE TABLE local_business (value integer PRIMARY KEY)"))
        {
            await command.ExecuteNonQueryAsync();
        }

        await using var provider = LocalTransportTests.Provider(source, failureAction: FailureAction.Retry, consumerOptions: options =>
        {
            options.MaxAttempts = 2;
            options.RedeliveryDelays = [TimeSpan.FromMinutes(1)];
        });

        foreach (var starter in provider.GetServices<IHostedService>())
        {
            if (starter is not PostgreSqlDirectDispatcher)
            {
                await starter.StartAsync(default);
            }
        }

        var tracing = provider.GetRequiredService<MessageTracing>();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = candidate => ReferenceEquals(candidate, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => sampling.GetValueOrDefault(),
            ActivityStopped = spans.Enqueue,
        };

        if (sampling.HasValue)
        {
            ActivitySource.AddActivityListener(listener);
        }

        RespectSampling(tracing, sampling);
        var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
        var points = new ConcurrentQueue<ConformanceMeasurement>();
        using var meters = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, instrumentation))
                {
                    owner.EnableMeasurementEvents(instrument);
                }
            }
        };
        meters.SetMeasurementEventCallback<long>((i, v, tags, _) => points.Enqueue(new(i, v, new Dictionary<string, object?>(tags.ToArray()))));
        meters.SetMeasurementEventCallback<double>((i, v, tags, _) => points.Enqueue(new(i, v, new Dictionary<string, object?>(tags.ToArray()))));

        if (relayerMetrics)
        {
            meters.Start();
        }

        using var parent = new Activity("application").SetIdFormat(ActivityIdFormat.W3C).Start();
        parent.TraceStateString = "local=original";

        // MaxBatchSize is one. Submitting the same UUID twice rejects the second insertion.
        var transport = provider.GetServices<ITransport>().Single();
        KeyValuePair<string, WireString>[] headers = [new("ce_id", new(Guid.CreateVersion7().ToString())), new("ce_type", new("local.work;v=1"))];
        OutgoingMessage[] batch = [new("work", "{\"Value\":-1}"u8.ToArray(), headers)];
        await transport.SendBatchAsync(batch, default);
        var rejection = await Assert.That(async () => await transport.SendBatchAsync(batch, default)).Throws<PostgresException>();
        await Assert.That(rejection!.SqlState).IsEqualTo(PostgresErrorCodes.UniqueViolation);
        await LocalTransportTests.Attempt(null, source, transport, provider);
        await Assert.That(await LocalTransportTests.Count(source, "relayer_outbox WHERE attempts = 1")).IsEqualTo(1L);
        await LocalTransportTests.Attempt(null, source, transport, provider);
        await Assert.That(await LocalTransportTests.Count(source, "relayer_outbox_dead")).IsEqualTo(1L);
        await Assert.That(await LocalTransportTests.Count(source, "relayer_outbox")).IsEqualTo(0L);

        await using var dead = source.CreateCommand("SELECT headers FROM relayer_outbox_dead");
        KeyValuePair<string, WireString>[] entries = [];
        var stored = OutboxHeaderCodec.Read((byte[])(await dead.ExecuteScalarAsync())!, ref entries).ToArray();
        var traceParent = stored.Single(h => h.Key == "traceparent").Value.ToString();
        await Assert.That(stored.Single(h => h.Key == "tracestate").Value.ToString()).IsEqualTo(parent.TraceStateString);

        if (relayerMetrics)
        {
            await CheckMessages(points.ToArray(), 2, 2, failed: true);
        }
        else
        {
            await Assert.That(points).IsEmpty();
        }

        await capture.CheckSql(nativeTracing, nativeMetrics, spans.ToArray(), rejected: true);

        if (sampling != Recorded)
        {
            await Assert.That(spans).IsEmpty();
            await Assert.That(traceParent).IsEqualTo(parent.Id);
            return;
        }

        var sends = spans.Where(s => s.OperationName == "send work").ToArray();
        await Assert.That(sends.Length).IsEqualTo(2);
        await Assert.That(sends[0].Status).IsEqualTo(ActivityStatusCode.Unset);
        await Assert.That(sends[1].Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(sends[1].GetTagItem("error.type")).IsEqualTo("_OTHER");
        await Assert.That(sends[0].GetTagItem("messaging.batch.message_count")).IsEqualTo(1);
        var creations = spans.Where(s => s.OperationName == "create work").ToArray();
        await Assert.That(creations.Length).IsEqualTo(2);
        await Assert.That(spans.Count).IsEqualTo(6);

        for (var i = 0; i < sends.Length; i++)
        {
            await Assert.That(creations[i].ParentSpanId).IsEqualTo(parent.SpanId);
            await Assert.That(sends[i].Links.Single().Context).IsEqualTo(creations[i].Context);
        }

        var processes = spans.Where(s => s.OperationName == "process work").ToArray();
        await Assert.That(processes.Length).IsEqualTo(2);

        foreach (var process in processes)
        {
            await Assert.That(process.Status).IsEqualTo(ActivityStatusCode.Error);
            await Assert.That(process.Links.Single().Context.TraceId).IsEqualTo(creations[0].TraceId);
            await Assert.That(process.Links.Single().Context.SpanId).IsEqualTo(creations[0].SpanId);
        }

        await Assert.That(traceParent).IsEqualTo(creations[0].Id);
    }

    private static async Task CheckMessages(IReadOnlyList<ConformanceMeasurement> points, int sent, int processed, bool failed = false)
    {
        await Check("messaging.client.sent.messages", sent, "send");
        await Check("messaging.client.consumed.messages", processed, "process");
        await Check("messaging.process.duration", processed, "process");
        await Assert.That(points.Any(p => p.Instrument.Name == "messaging.client.operation.duration")).IsFalse();

        async Task Check(string name, int count, string operation)
        {
            var matches = points.Where(p => p.Instrument.Name == name).ToArray();
            await Assert.That(matches.Length).IsEqualTo(count);

            foreach (var point in matches)
            {
                await Assert.That(point.Tags["messaging.system"]).IsEqualTo("postgresql");
                await Assert.That(point.Tags["messaging.destination.name"]).IsEqualTo("work");
                await Assert.That(point.Tags["messaging.operation.name"]).IsEqualTo(operation);

                if (name == "messaging.process.duration")
                {
                    await Assert.That(point.Tags.ContainsKey("error.type")).IsEqualTo(failed);
                    await Assert.That(point.Instrument is Histogram<double>).IsTrue();
                    await Assert.That(point.Instrument.Unit).IsEqualTo("s");
                    await Assert.That(point.Value).IsGreaterThanOrEqualTo(0);
                }
                else
                {
                    await Assert.That(point.Instrument is Counter<long>).IsTrue();
                    await Assert.That(point.Instrument.Unit).IsEqualTo("{message}");
                    await Assert.That(point.Value).IsEqualTo(1);
                }
            }
        }
    }

    private sealed class Capture : IDisposable
    {
        private readonly ActivityListener _activities = new();
        private readonly MeterListener _meters = new();
        private readonly ConcurrentQueue<Activity> _commands = new();
        private readonly ConcurrentQueue<ConformanceMeasurement> _sql = new();

        private string Pool
        {
            get;
        } = TestContext.Current!.Isolation.GetIsolatedName("pool");

        internal NpgsqlDataSource CreateSource(string connectionString)
        {
            var settings = new NpgsqlConnectionStringBuilder(connectionString) { Pooling = true };
            return new NpgsqlDataSourceBuilder(settings.ConnectionString) { Name = Pool }.Build();
        }

        internal Capture(bool traces, bool metrics)
        {
            if (traces)
            {
                _activities.ShouldListenTo = source => source.Name == "Npgsql";
                _activities.Sample = (ref ActivityCreationOptions<ActivityContext> _) => Recorded;
                _activities.ActivityStopped = span =>
                {
                    if (Equals(span.GetTagItem("db.npgsql.data_source"), Pool) && span.GetTagItem("db.query.text") is string)
                    {
                        _commands.Enqueue(span);
                    }
                };
                ActivitySource.AddActivityListener(_activities);
            }

            if (metrics)
            {
                _meters.InstrumentPublished = (instrument, listener) =>
                {
                    if (instrument.Meter.Name == "Npgsql" && instrument.Name is "db.client.operation.duration"
                        or "db.client.operation.failed" or "db.client.operation.npgsql.executing" or "db.client.connection.npgsql.create_time")
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                };
                _meters.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Record(instrument, value, tags));
                _meters.SetMeasurementEventCallback<int>((instrument, value, tags, _) => Record(instrument, value, tags));
                _meters.Start();
            }
        }

        private void Record(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            foreach (var tag in tags)
            {
                if (tag.Key == "db.client.connection.pool.name" && Equals(tag.Value, Pool))
                {
                    _sql.Enqueue(new(instrument, value, new Dictionary<string, object?>(tags.ToArray())));
                    return;
                }
            }
        }

        internal async Task CheckSql(bool traces, bool metrics, IReadOnlyList<Activity> spans, bool rejected = false)
        {
            var commands = _commands.ToArray();
            await Assert.That(commands.Length > 0).IsEqualTo(traces);

            if (traces)
            {
                var inserts = commands.Where(c => c.GetTagItem("db.query.text") is string sql &&
                    sql.StartsWith("INSERT INTO \"public\".\"relayer_outbox\"", StringComparison.Ordinal)).ToArray();
                await Assert.That(inserts.Length).IsEqualTo(rejected ? 2 : 1);
            }

            foreach (var command in commands)
            {
                await Assert.That(command.OperationName).IsEqualTo("postgresql");
                await Assert.That(command.Kind).IsEqualTo(ActivityKind.Client);
                await Assert.That(command.GetTagItem("db.system.name")).IsEqualTo("postgresql");
            }

            var failures = commands.Where(c => c.Status == ActivityStatusCode.Error).ToArray();
            await Assert.That(failures.Length).IsEqualTo(traces && rejected ? 1 : 0);

            if (traces && rejected)
            {
                if (spans.Count > 0)
                {
                    var failed = spans.Single(s => s.OperationName == "send work" && s.Status == ActivityStatusCode.Error);
                    await Assert.That(failures.Single().ParentSpanId).IsEqualTo(failed.SpanId);
                }

                await Assert.That(failures.Single().GetTagItem("error.type")).IsEqualTo(PostgresErrorCodes.UniqueViolation);
            }

            if (traces && spans.Count > 0 && !rejected)
            {
                foreach (var name in new[] { "send work", "complete work" })
                {
                    var owner = spans.Single(span => span.OperationName == name);
                    await Assert.That(commands.Any(c => c.TraceId == owner.TraceId && c.ParentSpanId == owner.SpanId)).IsTrue();
                }
            }

            var points = _sql.ToArray();

            if (!metrics)
            {
                await Assert.That(points).IsEmpty();
                return;
            }

            var durations = points.Where(p => p.Instrument.Name == "db.client.operation.duration").ToArray();
            var connections = points.Where(p => p.Instrument.Name == "db.client.connection.npgsql.create_time").ToArray();
            await Assert.That(connections.Length).IsGreaterThan(0);
            await Assert.That(durations.Length).IsGreaterThan(1);

            foreach (var point in durations.Concat(connections))
            {
                await Assert.That(point.Instrument is Histogram<double>).IsTrue();
                await Assert.That(point.Instrument.Unit).IsEqualTo("s");
                await Assert.That(point.Value).IsGreaterThanOrEqualTo(0);
            }

            foreach (var point in durations)
            {
                await Assert.That(point.Tags["db.system.name"]).IsEqualTo("postgresql");
            }

            var errors = points.Where(p => p.Instrument.Name == "db.client.operation.failed").ToArray();
            await Assert.That(errors.Length).IsEqualTo(rejected ? 1 : 0);

            foreach (var error in errors)
            {
                await Assert.That(error.Instrument is Counter<int>).IsTrue();
                await Assert.That(error.Instrument.Unit).IsEqualTo("{command}");
                await Assert.That(error.Value).IsEqualTo(1);
            }

            var executing = points.Where(p => p.Instrument.Name == "db.client.operation.npgsql.executing").ToArray();
            await Assert.That(executing.Length).IsEqualTo(2 * durations.Length);
            await Assert.That(executing.All(p => p.Instrument is UpDownCounter<int> && p.Instrument.Unit == "{command}")).IsTrue();
            await Assert.That(executing.Count(p => p.Value == 1)).IsEqualTo(durations.Length);
            await Assert.That(executing.Count(p => p.Value == -1)).IsEqualTo(durations.Length);

            if (traces)
            {
                await Assert.That(commands.Length).IsEqualTo(durations.Length);
            }
        }

        public void Dispose()
        {
            _activities.Dispose();
            _meters.Dispose();
        }
    }
}
