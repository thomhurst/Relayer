using System.Diagnostics;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Npgsql;
using OpenTelemetry;
using OpenTelemetry.Logs;
using OpenTelemetry.Trace;
using Relayer;
using Relayer.Aspire;
using Relayer.AzureServiceBus;
using Relayer.HealthChecks;
using Relayer.Kafka;
using Relayer.Outbox.PostgreSql;
using RelayerSample;

var builder = WebApplication.CreateBuilder(args);
var role = builder.Configuration["SampleRole"] ?? "api";
await using var database = role == "billing" ? null : NpgsqlDataSource.Create(
    builder.Configuration.GetConnectionString("outbox") ?? throw new InvalidOperationException("Missing ConnectionStrings:outbox."));

builder.Services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();

    if (role == "api")
    {
        relayer.Kafka("events", kafka =>
        {
            kafka.UseAspireConnection(builder.Configuration, "kafka");
            kafka.TopologyMode = TopologyMode.None; // Local broker allows automatic topic creation.
            kafka.Send<KafkaOrder>("orders");
        });
    }

    relayer.ServiceBus("commands", bus =>
    {
        bus.UseAspireConnection(builder.Configuration, "servicebus");
        bus.Options.Configure(options => options.Queues.Add(new("billing-orders")));

        if (role == "billing")
        {
            bus.Consume("billing-orders", consumer =>
            {
                consumer.Failures(new FailureOptions { RetryDelays = [TimeSpan.FromMilliseconds(200)] });
                consumer.Handler<BillingHandler>();
            });
        }
        else
        {
            bus.Send<BillingOrder>("billing-orders");

            if (role == "api")
            {
                bus.Options.Configure(options => options.Queues.Add(new("orders")));
                bus.Send<ServiceBusOrder>("orders");
            }
        }
    });
});

if (role == "api")
{
    builder.Services.AddOpenTelemetry().WithMetrics(KafkaMetrics.AddPartitionLag);
    builder.Services.AddRelayerKafkaHealthProviders("events");
    builder.Services.AddRelayerPostgreSqlOutbox();
    builder.Services.AddRelayerPostgreSqlOutboxStore("orders", database!);
    builder.Services.AddRelayerOutboxHealthProvider("orders");
}
else if (role == "dispatcher")
{
    builder.Services.AddRelayerPostgreSqlMaintenance("orders", database!, new PostgreSqlMaintenanceOptions
    {
        RecoveryDelay = TimeSpan.Zero,
        SweepInterval = TimeSpan.FromSeconds(1)
    });
}

builder.Services.AddRelayerHealthChecks(new RelayerHealthCheckOptions
{
    OutboxNames = role == "api" ? ["orders"] : []
});
builder.Services.AddRelayerServiceBusHealthProviders("commands");
builder.Services.AddOpenTelemetry().AddRelayerInstrumentation()
    .WithTracing(tracing => tracing.AddAspNetCoreInstrumentation(options =>
        options.Filter = context => !context.Request.Path.StartsWithSegments("/health")));
// Aspire injects OTLP endpoint/authentication. Existing ServiceDefaults can own this instead.
if (!string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]))
{
    builder.Services.AddOpenTelemetry().UseOtlpExporter();
    builder.Logging.AddOpenTelemetry(logging =>
    {
        logging.IncludeFormattedMessage = true;
        logging.IncludeScopes = true;
    });
}

await using var app = builder.Build();
app.MapHealthChecks("/health", new HealthCheckOptions
{
    ResponseWriter = (http, report) => http.Response.WriteAsJsonAsync(
        report.Entries.ToDictionary(entry => entry.Key, entry => entry.Value.Status.ToString()))
});

if (role == "api")
{
    await using var schema = database!.CreateCommand(PostgreSqlOutboxSchema.CreateScript());
    await schema.ExecuteNonQueryAsync();

    app.MapPost("/kafka", async (ISender sender, CancellationToken cancellationToken) =>
    {
        await sender.SendWithoutOutboxAsync(new KafkaOrder(Guid.NewGuid().ToString()), cancellationToken);
        return Results.Accepted();
    });
    app.MapPost("/servicebus", async (ISender sender, CancellationToken cancellationToken) =>
    {
        await sender.SendWithoutOutboxAsync(new ServiceBusOrder(Guid.NewGuid().ToString()), cancellationToken);
        return Results.Accepted();
    });
    app.MapPost("/orders", async (bool? fail, PostgreSqlOutbox outbox, ISender sender, CancellationToken token) =>
    {
        await using var transaction = await outbox.BeginTransactionAsync(database, cancellationToken: token);
        await sender.SendViaOutboxAsync(new BillingOrder(Guid.NewGuid(), fail == true), token);
        await transaction.CommitAsync(token);
        app.Logger.LogInformation("Committed billing request to {Store}", "orders");
        return Results.Accepted(value: new OrderReceipt(Activity.Current?.TraceId.ToString()));
    });

    // Query only on demand. Include in-flight rows and retries in backoff until deletion commits.
    app.MapGet("/outbox", async (CancellationToken token) =>
    {
        await using var command = database.CreateCommand("""
            SELECT count(*), extract(epoch FROM now() - min(created_at))::double precision,
                   count(*) FILTER (WHERE attempts > 0), (SELECT count(*) FROM public.relayer_outbox_dead)
            FROM public.relayer_outbox WHERE status = 'pending'
            """);
        await using var reader = await command.ExecuteReaderAsync(token);
        await reader.ReadAsync(token);
        var pending = reader.GetInt64(0);
        double? oldestSeconds = reader.IsDBNull(1) ? null : reader.GetDouble(1);
        var retrying = reader.GetInt64(2);
        var dead = reader.GetInt64(3);
        app.Logger.LogInformation("Store {Store} has {Pending} pending, oldest {OldestSeconds}s, {Retrying} retrying, {Dead} dead",
            "orders", pending, oldestSeconds, retrying, dead);
        return new OutboxSnapshot("orders", pending, oldestSeconds, retrying, dead);
    });
}

await app.RunAsync();

internal sealed record OrderReceipt(string? TraceId);

internal sealed record OutboxSnapshot(string Store, long Pending, double? OldestSeconds, long Retrying, long Dead);

[Message("sample.kafka-order")]
public sealed record KafkaOrder(string Id);

[Message("sample.servicebus-order")]
public sealed record ServiceBusOrder(string Id);

[Message("sample.billing-order")]
public sealed record BillingOrder(Guid Id, bool Fail);

public sealed class BillingHandler(ILogger<BillingHandler> logger) : IHandler<BillingOrder>
{
    public ValueTask HandleAsync(BillingOrder message, MessageContext context, CancellationToken cancellationToken)
    {
        logger.LogInformation("Processing billing request {MessageId}, attempt {Attempt}", context.MessageId, context.Attempt);

        if (message.Fail)
        {
            throw new InvalidOperationException("Simulated billing failure.");
        }

        return ValueTask.CompletedTask;
    }
}
