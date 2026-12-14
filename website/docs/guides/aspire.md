---
title: Aspire integration
description: "Connect Relayer transports to Aspire resources and show health, traces and metrics in the dashboard."
---

`Relayer.Kafka` and `Relayer.AzureServiceBus` provide typed `UseAspireConnection`
extensions that read connections supplied by Aspire's native `WithReference`.
For broker diagnostics alongside the sample, follow [signal ownership](telemetry.md#signal-ownership). Keep the existing providers and add only the native signals you need, such as [Kafka partition lag](telemetry.md#kafka-consumer-lag). The sample API configures this lag-only view. It only produces Kafka records, so lag appears only if you run a Kafka consumer in that process. Check ServiceDefaults for wildcard subscriptions before comparing send counts.

The optional `Relayer.Aspire` package subscribes OpenTelemetry to Relayer's existing
ActivitySource and Meter and references no transport packages. Applications reference
only the transports they use. These integrations do not create another broker client
or change delivery, settlement or outbox transactions.

## AppHost resources

Use the `Aspire.Hosting.Dotnet`, `Aspire.Hosting.Kafka`, and `Aspire.Hosting.Azure.ServiceBus`
integrations in your AppHost. Resource names identify connections; transport names
remain independent. This example uses the local Service Bus emulator:

```csharp
var kafka = builder.AddKafka("kafka");
var serviceBus = builder.AddAzureServiceBus("servicebus").RunAsEmulator();
serviceBus.AddServiceBusQueue("orders");

builder.AddDotnetProject("api", "../RelayerSample.Api/RelayerSample.Api.csproj")
    .WithReference(kafka)
    .WithReference(serviceBus)
    .WaitFor(kafka)
    .WaitFor(serviceBus)
    .WithHttpEndpoint(env: "ASPNETCORE_HTTP_PORTS")
    .WithHttpHealthCheck("/health");
```

For existing brokers, use `builder.AddConnectionString("kafka")` or
`builder.AddConnectionString("servicebus")` with `WithReference`. Set nonempty
connection strings in your AppHost's configuration or secrets. Aspire owns endpoint
resolution and injects `ConnectionStrings__<name>` into the consuming service.
Never commit production credentials.

## Application registration

Keep the existing transport APIs, handlers and native options:

```csharp
using Relayer;
using Relayer.AzureServiceBus;
using Relayer.Kafka;

builder.Services.AddRelayer(relayer =>
{
    relayer.AddMessageTypesFromThisAssembly();
    relayer.Kafka("events", kafka =>
    {
        kafka.UseAspireConnection(builder.Configuration, "kafka");
        kafka.TopologyMode = TopologyMode.None; // Skip validation for this local broker with automatic topic creation.
        kafka.Send<OrderPlaced>("orders");
        // kafka.Options.Configure(o => o.ConfigureProducer = native => ...);
    });
    relayer.ServiceBus("commands", bus =>
    {
        bus.UseAspireConnection(builder.Configuration, "servicebus");
        bus.Options.Configure(o => o.Queues.Add(new("orders")));
        bus.Send<CreateInvoice>("orders");
        // bus.Options.Configure(o => o.ClientOptions = new ServiceBusClientOptions { ... });
    });
});
```

Call `UseAspireConnection` once per transport, before further `Options` configuration.
Connections are captured at registration; restart the application to change them.
Missing or blank values fail during registration and identify the configuration key.
Kafka accepts comma-separated bootstrap endpoints, including bracketed IPv6 hosts;
empty entries fail early. This supplies addresses only: configure native Dekaf
producer, consumer and admin security independently, as described in the
[Kafka guide](../transports/kafka.md). No connection string value is included in errors.

Service Bus passes its connection string unchanged and preserves native
`ServiceBusClientOptions`. It creates a Relayer-owned client through the existing
transport. For Entra authentication or an Aspire-registered caller-owned
`ServiceBusClient`, use the existing `Client` option directly instead of
`UseAspireConnection`; configuring both still fails native transport validation.
See [Service Bus](../transports/service-bus.md) for topology and client ownership.

## Dashboard health and telemetry

Reference `Relayer.Kafka.HealthChecks` and `Relayer.AzureServiceBus.HealthChecks`
from the application and register the existing adapters explicitly:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Relayer.Aspire;
using Relayer.AzureServiceBus;
using Relayer.HealthChecks;
using Relayer.Kafka;

builder.Services.AddRelayerHealthChecks();
builder.Services.AddRelayerKafkaHealthProviders("events");
builder.Services.AddRelayerServiceBusHealthProviders("commands");
builder.Services.AddOpenTelemetry().AddRelayerInstrumentation();
```

If you use Aspire ServiceDefaults, call `app.MapDefaultEndpoints()` after
`builder.Build()`. Its Development `/health` endpoint runs all registered health
checks, including Relayer's. In apps without an existing `/health` endpoint, call
`app.MapHealthChecks("/health")` after `builder.Build()` when the endpoint is needed.

The AppHost's native `WithHttpHealthCheck("/health")` probes this endpoint and
surfaces readiness in the dashboard. Relayer's transport, consumer and outbox checks
use their existing semantics; configure [health options](health-checks.md) and
native security as usual. The endpoint is for internal orchestration; apply your
normal network/access policy if you expose it publicly.

`AddRelayerInstrumentation` adds only the `Relayer` source and meter to the existing
OpenTelemetry providers. Keep sampling, resource attributes, log configuration and
OTLP exporters in your ServiceDefaults or application. Do not register a second
exporter if ServiceDefaults already supplies one. Aspire injects OTLP endpoint and
authentication configuration when it starts the project. The sample calls
`UseOtlpExporter` when `OTEL_EXPORTER_OTLP_ENDPOINT` is configured, and enables
`IncludeScopes` on OpenTelemetry logging so that logging scopes, including Relayer's
[failure-log scope](telemetry.md), reach the dashboard as structured attributes. Send requests
then inspect **Traces**, **Metrics** and **Structured logs** in the dashboard; the
existing [telemetry conventions](telemetry.md) apply unchanged.

## Outbox connections

An outbox database is an ordinary Aspire database resource. For PostgreSQL, add
`Aspire.Hosting.PostgreSQL`, declare `builder.AddPostgres("postgres").AddDatabase("outbox")`,
then use `.WithReference(outbox).WaitFor(outbox)` on the application. Read its native
connection string when constructing the data source:

```csharp
using Microsoft.Extensions.Configuration;
using Npgsql;
using Relayer.HealthChecks;
using Relayer.Outbox.PostgreSql;

await using var dataSource = NpgsqlDataSource.Create(
    builder.Configuration.GetConnectionString("outbox")
        ?? throw new InvalidOperationException("Missing ConnectionStrings:outbox."));
builder.Services.AddRelayerPostgreSqlOutboxStore("orders", dataSource);
builder.Services.AddRelayerOutboxHealthProvider("orders");
builder.Services.AddRelayerHealthChecks(new RelayerHealthCheckOptions
{
    OutboxNames = ["orders"]
});
// Keep dataSource alive until the application and its workers have stopped.
```

Configure health checks once with all expected stores. Apply the
[PostgreSQL schema](../reference/postgres-schema.md) using your normal deployment
mechanism. Resource wiring does not create tables, enlist a transaction or start
dispatch workers. Register the existing [ADO.NET/Dapper](../reference/postgres-outbox.md)
or [EF Core](../reference/ef-core-outbox.md) transaction adapter and the appropriate
[dispatch](../reference/ordered-dispatch.md) or [recovery](../reference/postgres-maintenance.md)
services explicitly. SQL Server and MySQL likewise consume their native connection
strings through their [existing adapters](../reference/outbox-stores.md); Aspire
adds no transaction semantics.

## Diagnose a delayed order

The [sample AppHost](https://github.com/thomhurst/Relayer/tree/main/samples/RelayerSample.AppHost)
runs one project in three processes. The API creates the demo schema and commits
billing requests to PostgreSQL. Only **dispatcher** runs
[unordered recovery](../reference/postgres-maintenance.md). **billing** consumes
the Service Bus emulator's `billing-orders` queue. Use reviewed migrations and
restrict diagnostic endpoints in production.

Install the SDK from `global.json`, Aspire CLI 17.0 and Docker. The emulator
requires acceptance of its license. From the repository root in PowerShell, run

```powershell
$hostProject = "samples/RelayerSample.AppHost/RelayerSample.AppHost.csproj"
aspire start --non-interactive --apphost $hostProject
aspire wait dispatcher --non-interactive --apphost $hostProject
aspire wait billing --non-interactive --apphost $hostProject
aspire describe --non-interactive --apphost $hostProject
```

Open the dashboard from the startup output. Copy the **api** HTTP URL into
`$api` without a trailing slash. The original `POST /kafka` and `POST /servicebus`
examples still return 202 after a direct native send. Kafka uses `TopologyMode.None`
for local automatic topic creation. Provision production topics and keep
`TopologyMode.Validate`. Aspire provisions both Service Bus queues.

### Inspect declared routes

In **Resources**, open **Declared routes** on **api** (or request
`GET /routes` on the API). No test message is needed. Find
`sample.billing-order;v=1` and follow the arrows from **api** through
the **orders** outbox and **dispatcher** to **Service Bus (commands)**,
`billing-orders` and **billing / BillingHandler**. The other two sends
target different destinations named `orders`, one on Kafka and one on
Service Bus. Neither has a receiver in this sample.

The diagram combines each running role's registrations on demand. The sample
identifies the outbox hop from its `SendViaOutboxAsync` call. Check ordering
keys, session mode, concurrency, retry delays before jitter, redelivery,
dead-letter handling and middleware below the route. Local pipeline callbacks
are counted without running them again. **Incomplete coverage** means a role
could not report its declarations. Restart it and refresh the view.
Use **Traces** for observed traffic. A declared route does not prove delivery.

Only local AppHost runs enable `ShowDeclaredRoutes` by default. The dispatcher
and billing endpoints return selected route metadata to the API. The view
omits connection details and message bodies, but reveals application structure.
Keep these unauthenticated sample endpoints on a trusted development network.

### Follow one healthy order

```powershell
$api = "http://localhost:PORT" # Replace with the api endpoint.
$order = Invoke-RestMethod -Method Post "$api/orders"
$order.traceId
Invoke-RestMethod "$api/outbox"
```

Here 202 means the outbox transaction committed. In **Traces**, find the returned
trace ID and open `POST /orders` and its `create billing-orders` span. In
**Structured logs**, find the API commit and billing attempt for that trace.
The dispatcher scans every second when idle. Its `send billing-orders` span can
be in another trace. Inspect its links for the creation context. Billing's
`process billing-orders` also links to creation and normally shares its trace.
Open the process logs to see the message ID and attempt. Keep IDs in logs,
never metric dimensions. The sample logs no order bodies.

### Delay dispatch and recover

```powershell
aspire resource dispatcher stop --non-interactive --apphost $hostProject
$delayed = Invoke-RestMethod -Method Post "$api/orders"
$delayed.traceId
Invoke-RestMethod "$api/outbox"
Start-Sleep -Seconds 3
Invoke-RestMethod "$api/outbox"
aspire resource dispatcher start --non-interactive --apphost $hostProject
aspire wait dispatcher --non-interactive --apphost $hostProject
Invoke-RestMethod "$api/outbox"
```

While stopped, expect a creation span without a billing attempt. Each snapshot
also appears in **Structured logs** under **api**, with `Store=orders`. On an
otherwise idle store, expect one pending row and increasing `oldestSeconds`.
After restart, allow a sweep and refresh the snapshot. Expect zero pending,
null age and a billing attempt linked to the delayed order. Check both sides.
Deletion means broker acceptance, and billing can still be stopped or failing.

### Locate the failure

| Question | Where to look |
| --- | --- |
| Is the receiver alive? | In **Resources**, check **billing** and open its HTTP endpoint at `/health`. `relayer.consumer` covers its single receiver. Idle is healthy. A stopped processor or an active callback stalled for five minutes is unhealthy. A stopped process has no fresh probe. Check `relayer.transport` separately. |
| Is it keeping up? | In **Metrics**, select **billing** and `messaging.destination.name=billing-orders`. Use the rate of `messaging.client.consumed.messages` for deliveries and `messaging.process.duration` for elapsed seconds including retries and settlement. |
| Is handling failing? | Send `Invoke-RestMethod -Method Post "$api/orders?fail=true"`. Expect two logged attempts, one `relayer.retries` increment, a failed process duration with `error.type=_OTHER` and `relayer.dead_lettered` after native dead-letter settlement. Send a normal order to confirm processing continues. |
| Is dispatch failing? | For **dispatcher**, check send spans and `messaging.client.operation.duration` with `messaging.operation.name=send` and an error type. In the **orders** snapshot, `retrying` counts pending rows with recorded failures, including backoff. `dead` counts retained outbox dead rows. Neither counts handler failures in the broker queue. |

A successful snapshot counts all pending rows including claims. The API's
`relayer.outbox` health check counts only eligible rows against thresholds.
A failed query, absent series or stale log leaves the current value unknown.
Allow an OTLP export interval for metrics. [Outbox metrics](telemetry.md#outbox-tracing-and-metrics)
aggregate stores. `relayer.outbox.pending` measures changes per process and can
be negative on the dispatcher. `relayer.outbox.dispatch_lag` samples age only
when dispatch is attempted, so it stays silent while stopped.

Stop the sample with `aspire stop --non-interactive --apphost $hostProject`.

### Inspect and redrive billing dead letters

The billing link and management endpoints are disabled by default. For a
local demo on a trusted machine, stop the sample, set a fresh Aspire secret
parameter in PowerShell, then repeat the startup commands above.

```powershell
$env:Parameters__billingToken = [Guid]::NewGuid().ToString("N")
```

Keep the sample on loopback. It uses HTTP and a shared bearer token.
Anyone with the token can inspect and redrive billing messages and disable
the simulated fault. Never put it in a URL or commit it.

1. Send `Invoke-RestMethod -Method Post "$api/orders?fail=true"` and find both
   failed billing attempts in the logs.
2. In **Resources**, open **billing** and choose **Billing dead letters**.
   Click **Inspect** with an empty token to see access denied. Paste the value
   of `$env:Parameters__billingToken` and inspect again. The page peeks at up
   to 20 messages from **commands** on **billing-orders**. Match the trace ID
   with the order receipt. The page shows the native reason, attempt count and
   retained attempt times and exception types when available. It omits bodies,
   exception messages and stack traces.
3. Choose the matching sequence and cancel the confirmation. Inspect again
   to verify the message remains. Choose **Clear simulated fault** to let all
   flagged orders succeed until billing restarts. This leaves the message intact.
4. Redrive the selected sequence and confirm the duplicate-delivery risk.
   The manager scans one batch of up to 20 deliveries, abandons nonmatches
   and sends the match before completing the original. A locked or missing
   sequence can result in zero sends. Refresh before retrying. A send can
   succeed even if settlement fails, so check billing logs for duplicates.
   Verify the successful attempt and inspect again. There is no purge action.

Stop the AppHost and run `Remove-Item Env:Parameters__billingToken` before
starting again to disable the integration.
