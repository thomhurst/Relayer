var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka");
var serviceBus = builder.AddAzureServiceBus("servicebus").RunAsEmulator();
serviceBus.AddServiceBusQueue("orders");
serviceBus.AddServiceBusQueue("billing-orders");
var outbox = builder.AddPostgres("postgres").AddDatabase("outbox");

var api = AddRole("api")
    .WithReference(kafka)
    .WaitFor(kafka)
    .WithReference(outbox)
    .WaitFor(outbox);

// The API creates the demo schema before it reports ready.
var dispatcher = AddRole("dispatcher").WithReference(outbox).WaitFor(api);
var billing = AddRole("billing");

foreach (var role in new[] { api, dispatcher, billing })
{
    role.WithEnvironment("SampleRole", role.Resource.Name)
        .WithReference(serviceBus)
        .WaitFor(serviceBus)
        .WithHttpEndpoint(env: "ASPNETCORE_HTTP_PORTS")
        .WithHttpHealthCheck("/health");

    if (builder.ExecutionContext.IsRunMode)
    {
        role.WithEnvironment("ShowDeclaredRoutes", "true");
    }
}

if (builder.ExecutionContext.IsRunMode)
{
    api.WithEnvironment("DispatcherUrl", dispatcher.GetEndpoint("http"))
        .WithEnvironment("BillingUrl", billing.GetEndpoint("http"))
        .WithUrlForEndpoint("http", endpoint => new() { Url = "/routes", DisplayText = "Declared routes" });

    if (!string.IsNullOrWhiteSpace(builder.Configuration["Parameters:billingToken"]))
    {
        billing.WithEnvironment("BillingManagementToken", builder.AddParameter("billingToken", secret: true))
            .WithUrlForEndpoint("http", endpoint => new() { Url = "/dead-letters", DisplayText = "Billing dead letters" });
    }
}

builder.Build().Run();

IResourceBuilder<Aspire.Hosting.Dotnet.DotnetProjectResource> AddRole(string name)
{
    return builder.AddDotnetProject(name, "../RelayerSample.Api/RelayerSample.Api.csproj");
}
