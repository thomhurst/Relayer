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

if (builder.ExecutionContext.IsRunMode)
{
    api.WithEnvironment("DispatcherUrl", dispatcher.GetEndpoint("http"))
        .WithEnvironment("BillingUrl", billing.GetEndpoint("http"))
        .WithUrlForEndpoint("http", endpoint => new() { Url = "/routes", DisplayText = "Declared routes" });
}

builder.Build().Run();

IResourceBuilder<Aspire.Hosting.Dotnet.DotnetProjectResource> AddRole(string name)
{
    var role = builder.AddDotnetProject(name, "../RelayerSample.Api/RelayerSample.Api.csproj")
        .WithEnvironment("SampleRole", name)
        .WithReference(serviceBus)
        .WaitFor(serviceBus)
        .WithHttpEndpoint(env: "ASPNETCORE_HTTP_PORTS")
        .WithHttpHealthCheck("/health");

    if (builder.ExecutionContext.IsRunMode)
    {
        role.WithEnvironment("ShowDeclaredRoutes", "true");
    }

    return role;
}
