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
AddRole("dispatcher").WithReference(outbox).WaitFor(api);
AddRole("billing");

builder.Build().Run();

IResourceBuilder<Aspire.Hosting.Dotnet.DotnetProjectResource> AddRole(string name)
{
    return builder.AddDotnetProject(name, "../RelayerSample.Api/RelayerSample.Api.csproj")
        .WithEnvironment("SampleRole", name)
        .WithReference(serviceBus)
        .WaitFor(serviceBus)
        .WithHttpEndpoint(env: "ASPNETCORE_HTTP_PORTS")
        .WithHttpHealthCheck("/health");
}
