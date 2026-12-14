using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Testing;
using Microsoft.Extensions.DependencyInjection;

namespace Relayer.Aspire.Tests;

public class AppHostWiringTests
{
    [Test]
    public async Task Only_the_writer_and_dispatcher_share_the_store_and_all_roles_report_health()
    {
        var builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.RelayerSample_AppHost>();
        await using var app = await builder.BuildAsync();
        var model = app.Services.GetRequiredService<DistributedApplicationModel>();

        var context = new DistributedApplicationExecutionContext(new DistributedApplicationExecutionContextOptions(DistributedApplicationOperation.Publish)
        {
            Services = app.Services
        });

        await CheckRole("api", "kafka", "servicebus", "outbox");
        await CheckRole("dispatcher", "servicebus", "outbox");
        await CheckRole("billing", "servicebus");

        var dispatcher = model.Resources.Single(resource => resource.Name == "dispatcher");
        await Assert.That(dispatcher.Annotations.OfType<WaitAnnotation>().Select(wait => wait.Resource.Name)).Contains("api");

        async Task CheckRole(string name, params string[] expected)
        {
            var resource = model.Resources.Single(resource => resource.Name == name);
            var configuration = await ExecutionConfigurationBuilder.Create(resource)
                .WithEnvironmentVariablesConfig()
                .BuildAsync(context);
            await Assert.That(configuration.EnvironmentVariables.Single(pair => pair.Key == "SampleRole").Value).IsEqualTo(name);

            var references = resource.Annotations.OfType<ResourceRelationshipAnnotation>()
                .Where(annotation => annotation.Type == "Reference")
                .Select(annotation => annotation.Resource.Name).ToArray();
            await Assert.That(references).IsEquivalentTo(expected);
            await Assert.That(resource.Annotations.OfType<HealthCheckAnnotation>().Any()).IsTrue();
        }
    }
}
