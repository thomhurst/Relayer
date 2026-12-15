using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Testing;
using Microsoft.Extensions.DependencyInjection;

namespace Relayer.Aspire.Tests;

public class AppHostWiringTests
{
    // CI pulls the images in sample-images.txt before the tests, so that downloads do not use up the
    // order recovery fixture's deadline (#2216). When this fails after an Aspire update, update the file.
    [Test]
    public async Task Image_list_that_ci_pulls_matches_the_images_the_sample_starts()
    {
        var builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.RelayerSample_AppHost>();
        await using var app = await builder.BuildAsync();
        var model = app.Services.GetRequiredService<DistributedApplicationModel>();
        var started = new List<string>();

        foreach (var container in model.GetContainerResources())
        {
            await Assert.That(container.TryGetContainerImageName(out var image)).IsTrue();
            started.Add(image!);
        }

        var pulled = await File.ReadAllLinesAsync(Path.Combine(AppContext.BaseDirectory, "sample-images.txt"));
        await Assert.That(pulled).IsEquivalentTo(started.Distinct());
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Only_the_writer_and_dispatcher_share_the_store_and_all_roles_report_health(bool enableBillingManagement)
    {
        var token = enableBillingManagement ? "test-token" : "";
        var builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.RelayerSample_AppHost>(
            [$"--Parameters:billingToken={token}"]);
        await using var app = await builder.BuildAsync();
        var model = app.Services.GetRequiredService<DistributedApplicationModel>();

        var context = new DistributedApplicationExecutionContext(new DistributedApplicationExecutionContextOptions(DistributedApplicationOperation.Publish)
        {
            Services = app.Services
        });

        await CheckRole("api", "kafka", "servicebus", "outbox", "dispatcher", "billing");
        await CheckRole("dispatcher", "servicebus", "outbox");
        await CheckRole("billing", enableBillingManagement ? ["servicebus", "billingToken"] : ["servicebus"]);

        var api = model.Resources.Single(resource => resource.Name == "api");
        var urls = new List<ResourceUrlAnnotation>();

        foreach (var annotation in api.Annotations.OfType<ResourceUrlsCallbackAnnotation>())
        {
            await annotation.Callback(new ResourceUrlsCallbackContext(context, api, urls, CancellationToken.None));
        }

        await Assert.That(urls.Any(url => url.Url == "/routes" && url.DisplayText == "Declared routes")).IsTrue();

        var dispatcher = model.Resources.Single(resource => resource.Name == "dispatcher");
        await Assert.That(dispatcher.Annotations.OfType<WaitAnnotation>().Select(wait => wait.Resource.Name)).Contains("api");

        async Task CheckRole(string name, params string[] expected)
        {
            var resource = model.Resources.Single(resource => resource.Name == name);
            var configuration = await ExecutionConfigurationBuilder.Create(resource)
                .WithEnvironmentVariablesConfig()
                .BuildAsync(context);
            await Assert.That(configuration.EnvironmentVariables.Single(pair => pair.Key == "SampleRole").Value).IsEqualTo(name);

            await Assert.That(configuration.EnvironmentVariables.Single(pair => pair.Key == "ShowDeclaredRoutes").Value).IsEqualTo("true");

            await Assert.That(configuration.EnvironmentVariables.Any(pair => pair.Key == "BillingManagementToken"))
                .IsEqualTo(name == "billing" && enableBillingManagement);

            if (name == "api")
            {
                await Assert.That(configuration.EnvironmentVariables.Single(pair => pair.Key == "DispatcherUrl").Value.ToString()).Contains("dispatcher");
                await Assert.That(configuration.EnvironmentVariables.Single(pair => pair.Key == "BillingUrl").Value.ToString()).Contains("billing");
            }

            var references = resource.Annotations.OfType<ResourceRelationshipAnnotation>()
                .Where(annotation => annotation.Type == "Reference")
                .Select(annotation => annotation.Resource.Name).ToArray();
            await Assert.That(references).IsEquivalentTo(expected);
            await Assert.That(resource.Annotations.OfType<HealthCheckAnnotation>().Any()).IsTrue();
        }
    }
}
