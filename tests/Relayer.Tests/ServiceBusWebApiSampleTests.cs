extern alias ServiceBusSample;

using System.Net;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using OrderPlacedHandler = ServiceBusSample::OrderPlacedHandler;

namespace Relayer.Tests;

public sealed class ServiceBusWebApiSampleTests
{
    [Test]
    public async Task Posting_an_order_returns_accepted_and_logs_its_receipt()
    {
        var stack = await SharedBrokers.ServiceBus.Value;
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        string queue = TestContext.Current!.Isolation.GetIsolatedName("sample-orders");
        string orderId = Guid.NewGuid().ToString("N");
        await stack.CreateQueueAsync(queue, requiresSession: false, token);

        try
        {
            var builder = WebApplication.CreateBuilder();
            builder.WebHost.UseTestServer();
            builder.Configuration["ConnectionStrings:ServiceBus"] = stack.ConnectionString;
            var logger = new ReceiptLogger(orderId);
            builder.Services.AddSingleton<ILogger<OrderPlacedHandler>>(logger);
            await using var app = ServiceBusSample::ServiceBusWebApi.Build(builder, queue);

            try
            {
                await app.StartAsync(token);
                using var client = app.GetTestClient();
                using var response = await client.PostAsync($"/orders/{orderId}", null, token);
                await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
                await logger.Received.Task.WaitAsync(token);
            }
            finally
            {
                await app.StopAsync();
            }
        }
        finally
        {
            var admin = new ServiceBusAdministrationClient(stack.AdministrationConnectionString);
            await admin.DeleteQueueAsync(queue, CancellationToken.None);
        }
    }

    private sealed class ReceiptLogger(string orderId) : ILogger<OrderPlacedHandler>
    {
        internal TaskCompletionSource Received
        {
            get;
        } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull
        {
            return null;
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return true;
        }

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Information && formatter(state, exception) == $"Received order {orderId}")
            {
                Received.TrySetResult();
            }
        }
    }
}
