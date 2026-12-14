using System.Net;
using System.Net.Http.Json;
using Azure.Messaging.ServiceBus;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;

namespace Relayer.Aspire.Tests;

public sealed class BillingDeadLetterTests
{
    [Test]
    public async Task No_token_leaves_the_page_and_operations_unmapped()
    {
        await using var app = await StartAsync(null);
        using var client = app.GetTestClient();
        await Assert.That((await client.GetAsync("/dead-letters")).StatusCode).IsEqualTo(HttpStatusCode.NotFound);
        await Assert.That((await client.GetAsync("/dead-letters/messages")).StatusCode).IsEqualTo(HttpStatusCode.NotFound);
    }

    [Test]
    public async Task Only_authorized_confirmed_redrive_selects_one_sequence_even_with_duplicate_message_ids()
    {
        await using var app = await StartAsync("test-token");
        using var client = app.GetTestClient();
        var fault = app.Services.GetRequiredService<BillingFault>();
        var manager = (Manager)app.Services.GetRequiredKeyedService<IDeadLetterManager>("commands");
        const string Redrive = "/dead-letters/redrive";
        const string Clear = "/dead-letters/clear-fault";
        const string Messages = "/dead-letters/messages";
        var confirmed = new
        {
            Sequence = "9007199254740993",
            ConfirmDuplicateRisk = true
        };

        await Assert.That((await client.GetAsync(Messages)).StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
        client.DefaultRequestHeaders.Authorization = new("Bearer", "wrong");
        await Assert.That((await client.PostAsync(Clear, null)).StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
        await Assert.That((await client.PostAsJsonAsync(Redrive, confirmed)).StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
        await Assert.That(fault.Cleared).IsFalse();

        client.DefaultRequestHeaders.Authorization = new("Bearer", "test-token");
        var page = await client.GetStringAsync(Messages);
        await Assert.That(page).Contains(confirmed.Sequence);
        await Assert.That(page).Contains("InvalidOperationException");
        await Assert.That(page).DoesNotContain("private");
        await Assert.That(page).DoesNotContain("cHJpdmF0ZQ==");
        await Assert.That((await client.PostAsync("/dead-letters/purge", null)).StatusCode).IsEqualTo(HttpStatusCode.NotFound);
        using var cancelled = await client.PostAsJsonAsync(
            Redrive,
            confirmed with
            {
                ConfirmDuplicateRisk = false
            }
        );
        await Assert.That(cancelled.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(manager.Sent).IsEmpty();

        using var clear = await client.PostAsync(Clear, null);
        await Assert.That(fault.Cleared).IsTrue();
        using var result = await client.PostAsJsonAsync(Redrive, confirmed);
        await Assert.That(result.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(manager.Sent.Single()).IsEqualTo(9007199254740993L);
    }

    private static async Task<WebApplication> StartAsync(string? token)
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Configuration["BillingManagementToken"] = token;
        builder.Services.AddSingleton<BillingFault>();
        builder.Services.AddKeyedSingleton<IDeadLetterManager>("commands", new Manager());
        var app = builder.Build();
        app.MapBillingDeadLetters();
        await app.StartAsync();
        return app;
    }

    private sealed class Manager : IDeadLetterManager
    {
        private readonly DeadLetterMessage[] _messages = [Create(9007199254740992), Create(9007199254740993)];

        public List<long> Sent
        {
            get;
        } = [];

        public IReadOnlyList<DeadLetterSource> List()
        {
            throw new NotSupportedException();
        }

        public ValueTask<DeadLetterPage> PeekAsync(string source, int maxMessages = 20, string? cursor = null,
            CancellationToken cancellationToken = default)
        {
            Validate(source, maxMessages);
            return ValueTask.FromResult(new DeadLetterPage(_messages, null));
        }

        public ValueTask<int> RedriveAsync(string source, Func<DeadLetterMessage, bool>? filter = null,
            int maxMessages = 20, CancellationToken cancellationToken = default)
        {
            Validate(source, maxMessages);

            foreach (var message in _messages.Where(filter!))
            {
                Sent.Add(message.Features.GetRequired<ServiceBusReceivedMessage>().SequenceNumber);
            }

            return ValueTask.FromResult(Sent.Count);
        }

        public ValueTask<int> PurgeAsync(string source, int maxMessages = 20, CancellationToken cancellationToken = default)
        {
            throw new NotSupportedException();
        }

        private static void Validate(string source, int maxMessages)
        {
            if (source != "billing-orders" || maxMessages != 20)
            {
                throw new InvalidOperationException();
            }
        }

        private static DeadLetterMessage Create(long sequence)
        {
            var message = new DeadLetterMessage
            {
                MessageId = "same",
                Body = "private"u8.ToArray()
            };
            var properties = new Dictionary<string, object>
            {
                [FailureHeaders.History] = """{"Attempts":[{"Attempt":1,"ExceptionType":"InvalidOperationException","Message":"private"}]}"""
            };
            message.Features.Set(ServiceBusModelFactory.ServiceBusReceivedMessage(sequenceNumber: sequence, properties: properties));
            return message;
        }
    }
}
