using System.Net;
using System.Security.Claims;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Relayer.AspNetCore;

namespace Relayer.AspNetCore.Tests;

public sealed class DeadLetterEndpointTests
{
    [Test]
    public async Task Redrive_selects_the_message_identified_by_its_peeked_body()
    {
        await using var fixture = await Fixture.Start();
        const string Source = "events/Subscriptions/audit";
        using var page = JsonDocument.Parse(await fixture.Client.GetStringAsync($"/manage/messages?source={Uri.EscapeDataString(Source)}"));
        var messages = page.RootElement.GetProperty("messages");
        var selectedId = messages[0].GetProperty("messageId").GetString();
        await Assert.That(messages[0].GetProperty("body").GetString()).IsEqualTo("AQI=");
        await Assert.That(selectedId).IsEqualTo("selected");
        await Assert.That(messages[1].GetProperty("body").GetString()).IsEqualTo(string.Empty);
        await Assert.That(messages[1].GetProperty("messageId").GetString()).IsEqualTo("empty");
        await Assert.That(fixture.Manager.Source).IsEqualTo(Source);

        using var response = await fixture.Post("redrive", $$"""{"source":"{{Source}}","messageIds":["{{selectedId}}"]}""");
        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(fixture.Manager.Source).IsEqualTo(Source);
        await Assert.That(fixture.Manager.Filter!(fixture.Manager.Selected)).IsTrue();
        await Assert.That(fixture.Manager.Filter(fixture.Manager.Empty)).IsFalse();
    }

    [Test]
    public async Task Messages_returns_an_empty_final_page_when_the_source_changes()
    {
        await using var fixture = await Fixture.Start();
        const string MessagesPath = "/manage/messages?source=events%2FSubscriptions%2Faudit&maxMessages=3";
        using var first = JsonDocument.Parse(await fixture.Client.GetStringAsync(MessagesPath));
        var cursor = first.RootElement.GetProperty("nextCursor").GetString();
        await Assert.That(cursor).IsEqualTo("43");

        using var response = await fixture.Client.GetAsync($"{MessagesPath}&cursor={cursor}");
        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(fixture.Manager.Source).IsEqualTo("events/Subscriptions/audit");
        await Assert.That(fixture.Manager.Cursor).IsEqualTo(cursor);

        using var last = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        await Assert.That(last.RootElement.GetProperty("messages").GetArrayLength()).IsEqualTo(0);
        await Assert.That(last.RootElement.GetProperty("nextCursor").ValueKind).IsEqualTo(JsonValueKind.Null);
    }

    [Test]
    public async Task Routes_round_trip_portable_snapshots_and_forward_bounds_cursor_and_filter()
    {
        await using var fixture = await Fixture.Start();

        using var list = JsonDocument.Parse(await fixture.Client.GetStringAsync("/manage/"));
        var source = list.RootElement.EnumerateArray().Single();
        await Assert.That(source.GetProperty("id").GetString()).IsEqualTo("events/Subscriptions/audit");
        await Assert.That(source.GetProperty("destination").GetString()).IsEqualTo("events");

        var page = await fixture.Client.GetStringAsync("/manage/messages?source=events%2FSubscriptions%2Faudit&maxMessages=3&cursor=42");
        using var json = JsonDocument.Parse(page);
        await Assert.That(json.RootElement.GetProperty("nextCursor").GetString()).IsEqualTo("43");
        var messages = json.RootElement.GetProperty("messages");
        await Assert.That(messages[0].GetProperty("body").GetString()).IsEqualTo("AQI=");
        await Assert.That(messages[1].GetProperty("body").GetString()).IsEqualTo(string.Empty);
        await Assert.That(messages[2].GetProperty("messageId").GetString()).IsEqualTo("native");
        await Assert.That(messages[2].GetProperty("body").ValueKind).IsEqualTo(JsonValueKind.Null);
        await Assert.That(page.Contains("features", StringComparison.OrdinalIgnoreCase)).IsFalse();
        await Assert.That(fixture.Manager.Source).IsEqualTo("events/Subscriptions/audit");
        await Assert.That(fixture.Manager.Count).IsEqualTo(3);
        await Assert.That(fixture.Manager.Cursor).IsEqualTo("42");

        using var redrive = await fixture.Post("redrive", """{"source":"orders","maxMessages":7,"messageIds":["selected"]}""");
        await Assert.That(await redrive.Content.ReadAsStringAsync()).IsEqualTo("""{"affectedMessages":1}""");
        await Assert.That(fixture.Manager.Count).IsEqualTo(7);
        await Assert.That(fixture.Manager.Filter!(new()
        {
            MessageId = "selected"
        })).IsTrue();
        await Assert.That(fixture.Manager.Filter(new()
        {
            MessageId = "Selected"
        })).IsFalse();
        await Assert.That(fixture.Manager.Filter(new())).IsFalse();

        using var purge = await fixture.Post("purge", """{"source":"orders"}""");
        await Assert.That(purge.StatusCode).IsEqualTo(HttpStatusCode.OK);
        using var result = JsonDocument.Parse(await purge.Content.ReadAsStringAsync());
        await Assert.That(result.RootElement.GetProperty("affectedMessages").GetInt32()).IsEqualTo(2);
        await Assert.That(fixture.Manager.Source).IsEqualTo("orders");
        await Assert.That(fixture.Manager.Count).IsEqualTo(20);
        await Assert.That(fixture.Manager.Purged).IsTrue();
    }

    [Test]
    public async Task Redrive_accepts_100_message_ids()
    {
        await using var fixture = await Fixture.Start();
        using var response = await fixture.Post("redrive", RedriveBody(100));

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var filter = fixture.Manager.Filter!;
        await Assert.That(filter(new()
        {
            MessageId = "id-1"
        })).IsTrue();
        await Assert.That(filter(new()
        {
            MessageId = "id-100"
        })).IsTrue();
        await Assert.That(filter(new()
        {
            MessageId = "id-101"
        })).IsFalse();
    }

    [Test]
    public async Task Redrive_rejects_101_message_ids_before_calling_manager()
    {
        await using var fixture = await Fixture.Start();
        using var response = await fixture.Post("redrive", RedriveBody(101));

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(fixture.Manager.Calls).IsEqualTo(0);
    }

    [Test]
    public async Task Redrive_without_message_ids_forwards_null_filter_and_scan_bound()
    {
        await using var fixture = await Fixture.Start();
        using var response = await fixture.Post("redrive", """{"source":"orders","maxMessages":7}""");

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(fixture.Manager.Calls).IsEqualTo(1);
        await Assert.That(fixture.Manager.Purged).IsFalse();
        await Assert.That(fixture.Manager.Filter).IsNull();
        await Assert.That(fixture.Manager.Count).IsEqualTo(7);
    }

    [Test]
    public async Task Redrive_forwards_the_cursor_filter_and_scan_bound()
    {
        var manager = new CursorManager();
        await using var fixture = await Fixture.Start(secondManager: manager);
        using var response = await fixture.Post("redrive", """{"source":"orders","maxMessages":7,"messageIds":["selected"],"cursor":"42"}""", "/archive");

        await Assert.That(await response.Content.ReadAsStringAsync()).IsEqualTo("""{"affectedMessages":3}""");
        await Assert.That(manager.Cursor).IsEqualTo("42");
        await Assert.That(manager.Source).IsEqualTo("orders");
        await Assert.That(manager.Count).IsEqualTo(7);
        await Assert.That(manager.Filter!(manager.Selected)).IsTrue();
        await Assert.That(manager.Filter(manager.Empty)).IsFalse();
    }

    [Test]
    public async Task Redrive_from_a_cursor_is_rejected_when_the_manager_does_not_support_it()
    {
        await using var fixture = await Fixture.Start();
        using var response = await fixture.Post("redrive", """{"source":"orders","cursor":"42"}""");

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        using var error = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        await Assert.That(error.RootElement.GetProperty("error").GetString()).Contains("'orders' cannot redrive from a cursor. Omit the cursor");
        // The manager must not redrive from the start instead.
        await Assert.That(fixture.Manager.Calls).IsEqualTo(0);
    }

    private static string RedriveBody(int count)
    {
        return JsonSerializer.Serialize(new
        {
            source = "orders",
            messageIds = Enumerable.Range(1, count).Select(i => $"id-{i}")
        });
    }

    [Test]
    [Arguments("purge", """{"source":"orders","source":"returns"}""")]
    [Arguments("redrive", """{"source":"orders","source":"returns"}""")]
    [Arguments("purge", """{"source":"orders","maxMessages":1,"maxMessages":100}""")]
    [Arguments("redrive", """{"source":"orders","maxMessages":1,"maxMessages":100}""")]
    [Arguments("purge", """{"source":"orders","messageIds":["selected"],"messageIds":null}""")]
    [Arguments("redrive", """{"source":"orders","messageIds":["selected"],"messageIds":null}""")]
    [Arguments("redrive", "null")]
    [Arguments("redrive", """{"source":"orders","messageId":["x"]}""")]
    [Arguments("redrive", "{")]
    [Arguments("redrive", """{"source":"orders","maxMessages":101}""")]
    [Arguments("purge", """{"source":"orders","maxMessages":0}""")]
    [Arguments("redrive", """{"source":" "}""")]
    [Arguments("redrive", """{"source":"orders","messageIds":null}""")]
    [Arguments("purge", """{"source":"orders","messageIds":null}""")]
    [Arguments("redrive", """{"source":"orders","messageIds":[]}""")]
    [Arguments("redrive", """{"source":"orders","messageIds":[null]}""")]
    [Arguments("redrive", """{"source":"orders","messageIds":["selected",""]}""")]
    [Arguments("redrive", """{"source":"orders","messageIds":["selected"," "]}""")]
    [Arguments("purge", """{"source":"orders","messageIds":["x"]}""")]
    [Arguments("purge", """{"source":"orders","cursor":"42"}""")]
    [Arguments("purge", """{"source":"orders","cursor":null}""")]
    [Arguments("redrive", """{"source":"orders","cursor":null}""")]
    [Arguments("redrive", """{"source":"orders","cursor":"42","cursor":"43"}""")]
    public async Task Invalid_bodies_are_actionable_and_do_not_call_manager(string route, string body)
    {
        await using var fixture = await Fixture.Start();
        var response = await fixture.Post(route, body);
        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        using var error = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        await Assert.That(error.RootElement.GetProperty("error").GetString()).IsNotNullOrWhiteSpace();
        await Assert.That(fixture.Manager.Calls).IsEqualTo(0);
    }

    [Test]
    [Arguments("/manage/messages?source=orders&maxMessages=1", 1)]
    [Arguments("/manage/messages?source=orders&maxMessages=100", 100)]
    [Arguments("/manage/messages?source=orders", 20)]
    public async Task Messages_forwards_inclusive_bounds_and_default_page_size(string path, int expectedCount)
    {
        await using var fixture = await Fixture.Start();
        using var response = await fixture.Client.GetAsync(path);

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(fixture.Manager.Count).IsEqualTo(expectedCount);
    }

    [Test]
    [Arguments(1)]
    [Arguments(100)]
    public async Task Purge_forwards_inclusive_scan_bounds(int maxMessages)
    {
        await using var fixture = await Fixture.Start();
        using var response = await fixture.Post("purge", $$"""{"source":"orders","maxMessages":{{maxMessages}}}""");

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(fixture.Manager.Purged).IsTrue();
        await Assert.That(fixture.Manager.Count).IsEqualTo(maxMessages);
    }

    [Test]
    [Arguments("no")]
    [Arguments("0")]
    [Arguments("101")]
    public async Task Messages_rejects_invalid_max_messages_before_calling_manager(string maxMessages)
    {
        await using var fixture = await Fixture.Start();
        using var response = await fixture.Client.GetAsync($"/manage/messages?source=orders&maxMessages={maxMessages}");

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(await response.Content.ReadAsStringAsync()).Contains("error");
        await Assert.That(fixture.Manager.Calls).IsEqualTo(0);
    }

    [Test]
    [Arguments("/manage/messages")]
    [Arguments("/manage/messages?source=a&source=b")]
    [Arguments("/manage/messages?source=orders&cursor=a&cursor=b")]
    [Arguments("/manage/messages?source=orders&maxMessages=1&maxMessages=100")]
    public async Task Messages_rejects_invalid_queries_before_calling_manager(string path)
    {
        await using var fixture = await Fixture.Start();
        using var response = await fixture.Client.GetAsync(path);

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        using var error = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        await Assert.That(error.RootElement.GetProperty("error").GetString()).IsNotNullOrWhiteSpace();
        await Assert.That(fixture.Manager.Calls).IsEqualTo(0);
    }

    [Test]
    public async Task Messages_returns_bad_request_when_manager_rejects_unknown_source()
    {
        await using var fixture = await Fixture.Start();
        using var response = await fixture.Client.GetAsync("/manage/messages?source=unknown");

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        using var error = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        await Assert.That(error.RootElement.GetProperty("error").GetString()).IsNotNullOrWhiteSpace();
        await Assert.That(fixture.Manager.Calls).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Manager_json_exception_reaches_application_middleware(bool purge)
    {
        await using var fixture = await Fixture.Start();
        fixture.Manager.Failure = new JsonException("Manager failure");

        using var response = purge
            ? await fixture.Post("purge", """{"source":"orders"}""")
            : await fixture.Client.GetAsync("/manage/");

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.InternalServerError);
    }

    [Test]
    public async Task Wrong_content_type_is_rejected()
    {
        await using var fixture = await Fixture.Start();
        var response = await fixture.Client.PostAsync("/manage/purge", new StringContent("""{}"""));
        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.UnsupportedMediaType);
        await Assert.That(fixture.Manager.Calls).IsEqualTo(0);
    }

    [Test]
    public async Task Application_policy_protects_all_routes_before_manager_calls()
    {
        await using var fixture = await Fixture.Start(protect: true);

        foreach (var path in new[] { "/manage/", "/manage/messages?source=orders", "/manage/redrive", "/manage/purge" })
        {
            using var request = new HttpRequestMessage(path.EndsWith("redrive") || path.EndsWith("purge") ? HttpMethod.Post : HttpMethod.Get, path);
            using var response = await fixture.Client.SendAsync(request);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        }

        await Assert.That(fixture.Manager.Calls).IsEqualTo(0);
        fixture.Client.DefaultRequestHeaders.Add("X-Operator", "true");
        await Assert.That((await fixture.Client.GetAsync("/manage/")).StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That((await fixture.Post("purge", """{"source":"orders"}""")).StatusCode).IsEqualTo(HttpStatusCode.OK);
    }

    [Test]
    [Arguments("messages", nameof(IDeadLetterManager.PeekAsync))]
    [Arguments("purge", nameof(IDeadLetterManager.PurgeAsync))]
    [Arguments("redrive", nameof(IDeadLetterManager.RedriveAsync))]
    public async Task Request_cancellation_reaches_manager(string route, string expectedMethod)
    {
        await using var fixture = await Fixture.Start();
        fixture.Manager.WaitForCancellation = true;
        using var cancellation = new CancellationTokenSource();
        var timeout = TimeSpan.FromSeconds(10);
        var request = route == "messages"
            ? fixture.Client.GetAsync("/manage/messages?source=orders", cancellation.Token)
            : fixture.Post(route, """{"source":"orders"}""", cancellationToken: cancellation.Token);

        var method = await fixture.Manager.Entered.Task.WaitAsync(timeout);
        await Assert.That(method).IsEqualTo(expectedMethod);
        await Assert.That(fixture.Manager.Cancelled.Task.IsCompleted).IsFalse();
        cancellation.Cancel();
        await fixture.Manager.Cancelled.Task.WaitAsync(timeout);

        try
        {
            using var response = await request.WaitAsync(timeout);
        }
        catch (OperationCanceledException)
        {
        }
    }

    [Test]
    public async Task Each_prefix_routes_only_to_its_named_manager_for_the_same_source()
    {
        var kafka = new Manager();
        await using var fixture = await Fixture.Start(secondManager: kafka);
        await VerifyRoutes("/manage", fixture.Manager, kafka);
        await VerifyRoutes("/archive", kafka, fixture.Manager);

        async Task VerifyRoutes(string prefix, Manager selected, Manager other)
        {
            var otherCalls = other.Calls;
            var sources = await fixture.Client.GetStringAsync(prefix + "/");
            await Assert.That(sources).Contains("events/Subscriptions/audit");
            await Assert.That(selected.Calls).IsEqualTo(1);
            await Assert.That(other.Calls).IsEqualTo(otherCalls);

            using var peek = await fixture.Client.GetAsync(prefix + "/messages?source=events%2FSubscriptions%2Faudit&cursor=42");
            await Assert.That(peek.StatusCode).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(selected.Cursor).IsEqualTo("42");
            await Assert.That(selected.Calls).IsEqualTo(2);
            await Assert.That(other.Calls).IsEqualTo(otherCalls);

            using var redrive = await fixture.Post("redrive", """{"source":"events/Subscriptions/audit","messageIds":["selected"]}""", prefix);
            await Assert.That(redrive.StatusCode).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(selected.Filter).IsNotNull();
            await Assert.That(selected.Calls).IsEqualTo(3);
            await Assert.That(other.Calls).IsEqualTo(otherCalls);

            using var purge = await fixture.Post("purge", """{"source":"events/Subscriptions/audit"}""", prefix);
            await Assert.That(purge.StatusCode).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(selected.Purged).IsTrue();
            await Assert.That(selected.Calls).IsEqualTo(4);
            await Assert.That(other.Calls).IsEqualTo(otherCalls);
        }
    }

    [Test]
    public async Task Missing_named_manager_fails_during_mapping()
    {
        var builder = WebApplication.CreateSlimBuilder();
        await using var app = builder.Build();
        await Assert.That(() => app.MapRelayerDeadLetters("missing")).Throws<InvalidOperationException>();
    }

    private sealed class Fixture(WebApplication app, HttpClient client, Manager manager) : IAsyncDisposable
    {
        public HttpClient Client => client;

        public Manager Manager => manager;

        public Task<HttpResponseMessage> Post(string route, string json, string prefix = "/manage", CancellationToken cancellationToken = default)
        {
            return client.PostAsync(prefix + "/" + route, new StringContent(json, Encoding.UTF8, "application/json"), cancellationToken);
        }

        public static async Task<Fixture> Start(bool protect = false, IDeadLetterManager? secondManager = null)
        {
            var manager = new Manager();
            var builder = WebApplication.CreateSlimBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.UseTestServer();
            builder.Services.AddKeyedSingleton<IDeadLetterManager>("bus", manager);

            if (secondManager is not null)
            {
                builder.Services.AddKeyedSingleton<IDeadLetterManager>("kafka", secondManager);
            }

            builder
                .Services
                .AddAuthentication("test")
                .AddScheme<AuthenticationSchemeOptions, TestAuthenticationHandler>("test", _ =>
                {
                });
            builder.Services.AddAuthorization(options => options.AddPolicy("operator", policy => policy.RequireClaim("operator")));
            var app = builder.Build();
            app.Use(async (context, next) =>
            {
                try
                {
                    await next(context);
                }
                catch (JsonException exception) when (ReferenceEquals(exception, manager.Failure))
                {
                    context.Response.StatusCode = StatusCodes.Status500InternalServerError;
                }
            });
            app.UseAuthentication();
            app.UseAuthorization();
            var group = app.MapRelayerDeadLetters("bus", "/manage");

            if (secondManager is not null)
            {
                app.MapRelayerDeadLetters("kafka", "/archive");
            }

            if (protect)
            {
                group.RequireAuthorization("operator");
            }

            await app.StartAsync();
            return new(app, app.GetTestClient(), manager);
        }

        public async ValueTask DisposeAsync()
        {
            client.Dispose();
            await app.DisposeAsync();
        }
    }

    private sealed class TestAuthenticationHandler(IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger, UrlEncoder encoder) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            Claim[] claims = Request.Headers.ContainsKey("X-Operator") ? [new("operator", "true")] : [];
            return Task.FromResult(AuthenticateResult.Success(new(new ClaimsPrincipal(new ClaimsIdentity(claims, "test")), "test")));
        }
    }

    private sealed class CursorManager : Manager, IDeadLetterManager
    {
        public async ValueTask<int> RedriveFromAsync(string source, string cursor, Func<DeadLetterMessage, bool>? filter = null, int maxMessages = 20, CancellationToken cancellationToken = default)
        {
            await RedriveAsync(source, filter, maxMessages, cancellationToken);
            Cursor = cursor;
            return 3;
        }
    }

    // Does not implement RedriveFromAsync, like a manager written before it existed.
    private class Manager : IDeadLetterManager
    {
        public readonly DeadLetterMessage Selected = new() { MessageId = "selected", Body = new byte[] { 1, 2 } };
        public readonly DeadLetterMessage Empty = new() { MessageId = "empty" };
        public string? Source;
        public string? Cursor;
        public int Count;
        public int Calls;
        public bool Purged;
        public JsonException? Failure;
        public bool WaitForCancellation;
        public Func<DeadLetterMessage, bool>? Filter;
        public readonly TaskCompletionSource<string> Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Cancelled = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IReadOnlyList<DeadLetterSource> List()
        {
            RecordCall();

            return [new("events/Subscriptions/audit", "events")];
        }

        public async ValueTask<DeadLetterPage> PeekAsync(string source, int maxMessages = 20, string? cursor = null, CancellationToken cancellationToken = default)
        {
            Record(source, maxMessages);
            Cursor = cursor;

            await ObserveCancellationAsync(nameof(PeekAsync), cancellationToken);

            if (cursor == "43")
            {
                return new([], null);
            }

            Selected.Features.Set(new object());
            return new([Selected, Empty, new() { MessageId = "native", HasByteBody = false }], "43");
        }

        public async ValueTask<int> RedriveAsync(string source, Func<DeadLetterMessage, bool>? filter = null, int maxMessages = 20, CancellationToken cancellationToken = default)
        {
            Record(source, maxMessages);
            Filter = filter;
            await ObserveCancellationAsync(nameof(RedriveAsync), cancellationToken);
            return 1;
        }

        public async ValueTask<int> PurgeAsync(string source, int maxMessages = 20, CancellationToken cancellationToken = default)
        {
            Record(source, maxMessages);
            Purged = true;
            await ObserveCancellationAsync(nameof(PurgeAsync), cancellationToken);
            return 2;
        }

        private async Task ObserveCancellationAsync(string method, CancellationToken cancellationToken)
        {
            if (!WaitForCancellation)
            {
                return;
            }

            var delay = Task.Delay(TimeSpan.FromSeconds(10), cancellationToken);
            Entered.TrySetResult(method);

            try
            {
                await delay;
            }
            catch (OperationCanceledException)
            {
                Cancelled.TrySetResult();
                throw;
            }
        }

        private void Record(string source, int count)
        {
            RecordCall();

            if (source == "unknown")
            {
                throw new ArgumentException("Unknown source; list configured sources.");
            }

            Source = source;
            Count = count;
        }

        private void RecordCall()
        {
            Calls++;

            if (Failure is not null)
            {
                throw Failure;
            }
        }
    }
}
