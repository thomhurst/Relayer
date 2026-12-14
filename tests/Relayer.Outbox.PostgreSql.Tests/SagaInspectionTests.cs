using System.Net;
using System.Security.Claims;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using SagaInspection;

namespace Relayer.Outbox.PostgreSql.Tests;

public class SagaInspectionTests
{
    [Test]
    public async Task Inspection_reads_only_authorized_tenant_metadata()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddDbContext<Orders>(options => options.UseNpgsql(fixture.ConnectionString));
        builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme).AddCookie();
        builder.Services.AddAuthorization();
        await using var app = builder.Build();
        app.MapOrderInspection<Orders>(new Uri("https://dashboard.example/"));
        app.MapGet("/login/{role}", (HttpContext context, string role) =>
            context.SignInAsync(new ClaimsPrincipal(new ClaimsIdentity(
                [new Claim("tenant", "north"), new Claim(ClaimTypes.Role, role)], "test"))));
        await app.StartAsync();

        var now = DateTimeOffset.UtcNow;
        var waiting = new OrderState
        {
            Tenant = "north",
            WaitId = Guid.NewGuid(),
            DueAt = now.AddDays(1),
            TraceId = "0123456789abcdef0123456789abcdef",
            Customer = "private"
        };
        var overdue = new OrderState { Tenant = "north", WaitId = Guid.NewGuid(), DueAt = now.AddDays(-1), TimeoutCount = 1 };
        var completed = new OrderState { Tenant = "north", IsCompleted = true, WaitId = Guid.NewGuid(), DueAt = now };
        var expired = new OrderState { Tenant = "north", TimeoutCount = 1 };
        var legacy = new OrderState { Tenant = "north", WaitId = Guid.NewGuid(), TraceId = "<script>secret</script>" };
        var other = new OrderState { Tenant = "south" };

        await using (var scope = app.Services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<Orders>();
            await db.Database.EnsureCreatedAsync();
            db.AddRange(waiting, overdue, completed, expired, legacy, other);
            await db.SaveChangesAsync();
        }

        using var client = app.GetTestClient();
        const string LookupPath = "/sagas?id=";
        await Assert.That((await client.GetAsync(LookupPath + waiting.Id)).IsSuccessStatusCode).IsFalse();

        foreach (var role in new[] { "Reader", "SagaInspector" })
        {
            var login = await client.GetAsync("/login/" + role);
            client.DefaultRequestHeaders.Remove("Cookie");
            client.DefaultRequestHeaders.Add("Cookie", login.Headers.GetValues("Set-Cookie").Single().Split(';')[0]);

            if (role == "Reader")
            {
                await Assert.That((await client.GetAsync(LookupPath + waiting.Id)).IsSuccessStatusCode).IsFalse();
            }
        }

        await Assert.That((await client.GetAsync(LookupPath + other.Id + "&tenant=south")).StatusCode).IsEqualTo(HttpStatusCode.NotFound);
        await Assert.That(await client.GetStringAsync("/sagas")).Contains("Inspect saga");
        var unavailable = await client.GetStringAsync(LookupPath + legacy.Id);
        await Assert.That(unavailable).Contains("Deadline: Unavailable");
        await Assert.That(unavailable).Contains("Last committed trace: Unavailable");
        await Assert.That(unavailable).DoesNotContain("secret");

        var response = await client.GetAsync(LookupPath + waiting.Id);
        await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
        var html = await response.Content.ReadAsStringAsync();
        await Assert.That(html).Contains("Current step: Waiting");
        await Assert.That(html).Contains("Pending");
        await Assert.That(html).Contains(now.AddDays(1).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss", System.Globalization.CultureInfo.InvariantCulture));
        await Assert.That(html).Contains(waiting.Id.ToString());
        await Assert.That(html).Contains(waiting.WaitId.ToString());
        await Assert.That(html).Contains("https://dashboard.example/traces/detail/" + waiting.TraceId);
        await Assert.That(html).Contains("stateDiagram-v2");
        await Assert.That(html).DoesNotContain("private");
        await Assert.That(await client.GetStringAsync(LookupPath + overdue.Id)).Contains("Overdue");
        await Assert.That(await client.GetStringAsync(LookupPath + expired.Id)).Contains("Current step: Timed out");
        var done = await client.GetStringAsync(LookupPath + completed.Id);
        await Assert.That(done).Contains("Current step: Completed");
        await Assert.That(done).DoesNotContain(completed.WaitId.ToString());
    }

    private sealed class Orders(DbContextOptions<Orders> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<OrderState>().Property(order => order.Version).IsRowVersion();
        }
    }
}
