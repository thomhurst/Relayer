using System.Net;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Relayer.Sagas;

namespace SagaInspection;

public static class OrderInspection
{
    public static void MapOrderInspection<TContext>(this IEndpointRouteBuilder routes, Uri? dashboard = null)
        where TContext : DbContext
    {
        if (dashboard is not null && (!dashboard.IsAbsoluteUri || dashboard.Scheme != Uri.UriSchemeHttps ||
            dashboard.UserInfo.Length != 0 || dashboard.PathAndQuery != "/" || dashboard.Fragment.Length != 0))
        {
            throw new ArgumentException("Supply only the HTTPS dashboard origin.", nameof(dashboard));
        }

        var diagram = new SagaDiagramBuilder()
            .State("Waiting", initial: true)
            .State("Timed out")
            .State("Completed", final: true)
            .Transition("Waiting", "Waiting", "BeginWait")
            .Transition("Waiting", "Timed out", "WaitExpired")
            .Transition("Timed out", "Waiting", "BeginWait")
            .Transition("Waiting", "Completed", "Reply")
            .Build();
        var declaration = WebUtility.HtmlEncode(diagram.ToMermaid());

        routes.MapGet("/sagas", async (HttpContext http, Guid? id, CancellationToken cancellationToken) =>
        {
            http.Response.Headers.CacheControl = "private, no-store";
            http.Response.Headers["Referrer-Policy"] = "no-referrer";
            http.Response.Headers.ContentSecurityPolicy = "default-src 'none'; form-action 'self'; frame-ancestors 'none'";
            var tenants = http.User.FindAll("tenant").ToArray();

            if (tenants.Length != 1 || string.IsNullOrWhiteSpace(tenants[0].Value))
            {
                return Results.Forbid();
            }

            if (id is null)
            {
                return Results.Content("""
                    <form><label>Order ID <input required name="id"></label><button>Inspect saga</button></form>
                    """, "text/html");
            }

            var tenant = tenants[0].Value;
            var db = http.RequestServices.GetRequiredService<TContext>();
            var state = await db.Set<OrderState>().AsNoTracking()
                .Where(row => row.Tenant == tenant && row.Id == id.Value)
                .Select(row => new { row.IsCompleted, row.WaitId, row.DueAt, row.TimeoutCount, row.TraceId })
                .SingleOrDefaultAsync(cancellationToken);

            if (state is null)
            {
                return Results.NotFound();
            }

            var waiting = !state.IsCompleted && state.WaitId != Guid.Empty;
            var step = state.IsCompleted ? "Completed" : waiting ? "Waiting" : state.TimeoutCount > 0 ? "Timed out" : "Unknown";
            var deadline = "None";

            if (waiting)
            {
                deadline = state.DueAt is { } due
                    ? $"{due.UtcDateTime:O} ({(due <= DateTimeOffset.UtcNow ? "Overdue" : "Pending")})"
                    : "Unavailable";
            }

            var trace = "Unavailable";

            if (Guid.TryParseExact(state.TraceId, "N", out var traceId) && traceId != Guid.Empty)
            {
                trace = dashboard is null
                    ? traceId.ToString("N")
                    : $"""<a href="{WebUtility.HtmlEncode(dashboard.AbsoluteUri)}traces/detail/{traceId:N}">{traceId:N}</a>""";
            }

            return Results.Content($"""
                <h1>Order {id:D}</h1>
                <h2>Committed instance</h2>
                <p>Current step: {step}</p>
                <p>Wait ID: {(waiting ? state.WaitId.ToString() : "None")}</p>
                <p>Deadline: {deadline}</p>
                <p>Last committed trace: {trace}</p>
                <h2>Declared transitions</h2>
                <pre>{declaration}</pre>
                """, "text/html");
        }).RequireAuthorization(policy => policy.RequireAuthenticatedUser().RequireRole("SagaInspector"));
    }
}
