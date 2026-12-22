using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using Relayer.AspNetCore;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Outbox.PostgreSql.Tests;

public class DeadLetterHttpTests
{
    private static readonly PostgreSqlOutboxOptions s_options = new()
    {
        MaxDispatchAttempts = 1
    };

    [Test]
    public async Task Endpoints_list_inspect_redrive_by_id_and_purge_outbox_dead_letters()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var ids = CreateIds(3);

        foreach (var id in ids)
        {
            await InsertDead(source, id);
        }

        await using var app = await StartApp(source);
        using var client = app.GetTestClient();

        using var sources = JsonDocument.Parse(await client.GetStringAsync("/manage"));
        var listed = sources.RootElement.EnumerateArray().Single();
        await Assert.That(listed.GetProperty("id").GetString()).IsEqualTo("orders");
        await Assert.That(listed.GetProperty("destination").GetString()).IsEqualTo("orders");

        using var first = await Peek(client, "&maxMessages=2");
        await Assert.That(MessageIds(first)).IsEquivalentTo([ids[0].ToString(), ids[1].ToString()], CollectionOrdering.Matching);
        await Assert.That(first.RootElement.GetProperty("messages")[0].GetProperty("body").GetBytesFromBase64())
            .IsEquivalentTo(new byte[] { 0, 255, 1 }, CollectionOrdering.Matching);
        var cursor = first.RootElement.GetProperty("nextCursor").GetString();
        using var second = await Peek(client, $"&maxMessages=2&cursor={cursor}");
        await Assert.That(MessageIds(second)).IsEquivalentTo([ids[2].ToString()], CollectionOrdering.Matching);

        await Assert.That(await Post(client, "redrive", $$"""{"source":"orders","messageIds":["{{ids[1]}}"]}""")).IsEqualTo(1);
        var pending = new OutboxRecord[3];
        var store = new PostgreSqlOutboxStore(source, s_options);
        await Assert.That(await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), pending, default)).IsEqualTo(1);
        await Assert.That(pending[0].Id).IsEqualTo(ids[1]);
        await Assert.That(pending[0].Attempts).IsEqualTo(0);

        using var remaining = await Peek(client);
        await Assert.That(MessageIds(remaining)).IsEquivalentTo([ids[0].ToString(), ids[2].ToString()], CollectionOrdering.Matching);

        await Assert.That(await Post(client, "purge", """{"source":"orders"}""")).IsEqualTo(2);
        using var empty = await Peek(client);
        await Assert.That(MessageIds(empty)).IsEmpty();
        // Purge discards dead rows only. The redriven row stays pending for the workers.
        await Assert.That(await store.ReadPendingAsync(new(null, DateTimeOffset.UtcNow), pending, default)).IsEqualTo(1);
    }

    [Test]
    public async Task Redrive_from_a_cursor_reaches_a_message_beyond_the_first_100_and_leaves_the_others()
    {
        await using var fixture = new PostgreSqlFixture();
        await fixture.StartAsync();
        await using var source = NpgsqlDataSource.Create(fixture.ConnectionString);
        await PostgreSqlOutboxStoreTests.CreateSchema(source);
        var ids = CreateIds(102);
        await InsertDead(source, ids[0]);
        await CopyDead(source, ids[0], ids[1..]);
        await using var app = await StartApp(source);
        using var client = app.GetTestClient();
        using var first = await Peek(client, "&maxMessages=100");
        var cursor = first.RootElement.GetProperty("nextCursor").GetString();

        await Assert.That(await Post(client, "redrive", $$"""{"source":"orders","maxMessages":100,"messageIds":["{{ids[101]}}"]}""")).IsEqualTo(0);
        await Assert.That(await Post(client, "redrive", $$"""{"source":"orders","maxMessages":100,"messageIds":["{{ids[101]}}"],"cursor":"{{cursor}}"}""")).IsEqualTo(1);

        using var unchanged = await Peek(client, "&maxMessages=100");
        await Assert.That(MessageIds(unchanged)).IsEquivalentTo(MessageIds(first), CollectionOrdering.Matching);
        using var rest = await Peek(client, $"&maxMessages=100&cursor={cursor}");
        await Assert.That(MessageIds(rest)).IsEquivalentTo([ids[100].ToString()], CollectionOrdering.Matching);

        using var invalid = new StringContent("""{"source":"orders","cursor":"bad"}""", Encoding.UTF8, "application/json");
        using var rejected = await client.PostAsync("/manage/redrive", invalid);
        await Assert.That(rejected.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(await rejected.Content.ReadAsStringAsync()).Contains("dead-letter cursor");
    }

    // Distinct timestamps make the version 7 IDs sort in creation order.
    private static Guid[] CreateIds(int count)
    {
        var start = DateTimeOffset.UtcNow;
        return [.. Enumerable.Range(0, count).Select(index => Guid.CreateVersion7(start.AddMilliseconds(index)))];
    }

    private static async Task InsertDead(NpgsqlDataSource source, Guid id)
    {
        var now = DateTimeOffset.UtcNow;
        await PostgreSqlOutboxStoreTests.Insert(source, s_options, id, now);

        // The shared helper sets an ordering key. Unordered rows have none.
        await using (var unordered = source.CreateCommand("UPDATE relayer_outbox SET ordering_key = NULL"))
        {
            await unordered.ExecuteNonQueryAsync();
        }

        var store = new PostgreSqlOutboxStore(source, s_options);
        var claim = new OutboxClaim(id, Guid.NewGuid());
        await Assert.That(await store.TryClaimAsync(claim, now, now.AddMinutes(1), default)).IsTrue();
        // 2 means that the row moved to the dead table.
        await Assert.That(await store.RecordDispatchFailureAsync(claim, "broker failed", now, default)).IsEqualTo(2);
    }

    private static async Task CopyDead(NpgsqlDataSource source, Guid original, Guid[] copies)
    {
        await using var command = source.CreateCommand("""
            INSERT INTO relayer_outbox_dead (id, transport, destination, message_type, headers, body, created_at, attempts, last_error, tenant_id, failed_at)
            SELECT copy, transport, destination, message_type, headers, body, created_at, attempts, last_error, tenant_id, failed_at
            FROM relayer_outbox_dead CROSS JOIN unnest(@copies) AS copy WHERE id = @original
            """);
        command.Parameters.AddWithValue("copies", NpgsqlDbType.Array | NpgsqlDbType.Uuid, copies);
        command.Parameters.AddWithValue("original", original);
        await Assert.That(await command.ExecuteNonQueryAsync()).IsEqualTo(copies.Length);
    }

    private static async Task<WebApplication> StartApp(NpgsqlDataSource source)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseTestServer();
        builder.Services.AddRelayerPostgreSqlDeadLetters("orders", source, s_options);
        var app = builder.Build();
        app.MapRelayerDeadLetters("orders", "/manage");
        await app.StartAsync();
        return app;
    }

    private static async Task<JsonDocument> Peek(HttpClient client, string query = "")
    {
        return JsonDocument.Parse(await client.GetStringAsync("/manage/messages?source=orders" + query));
    }

    private static string[] MessageIds(JsonDocument page)
    {
        return [.. page.RootElement.GetProperty("messages").EnumerateArray().Select(message => message.GetProperty("messageId").GetString()!)];
    }

    private static async Task<int> Post(HttpClient client, string route, string json)
    {
        using var content = new StringContent(json, Encoding.UTF8, "application/json");
        using var response = await client.PostAsync("/manage/" + route, content);
        response.EnsureSuccessStatusCode();
        using var result = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return result.RootElement.GetProperty("affectedMessages").GetInt32();
    }
}
