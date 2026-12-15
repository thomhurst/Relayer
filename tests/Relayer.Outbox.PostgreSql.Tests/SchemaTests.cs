using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.MySql;
using Relayer.Outbox.PostgreSql;
using Relayer.Outbox.SqlServer;
using Relayer.Tool;

namespace Relayer.Outbox.PostgreSql.Tests;

public class SchemaTests
{
    [Test]
    public async Task EF_migration_rejects_other_database_providers()
    {
        var migration = new MigrationBuilder("Microsoft.EntityFrameworkCore.SqlServer");
        await Assert.That(() => migration.CreateRelayerPostgreSqlSchema()).Throws<InvalidOperationException>();
        await Assert.That(migration.Operations.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Cli_and_EF_migration_use_the_same_embedded_script()
    {
        var options = new PostgreSqlOutboxOptions { Schema = "a\";--{{schema}}", TablePrefix = "{{outbox}}_" };
        var script = PostgreSqlOutboxSchema.CreateScript(options);
        using var output = new StringWriter();
        using var error = new StringWriter();
        var exit = RelayerCommand.Run(["db", "script", "--provider", "postgres", "--schema", options.Schema,
            "--prefix", options.TablePrefix], output, error);
        await Assert.That(exit).IsEqualTo(0);
        await Assert.That(output.ToString()).IsEqualTo(script);
        await Assert.That(error.ToString()).IsEqualTo("");
        await Assert.That(script).Contains("seq bigint GENERATED ALWAYS AS IDENTITY");
        await Assert.That(script).Contains("(lane, seq)");
        await Assert.That(script).Contains("\"a\"\";--{{schema}}\".\"{{outbox}}_outbox\"");

        var migration = new MigrationBuilder("Npgsql.EntityFrameworkCore.PostgreSQL");
        migration.CreateRelayerPostgreSqlSchema(options);
        await Assert.That(migration.Operations.Count).IsEqualTo(1);
        await Assert.That(((SqlOperation)migration.Operations[0]).Sql).IsEqualTo(script);
        await Assert.That(((SqlOperation)migration.Operations[0]).SuppressTransaction).IsFalse();
    }

    [Test]
    [Arguments("")]
    [Arguments("bad\0schema")]
    [Arguments("abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijkl")]
    [Arguments("éééééééééééééééééééééééééééééééé")]
    public async Task Invalid_schema_identifiers_fail_before_emitting_SQL(string schema)
    {
        await Assert.That(() => PostgreSqlOutboxSchema.CreateScript(new PostgreSqlOutboxOptions { Schema = schema }))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task Generated_index_names_cannot_be_silently_truncated()
    {
        await Assert.That(() => PostgreSqlOutboxSchema.CreateScript(new PostgreSqlOutboxOptions { TablePrefix = new string('x', 44) }))
            .Throws<ArgumentException>();
        await Assert.That(() => PostgreSqlOutboxSchema.CreateScript(new PostgreSqlOutboxOptions { TablePrefix = null! }))
            .Throws<ArgumentNullException>();
    }

    [Test]
    public async Task Cli_prints_each_provider_script_with_default_options()
    {
        (string Provider, string Script)[] cases =
        [
            ("postgres", PostgreSqlOutboxSchema.CreateScript()),
            ("sqlserver", SqlServerOutboxSchema.CreateScript()),
            ("mysql", MySqlOutboxSchema.CreateScript())
        ];

        foreach (var (provider, script) in cases)
        {
            await AssertScriptAsync(["db", "script", "--provider", provider], script);
        }
    }

    [Test]
    public async Task Cli_applies_the_schema_and_prefix_to_the_SQL_Server_script()
    {
        var options = new SqlServerOutboxOptions { Schema = "a]';--", TablePrefix = "orders_" };

        await AssertScriptAsync(
            ["db", "script", "--provider", "sqlserver", "--schema", options.Schema, "--prefix", options.TablePrefix],
            SqlServerOutboxSchema.CreateScript(options));
    }

    [Test]
    public async Task Cli_applies_the_prefix_to_the_MySQL_script()
    {
        var options = new MySqlOutboxOptions { TablePrefix = "orders`_" };

        await AssertScriptAsync(
            ["db", "script", "--provider", "mysql", "--prefix", options.TablePrefix],
            MySqlOutboxSchema.CreateScript(options));
    }

    [Test]
    [Arguments("messaging")]
    [Arguments("")]
    public async Task Cli_rejects_a_schema_for_MySQL(string schema)
    {
        await AssertFailureAsync(["db", "script", "--provider", "mysql", "--schema", schema],
            "--schema is not supported with --provider mysql.");
    }

    [Test]
    [Arguments("postgres", 64)]
    [Arguments("sqlserver", 129)]
    [Arguments("mysql", 53)]
    public async Task Cli_rejects_identifiers_that_are_too_long_for_the_provider(string provider, int prefixLength)
    {
        await AssertFailureAsync(["db", "script", "--provider", provider, "--prefix", new string('x', prefixLength)],
            "identifiers");
    }

    [Test]
    [Arguments("sqlite")]
    [Arguments("Postgres")]
    public async Task Cli_lists_the_supported_providers_for_an_unknown_provider(string provider)
    {
        await AssertFailureAsync(["db", "script", "--provider", provider],
            $"Unknown provider: {provider}. Supported --provider values: postgres, sqlserver, mysql.");
    }

    [Test]
    public async Task Cli_lists_the_supported_providers_when_none_is_given()
    {
        await AssertFailureAsync(["db", "script"],
            "Missing --provider. Supported --provider values: postgres, sqlserver, mysql.");
    }

    [Test]
    public async Task Cli_help_lists_every_schema_provider()
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        await Assert.That(RelayerCommand.Run(["--help"], output, error)).IsEqualTo(0);
        await Assert.That(output.ToString()).Contains("db script --provider postgres [--schema public] [--prefix relayer_]");
        await Assert.That(output.ToString()).Contains("db script --provider sqlserver [--schema dbo] [--prefix relayer_]");
        await Assert.That(output.ToString()).Contains("db script --provider mysql [--prefix relayer_]");
        await Assert.That(error.ToString()).IsEqualTo("");
    }

    [Test]
    [Arguments("--schema", "--prefix")]
    [Arguments("--prefix", "--schema")]
    public async Task Script_option_followed_by_a_flag_is_incomplete(string option, string nextOption)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        await Assert.That(RelayerCommand.Run(["db", "script", "--provider", "postgres", option, nextOption], output, error))
            .IsEqualTo(1);
        await Assert.That(output.ToString()).IsEqualTo("");
        await Assert.That(error.ToString()).Contains($"Unknown, repeated or incomplete option: {option}");
    }

    [Test]
    public async Task Invalid_cli_arguments_emit_no_SQL()
    {
        string[][] cases = [[], ["db"], ["db", "script"], ["db", "script", "--provider"],
            ["db", "script", "--unknown", "x"], ["db", "script", "--provider", "postgres", "--provider", "postgres"],
            ["db", "script", "--provider", "postgres", "--schema", ""]];

        foreach (var args in cases)
        {
            using var output = new StringWriter();
            using var error = new StringWriter();
            await Assert.That(RelayerCommand.Run(args, output, error)).IsEqualTo(1);
            await Assert.That(output.ToString()).IsEqualTo("");
        }
    }

    private static async Task AssertScriptAsync(string[] args, string script)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        await Assert.That(RelayerCommand.Run(args, output, error)).IsEqualTo(0);
        await Assert.That(output.ToString()).IsEqualTo(script);
        await Assert.That(error.ToString()).IsEqualTo("");
    }

    private static async Task AssertFailureAsync(string[] args, string message)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        await Assert.That(RelayerCommand.Run(args, output, error)).IsEqualTo(1);
        await Assert.That(output.ToString()).IsEqualTo("");
        await Assert.That(error.ToString()).Contains(message);
    }
}
