using System.Text;

namespace Relayer.Outbox.PostgreSql;

/// <summary>Creates the shared PostgreSQL outbox, dead outbox, sent metadata, inbox and lease tables.</summary>
public static class PostgreSqlOutboxSchema
{
    /// <summary>Returns idempotent SQL for a new schema. This does not upgrade existing table definitions.</summary>
    /// <remarks>Null schema means public. Identifiers are quoted and must fit PostgreSQL's 63-byte limit.</remarks>
    public static string CreateScript(PostgreSqlOutboxOptions? options = null)
    {
        return Render("Schema.sql", options);
    }

    /// <summary>Returns SQL to upgrade a pre-sequence outbox table. Stop writers and dispatchers first.</summary>
    /// <remarks>Existing rows retain their former UUID order; historical insertion order cannot be recovered.
    /// The script skips tables that already have the insert-sequence identity column.
    /// Run in an application-owned migration transaction before starting upgraded workers.</remarks>
    public static string CreateInsertSequenceMigrationScript(PostgreSqlOutboxOptions? options = null)
    {
        var body = Render("InsertSequenceMigration.sql", options);
        var delimiter = "$relayer$";

        // Quoted identifiers can contain the delimiter, so choose it after rendering the body.
        while (body.Contains(delimiter, StringComparison.Ordinal))
        {
            delimiter = delimiter.Insert(delimiter.Length - 1, "_");
        }

        return $"DO {delimiter}\n{body}{delimiter};\n";
    }

    private static string Render(string resource, PostgreSqlOutboxOptions? options)
    {
        options ??= new PostgreSqlOutboxOptions();
        var schema = QuoteIdentifier(options.Schema ?? "public");
        ArgumentNullException.ThrowIfNull(options.TablePrefix);
        using var stream = typeof(PostgreSqlOutboxSchema).Assembly.GetManifestResourceStream(
            "Relayer.Outbox.PostgreSql." + resource)!;
        using var reader = new StreamReader(stream);
        var template = reader.ReadToEnd();

        // Replace template tokens in one pass: identifiers may themselves contain token-like text.
        var result = new StringBuilder(template.Length);

        for (var position = 0; position < template.Length;)
        {
            var start = template.IndexOf("{{", position, StringComparison.Ordinal);

            if (start < 0)
            {
                result.Append(template, position, template.Length - position);
                break;
            }

            result.Append(template, position, start - position);
            var end = template.IndexOf("}}", start, StringComparison.Ordinal);
            var token = template[(start + 2)..end];
            result.Append(token switch
            {
                "schema" => schema,
                "outbox_literal" => "E'" + (schema + "." + QuoteIdentifier(options.TablePrefix + "outbox"))
                    .Replace("\\", "\\\\", StringComparison.Ordinal)
                    .Replace("'", "''", StringComparison.Ordinal) + "'",
                _ => QuoteIdentifier(options.TablePrefix + token)
            });
            position = end + 2;
        }

        return result.ToString();
    }

    internal static void ValidateIdentifiers(string? schema, string tablePrefix)
    {
        ValidateIdentifier(schema ?? "public", 0);
        ArgumentNullException.ThrowIfNull(tablePrefix);
        // Longest suffix in the schema, measured in ASCII bytes or UTF-16 code units.
        ValidateIdentifier(tablePrefix, "outbox_unordered_idx".Length);
    }

    private static void ValidateIdentifier(string identifier, int suffixLength)
    {
        if ((identifier.Length == 0 && suffixLength == 0) || identifier.Contains('\0') || Encoding.UTF8.GetByteCount(identifier) > 63 - suffixLength)
        {
            throw new ArgumentException("PostgreSQL identifiers must be nonempty, contain no NUL, and fit in 63 UTF-8 bytes.", nameof(identifier));
        }
    }

    internal static string QuoteIdentifier(string identifier)
    {
        ValidateIdentifier(identifier, 0);
        return "\"" + identifier.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
    }
}
