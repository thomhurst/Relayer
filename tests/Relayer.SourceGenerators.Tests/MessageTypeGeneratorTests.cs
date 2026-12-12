using System.Reflection;
using System.Runtime.Loader;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Relayer.SourceGenerators;
using Relayer.Transports;

namespace Relayer.SourceGenerators.Tests;

public class MessageTypeGeneratorTests
{
    [Test]
    [Arguments("System.Obsolete", "CS0612")]
    [Arguments("System.Obsolete(\"Use OrderV2.\")", "CS0618")]
    [Arguments("System.Obsolete(\"Use OrderV2.\", DiagnosticId = \"ORD001\")", "ORD001")]
    [Arguments("System.Obsolete(\"Use OrderV2.\", DiagnosticId = \"class\")", "class")]
    [Arguments("System.Obsolete(\"Use OrderV2.\", false, DiagnosticId = \"ORD006\")", "ORD006")]
    public async Task Obsolete_messages_keep_registration_and_json_metadata(string attribute, string diagnosticId)
    {
        var compilation = CreateCompilation("LegacyOrderConsumer", $$"""
            [assembly: Relayer.GenerateMessageTypes("AddOrderMessages")]
            [{{attribute}}]
            [Relayer.Message("order", Version = 1)] public sealed record OrderV1(int Id);
            [Relayer.Message("order", Version = 2)] public sealed record OrderV2(int Id);
            """);
        var output = Generate(compilation.WithOptions(compilation.Options.WithGeneralDiagnosticOption(ReportDiagnostic.Error)));
        await Assert.That(string.Join("\n", output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)))
            .IsEqualTo("");

        var generated = string.Join("\n", output.SyntaxTrees.Skip(1).Select(tree => tree.ToString()));
        await Assert.That(generated).Contains("Add<global::OrderV1>(\"order\", 1)");
        await Assert.That(generated).Contains("JsonSerializable(typeof(global::OrderV1)");
        using var image = new MemoryStream();
        await Assert.That(output.Emit(image).Success).IsTrue();

        var usage = CSharpSyntaxTree.ParseText("public class Usage { public static System.Type LegacyOrder => typeof(OrderV1); }",
            path: "Usage.cs");
        var diagnostic = output.AddSyntaxTrees(usage).GetDiagnostics().Single(d => d.Severity == DiagnosticSeverity.Error);
        await Assert.That(diagnostic.Id).IsEqualTo(diagnosticId);
        await Assert.That(diagnostic.Location.SourceTree).IsEqualTo(usage);
    }

    [Test]
    [Arguments("System.Obsolete(\"Use OrderV2.\", true, DiagnosticId = \"ORD002\")", "ORD002", false)]
    [Arguments("System.Obsolete(\"Use OrderV2.\", DiagnosticId = \"ORD003, CS0618\")", "ORD003, CS0618", true)]
    public async Task Obsolete_messages_with_error_level_or_non_identifier_ids_keep_diagnostics(
        string attribute, string diagnosticId, bool warningAsError)
    {
        var compilation = CreateCompilation("LegacyOrderDiagnostics", $$"""
            [{{attribute}}]
            [Relayer.Message("order", Version = 1)] public sealed record OrderV1(int Id);
            """);
        var output = Generate(compilation.WithOptions(compilation.Options.WithGeneralDiagnosticOption(ReportDiagnostic.Error)));

        var errors = output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToArray();
        await Assert.That(errors.Length).IsGreaterThan(0);
        await Assert.That(errors.All(d => d.Id == diagnosticId && d.IsWarningAsError == warningAsError)).IsTrue();
    }

    [Test]
    public async Task Obsolete_containing_types_keep_nested_message_registration_and_json_metadata()
    {
        var compilation = CreateCompilation("LegacyNestedOrderConsumer", """
            [System.Obsolete("Use OrderV2.", DiagnosticId = "ORD004")]
            public static class Legacy
            {
                [System.Obsolete("Use OrderV2.", DiagnosticId = "ORD005")]
                [Relayer.Message("order", Version = 1)] public sealed record OrderV1(int Id);
            }

            [Relayer.Message("order", Version = 2)] public sealed record OrderV2(int Id);
            """);
        var output = Generate(compilation.WithOptions(compilation.Options.WithGeneralDiagnosticOption(ReportDiagnostic.Error)));

        await Assert.That(string.Join("\n", output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)))
            .IsEqualTo("");
    }

    [Test]
    [Arguments("null", false)]
    [Arguments("null!", false)]
    [Arguments("null", true)]
    [Arguments("null!", true)]
    public async Task Null_message_names_report_diagnostic_and_preserve_valid_output(string name, bool includeValid)
    {
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
        references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
        var source = $"#nullable enable\n[Relayer.Message({name})] public sealed record InvalidOrder(int Id);"
            + (includeValid ? "\n[Relayer.Message(\"orders.valid\")] public sealed record ValidOrder(int Id);" : "");
        var tree = CSharpSyntaxTree.ParseText(source, path: "Messages.cs");
        var compilation = CSharpCompilation.Create("NullMessageConsumer", [tree], references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);

        await Assert.That(diagnostics.Length).IsEqualTo(1);
        var diagnostic = diagnostics[0];
        await Assert.That(diagnostic.Id).IsEqualTo("RLYM005");
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
        await Assert.That(diagnostic.GetMessage()).Contains("cannot be null");
        await Assert.That(diagnostic.Location.GetLineSpan().Path).IsEqualTo("Messages.cs");
        await Assert.That(tree.GetText().ToString(diagnostic.Location.SourceSpan)).IsEqualTo($"Relayer.Message({name})");
        await Assert.That(diagnostic.Descriptor.HelpLinkUri)
            .IsEqualTo("https://relayer.tomlonghurst.dev/docs/reference/diagnostics#rlym005");
        await Assert.That(string.Join("\n", output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)))
            .IsEqualTo("");
        var generated = UserFacingSource(driver);
        await Assert.That(generated).DoesNotContain("InvalidOrder");

        if (includeValid)
        {
            await Assert.That(generated).Contains("Add<global::ValidOrder>(\"orders.valid\", 1)");
            await Assert.That(generated).Contains("typeof(global::ValidOrder)");
        }
        else
        {
            await Assert.That(generated).IsEqualTo("");
        }
    }

    [Test]
    [Arguments("\"\"", "RLYM006")]
    [Arguments("\"   \"", "RLYM006")]
    [Arguments("\"\\t\\r\\n\\u2003\"", "RLYM006")]
    [Arguments("\"orders.placed\", Version = 0", "RLYM007")]
    [Arguments("\"orders.placed\", Version = -1", "RLYM007")]
    public async Task Invalid_identity_constants_are_diagnosed_and_excluded(string arguments, string diagnosticId)
    {
        foreach (var includeValid in new[] { false, true })
        {
            var source = $"[Relayer.Message({arguments})] public sealed record Invalid(int Id);";

            if (includeValid)
            {
                source += "[Relayer.Message(\" valid \")] public sealed record Valid(int Id);";
            }

            var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
                .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
            references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
            var tree = CSharpSyntaxTree.ParseText(source, path: "Message.cs");
            var compilation = CSharpCompilation.Create("InvalidIdentityConsumer", [tree], references,
                new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
            GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
            driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);

            await Assert.That(diagnostics.Length).IsEqualTo(1);
            var diagnostic = diagnostics[0];
            await Assert.That(diagnostic.Id).IsEqualTo(diagnosticId);
            await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
            await Assert.That(tree.GetText().ToString(diagnostic.Location.SourceSpan))
                .IsEqualTo($"Relayer.Message({arguments})");
            await Assert.That(diagnostic.Descriptor.HelpLinkUri)
                .IsEqualTo($"https://relayer.tomlonghurst.dev/docs/reference/diagnostics#{diagnosticId.ToLowerInvariant()}");
            var generated = UserFacingSource(driver);
            await Assert.That(generated).DoesNotContain("global::Invalid");

            if (includeValid)
            {
                await Assert.That(generated).Contains("Add<global::Valid>(\" valid \", 1)");
                await Assert.That(generated).Contains("typeof(global::Valid)");
            }
            else
            {
                await Assert.That(generated).IsEqualTo("");
            }

            await Assert.That(string.Join("\n", output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)))
                .IsEqualTo("");
        }
    }

    [Test]
    public async Task Inaccessible_messages_are_diagnosed_without_generated_source_errors()
    {
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
        references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
        var tree = CSharpSyntaxTree.ParseText("""
            public class Container
            {
                [Relayer.Message("private")] private sealed record Hidden(int Value);
                [Relayer.Message("protected")] protected sealed record Protected(int Value);
                private class HiddenContainer
                {
                    [Relayer.Message("container")] public sealed record Nested(int Value);
                }
                [Relayer.Message("internal")] internal sealed record ValidNested(int Value);
            }
            [Relayer.Message("local")] file sealed record Local(int Value);
            file class LocalContainer
            {
                [Relayer.Message("local-container")] public sealed record Nested(int Value);
            }
            [Relayer.Message("public")] public sealed record ValidPublic(int Value);
            [Relayer.Message("internal-root")] internal sealed record ValidInternal(int Value);
            """);
        var compilation = CSharpCompilation.Create("AccessibleMessages", [tree], references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);
        await Assert.That(diagnostics.Length).IsEqualTo(5);

        foreach (var diagnostic in diagnostics)
        {
            await Assert.That(diagnostic.Id).IsEqualTo("RLYM002");
            await Assert.That(diagnostic.Location.SourceSpan.Length > 0).IsTrue();
            await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
            await Assert.That(diagnostic.Descriptor.HelpLinkUri)
                .IsEqualTo("https://relayer.tomlonghurst.dev/docs/reference/diagnostics#rlym002");
        }

        await Assert.That(string.Join("\n", output.GetDiagnostics()
            .Where(d => d.Severity == DiagnosticSeverity.Error))).IsEqualTo("");
        var sources = string.Join("\n", driver.GetRunResult().GeneratedTrees.Select(t => t.ToString()));
        await Assert.That(sources).Contains("Add<global::Container.ValidNested>");
        await Assert.That(sources).Contains("Add<global::ValidPublic>");
        await Assert.That(sources).Contains("Add<global::ValidInternal>");
    }

    [Test]
    public async Task Static_messages_are_diagnosed_without_generated_source_errors()
    {
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
        references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
        var tree = CSharpSyntaxTree.ParseText("""
            [Relayer.Message("static")]
            public static class InvalidMessage { }
            [Relayer.Message("ordinary")]
            public sealed record OrdinaryMessage(int Value);
            public static class Container
            {
                [Relayer.Message("nested")]
                public sealed record NestedMessage(int Value);
            }
            """);
        var compilation = CSharpCompilation.Create("StaticMessages", [tree], references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        var diagnostic = diagnostics[0];
        await Assert.That(diagnostic.Id).IsEqualTo("RLYM004");
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
        await Assert.That(diagnostic.Location.GetLineSpan().Path).IsEqualTo(tree.FilePath);
        await Assert.That(tree.GetText().ToString(diagnostic.Location.SourceSpan).ReplaceLineEndings("\n"))
            .IsEqualTo("[Relayer.Message(\"static\")]\npublic static class InvalidMessage { }");
        await Assert.That(diagnostic.Descriptor.HelpLinkUri)
            .IsEqualTo("https://relayer.tomlonghurst.dev/docs/reference/diagnostics#rlym004");
        await Assert.That(diagnostic.GetMessage()).Contains("non-static");
        await Assert.That(string.Join("\n", output.GetDiagnostics()
            .Where(d => d.Severity == DiagnosticSeverity.Error))).IsEqualTo("");
        var sources = string.Join("\n", driver.GetRunResult().GeneratedTrees.Select(t => t.ToString()));
        await Assert.That(sources).DoesNotContain("global::InvalidMessage");
        await Assert.That(sources).Contains("Add<global::OrdinaryMessage>");
        await Assert.That(sources).Contains("Add<global::Container.NestedMessage>");
        await Assert.That(sources).Contains("typeof(global::OrdinaryMessage)");
        await Assert.That(sources).Contains("typeof(global::Container.NestedMessage)");
    }

    [Test]
    [Arguments("public ref struct StackMessage { public int Value { get; set; } }")]
    [Arguments("public readonly ref struct StackMessage { public int Value { get; } }")]
    public async Task Ref_like_messages_are_diagnosed_and_excluded_without_breaking_valid_messages(string declaration)
    {
        var source = """
            [Relayer.Message("stack")]
            DECLARATION
            [Relayer.Message("ordinary")]
            public struct OrdinaryMessage { public int Value { get; set; } }
            [Relayer.Message("record")]
            public sealed record RecordMessage(int Value);
            """.Replace("DECLARATION", declaration);
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
        references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
        var tree = CSharpSyntaxTree.ParseText(source, path: "Messages.cs");
        var compilation = CSharpCompilation.Create("MessageConsumer", [tree], references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);

        var diagnostic = diagnostics.Single();
        await Assert.That(diagnostic.Id).IsEqualTo("RLYM003");
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
        await Assert.That(diagnostic.Location.GetLineSpan().Path).IsEqualTo("Messages.cs");
        await Assert.That(source.Substring(diagnostic.Location.SourceSpan.Start, diagnostic.Location.SourceSpan.Length))
            .IsEqualTo("StackMessage");
        await Assert.That(diagnostic.GetMessage()).Contains("ordinary struct, class or record");
        await Assert.That(diagnostic.Descriptor.HelpLinkUri)
            .IsEqualTo("https://relayer.tomlonghurst.dev/docs/reference/diagnostics#rlym003");
        var generated = string.Join("\n", driver.GetRunResult().GeneratedTrees.Select(t => t.ToString()));
        await Assert.That(generated).DoesNotContain("StackMessage");
        await Assert.That(generated).Contains("MessageTypes.Add<global::OrdinaryMessage>");
        await Assert.That(generated).Contains("MessageTypes.Add<global::RecordMessage>");
        await Assert.That(generated).Contains("JsonTypeInfo<global::OrdinaryMessage>");
        await Assert.That(generated).Contains("JsonTypeInfo<global::RecordMessage>");
        await Assert.That(string.Join("\n", output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)))
            .IsEqualTo("");
        using var image = new MemoryStream();
        await Assert.That(output.Emit(image).Success).IsTrue();
    }

    [Test]
    public async Task Embedded_json_diagnostics_keep_the_relayer_message_location()
    {
        var compilation = CreateCompilation("JsonDiagnostics", """
            using System.Text.Json.Serialization;
            [JsonSerializable(typeof(AuditPayload))]
            internal partial class ApplicationJsonContext : JsonSerializerContext;
            public sealed class AuditPayload { [JsonInclude] private int AuditNumber { get; set; } }

            [Relayer.Message("order")]
            public sealed class Order { [JsonInclude] private int OrderNumber { get; set; } }
            """);
        var original = compilation.SyntaxTrees.Single();
        var tree = original.WithFilePath("MessagesAndContext.cs");
        compilation = compilation.ReplaceSyntaxTree(original, tree);

        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver.RunGeneratorsAndUpdateCompilation(compilation, out _, out var diagnostics);

        var diagnostic = diagnostics.Single();
        await Assert.That(diagnostic.Id).IsEqualTo("SYSLIB1038");
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Warning);
        await Assert.That(diagnostic.GetMessage()).Contains("OrderNumber");
        await Assert.That(diagnostic.Location.GetLineSpan().Path).IsEqualTo(tree.FilePath);
        await Assert.That(tree.GetText().ToString(diagnostic.Location.SourceSpan)).IsEqualTo("OrderNumber");
    }

    [Test]
    public async Task Pinned_json_generator_is_embedded_and_generates_compilable_metadata_after_reload()
    {
        // The pinned implementation must travel with each generator binary, rather
        // than being resolved by name from the compiler server's analyzer dependencies.
        await Assert.That(typeof(MessageTypeGenerator).Assembly.GetReferencedAssemblies()
            .Any(a => a.Name == "System.Text.Json.SourceGeneration")).IsFalse();
        await Assert.That(typeof(MessageTypeGenerator).Assembly.GetManifestResourceNames())
            .Contains("Relayer.System.Text.Json.SourceGeneration.dll");

        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
        references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
        var compilation = CSharpCompilation.Create("MessageConsumer",
            [CSharpSyntaxTree.ParseText("""
                [Relayer.Message("order")]
                public sealed record Order(int Id);
                """)], references, new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var competingGenerator = CSharpCompilation.Create("System.Text.Json.SourceGeneration",
            [CSharpSyntaxTree.ParseText("""
                [assembly: System.Reflection.AssemblyVersion("11.0.0.0")]
                namespace System.Text.Json.SourceGeneration;
                public sealed class JsonSourceGenerator : Microsoft.CodeAnalysis.IIncrementalGenerator
                {
                    public void Initialize(Microsoft.CodeAnalysis.IncrementalGeneratorInitializationContext context)
                        => throw new System.InvalidOperationException("Competing generator selected");
                }
                """)], references, new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var competingImage = new MemoryStream();
        await Assert.That(competingGenerator.Emit(competingImage).Success).IsTrue();

        // Model a compiler analyzer loader that resolves the dependency to a newer
        // implementation, including after reloading the rebuilt Relayer assembly.
        for (var reload = 0; reload < 2; reload++)
        {
            var loader = new CompetingGeneratorLoadContext(competingImage.ToArray());
            using var image = File.OpenRead(typeof(MessageTypeGenerator).Assembly.Location);
            var assembly = loader.LoadFromStream(image);
            var generator = (IIncrementalGenerator)Activator.CreateInstance(
                assembly.GetType(typeof(MessageTypeGenerator).FullName!)!)!;
            GeneratorDriver driver = CSharpGeneratorDriver.Create(generator);
            driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);
            await Assert.That(diagnostics.Any(d => d.Severity == DiagnosticSeverity.Error)).IsFalse();
            var errors = output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error);
            await Assert.That(string.Join("\n", errors)).IsEqualTo("");
            var sources = string.Join("\n", driver.GetRunResult().GeneratedTrees.Select(t => t.ToString()));
            await Assert.That(sources).Contains("System.Text.Json.SourceGeneration");
            await Assert.That(sources).DoesNotContain("TypeClassifierFactory");
        }
    }

    [Test]
    [Arguments("public sealed record Order<T>(T Value);", "Order<T>")]
    [Arguments("public class Container<T> { [Relayer.Message(\"invalid\")] public sealed record Order(int Value); }", "Container<T>.Order")]
    [Arguments("public class Outer<T> { public class Inner { [Relayer.Message(\"invalid\")] public sealed record Order(int Value); } }", "Outer<T>.Inner.Order")]
    public async Task Open_generic_messages_report_diagnostic_without_emitting_invalid_references(string declaration, string typeName)
    {
        var source = (declaration.StartsWith("public sealed", StringComparison.Ordinal)
            ? "[Relayer.Message(\"invalid\")] " : "") + declaration + """

            [Relayer.Message("concrete")]
            public sealed record Concrete(int Value);
            """;
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
        references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
        var tree = CSharpSyntaxTree.ParseText(source);
        var compilation = CSharpCompilation.Create("GenericMessageConsumer", [tree], references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);

        await Assert.That(diagnostics.Length).IsEqualTo(1);
        var diagnostic = diagnostics[0];
        await Assert.That(diagnostic.Id).IsEqualTo("RLYM001");
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
        await Assert.That(diagnostic.Location.GetLineSpan()).IsEqualTo(tree.GetLineSpan(diagnostic.Location.SourceSpan));
        await Assert.That(tree.GetText().ToString(diagnostic.Location.SourceSpan)).Contains("record Order");
        await Assert.That(diagnostic.GetMessage()).Contains(typeName);
        await Assert.That(diagnostic.Descriptor.HelpLinkUri)
            .IsEqualTo("https://relayer.tomlonghurst.dev/docs/reference/diagnostics#rlym001");
        await Assert.That(string.Join("\n", output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)))
            .IsEqualTo("");
        var generated = string.Join("\n", driver.GetRunResult().GeneratedTrees.Select(t => t.ToString()));
        await Assert.That(generated).DoesNotContain(typeName);
        await Assert.That(generated).Contains("Add<global::Concrete>(\"concrete\", 1)");
        await Assert.That(generated).Contains("typeof(global::Concrete)");
        using var image = new MemoryStream();
        await Assert.That(output.Emit(image).Success).IsTrue();
    }

    [Test]
    public async Task Unchanged_open_generic_declarations_reuse_incremental_models_after_tree_replacement()
    {
        const string Source = "[Relayer.Message(\"invalid\")] public sealed record Order<T>(T Value);";
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
        references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
        var tree = CSharpSyntaxTree.ParseText(Source, path: "Message.cs");
        var compilation = CSharpCompilation.Create("IncrementalMessageConsumer", [tree], references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            [new MessageTypeGenerator().AsSourceGenerator()],
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));
        driver = driver.RunGenerators(compilation);
        compilation = compilation.ReplaceSyntaxTree(tree, CSharpSyntaxTree.ParseText(Source, path: "Message.cs"));
        driver = driver.RunGenerators(compilation);

        var result = driver.GetRunResult().Results.Single();
        var output = result.TrackedSteps["MessageDeclarations"].Single().Outputs.Single();
        await Assert.That(output.Reason).IsEqualTo(IncrementalStepRunReason.Cached);
        await Assert.That(result.Diagnostics.Single().Location.GetLineSpan().Path).IsEqualTo("Message.cs");
    }

    [Test]
    [Arguments("orders.placed")]
    [Arguments("orders\nplaced")]
    [Arguments("orders\rplaced")]
    [Arguments("orders\r\nplaced")]
    [Arguments("orders\u0085placed")]
    [Arguments("orders\u2028placed")]
    [Arguments("orders\u2029placed")]
    [Arguments("orders\"placed")]
    [Arguments("orders\\placed")]
    [Arguments("orders\0\tplaced")]
    public async Task Generated_registration_preserves_message_name(string name)
    {
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
        references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
        var source = $$"""
            using Relayer;
            using Relayer.Transports;
            using Microsoft.Extensions.DependencyInjection;
            [Message({{SymbolDisplay.FormatLiteral(name, quote: true)}}, Version = 2)]
            public sealed record Order(int Id);
            public static class Registration
            {
                public static MessageType Register()
                {
                    MessageType identity = default;
                    new ServiceCollection().AddRelayer(builder =>
                    {
                        builder.AddMessageTypesFromThisAssembly();
                        if (!builder.Infrastructure().MessageTypes.TryGetMessageType(typeof(Order), out identity))
                            throw new System.InvalidOperationException("Message was not registered");
                    });
                    return identity;
                }
            }
            """;
        var compilation = CSharpCompilation.Create("MessageConsumer_" + Guid.NewGuid().ToString("N"),
            [CSharpSyntaxTree.ParseText(source)], references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);
        await Assert.That(string.Join("\n", diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error)))
            .IsEqualTo("");
        using var image = new MemoryStream();
        var result = output.Emit(image);
        await Assert.That(string.Join("\n", result.Diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error)))
            .IsEqualTo("");
        await Assert.That(result.Success).IsTrue();

        var loader = new AssemblyLoadContext(compilation.AssemblyName, isCollectible: true);

        try
        {
            image.Position = 0;
            var assembly = loader.LoadFromStream(image);
            var identity = (MessageType)assembly.GetType("Registration")!.GetMethod("Register")!.Invoke(null, null)!;
            await Assert.That(identity.Name).IsEqualTo(name);
            await Assert.That(identity.Version).IsEqualTo(2);

            if (name == "orders.placed")
            {
                var registration = driver.GetRunResult().GeneratedTrees
                    .Single(t => t.FilePath.EndsWith("RelayerGeneratedMessageTypes.g.cs", StringComparison.Ordinal));
                await Assert.That(registration.ToString()).Contains("Add<global::Order>(\"orders.placed\", 2)");
            }
        }
        finally
        {
            loader.Unload();
        }
    }

    [Test]
    [Arguments("null")]
    [Arguments("\"\"")]
    [Arguments("\"class\"")]
    [Arguments("\"Add-Orders\"")]
    [Arguments("\"AddMessageTypesFromThisAssembly\"")]
    public async Task Invalid_export_names_are_diagnosed(string name)
    {
        var compilation = CreateCompilation("InvalidExport", $"[assembly: Relayer.GenerateMessageTypes({name})]");
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);
        await Assert.That(diagnostics.Single().Id).IsEqualTo("RLYM008");
        await Assert.That(string.Join("\n", output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error))).IsEqualTo("");
    }

    [Test]
    public async Task Empty_contracts_export_a_callable_no_op()
    {
        var output = Generate(CreateCompilation("EmptyExport", "[assembly: Relayer.GenerateMessageTypes(\"AddEmptyMessages\") ]"));
        using var image = new MemoryStream();
        var result = output.Emit(image);
        await Assert.That(string.Join("\n", result.Diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error))).IsEqualTo("");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Referenced_contracts_compose_with_host_messages_and_validate_duplicate_identities(bool duplicate)
    {
        var orders = Generate(CreateCompilation("Orders_" + Guid.NewGuid().ToString("N"), """
            [assembly: Relayer.GenerateMessageTypes("AddOrderMessages")]
            namespace Orders;
            [Relayer.Message("orders.placed", Version = 2)] public sealed record Order(int OrderId);
            """));
        var billing = Generate(CreateCompilation("Billing_" + Guid.NewGuid().ToString("N"), $$"""
            [assembly: Relayer.GenerateMessageTypes("AddBillingMessages")]
            namespace Billing;
            [Relayer.Message("{{(duplicate ? "orders.placed" : "billing.paid")}}", Version = 2)]
            public sealed record Payment(int PaymentId);
            """));
        using var ordersImage = new MemoryStream();
        using var billingImage = new MemoryStream();
        await Assert.That(orders.Emit(ordersImage).Success).IsTrue();
        await Assert.That(billing.Emit(billingImage).Success).IsTrue();
        var host = Generate(CreateCompilation("Host_" + Guid.NewGuid().ToString("N"), """
            using System;
            using System.Buffers;
            using System.Text;
            using System.Text.Json;
            using Microsoft.Extensions.DependencyInjection;
            using Relayer;
            using Relayer.Pipeline;
            using Relayer.Serialization;
            [Message("host.local")] public sealed record Local(int LocalId);
            public static class Probe
            {
                public static string Run()
                {
                    var services = new ServiceCollection();
                    try
                    {
                        services.AddRelayer(builder =>
                        {
                            builder.AddOrderMessages(new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase });
                            builder.AddBillingMessages();
                            builder.AddMessageTypesFromThisAssembly();
                        });
                    }
                    catch (InvalidOperationException e) { return e.Message; }
                    using var provider = services.BuildServiceProvider();
                    var serializer = provider.GetRequiredService<IMessageSerializer>();
                    var registry = provider.GetRequiredService<MessageTypeRegistry>();
                    if (!registry.TryGetMessageType(typeof(Orders.Order), out var identity)
                        || identity != new MessageType("orders.placed", 2)) throw new Exception("Missing identity");
                    var buffer = new ArrayBufferWriter<byte>();
                    serializer.Serialize(new Orders.Order(42), buffer);
                    var json = Encoding.UTF8.GetString(buffer.WrittenSpan);
                    if (serializer.Deserialize<Orders.Order>(new ReadOnlySequence<byte>(buffer.WrittenMemory)).OrderId != 42)
                        throw new Exception("Roundtrip failed");
                    buffer.Clear();
                    serializer.Serialize(new Billing.Payment(7), buffer);
                    if (serializer.Deserialize<Billing.Payment>(new ReadOnlySequence<byte>(buffer.WrittenMemory)).PaymentId != 7)
                        throw new Exception("Billing context lost");
                    buffer.Clear();
                    serializer.Serialize(new Local(9), buffer);
                    if (serializer.Deserialize<Local>(new ReadOnlySequence<byte>(buffer.WrittenMemory)).LocalId != 9)
                        throw new Exception("Host context lost");
                    return json;
                }
            }
            """).AddReferences(MetadataReference.CreateFromImage(ordersImage.ToArray()), MetadataReference.CreateFromImage(billingImage.ToArray())));
        using var hostImage = new MemoryStream();
        var emitted = host.Emit(hostImage);
        await Assert.That(string.Join("\n", emitted.Diagnostics.Where(d => d.Severity >= DiagnosticSeverity.Warning))).IsEqualTo("");
        var loader = new AssemblyLoadContext(host.AssemblyName, isCollectible: true);

        try
        {
            ordersImage.Position = billingImage.Position = hostImage.Position = 0;
            loader.LoadFromStream(ordersImage);
            loader.LoadFromStream(billingImage);
            var assembly = loader.LoadFromStream(hostImage);
            var result = (string)assembly.GetType("Probe")!.GetMethod("Run")!.Invoke(null, null)!;
            await Assert.That(result).IsEqualTo(duplicate
                ? "'orders.placed;v=2' is already registered to Orders.Order."
                : "{\"orderId\":42}");
        }
        finally
        {
            loader.Unload();
        }
    }

    [Test]
    public async Task Friend_assembly_registration_does_not_collide_with_the_referenced_assembly()
    {
        var library = Generate(CreateCompilation("Library", """
            [assembly: System.Runtime.CompilerServices.InternalsVisibleTo("Friend")]
            [Relayer.Message("orders.placed")] public sealed record OrderPlaced(int Id);
            public static class LibraryRegistration
            {
                public static void Add(Relayer.IRelayerBuilder builder) => Relayer.RelayerGeneratedMessageTypes.AddMessageTypesFromThisAssembly(builder);
            }
            """));
        using var stream = new MemoryStream();
        await Assert.That(library.Emit(stream).Success).IsTrue();
        var friend = Generate(CreateCompilation("Friend", """
            using Relayer;
            [Message("orders.shipped")] public sealed record OrderShipped(int Id);
            public static class Registration
            {
                public static void Add(IRelayerBuilder builder) => builder.AddMessageTypesFromThisAssembly();
            }
            """).AddReferences(MetadataReference.CreateFromImage(stream.ToArray())));
        await Assert.That(string.Join("\n", friend.GetDiagnostics().Where(static d => d.Severity == DiagnosticSeverity.Error))).IsEqualTo("");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Explicit_json_types_round_trip_with_safe_metadata_names(bool export)
    {
        var exportAttribute = export ? """[assembly: GenerateMessageTypes("AddOrderMessages")]""" : "";
        var registrationMethod = export ? "AddOrderMessages" : "AddMessageTypesFromThisAssembly";
        var compilation = CreateCompilation("PayloadMetadata", $$"""
            using System;
            using System.Buffers;
            using System.Collections.Generic;
            using Microsoft.Extensions.DependencyInjection;
            using Relayer;
            using Relayer.Pipeline;
            using Relayer.Serialization;

            {{exportAttribute}}
            [assembly: GenerateMessageJsonType(typeof(Logistics.Line))]
            [assembly: GenerateMessageJsonType(typeof(IReadOnlyList<Logistics.Line>))]
            [assembly: GenerateMessageJsonType(typeof(Payload.@event))]
            [assembly: GenerateMessageJsonType(typeof(Payload.@event))]
            [assembly: GenerateMessageJsonType(typeof(Shopping.OrderPlaced))]

            namespace Shopping
            {
                public sealed record Line(int Total);
                [Message("shopping.order")] public sealed record OrderPlaced(IReadOnlyList<Line> Lines);
            }

            namespace Logistics
            {
                public sealed record Line(string Street);
                [Message("logistics.delivery")] public sealed record DeliveryScheduled(IReadOnlyList<Line> Lines);
            }

            public static class Payload
            {
                public sealed record @event(int Id);
                [Message("payload.keyword")] public sealed record Wrapper(@event Body);
            }

            public static class Probe
            {
                public static bool Run()
                {
                    var services = new ServiceCollection();
                    services.AddRelayer(builder => builder.{{registrationMethod}}());
                    using var provider = services.BuildServiceProvider();
                    var serializer = provider.GetRequiredService<IMessageSerializer>();
                    var order = RoundTrip(serializer, new Shopping.OrderPlaced([new(42)]));
                    var delivery = RoundTrip(serializer, new Logistics.DeliveryScheduled([new("Main Street")]));
                    var wrapper = RoundTrip(serializer, new Payload.Wrapper(new(17)));
                    return order.Lines[0].Total == 42 && delivery.Lines[0].Street == "Main Street" && wrapper.Body.Id == 17;
                }

                private static T RoundTrip<T>(IMessageSerializer serializer, T value)
                {
                    var buffer = new ArrayBufferWriter<byte>();
                    serializer.Serialize(value, buffer);
                    return serializer.Deserialize<T>(new ReadOnlySequence<byte>(buffer.WrittenMemory));
                }
            }
            """);
        compilation = compilation.WithOptions(compilation.Options.WithGeneralDiagnosticOption(ReportDiagnostic.Error));
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);
        await Assert.That(string.Join("\n", diagnostics.Where(d => d.Severity >= DiagnosticSeverity.Warning))).IsEqualTo("");

        using var image = new MemoryStream();
        var result = output.Emit(image);
        await Assert.That(string.Join("\n", result.Diagnostics.Where(d => d.Severity >= DiagnosticSeverity.Warning))).IsEqualTo("");

        var loader = new AssemblyLoadContext(compilation.AssemblyName, isCollectible: true);

        try
        {
            image.Position = 0;
            var assembly = loader.LoadFromStream(image);
            await Assert.That((bool)assembly.GetType("Probe")!.GetMethod("Run")!.Invoke(null, null)!).IsTrue();
        }
        finally
        {
            loader.Unload();
        }
    }

    [Test]
    [Arguments("null!")]
    [Arguments("typeof(Generic<>)")]
    [Arguments("typeof(Hidden[])")]
    [Arguments("typeof(Span<int>)")]
    public async Task Invalid_explicit_json_type_keeps_other_message_metadata(string argument)
    {
        var compilation = CreateCompilation("InvalidPayloadMetadata", $$"""
            using System;
            using Relayer;
            [assembly: GenerateMessageJsonType({{argument}})]
            [Message("orders.placed")] public sealed record OrderPlaced(int Id);
            public sealed record Generic<T>(T Value);
            file sealed record Hidden(int Id);
            """);
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);

        var diagnostic = diagnostics.Single();
        await Assert.That(diagnostic.Id).IsEqualTo("RLYM009");
        await Assert.That(diagnostic.Location.SourceTree).IsEqualTo(compilation.SyntaxTrees.Single());
        await Assert.That(string.Join("\n", output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error))).IsEqualTo("");
        await Assert.That(UserFacingSource(driver)).Contains("JsonSerializable(typeof(global::OrderPlaced)");
    }

    [Test]
    [Arguments("ExternalRef::ExternalContract.Payload", false, false)]
    [Arguments("ExternalRef::ExternalContract.Payload[]", false, false)]
    [Arguments("Envelope<ExternalRef::ExternalContract.Payload>.Nested", false, false)]
    [Arguments("ExternalRef::ExternalContract.Payload", true, false)]
    [Arguments("ExternalRef::ExternalContract.Payload", true, true)]
    public async Task Explicit_json_type_requires_a_global_reference(string payloadType, bool globallyVisible, bool splitReferences)
    {
        var external = CreateCompilation("ExternalContract", """
            namespace ExternalContract;
            public sealed record Payload(int Value);
            """);
        var references = splitReferences
            ? new MetadataReference[] { external.ToMetadataReference(), external.ToMetadataReference(["ExternalRef"]) }
            : [external.ToMetadataReference(globallyVisible ? ["ExternalRef", "global"] : ["ExternalRef"])];
        var compilation = CreateCompilation("AliasPayload", $$"""
            extern alias ExternalRef;
            using Relayer;
            [assembly: GenerateMessageJsonType(typeof({{payloadType}}))]
            [Message("orders.placed")] public sealed record OrderPlaced(int Id);
            public static class Envelope<T> { public sealed record Nested(int Id); }
            """).AddReferences(references);
        await Assert.That(string.Join("\n", compilation.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)))
            .IsEqualTo("");

        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);

        if (globallyVisible)
        {
            await Assert.That(string.Join("\n", diagnostics)).IsEqualTo("");
            await Assert.That(UserFacingSource(driver)).Contains("JsonSerializable(typeof(global::ExternalContract.Payload)");
        }
        else
        {
            var diagnostic = diagnostics.Single();
            await Assert.That(diagnostic.Id).IsEqualTo("RLYM009");
            await Assert.That(diagnostic.GetMessage()).Contains("Add 'global'");
            await Assert.That(diagnostic.Location.SourceTree).IsEqualTo(compilation.SyntaxTrees.Single());
            await Assert.That(UserFacingSource(driver)).DoesNotContain("global::ExternalContract.Payload");
        }

        await Assert.That(string.Join("\n", output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)))
            .IsEqualTo("");
        await Assert.That(UserFacingSource(driver)).Contains("JsonSerializable(typeof(global::OrderPlaced)");
    }

    private static string UserFacingSource(GeneratorDriver driver)
    {
        return string.Join("\n", driver.GetRunResult().GeneratedTrees
                .Where(static t => !t.FilePath.EndsWith("Microsoft.CodeAnalysis.EmbeddedAttribute.cs", StringComparison.Ordinal)).Select(static t => t.ToString()));
    }

    private static CSharpCompilation CreateCompilation(string name, string source)
    {
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator).Select(static p => MetadataReference.CreateFromFile(p)).ToList();
        references.Add(MetadataReference.CreateFromFile(typeof(MessageAttribute).Assembly.Location));
        return CSharpCompilation.Create(name, [CSharpSyntaxTree.ParseText(source)], references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
    }

    private static Compilation Generate(CSharpCompilation compilation)
    {
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageTypeGenerator());
        driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);
        var errors = diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error);

        if (errors.Any())
        {
            throw new InvalidOperationException(string.Join("\n", errors));
        }

        return output;
    }

    private sealed class CompetingGeneratorLoadContext(byte[] competingImage) : AssemblyLoadContext
    {
        protected override Assembly? Load(AssemblyName assemblyName)
        {
            return assemblyName.Name == "System.Text.Json.SourceGeneration"
                            ? LoadFromStream(new MemoryStream(competingImage))
                            : null;
        }
    }
}
