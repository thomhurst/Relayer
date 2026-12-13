using Relayer.Transports;

namespace Relayer.Tests;

public class HeaderNamesTests
{
    [Test]
    public async Task Default_binding_uses_ce_underscore_for_CloudEvents_only()
    {
        var names = new HeaderNames();

        await Assert.That(names.Id).IsEqualTo("ce_id");
        await Assert.That(names.Type).IsEqualTo("ce_type");
        await Assert.That(names.Source).IsEqualTo("ce_source");
        await Assert.That(names.Time).IsEqualTo("ce_time");
        await Assert.That(names.SpecVersion).IsEqualTo("ce_specversion");
        await Assert.That(names.CorrelationId).IsEqualTo("ce_correlationid");
        await Assert.That(names.ReplyTo).IsEqualTo("ce_replyto");
        await Assert.That(names.TraceParent).IsEqualTo("traceparent");
        await Assert.That(names.TraceState).IsEqualTo("tracestate");
    }

    [Test]
    public async Task Amqp_binding_preserves_prefix_case_and_leaves_trace_headers_unprefixed()
    {
        var names = new HeaderNames("cloudEvents:");

        await Assert.That(names.Id).IsEqualTo("cloudEvents:id");
        await Assert.That(names.Type).IsEqualTo("cloudEvents:type");
        await Assert.That(names.Source).IsEqualTo("cloudEvents:source");
        await Assert.That(names.Time).IsEqualTo("cloudEvents:time");
        await Assert.That(names.SpecVersion).IsEqualTo("cloudEvents:specversion");
        await Assert.That(names.CorrelationId).IsEqualTo("cloudEvents:correlationid");
        await Assert.That(names.ReplyTo).IsEqualTo("cloudEvents:replyto");
        await Assert.That(names.TraceParent).IsEqualTo("traceparent");
        await Assert.That(names.TraceState).IsEqualTo("tracestate");
    }

    [Test]
    public async Task Null_prefix_throws_argument_null_exception()
    {
        var error = Assert.Throws<ArgumentNullException>(() => new HeaderNames(null!));

        await Assert.That(error!.ParamName).IsEqualTo("prefix");
    }

    [Test]
    [Arguments("")]
    [Arguments(" \t ")]
    public async Task Blank_prefix_throws_argument_exception(string prefix)
    {
        var error = Assert.Throws<ArgumentException>(() => new HeaderNames(prefix));

        await Assert.That(error!.GetType()).IsEqualTo(typeof(ArgumentException));
        await Assert.That(error.ParamName).IsEqualTo("prefix");
    }
}
