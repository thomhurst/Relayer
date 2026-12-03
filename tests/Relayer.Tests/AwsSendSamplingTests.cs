using System.Diagnostics;
using Microsoft.Extensions.Options;
using Relayer.AmazonSqs;
using Relayer.Transports;

namespace Relayer.Tests;

public class AwsSendSamplingTests
{
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Sampled_out_send_preserves_enclosing_activity(bool sns, bool batch)
    {
        using var tracing = new MessageTracing(Options.Create(new TracingOptions()), []);
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => ReferenceEquals(source, tracing.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> options) => options.Name == "process incoming"
                ? ActivitySamplingResult.AllDataAndRecorded
                : ActivitySamplingResult.None,
        };
        ActivitySource.AddActivityListener(listener);

        using var sqsClient = new SqsTestClient();
        using var snsClient = new SnsTestClient();
        await using ITransport transport = sns
            ? new SnsSendTransport("sns", snsClient, false, SnsSendTests.Options(snsClient), tracing)
            : new SqsSendTransport("sqs", sqsClient, false, SqsSendTests.Options(sqsClient), tracing);
        await transport.StartAsync(default);
        using var process = tracing.Source.StartActivity("process incoming", ActivityKind.Consumer)!;
        process.SetTag("aws.sqs.queue.url", "https://sqs.example/incoming");
        process.SetTag("aws.request_id", "receive-request");

        // TUnit's HTML reporter can independently sample every source. In that mode detach
        // this test's source after starting the parent so the send still has no activity.
        using var probe = tracing.Source.CreateActivity("send orders", ActivityKind.Producer);

        if (probe is not null)
        {
            tracing.Source.Dispose();
        }

        var message = new OutgoingMessage("orders", "{}"u8.ToArray());

        if (batch)
        {
            await transport.SendBatchAsync(new[] { message, message }, default);
            await Assert.That(sns ? snsClient.Batches.Count : sqsClient.Batches.Count).IsEqualTo(1);
        }
        else
        {
            await transport.SendAsync(message, default);
            await Assert.That(sns ? snsClient.Sent.Count : sqsClient.Sent.Count).IsEqualTo(1);
        }

        await Assert.That(process.GetTagItem("aws.request_id")).IsEqualTo("receive-request");
        await Assert.That(process.GetTagItem("aws.sqs.queue.url")).IsEqualTo("https://sqs.example/incoming");
        await Assert.That(process.GetTagItem("aws.sns.topic.arn")).IsNull();
    }
}
