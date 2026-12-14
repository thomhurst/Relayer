using Relayer.Transports;

namespace Relayer.Tests;

public class SendTransportTests
{
    [Test]
    public async Task Applies_native_callbacks_in_registration_order_without_a_wrapper()
    {
        var options = new SendOptions()
            .ConfigureNative<NativeMessage>(static native => native.Value = 2)
            .ConfigureNative<NativeMessage>(static native => native.Value *= 3);
        var native = new NativeMessage();

        options.ApplyNative(native);

        await Assert.That(options.HasNativeConfigurators()).IsTrue();
        await Assert.That(native.Value).IsEqualTo(6);
    }

    [Test]
    public async Task Native_callback_for_a_base_type_applies_to_derived_native_messages()
    {
        var options = new SendOptions().ConfigureNative<NativeMessage>(static native => native.Value = 7);
        var native = new DerivedNativeMessage();

        options.ApplyNative(native);

        await Assert.That(native.Value).IsEqualTo(7);
    }

    [Test]
    public async Task Mismatched_native_callback_fails_instead_of_being_ignored()
    {
        var options = new SendOptions().ConfigureNative<NativeMessage>(static _ =>
        {
        });

        await Assert.That(() => options.ApplyNative(new object()))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("native outgoing type");
    }

    [Test]
    public async Task Native_extensions_reject_null_options_without_changing_the_message()
    {
        SendOptions options = null!;
        var native = new NativeMessage { Value = 42 };

        var query = await Assert.That(() => options.HasNativeConfigurators()).Throws<ArgumentNullException>();
        await Assert.That(query!.ParamName).IsEqualTo("options");
        var apply = await Assert.That(() => options.ApplyNative(native)).Throws<ArgumentNullException>();
        await Assert.That(apply!.ParamName).IsEqualTo("options");
        await Assert.That(native.Value).IsEqualTo(42);
    }

    [Test]
    public async Task Null_native_message_and_callback_are_rejected()
    {
        var options = new SendOptions();

        await Assert.That(() => options.ConfigureNative<NativeMessage>(null!)).Throws<ArgumentNullException>();
        await Assert.That(() => options.ApplyNative<NativeMessage>(null!)).Throws<ArgumentNullException>();
    }

    [Test]
    public async Task Outgoing_message_borrows_body_and_headers_and_preserves_delivery_fields()
    {
        byte[] body = [1, 2, 3];
        KeyValuePair<string, WireString>[] headers =
        [
            new("ce_id", new WireString("019a3c1b-97c0-7000-8000-000000000001")),
            new("ce_type", new WireString("tests.order;v=2")),
            new("traceparent", new WireString("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"))
        ];
        var deliverAt = DateTimeOffset.UtcNow.AddMinutes(5);
        var outgoing = new OutgoingMessage("orders", body, headers, new WireString("customer-1"), deliverAt);

        await Assert.That(outgoing.Destination).IsEqualTo("orders");
        await Assert.That(outgoing.Body.Equals(body.AsMemory())).IsTrue();
        await Assert.That(outgoing.Headers.Equals(headers.AsMemory())).IsTrue();
        await Assert.That(outgoing.OrderingKey?.Text).IsEqualTo("customer-1");
        await Assert.That(outgoing.DeliverAt).IsEqualTo(deliverAt);
        await Assert.That(outgoing.Headers.Span[0].Value.Text).IsEqualTo(headers[0].Value.Text);
        outgoing.ValidateForOutbox();
    }

    [Test]
    public async Task Outgoing_message_applies_native_callbacks_but_rejects_outbox_enlistment()
    {
        var options = new SendOptions().ConfigureNative<NativeMessage>(static native => native.Value = 42);
        var outgoing = new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty, options: options);
        var native = new NativeMessage();

        outgoing.ApplyNative(native);

        await Assert.That(native.Value).IsEqualTo(42);
        await Assert.That(() => outgoing.ValidateForOutbox())
            .Throws<InvalidOperationException>()
            .WithMessageContaining("cannot be persisted");
    }

    [Test]
    public async Task Outgoing_message_chains_record_transforms_in_order_with_mutable_callbacks()
    {
        var calls = new List<string>();
        var original = new NativeRecord("original", 0);
        var firstResult = original with
        {
            Key = "updated"
        };
        NativeRecord? secondInput = null;
        var options = new SendOptions()
            .TransformNative<NativeRecord>(_ =>
            {
                calls.Add("first");
                return firstResult;
            })
            .ConfigureNative<NativeMessage>(message =>
            {
                calls.Add("action");
                message.Value = 42;
            })
            .TransformNative<NativeRecord>(record =>
            {
                calls.Add("second");
                secondInput = record;
                return record with
                {
                    Partition = 3
                };
            });
        var outgoing = new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty, options: options);
        var native = new NativeMessage();

        var result = outgoing.ApplyNative(native, original);

        await Assert.That(string.Join(",", calls)).IsEqualTo("first,action,second");
        await Assert.That(native.Value).IsEqualTo(42);
        await Assert.That(secondInput).IsSameReferenceAs(firstResult);
        await Assert.That(result).IsEqualTo(new NativeRecord("updated", 3));
        await Assert.That(original).IsEqualTo(new NativeRecord("original", 0));
    }

    [Test]
    public async Task Null_record_transform_is_rejected_without_registering_a_callback()
    {
        var options = new SendOptions();

        var exception = await Assert.That(() => options.TransformNative<NativeRecord>(null!))
            .Throws<ArgumentNullException>();

        await Assert.That(exception!.ParamName).IsEqualTo("configure");
        await Assert.That(options.HasNativeConfigurators()).IsFalse();
    }

    [Test]
    public async Task Null_record_transform_result_stops_the_next_native_callback()
    {
        var options = new SendOptions()
            .TransformNative<NativeRecord>(static _ => null!)
            .ConfigureNative<NativeMessage>(static message => message.Value = 42);
        var outgoing = new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty, options: options);
        var native = new NativeMessage { Value = 7 };

        await Assert.That(() => outgoing.ApplyNative(native, new NativeRecord("original", 0)))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("returned null");
        await Assert.That(native.Value).IsEqualTo(7);
    }

    [Test]
    public async Task Mismatched_record_transform_fails_before_the_next_native_callback()
    {
        var options = new SendOptions()
            .TransformNative<string>(static value => value)
            .ConfigureNative<NativeMessage>(static message => message.Value = 42);
        var outgoing = new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty, options: options);
        var native = new NativeMessage();

        await Assert.That(() => outgoing.ApplyNative(native, new NativeRecord("original", 0)))
            .Throws<InvalidOperationException>();
        await Assert.That(native.Value).IsEqualTo(0);
    }

    [Test]
    public async Task Portable_options_can_be_enlisted_and_empty_native_configuration_is_a_no_op()
    {
        var options = new SendOptions { OrderingKey = "customer-1", DeliverAt = DateTimeOffset.UtcNow };
        options.Headers.Add("tenant", "tenant-1");
        var outgoing = new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty, options: options);

        outgoing.ValidateForOutbox();
        outgoing.ApplyNative(new NativeMessage());

        await Assert.That(options.HasNativeConfigurators()).IsFalse();
        await Assert.That(outgoing.Headers.IsEmpty).IsTrue();
    }

    [Test]
    public async Task Empty_destination_is_rejected()
    {
        await Assert.That(() => new OutgoingMessage(" ", ReadOnlyMemory<byte>.Empty))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task Applying_preconfigured_native_callbacks_allocates_zero_bytes()
    {
        var options = new SendOptions().ConfigureNative<NativeMessage>(static native => native.Value = 42);
        var outgoing = new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty, options: options);
        var native = new NativeMessage();

        for (var i = 0; i < 1000; i++)
        {
            outgoing.ApplyNative(native);
        }

        var before = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            outgoing.ApplyNative(native);
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        await Assert.That(allocated).IsEqualTo(0L);
        await Assert.That(native.Value).IsEqualTo(42);
    }

    [Test]
    public async Task Outgoing_message_without_options_applies_no_native_callback()
    {
        var outgoing = new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty);
        var native = new NativeMessage { Value = 7 };

        outgoing.ApplyNative(native);
        outgoing.ValidateForOutbox();

        await Assert.That(native.Value).IsEqualTo(7);
        await Assert.That(() => outgoing.ApplyNative<NativeMessage>(null!)).Throws<ArgumentNullException>();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ApplyNative_rejects_null_inputs_before_running_callbacks(bool withCallback)
    {
        var invoked = false;
        var options = withCallback ? new SendOptions().ConfigureNative<NativeMessage>(_ => invoked = true) : null;
        var outgoing = new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty, options: options);
        var record = new NativeRecord("original", 0);

        var missingMessage = await Assert.That(() => outgoing.ApplyNative<NativeMessage, NativeRecord>(null!, record))
            .Throws<ArgumentNullException>();
        await Assert.That(missingMessage!.ParamName).IsEqualTo("nativeMessage");
        await Assert.That(invoked).IsFalse();

        var missingRecord = await Assert.That(() => outgoing.ApplyNative<NativeMessage, NativeRecord>(new NativeMessage(), null!))
            .Throws<ArgumentNullException>();
        await Assert.That(missingRecord!.ParamName).IsEqualTo("record");
        await Assert.That(invoked).IsFalse();
    }

    [Test]
    public async Task ApplyNative_without_options_returns_the_original_record_instance()
    {
        var outgoing = new OutgoingMessage("orders", ReadOnlyMemory<byte>.Empty);
        var original = new NativeRecord("original", 0);

        var result = outgoing.ApplyNative(new NativeMessage(), original);

        await Assert.That(result).IsSameReferenceAs(original);
    }

    private sealed record NativeRecord(string Key, int Partition);

    private class NativeMessage
    {
        public int Value
        {
            get; set;
        }
    }

    private sealed class DerivedNativeMessage : NativeMessage;
}
