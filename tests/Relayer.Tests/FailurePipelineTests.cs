using System.Buffers;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Relayer.InMemory;
using Relayer.Pipeline;
using Relayer.Transports;

namespace Relayer.Tests;

public class FailurePipelineTests
{
    [Test]
    [Arguments(nameof(FailureOptions.Jitter))]
    [Arguments(nameof(FailureOptions.CopyTimeout))]
    [Arguments(nameof(FailureOptions.RetryDelays))]
    [Arguments(nameof(FailureOptions.RedeliveryDelays))]
    public async Task Invalid_failure_options_identify_consumer_source_and_transport(string option)
    {
        using var provider = Provider(new Transport());
        var options = option switch
        {
            nameof(FailureOptions.Jitter) => new FailureOptions { Jitter = -0.1 },
            nameof(FailureOptions.CopyTimeout) => new FailureOptions { CopyTimeout = TimeSpan.Zero },
            nameof(FailureOptions.RetryDelays) => new FailureOptions { RetryDelays = [TimeSpan.FromSeconds(-1)] },
            nameof(FailureOptions.RedeliveryDelays) => new FailureOptions { RedeliveryDelays = [TimeSpan.FromSeconds(-1)] },
            _ => throw new ArgumentOutOfRangeException(nameof(option))
        };

        await Assert.That(() => new FailurePipeline(provider, "test", "source", "consumer", options))
            .Throws<ArgumentOutOfRangeException>()
            .WithMessageContaining($"Consumer 'consumer' from 'source' on transport 'test': {option}");
    }

    [Test]
    [Arguments(TimeSpan.TicksPerMillisecond - 1, false)]
    [Arguments(TimeSpan.TicksPerMillisecond, true)]
    [Arguments((uint.MaxValue - 1L) * TimeSpan.TicksPerMillisecond, true)]
    [Arguments((uint.MaxValue - 1L) * TimeSpan.TicksPerMillisecond + 1, false)]
    public async Task Copy_timeout_range_is_validated_during_pipeline_composition(long ticks, bool valid)
    {
        using var provider = Provider(new Transport());
        var options = new FailureOptions { CopyTimeout = TimeSpan.FromTicks(ticks) };

        if (valid)
        {
            _ = new FailurePipeline(provider, "test", "source", "consumer", options);
        }
        else
        {
            await Assert.That(() => new FailurePipeline(provider, "test", "source", "consumer", options))
                .Throws<ArgumentOutOfRangeException>()
                .WithMessageContaining("Consumer 'consumer' from 'source' on transport 'test': CopyTimeout");
        }
    }

    [Test]
    [Arguments(null, 30_000L)]
    [Arguments(10_000L, 1L)]
    [Arguments(19_000L, 2L)]
    [Arguments(20_000L, 2L)]
    [Arguments((uint.MaxValue - 1L) * TimeSpan.TicksPerMillisecond - 1, uint.MaxValue - 1L)]
    public async Task Copy_timeout_programs_whole_system_timer_milliseconds(long? configuredTicks, long expectedMilliseconds)
    {
        using var provider = Provider(new Transport());
        var options = new FailureOptions
        {
            CopyTimeout = configuredTicks is long ticks ? TimeSpan.FromTicks(ticks) : null
        };
        var pipeline = new FailurePipeline(provider, "test", "source", "consumer", options);

        await Assert.That(pipeline.CopyTimerDelay).IsEqualTo(TimeSpan.FromMilliseconds(expectedMilliseconds));
    }

    [Test]
    public async Task Circuit_rejected_delivery_explicitly_requests_redelivery_without_settlement()
    {
        using var provider = Provider(new Transport());
        var failure = new FailurePipeline(provider, "test", "source", "consumer");
        var settlements = 0;
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>(), failure)
            .Handler(provider.GetRequiredService<HandlerRegistry>().GetHandler<Payload, Handler>())
            .Settle(_ =>
            {
                settlements++;
                return default;
            }).Build(1);
        using var circuit = new ConsumerCircuit(1, 1, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1), new ConsumerCircuitTests.Clock());
        circuit.TryEnter(out var probe);
        circuit.Complete(probe, true);
        pipeline.Circuit = circuit;
        var receive = new ReceivePipeline<Incoming, Binding>(pipeline, new HeaderNames(), 1);
        var result = await receive.ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.Redeliver);
        await Assert.That(result.Delay).IsEqualTo(TimeSpan.Zero);
        await Assert.That(provider.GetRequiredService<Control>().Calls).IsEqualTo(0);
        await Assert.That(settlements).IsEqualTo(0);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Circuit_records_processing_metrics_only_for_admitted_deliveries(bool admitted, bool settlesRejected)
    {
        using var instrumentation = new RelayerInstrumentation();
        using var capture = new TelemetryTests.Capture(instrumentation);
        using var provider = Provider(new Transport());
        var failure = new FailurePipeline(provider, "test", "source", "consumer");
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>(), failure)
            .Handler(provider.GetRequiredService<HandlerRegistry>().GetHandler<Payload, Handler>())
            .Telemetry(instrumentation.CreateEndpoint(new()
            {
                System = "test"
            }))
            .Settle(_ => default)
            .Build(1);
        var clock = new ConsumerCircuitTests.Clock();
        using var circuit = new ConsumerCircuit(1, 1, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1), clock);
        circuit.TryEnter(out var probe);
        circuit.Complete(probe, true);

        if (admitted)
        {
            // The next delivery is the recovery probe.
            clock.Recovery.Fire();
        }

        pipeline.Circuit = circuit;
        pipeline.CircuitDecidesBeforeSettlement = settlesRejected;
        var message = new Incoming();
        message.Headers["ce_time"] = "2000-01-01T00:00:00Z";
        await new ReceivePipeline<Incoming, Binding>(pipeline, new HeaderNames(), 1).ProcessAsync(message);

        var expected = admitted ? 1 : 0;
        await Assert.That(provider.GetRequiredService<Control>().Calls).IsEqualTo(expected);

        foreach (var name in new[] { "messaging.client.consumed.messages", "messaging.process.duration", "relayer.critical_time" })
        {
            await Assert.That(capture.Values.Count(value => value.Name == name)).IsEqualTo(expected);
        }
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Default_policy_retries_three_times_then_completes_or_dead_letters(bool explicitOptions, bool recover)
    {
        var time = new ControlledTime(autoFire: true);
        using var provider = Provider(new Transport());
        var control = provider.GetRequiredService<Control>();
        control.Invoke = context => recover && context.Attempt == 4 ? default : Throw(context);
        var result = await Pipeline(provider, explicitOptions ? new FailureOptions() : null, time: time).ProcessAsync(new());
        await Assert.That(control.Calls).IsEqualTo(4);
        await Assert.That(result.Kind).IsEqualTo(recover ? DispositionKind.Complete : DispositionKind.DeadLetter);
        await Assert.That(time.Delays.Count).IsEqualTo(3);
        var expected = new[] { TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(500), TimeSpan.FromSeconds(1) };

        for (var i = 0; i < expected.Length; i++)
        {
            await Assert.That(time.Delays[i] >= expected[i] * .8 && time.Delays[i] <= expected[i]).IsTrue();
        }

        if (!recover)
        {
            var attempts = result.DeadLetter.Headers.ToArray().Single(pair => pair.Key == FailureHeaders.Attempts);
            await Assert.That(attempts.Value.ToString()).IsEqualTo("4");
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Explicit_empty_policy_dead_letters_first_retryable_failure(bool namedPolicy)
    {
        var time = new ControlledTime();
        using var provider = Provider(new Transport());
        var control = provider.GetRequiredService<Control>();
        control.Invoke = Throw;
        var options = namedPolicy ? FailureOptions.None : new FailureOptions { RetryDelays = [] };
        var result = await Pipeline(provider, options, time: time).ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(control.Calls).IsEqualTo(1);
        await Assert.That(time.Delays.Count).IsEqualTo(0);
        await Assert.That(options.RedeliveryDelays.Length == 0).IsTrue();
    }

    [Test]
    public async Task Retries_discard_failed_sends_and_flush_only_success_with_fresh_scopes()
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        var control = provider.GetRequiredService<Control>();
        var attempts = new List<int>();
        var scopes = new List<IServiceProvider>();
        control.Invoke = async context =>
        {
            attempts.Add(context.Attempt);
            var sender = context.Services.GetRequiredService<ISender>();
            scopes.Add(context.Services);
            await sender.SendWithoutOutboxAsync(new Payload(), options =>
            {
                options.Headers["attempt"] = context.Attempt.ToString();
                options.ConfigureNative<Native>(native => native.Attempt = context.Attempt);
            });
            await Assert.That(transport.Sends.Count).IsEqualTo(0);

            if (context.Attempt < 3)
            {
                throw new InvalidOperationException("try again");
            }
        };
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[2],
            Jitter = 0
        });
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(string.Join(",", attempts)).IsEqualTo("1,2,3");
        await Assert.That(scopes[0]).IsNotSameReferenceAs(scopes[1]);
        await Assert.That(transport.Sends.Count).IsEqualTo(1);
        await Assert.That(transport.Sends[0].Headers["attempt"]).IsEqualTo("3");
        await Assert.That(transport.Sends[0].NativeAttempt).IsEqualTo(3);
        // Pool reuse must not replay prior buffered entries or metadata.
        control.Invoke = static _ => default;
        await pipeline.ProcessAsync(new());
        await Assert.That(transport.Sends.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(-1, DispositionKind.Redeliver)]
    [Arguments(0, DispositionKind.Redeliver)]
    [Arguments(1, DispositionKind.Complete)]
    public async Task Exact_native_redelivery_boundary(long ticks, DispositionKind expected)
    {
        var delay = TimeSpan.FromSeconds(10);
        var transport = new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = delay, MaxDeliveryDelay = delay + delay } };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;
        var result = await Pipeline(provider, new()
        {
            RedeliveryDelays = new[] { delay + TimeSpan.FromTicks(ticks) },
            Jitter = 0
        }, Copy).ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(expected);
        await Assert.That(transport.Sends.Count).IsEqualTo(expected == DispositionKind.Complete ? 1 : 0);

        if (expected == DispositionKind.Redeliver)
        {
            await Assert.That(result.Delay).IsEqualTo(delay + TimeSpan.FromTicks(ticks));
            await Assert.That(result.Headers.Length).IsEqualTo(3);
        }
    }

    [Test]
    [Arguments(0, false)]
    [Arguments(1, true)]
    public async Task Exact_scheduled_copy_boundary_then_durable_scheduler(long ticks, bool outbox)
    {
        var delay = TimeSpan.FromSeconds(10);
        var transport = new Transport { Capabilities = new() { DeadLetter = true, MaxDeliveryDelay = delay } };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;
        var scheduler = new Scheduler();
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = [],
            RedeliveryDelays = new[] { delay + TimeSpan.FromTicks(ticks) },
            Jitter = 0
        }, Copy, scheduler);
        var result = await pipeline.ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(scheduler.Copies.Count).IsEqualTo(outbox ? 1 : 0);
        var copy = outbox ? scheduler.Copies.Single() : transport.Sends.Single();
        await Assert.That(copy.Destination).IsEqualTo("source");
        await Assert.That(copy.Headers["ce_id"]).IsEqualTo("original");
        await Assert.That(copy.Headers["traceparent"]).IsEqualTo("creation-context");
        await Assert.That(copy.Headers["custom"]).IsEqualTo("preserved");
        await Assert.That(copy.Key).IsEqualTo("ordering-key");
        await Assert.That(copy.Body).IsEqualTo("{}");
        await Assert.That(copy.DeliverAt).IsNotNull();
        await Assert.That(copy.Headers[FailureHeaders.Attempts]).IsEqualTo("1");
        await Assert.That(copy.Headers[FailureHeaders.Redeliveries]).IsEqualTo("1");
        await Assert.That(transport.CapabilityReads).IsEqualTo(2);
    }

    [Test]
    public async Task Metadata_survives_redelivery_and_exhausted_policy_dead_letters_every_attempt()
    {
        var transport = new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = TimeSpan.Zero } };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new[] { TimeSpan.Zero },
            RedeliveryDelays = new[] { TimeSpan.Zero }
        });
        var first = await pipeline.ProcessAsync(new());
        await Assert.That(first.Kind).IsEqualTo(DispositionKind.Redeliver);
        var next = new Incoming();

        foreach (var pair in first.Headers.Span)
        {
            next.Headers[pair.Key] = pair.Value.ToString();
        }

        var final = await pipeline.ProcessAsync(next);
        await Assert.That(final.Kind).IsEqualTo(DispositionKind.DeadLetter);
        var headers = final.DeadLetter.Headers.ToArray().ToDictionary(p => p.Key, p => p.Value.ToString());
        await Assert.That(headers[FailureHeaders.Attempts]).IsEqualTo("4");
        using var history = JsonDocument.Parse(headers[FailureHeaders.History]);
        var root = history.RootElement;
        await Assert.That(root.GetProperty("OriginalMessageId").GetString()).IsEqualTo("original");
        await Assert.That(root.GetProperty("Consumer").GetString()).IsEqualTo("consumer");
        await Assert.That(root.GetProperty("Host").GetString()).IsEqualTo(Environment.MachineName);
        var attempts = root.GetProperty("Attempts");
        await Assert.That(attempts.GetArrayLength()).IsEqualTo(4);

        for (var i = 0; i < 4; i++)
        {
            await Assert.That(attempts[i].GetProperty("Attempt").GetInt32()).IsEqualTo(i + 1);
            await Assert.That(attempts[i].GetProperty("ExceptionType").GetString()).IsEqualTo(typeof(InvalidOperationException).FullName);
            await Assert.That(attempts[i].GetProperty("Message").GetString()).IsEqualTo("failed attempt");
            await Assert.That(attempts[i].GetProperty("StackTrace").GetString()).IsNotNull();
            await Assert.That(attempts[i].GetProperty("Time").GetDateTimeOffset() <= DateTimeOffset.UtcNow).IsTrue();
        }
    }

    [Test]
    [Arguments("+1")]
    [Arguments("-0")]
    [Arguments("1\0")]
    [Arguments("2147483647")]
    [Arguments("2147483648")]
    public async Task Invalid_failure_counters_dead_letter_in_both_encodings(string value)
    {
        using var provider = Provider(new Transport());
        var pipeline = Pipeline(provider, new());

        foreach (var name in new[] { FailureHeaders.Attempts, FailureHeaders.Redeliveries })
        {
            foreach (var utf8 in new[] { false, true })
            {
                var incoming = new Incoming { Utf8Counters = utf8 };
                incoming.Headers[name] = value;
                await Assert.That((await pipeline.ProcessAsync(incoming)).Kind).IsEqualTo(DispositionKind.DeadLetter);
            }
        }

        await Assert.That(provider.GetRequiredService<Control>().Calls).IsEqualTo(0);
    }

    [Test]
    [Arguments("2147483645", "0", 2)]
    [Arguments("2147483646", "0", 1)]
    [Arguments("2147483646", "+1", 0)]
    public async Task Exhausted_attempts_stop_immediate_and_delayed_retries(string attempts, string redeliveries, int calls)
    {
        using var provider = Provider(new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = TimeSpan.FromMinutes(1) } });
        var control = provider.GetRequiredService<Control>();
        control.Invoke = Throw;
        var classifier = new FailureClassifierBuilder().On<MessageEnvelopeException>(FailureAction.Retry).Build();
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[2],
            RedeliveryDelays = [TimeSpan.FromSeconds(1)]
        }, classifier: classifier);
        var incoming = new Incoming { Utf8Counters = true };
        incoming.Headers[FailureHeaders.Attempts] = attempts;
        incoming.Headers[FailureHeaders.Redeliveries] = redeliveries;

        var result = await pipeline.ProcessAsync(incoming);
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(control.Calls).IsEqualTo(calls);
        var count = result.DeadLetter.Headers.ToArray().Single(pair => pair.Key == FailureHeaders.Attempts);
        await Assert.That(count.Value.ToString()).IsEqualTo("2147483647");

        control.Invoke = static _ => default;
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.Complete);
    }

    [Test]
    [Arguments(FailureHeaders.Attempts)]
    [Arguments(FailureHeaders.Redeliveries)]
    public async Task Manual_retry_never_emits_an_unreadable_counter(string header)
    {
        using var provider = Provider(new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = TimeSpan.FromMinutes(1) } });
        provider.GetRequiredService<Control>().Invoke = context =>
        {
            context.Features.GetRequired<ISettlementFeature>().Retry(TimeSpan.FromSeconds(1));
            return default;
        };
        var incoming = new Incoming();
        incoming.Headers[header] = "2147483646";

        var result = await Pipeline(provider, new()).ProcessAsync(incoming);

        await Assert.That(result.Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(result.DeadLetter.Reason).IsEqualTo("Failure counter exhausted");
    }

    [Test]
    [Arguments("ce_type")]
    [Arguments("ce_id")]
    [Arguments(FailureHeaders.Attempts)]
    public async Task Malformed_poison_metadata_dead_letters_without_retry_or_stalling(string header)
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[2]
        });
        var incoming = new Incoming();

        if (header == FailureHeaders.Attempts)
        {
            incoming.Headers[header] = "invalid";
        }
        else
        {
            incoming.Headers.Remove(header);
        }

        var result = await pipeline.ProcessAsync(incoming);
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(provider.GetRequiredService<Control>().Calls).IsEqualTo(0);
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.Complete);
    }

    [Test]
    public async Task Classifier_discard_bypasses_retry_and_discards_buffered_sends()
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = async context =>
        {
            await context.Services.GetRequiredService<ISender>().SendAsync(new Payload());
            throw new ArgumentException("discard");
        };
        var classifier = new FailureClassifierBuilder().On<ArgumentException>(FailureAction.Discard).Build();
        var result = await Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[2]
        }, classifier: classifier).ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(transport.Sends.Count).IsEqualTo(0);
        await Assert.That(provider.GetRequiredService<Control>().Calls).IsEqualTo(1);
    }

    [Test]
    [Arguments(false, 0)]
    [Arguments(false, 2)]
    [Arguments(true, 0)]
    [Arguments(true, 2)]
    public async Task Failing_classifier_is_logged_and_the_default_policy_handles_the_original_error(bool undefined, int retries)
    {
        var logger = new TelemetryTests.Logger();
        using var provider = Provider(new Transport(), services => services.AddSingleton<ILoggerFactory>(new TelemetryTests.LoggerFactory(logger)));
        provider.GetRequiredService<Control>().Invoke = Throw;
        var classifier = new FailureClassifierTests.Faulty(undefined);
        var result = await Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[retries]
        }, classifier: classifier, recordMetrics: true).ProcessAsync(new());

        await Assert.That(provider.GetRequiredService<Control>().Calls).IsEqualTo(retries + 1);
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(result.DeadLetter.Description).Contains("failed attempt");
        var history = result.DeadLetter.Headers.ToArray().Single(header => header.Key == FailureHeaders.History).Value.ToString();
        await Assert.That(history).Contains("failed attempt");
        await Assert.That(history).DoesNotContain(classifier.Message);
        // Every attempt logs the handler's error and one classification error.
        await Assert.That(logger.Entries.Select(static entry => (entry.Id.Id, entry.Exception!.Message)))
            .IsEquivalentTo(Enumerable.Range(0, retries + 1).SelectMany(_ => new[] { (1, "failed attempt"), (3, classifier.Message) }));
        await Assert.That(logger.Entries.All(static entry => Equals(entry.Scope["MessageId"], "original"))).IsTrue();
    }

    [Test]
    public async Task Failing_classifier_keeps_redelivery_and_permanent_contract_defaults()
    {
        var transport = new Transport
        {
            Capabilities = new()
            {
                DeadLetter = true,
                MaxRedeliveryDelay = TimeSpan.FromMinutes(1)
            }
        };
        using var provider = Provider(transport);
        var control = provider.GetRequiredService<Control>();
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[2],
            RedeliveryDelays = [TimeSpan.FromSeconds(5)],
            Jitter = 0
        }, classifier: new FailureClassifierTests.Faulty(undefined: false));
        control.Invoke = Throw;
        var transient = await pipeline.ProcessAsync(new());
        await Assert.That(transient.Kind).IsEqualTo(DispositionKind.Redeliver);
        await Assert.That(transient.Delay).IsEqualTo(TimeSpan.FromSeconds(5));
        control.Calls = 0;
        control.Invoke = static _ => throw new MessageEnvelopeException("permanent");
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(control.Calls).IsEqualTo(1);
    }

    [Test]
    [Arguments(0)]
    [Arguments(2)]
    public async Task Cancellation_while_classifying_propagates_without_a_decision(int retries)
    {
        var logger = new TelemetryTests.Logger();
        using var provider = Provider(new Transport(), services => services.AddSingleton<ILoggerFactory>(new TelemetryTests.LoggerFactory(logger)));
        provider.GetRequiredService<Control>().Invoke = Throw;
        using var cancellation = new CancellationTokenSource();
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[retries]
        }, classifier: new FailureClassifierTests.Cancelling(cancellation), recordMetrics: true);
        await Assert.That(async () => await pipeline.ProcessAsync(new(), cancellation.Token)).Throws<OperationCanceledException>();
        await Assert.That(provider.GetRequiredService<Control>().Calls).IsEqualTo(1);
        await Assert.That(logger.Entries.Select(static entry => entry.Id.Id)).IsEquivalentTo([1]);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Retry_only_circuit_dead_letters_permanent_failures_and_counts_them_as_successes(bool retryOnly)
    {
        var transport = new Transport { Capabilities = new() };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = _ => throw new ArgumentException("permanent");
        var failure = new FailurePipeline(provider, "test", "source", "consumer", new()
        {
            DeadLetterEndpoint = "errors"
        }, Copy);
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>(), failure,
            new FailureClassifierBuilder().On<ArgumentException>(FailureAction.DeadLetter).Build())
            .Handler(provider.GetRequiredService<HandlerRegistry>().GetHandler<Payload, Handler>()).Build(1);
        using var circuit = new ConsumerCircuit(1, 1, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1), new ConsumerCircuitTests.Clock());
        pipeline.Circuit = circuit;
        pipeline.CircuitCountsRetryFailuresOnly = retryOnly;
        var result = await new ReceivePipeline<Incoming, Binding>(pipeline, new HeaderNames(), 1).ProcessAsync(new());
        // Without native delivery limits a held permanent failure would block its key forever.
        await Assert.That(result.Kind).IsEqualTo(retryOnly ? DispositionKind.Complete : DispositionKind.Redeliver);
        await Assert.That(transport.Sends.Count).IsEqualTo(retryOnly ? 1 : 0);
        await Assert.That(circuit.State).IsEqualTo(retryOnly ? 0 : 1);
    }

    [Test]
    public async Task Dead_letter_copy_is_explicit_and_preserves_original_headers_and_body()
    {
        var transport = new Transport { Capabilities = new() };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;
        var result = await Pipeline(provider, new()
        {
            DeadLetterEndpoint = "errors"
        }, Copy).ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.Complete);
        var copy = transport.Sends.Single();
        await Assert.That(copy.Destination).IsEqualTo("errors");
        await Assert.That(copy.DeliverAt).IsNull();
        await Assert.That(copy.Headers["ce_id"]).IsEqualTo("original");
        await Assert.That(copy.Headers["custom"]).IsEqualTo("preserved");
        await Assert.That(copy.Headers.ContainsKey(FailureHeaders.History)).IsTrue();
        await Assert.That(transport.CapabilityReads).IsEqualTo(3);
    }

    [Test]
    public async Task Failure_policy_counts_retried_deliveries_and_acknowledged_dead_letter_copies()
    {
        var transport = new Transport { Capabilities = new() };
        using var provider = Provider(transport);
        var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        var control = provider.GetRequiredService<Control>();
        control.Invoke = context => control.Calls == 2 ? default : Throw(context);
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = [TimeSpan.Zero],
            DeadLetterEndpoint = "errors"
        }, Copy, recordMetrics: true);

        await pipeline.ProcessAsync(new());
        await pipeline.ProcessAsync(new());

        await Assert.That(control.Calls).IsEqualTo(4);
        await Assert.That(transport.Sends.Single().Destination).IsEqualTo("errors");
        await Assert.That(metrics.Values.Where(v => v.Name == "messaging.client.consumed.messages").Sum(v => v.Number)).IsEqualTo(2);
        await Assert.That(metrics.Values.Where(v => v.Name == "relayer.retries").Sum(v => v.Number)).IsEqualTo(2);
        var deadLettered = metrics.Values.Single(v => v.Name == "relayer.dead_lettered");
        await Assert.That(deadLettered.Number).IsEqualTo(1);
        await Assert.That(deadLettered.Tags["messaging.destination.name"]).IsEqualTo("source");
    }

    [Test]
    public async Task Dead_letter_copy_keeps_the_endpoint_validated_at_composition()
    {
        var transport = new Transport { Capabilities = new() };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;
        var options = new FailureOptions { DeadLetterEndpoint = "errors", RetryDelays = [] };
        var pipeline = Pipeline(provider, options, Copy);
        options.DeadLetterEndpoint = "replacement-errors";

        var result = await pipeline.ProcessAsync(new());

        await Assert.That(result.Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(transport.Sends.Single().Destination).IsEqualTo("errors");
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task Pending_failed_or_cancelled_fallback_never_returns_completion(bool durableScheduler, bool cancel)
    {
        var transport = new Transport { Capabilities = new() { MaxDeliveryDelay = TimeSpan.FromSeconds(10) } };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.Pending = gate.Task;
        var scheduler = new Scheduler { Pending = gate.Task };
        var options = new FailureOptions
        {
            RetryDelays = [],
            RedeliveryDelays = durableScheduler ? [TimeSpan.FromMinutes(1)] : [],
            DeadLetterEndpoint = "errors",
            CopyTimeout = TimeSpan.FromMinutes(10)
        };
        var pipeline = Pipeline(provider, options, Copy, scheduler);
        using var cancellation = new CancellationTokenSource();
        var pending = pipeline.ProcessAsync(new(), cancellation.Token);
        await Assert.That(pending.IsCompleted).IsFalse();

        if (cancel)
        {
            cancellation.Cancel();
            await Assert.That(async () => await pending).Throws<OperationCanceledException>();
        }
        else
        {
            gate.SetException(new ApplicationException("durable write failed"));
            await Assert.That(async () => await pending).Throws<ApplicationException>();
        }

        await Assert.That(transport.Sends.Count).IsEqualTo(0);
        await Assert.That(scheduler.Copies.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Copy_timeout_cancels_a_stuck_dead_letter_or_redelivery_send(bool redeliver)
    {
        var transport = new Transport { Capabilities = new() { MaxDeliveryDelay = TimeSpan.FromSeconds(10) } };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;
        // Never completes, so only the token passed to the send can end it.
        var stuck = new TaskCompletionSource().Task;
        transport.Pending = stuck;
        var scheduler = new Scheduler { Pending = stuck };
        using var metrics = new TelemetryTests.Capture(provider.GetRequiredService<RelayerInstrumentation>());
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = [],
            RedeliveryDelays = redeliver ? [TimeSpan.FromMinutes(1)] : [],
            DeadLetterEndpoint = "errors",
            CopyTimeout = TimeSpan.FromMilliseconds(1)
        }, Copy, scheduler, recordMetrics: true);

        // The outer wait only bounds a regression: it fails with TimeoutException instead of hanging the run.
        await Assert.That(async () => await pipeline.ProcessAsync(new(), CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(30)))
            .Throws<OperationCanceledException>();

        await Assert.That(transport.Sends.Count).IsEqualTo(0);
        await Assert.That(scheduler.Copies.Count).IsEqualTo(0);
        await Assert.That(metrics.Values.Any(value => value.Name == "relayer.dead_lettered")).IsFalse();
    }

    [Test]
    public async Task Flush_failure_propagates_without_retry_or_dead_letter_after_partial_send()
    {
        var transport = new Transport { FailAfter = 1 };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = async context =>
        {
            var sender = context.Services.GetRequiredService<ISender>();
            await sender.SendAsync(new Payload());
            await sender.SendAsync(new Payload());
        };
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[2]
        });
        await Assert.That(async () => await pipeline.ProcessAsync(new())).Throws<ApplicationException>();
        await Assert.That(provider.GetRequiredService<Control>().Calls).IsEqualTo(1);
        await Assert.That(transport.Sends.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(0L, 1L)]
    [Arguments(1L, 1L)]
    [Arguments(10_000L, 1L)]
    [Arguments(19_000L, 2L)]
    [Arguments(20_000L, 2L)]
    public async Task System_retry_timer_rounds_the_jittered_delay_up(long jitteredTicks, long expectedMilliseconds)
    {
        var delay = FailurePipeline.GetSystemTimerDelay(TimeSpan.FromTicks(jitteredTicks));

        await Assert.That(delay).IsEqualTo(TimeSpan.FromMilliseconds(expectedMilliseconds));
    }

    [Test]
    [Arguments(1L, 0.0)]
    [Arguments(1L, 1.0)]
    [Arguments(TimeSpan.TicksPerMillisecond, 1.0)]
    public async Task Positive_system_retry_backoff_uses_a_timer(long ticks, double jitter)
    {
        using var provider = Provider(new Transport());
        var failure = new FailurePipeline(provider, "test", "source", "consumer", new()
        {
            RetryDelays = [TimeSpan.FromTicks(ticks)],
            Jitter = jitter
        });

        // A timer may fire before the assertion. The zero-delay path returns the shared completed task.
        var pending = failure.WaitRetryAsync(0, CancellationToken.None).AsTask();
        await Assert.That(pending).IsNotSameReferenceAs(Task.CompletedTask);
        await pending;
    }

    [Test]
    public async Task Explicit_zero_system_retry_backoff_completes_immediately()
    {
        using var provider = Provider(new Transport());
        var failure = new FailurePipeline(provider, "test", "source", "consumer", new()
        {
            RetryDelays = [TimeSpan.Zero],
            Jitter = 1
        });

        await Assert.That(failure.WaitRetryAsync(0, CancellationToken.None).IsCompletedSuccessfully).IsTrue();
    }

    [Test]
    [Arguments(1L, false)]
    [Arguments(TimeSpan.TicksPerMillisecond + 1, false)]
    [Arguments(1L, true)]
    public async Task Fractional_retry_backoff_uses_custom_clock_tick_precision(long ticks, bool cancel)
    {
        var time = new ControlledTime();
        using var provider = Provider(new Transport());
        using var cancellation = new CancellationTokenSource();
        var delay = TimeSpan.FromTicks(ticks);
        var failure = new FailurePipeline(provider, "test", "source", "consumer", new()
        {
            RetryDelays = [delay],
            Jitter = 0
        }, timeProvider: time);

        var pending = failure.WaitRetryAsync(0, cancellation.Token);
        await Assert.That(time.Delay).IsEqualTo(delay);
        await Assert.That(pending.IsCompleted).IsFalse();

        if (cancel)
        {
            cancellation.Cancel();
            await Assert.That(async () => await pending).Throws<OperationCanceledException>();
        }
        else
        {
            time.Fire();
            await pending;
        }

        await Assert.That(time.TimerDisposed).IsTrue();
    }

    [Test]
    public async Task Retry_backoff_is_jittered_and_cancellation_does_not_settle()
    {
        var time = new ControlledTime();
        var transport = new Transport();
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;
        using var cancellation = new CancellationTokenSource();
        var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new[] { TimeSpan.FromSeconds(10) },
            Jitter = .5
        }, time: time, recordMetrics: true, jitterSource: new FixedRandom(.5));
        var pending = pipeline.ProcessAsync(new(), cancellation.Token);
        await Assert.That(pending.IsCompleted).IsFalse();
        await Assert.That(time.Delay).IsEqualTo(TimeSpan.FromSeconds(7.5));
        cancellation.Cancel();
        await Assert.That(async () => await pending).Throws<OperationCanceledException>();
        await Assert.That(metrics.Values.Any(value => value.Name == "relayer.retries")).IsFalse();
        await Assert.That(provider.GetRequiredService<Control>().Calls).IsEqualTo(1);
        await Assert.That(transport.Sends.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Redelivery_delay_is_jittered(bool native)
    {
        var delay = TimeSpan.FromSeconds(10);
        var time = new SettableTime { Now = DateTimeOffset.UnixEpoch };
        var transport = new Transport
        {
            Capabilities = new()
            {
                DeadLetter = true,
                MaxRedeliveryDelay = native ? delay : null,
                MaxDeliveryDelay = delay
            }
        };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;

        var result = await Pipeline(provider, new()
        {
            RetryDelays = [],
            RedeliveryDelays = [delay],
            Jitter = .5
        }, Copy, time: time, jitterSource: new FixedRandom(.5)).ProcessAsync(new());

        if (native)
        {
            await Assert.That(result.Kind).IsEqualTo(DispositionKind.Redeliver);
            await Assert.That(result.Delay).IsEqualTo(TimeSpan.FromSeconds(7.5));
        }
        else
        {
            await Assert.That(result.Kind).IsEqualTo(DispositionKind.Complete);
            await Assert.That(transport.Sends.Single().DeliverAt).IsEqualTo(time.Now + TimeSpan.FromSeconds(7.5));
        }
    }

    [Test]
    public async Task Redelivery_delay_without_jitter_is_exact()
    {
        // A double cannot represent this tick count, so jitter arithmetic would change it even with a zero fraction.
        var delay = TimeSpan.FromTicks((1L << 53) + 1);
        var transport = new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = delay } };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;

        var result = await Pipeline(provider, new()
        {
            RetryDelays = [],
            RedeliveryDelays = [delay],
            Jitter = 0
        }).ProcessAsync(new());

        await Assert.That(result.Kind).IsEqualTo(DispositionKind.Redeliver);
        await Assert.That(result.Delay).IsEqualTo(delay);
    }

    [Test]
    public async Task Startup_rejects_missing_executors_even_when_capability_limits_exist()
    {
        var transport = new Transport { Capabilities = new() { MaxDeliveryDelay = TimeSpan.FromHours(1) } };
        using var provider = Provider(transport);
        await Assert.That(() => new FailurePipeline(provider, "test", "source", "consumer"))
            .Throws<InvalidOperationException>().WithMessageContaining("DeadLetterEndpoint");
        transport.Capabilities = transport.Capabilities with
        {
            DeadLetter = true
        };
        // A fresh provider has a fresh capability cache; no mutable global state.
        using var other = Provider(transport);
        await Assert.That(() => new FailurePipeline(other, "test", "source", "consumer", new() { RedeliveryDelays = new[] { TimeSpan.FromSeconds(1) } }))
            .Throws<InvalidOperationException>().WithMessageContaining("copy executor");
        using var third = Provider(new Transport());
        await Assert.That(() => new FailurePipeline(third, "test", "source", "consumer", new() { RedeliveryDelays = new[] { TimeSpan.FromDays(1) } }, Copy))
            .Throws<InvalidOperationException>().WithMessageContaining("IFailureScheduler");
    }

    [Test]
    public async Task Startup_validates_longest_delay_and_reuses_endpoint_validator()
    {
        var transport = new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = TimeSpan.FromSeconds(5) } };
        using var provider = Provider(transport);
        await Assert.That(() => new FailurePipeline(provider, "test", "source", "consumer", new() { RedeliveryDelays = new[] { TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(6) } }))
            .Throws<InvalidOperationException>().WithMessageContaining("source");
        using var invalid = Provider(new Transport { Capabilities = new() { DeadLetter = true, MaxBatchSize = 0 } });
        await Assert.That(() => new FailurePipeline(invalid, "test", "source", "consumer"))
            .Throws<InvalidOperationException>().WithMessageContaining("MaxBatchSize");
    }

    [Test]
    public async Task Concurrent_attempts_keep_senders_isolated_and_pool_handles_more_than_one_segment()
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        var control = provider.GetRequiredService<Control>();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var senders = new HashSet<ISender>(ReferenceEqualityComparer.Instance);
        control.Invoke = context =>
        {
            senders.Add(context.Services.GetRequiredService<ISender>());
            return new(gate.Task);
        };
        var pipeline = Pipeline(provider);
        var tasks = new Task<Disposition>[70];

        for (var i = 0; i < tasks.Length; i++)
        {
            tasks[i] = pipeline.ProcessAsync(new()).AsTask();
        }

        await Assert.That(senders.Count).IsEqualTo(70);
        gate.SetResult();
        await Task.WhenAll(tasks);
        // Return and rent again after every sender slot is occupied.
        control.Invoke = null;
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.Complete);
    }

    [Test]
    public async Task Scope_disposal_must_succeed_before_buffered_sends_escape()
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        var control = provider.GetRequiredService<Control>();
        control.Invoke = context => context.Services.GetRequiredService<ISender>().SendAsync(new Payload());
        control.Dispose = static () => ValueTask.FromException(new ApplicationException("scope failed"));
        var pipeline = Pipeline(provider);
        await Assert.That(async () => await pipeline.ProcessAsync(new())).Throws<ApplicationException>();
        await Assert.That(transport.Sends.Count).IsEqualTo(0);
        control.Dispose = null;
        await pipeline.ProcessAsync(new());
        await Assert.That(transport.Sends.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    public async Task Disposal_sends_escape_only_when_handler_and_scope_succeed(bool failHandler, bool failDisposal)
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        var control = provider.GetRequiredService<Control>();
        ISender sender = null!;
        control.Invoke = context =>
        {
            sender = context.Services.GetRequiredService<ISender>();
            return failHandler ? Throw(context) : default;
        };
        control.Dispose = async () =>
        {
            await sender.SendWithoutOutboxAsync(new Payload());
            await Assert.That(transport.Sends.Count).IsEqualTo(0);

            if (failDisposal)
            {
                throw new ApplicationException("scope failed after sending");
            }
        };
        var pipeline = Pipeline(provider);

        if (failDisposal)
        {
            await Assert.That(async () => await pipeline.ProcessAsync(new())).Throws<ApplicationException>();
        }
        else
        {
            await Assert.That((await pipeline.ProcessAsync(new())).Kind)
                .IsEqualTo(failHandler ? DispositionKind.DeadLetter : DispositionKind.Complete);
        }

        await Assert.That(transport.Sends.Count).IsEqualTo(failHandler || failDisposal ? 0 : 1);

        control.Invoke = null;
        control.Dispose = null;
        await pipeline.ProcessAsync(new());
        await Assert.That(transport.Sends.Count).IsEqualTo(failHandler || failDisposal ? 0 : 1);
        await using var scope = provider.CreateAsyncScope();
        var reused = scope.ServiceProvider.GetRequiredService<ISender>();
        await Assert.That(reused).IsSameReferenceAs(sender);
        await reused.SendAsync(new Payload());
        await Assert.That(transport.Sends.Count).IsEqualTo(failHandler || failDisposal ? 1 : 2);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Sender_stays_reserved_until_every_disposer_finishes(bool failDisposal)
    {
        var transport = new Transport();
        using var provider = Provider(transport, services => services.AddScoped<IOutboxEnlistment>(scope =>
        {
            // Sender resolves its outbox first, so DI disposes Sender before Lifetime.
            _ = scope.GetRequiredService<Lifetime>();
            return new InactiveOutbox();
        }));
        var control = provider.GetRequiredService<Control>();
        var disposing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ISender sender = null!;
        control.Invoke = context =>
        {
            sender = context.Services.GetRequiredService<ISender>();
            return default;
        };
        control.Dispose = async () =>
        {
            disposing.SetResult();
            await finish.Task;
            await sender.SendWithoutOutboxAsync(new Payload());

            if (failDisposal)
            {
                throw new ApplicationException("scope failed after sending");
            }
        };
        var pipeline = Pipeline(provider);
        var pending = pipeline.ProcessAsync(new());
        await disposing.Task;
        // The other scope also owns a Lifetime. Only the suspended disposer uses this callback.
        control.Dispose = null;

        try
        {
            await Assert.That(pending.IsCompleted).IsFalse();
            await using var other = provider.CreateAsyncScope();
            var otherSender = other.ServiceProvider.GetRequiredService<ISender>();
            await Assert.That(otherSender).IsNotSameReferenceAs(sender);
            await otherSender.SendWithoutOutboxAsync(new Payload());
            await Assert.That(transport.Sends.Count).IsEqualTo(1);
        }
        finally
        {
            finish.SetResult();
        }

        if (failDisposal)
        {
            await Assert.That(async () => await pending).Throws<ApplicationException>();
        }
        else
        {
            await Assert.That((await pending).Kind).IsEqualTo(DispositionKind.Complete);
        }

        await Assert.That(transport.Sends.Count).IsEqualTo(failDisposal ? 1 : 2);
    }

    [Test]
    public async Task Successful_processing_adds_no_allocations_beyond_equivalent_native_DI_and_JSON()
    {
        var transport = new Transport();
        using var provider = Provider(transport, static services =>
        {
            // DI compiles constructor call sites in the background. Factories avoid temporary argument
            // arrays in its interpreter, so compilation timing cannot change either allocation sample.
            services.AddScoped(static scope => new Lifetime(scope.GetRequiredService<Control>()));
            services.AddScoped(static scope => new Handler(scope.GetRequiredService<Control>(), scope.GetRequiredService<Lifetime>()));
        });
        var pipeline = Pipeline(provider);
        var incoming = new Incoming();
        var serializer = provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>();
        var scopes = provider.GetRequiredService<IServiceScopeFactory>();

        for (var i = 0; i < 1000; i++)
        {
            ProcessSynchronously(pipeline, incoming);
            NativeSynchronously(scopes, serializer, incoming);
        }

        var start = GC.GetAllocatedBytesForCurrentThread();
        // The pooled attempt sender is attached without any DI disposal bookkeeping, so it is absent here.
        for (var i = 0; i < 1000; i++)
        {
            NativeSynchronously(scopes, serializer, incoming);
        }

        var nativeBytes = GC.GetAllocatedBytesForCurrentThread() - start;
        start = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            ProcessSynchronously(pipeline, incoming);
        }

        var pipelineBytes = GC.GetAllocatedBytesForCurrentThread() - start;
        await Assert.That(pipelineBytes).IsEqualTo(nativeBytes);

        static void NativeSynchronously(IServiceScopeFactory scopes,
            Relayer.Serialization.IMessageSerializer serializer, Incoming incoming)
        {
            var scope = new AsyncServiceScope(scopes.CreateScope());
            _ = scope.ServiceProvider.GetRequiredService<Handler>();
            _ = serializer.Deserialize<Payload>(new(incoming.Body));
            var pending = scope.DisposeAsync();

            if (!pending.IsCompletedSuccessfully)
            {
                throw new InvalidOperationException("The allocation fixture must dispose synchronously.");
            }

            pending.GetAwaiter().GetResult();
        }
    }

    [Test]
    public async Task Singleton_handlers_open_a_scope_only_when_services_are_requested()
    {
        using var provider = Provider(new Transport());
        var control = provider.GetRequiredService<Control>();
        var scopes = new CountingScopes(provider.GetRequiredService<IServiceScopeFactory>());
        var pipeline = SingletonPipeline(provider, scopes);
        var composed = scopes.Created;
        await pipeline.ProcessAsync(new());
        await pipeline.ProcessAsync(new());
        await Assert.That(control.Calls).IsEqualTo(2);
        await Assert.That(scopes.Created).IsEqualTo(composed);

        var disposed = 0;
        control.Dispose = () =>
        {
            disposed++;
            return default;
        };
        control.Invoke = static context =>
        {
            _ = context.Services.GetRequiredService<Lifetime>();
            return default;
        };
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(scopes.Created).IsEqualTo(composed + 1);
        await Assert.That(disposed).IsEqualTo(1);
    }

    [Test]
    public async Task On_demand_scopes_are_fresh_per_attempt_and_keep_failed_sends_buffered()
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        var control = provider.GetRequiredService<Control>();
        var scopes = new CountingScopes(provider.GetRequiredService<IServiceScopeFactory>());
        var pipeline = SingletonPipeline(provider, scopes, new()
        {
            RetryDelays = new TimeSpan[1],
            Jitter = 0
        });
        var composed = scopes.Created;
        control.Invoke = async context =>
        {
            await context.Services.GetRequiredService<ISender>().SendWithoutOutboxAsync(new Payload());
            await Assert.That(transport.Sends.Count).IsEqualTo(0);

            if (context.Attempt == 1)
            {
                throw new InvalidOperationException("failed attempt");
            }
        };
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(scopes.Created).IsEqualTo(composed + 2);
        await Assert.That(transport.Sends.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Concurrent_service_requests_share_one_on_demand_scope()
    {
        using var provider = Provider(new Transport());
        var control = provider.GetRequiredService<Control>();
        var scopes = new CountingScopes(provider.GetRequiredService<IServiceScopeFactory>());
        var pipeline = SingletonPipeline(provider, scopes);
        var composed = scopes.Created;
        var resolved = new ConcurrentBag<Lifetime>();
        control.Invoke = async context =>
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var work = Enumerable.Range(0, 16).Select(_ => Task.Run(async () =>
            {
                await gate.Task;
                resolved.Add(context.Services.GetRequiredService<Lifetime>());
            })).ToArray();
            gate.SetResult();
            await Task.WhenAll(work);
        };
        await pipeline.ProcessAsync(new());
        await Assert.That(scopes.Created).IsEqualTo(composed + 1);
        await Assert.That(resolved.Distinct().Count()).IsEqualTo(1);
    }

    [Test]
    public async Task An_on_demand_scope_is_hidden_from_concurrent_readers_until_its_sender_is_attached()
    {
        MessageContext? current = null;
        var published = false;
        using var provider = Provider(new Transport(), services => services.AddScoped<IOutboxEnlistment>(_ =>
        {
            // Sender creation resolves this. A reader that finishes here could send before buffering starts.
            var context = current!;
            published = Task.Run(() => context.Services).Wait(TimeSpan.FromMilliseconds(200));
            return new InactiveOutbox();
        }));
        var control = provider.GetRequiredService<Control>();
        var pipeline = SingletonPipeline(provider, provider.GetRequiredService<IServiceScopeFactory>());
        control.Invoke = context =>
        {
            current = context;
            _ = context.Services;
            return default;
        };
        await pipeline.ProcessAsync(new());
        await Assert.That(published).IsFalse();
    }

    [Test]
    public async Task A_failed_sender_attachment_does_not_open_a_second_scope()
    {
        var failures = 0;
        using var provider = Provider(new Transport(), services => services.AddScoped<ISender>(_ =>
        {
            failures++;
            throw new ApplicationException("sender failed");
        }));
        var control = provider.GetRequiredService<Control>();
        var scopes = new CountingScopes(provider.GetRequiredService<IServiceScopeFactory>());
        var pipeline = SingletonPipeline(provider, scopes, FailureOptions.None);
        var composed = scopes.Created;
        control.Invoke = static context =>
        {
            try
            {
                _ = context.Services;
            }
            catch (ApplicationException)
            {
            }

            _ = context.Services;
            return default;
        };
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(failures).IsEqualTo(2);
        await Assert.That(scopes.Created).IsEqualTo(composed + 1);
    }

    [Test]
    public async Task Ordinary_scope_senders_work_but_are_not_returned_to_the_pool()
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        var pipeline = Pipeline(provider);
        await pipeline.ProcessAsync(new());
        ISender first;

        await using (var scope = provider.CreateAsyncScope())
        {
            first = scope.ServiceProvider.GetRequiredService<ISender>();
            await first.SendAsync(new Payload());
        }

        await using (var scope = provider.CreateAsyncScope())
        {
            var second = scope.ServiceProvider.GetRequiredService<ISender>();
            await Assert.That(second).IsNotSameReferenceAs(first);
            await second.SendAsync(new Payload());
        }

        await Assert.That(transport.Sends.Count).IsEqualTo(2);
    }

    [Test]
    public async Task A_later_scoped_registration_keeps_one_scope_per_attempt()
    {
        using var provider = Provider(new Transport(), static services =>
            services.AddScoped(static scope => new SingletonHandler(scope.GetRequiredService<Control>())));
        var scopes = new CountingScopes(provider.GetRequiredService<IServiceScopeFactory>());
        var pipeline = SingletonPipeline(provider, scopes);
        var composed = scopes.Created;
        await pipeline.ProcessAsync(new());
        await Assert.That(scopes.Created).IsEqualTo(composed + 1);
    }

    [Test]
    public async Task Singleton_handlers_allocate_nothing_beyond_JSON()
    {
        using var provider = Provider(new Transport());
        var pipeline = SingletonPipeline(provider, provider.GetRequiredService<IServiceScopeFactory>());
        var incoming = new Incoming();
        var serializer = provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>();

        for (var i = 0; i < 1000; i++)
        {
            ProcessSynchronously(pipeline, incoming);
            _ = serializer.Deserialize<Payload>(new(incoming.Body));
        }
        // Retain every window without logging inside either measurement. A completed ValueTask
        // keeps thread-local counters on this thread; suspension invalidates this comparison.
        var jsonWindows = new long[1000];
        var pipelineWindows = new long[1000];
        var collectionsBefore = (GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2));
        var start = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            _ = serializer.Deserialize<Payload>(new(incoming.Body));
            jsonWindows[i] = GC.GetAllocatedBytesForCurrentThread() - before;
        }

        var jsonBytes = GC.GetAllocatedBytesForCurrentThread() - start;
        start = GC.GetAllocatedBytesForCurrentThread();
        // Measure the synchronous pipeline, excluding the test caller's runtime-async await machinery.
        // Requiring completion also keeps both per-thread counters on the same thread.
        for (var i = 0; i < 1000; i++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            ProcessSynchronously(pipeline, incoming);
            pipelineWindows[i] = GC.GetAllocatedBytesForCurrentThread() - before;
        }

        var pipelineBytes = GC.GetAllocatedBytesForCurrentThread() - start;
        var collectionsAfter = (GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2));

        if (pipelineBytes != jsonBytes)
        {
            Console.WriteLine($"Singleton allocation comparison: JSON={jsonBytes}; pipeline={pipelineBytes}; collections before={collectionsBefore}; after={collectionsAfter}; runtime={System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription}");

            for (var i = 0; i < jsonWindows.Length; i++)
            {
                Console.WriteLine($"window={i}; JSON={jsonWindows[i]}; pipeline={pipelineWindows[i]}");
            }
        }

        await Assert.That(pipelineBytes).IsEqualTo(jsonBytes);
    }

    // Allocation samples must exclude the test caller's await machinery and stay on one thread.
    private static void ProcessSynchronously(ReceivePipeline<Incoming, Binding> pipeline, Incoming incoming)
    {
        var pending = pipeline.ProcessAsync(incoming);

        if (!pending.IsCompletedSuccessfully)
        {
            throw new InvalidOperationException("The allocation fixture must complete synchronously.");
        }

        _ = pending.GetAwaiter().GetResult();
    }

    [Test]
    public async Task A_completed_backoff_retries_then_processes_successfully()
    {
        var time = new ControlledTime();
        var transport = new Transport();
        using var provider = Provider(transport);
        var control = provider.GetRequiredService<Control>();
        control.Invoke = context => context.Attempt == 1 ? Throw(context) : default;
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new[] { TimeSpan.FromSeconds(10) },
            Jitter = 0
        }, time: time);
        var pending = pipeline.ProcessAsync(new());
        await Assert.That(control.Calls).IsEqualTo(1);
        await Assert.That(time.Delay).IsEqualTo(TimeSpan.FromSeconds(10));
        time.Fire();
        await Assert.That((await pending).Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(control.Calls).IsEqualTo(2);
    }

    [Test]
    public async Task Scheduled_copy_preserves_native_configuration_but_outbox_rejects_it()
    {
        var transport = new Transport { Capabilities = new() { DeadLetter = true, MaxDeliveryDelay = TimeSpan.FromSeconds(1) } };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = Throw;

        static OutgoingMessage NativeCopy(MessageContext context)
        {
            var original = Copy(context);
            var options = new SendOptions().ConfigureNative<Native>(static native => native.Attempt = 42);
            return new(original.Destination, original.Body, original.Headers, original.OrderingKey, options: options);
        }

        var pipeline = Pipeline(provider, new()
        {
            RedeliveryDelays = new[] { TimeSpan.FromSeconds(1) }
        }, NativeCopy);
        await pipeline.ProcessAsync(new());
        await Assert.That(transport.Sends.Single().NativeAttempt).IsEqualTo(42);
        var scheduler = new Scheduler();
        var outbox = Pipeline(provider, new()
        {
            RedeliveryDelays = new[] { TimeSpan.FromSeconds(2) }
        }, NativeCopy, scheduler);
        await Assert.That(async () => await outbox.ProcessAsync(new())).Throws<InvalidOperationException>().WithMessageContaining("Native configurators");
        await Assert.That(scheduler.Copies.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Corrupt_history_does_not_prevent_dead_lettering()
    {
        using var provider = Provider(new Transport());
        provider.GetRequiredService<Control>().Invoke = Throw;
        var pipeline = Pipeline(provider);
        var incoming = new Incoming();
        incoming.Headers[FailureHeaders.History] = "not-json";
        var result = await pipeline.ProcessAsync(incoming);
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.DeadLetter);
    }

    [Test]
    [Arguments("null")]
    [Arguments("""{"Attempts":null}""")]
    public async Task History_without_attempts_is_replaced_when_dead_lettering(string incomingHistory)
    {
        var history = await DeadLetterWithHistoryAsync(incomingHistory);

        await Assert.That(history.OriginalMessageId).IsEqualTo("original");
        await Assert.That(history.Consumer).IsEqualTo("consumer");
        await Assert.That(history.Truncated).IsTrue();
        await Assert.That(history.Attempts.Count).IsEqualTo(1);
        await Assert.That(history.Attempts[0].Message).IsEqualTo("failed attempt");
    }

    [Test]
    [Arguments("""[null,{"Attempt":3,"Message":"earlier"}]""")]
    [Arguments("""[{"Attempt":3,"Message":"earlier"},null]""")]
    public async Task Null_history_attempts_are_removed_when_dead_lettering(string attempts)
    {
        var history = await DeadLetterWithHistoryAsync($$"""{"OriginalMessageId":"first","Attempts":{{attempts}}}""");

        await Assert.That(history.OriginalMessageId).IsEqualTo("first");
        await Assert.That(history.Truncated).IsTrue();
        await Assert.That(history.Attempts.Count).IsEqualTo(2);
        await Assert.That(history.Attempts[0].Attempt).IsEqualTo(3);
        await Assert.That(history.Attempts[0].Message).IsEqualTo("earlier");
        await Assert.That(history.Attempts[1].Message).IsEqualTo("failed attempt");
    }

    [Test]
    public async Task Null_history_texts_become_empty_when_dead_lettering()
    {
        var history = await DeadLetterWithHistoryAsync("""
            {"OriginalMessageId":null,"Consumer":null,"Host":null,"Attempts":[
                {"Attempt":3,"Consumer":null,"Host":null,"ExceptionType":null,"Message":null,"StackTrace":null}]}
            """);

        await Assert.That(history.OriginalMessageId).IsNull();
        await Assert.That(history.Consumer).IsEqualTo("");
        await Assert.That(history.Host).IsEqualTo("");
        await Assert.That(history.Truncated).IsFalse();
        await Assert.That(history.Attempts.Count).IsEqualTo(2);

        var earlier = history.Attempts[0];
        await Assert.That(earlier.Attempt).IsEqualTo(3);
        await Assert.That(earlier.Consumer).IsEqualTo("");
        await Assert.That(earlier.Host).IsEqualTo("");
        await Assert.That(earlier.ExceptionType).IsEqualTo("");
        await Assert.That(earlier.Message).IsEqualTo("");
        await Assert.That(earlier.StackTrace).IsNull();
        await Assert.That(history.Attempts[1].Message).IsEqualTo("failed attempt");
    }

    private static async Task<FailureHistory> DeadLetterWithHistoryAsync(string incomingHistory)
    {
        using var provider = Provider(new Transport());
        provider.GetRequiredService<Control>().Invoke = Throw;
        var incoming = new Incoming();
        incoming.Headers[FailureHeaders.History] = incomingHistory;
        var result = await Pipeline(provider, FailureOptions.None).ProcessAsync(incoming);
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.DeadLetter);
        var json = result.DeadLetter.Headers.ToArray().Single(header => header.Key == FailureHeaders.History).Value.ToString();
        return JsonSerializer.Deserialize(json, FailureJsonContext.Default.FailureHistory)!;
    }

    [Test]
    public async Task Concurrent_sends_in_one_attempt_keep_distinct_payloads_and_options()
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = async context =>
        {
            var sender = context.Services.GetRequiredService<ISender>();
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var sends = Enumerable.Range(0, 70).Select(async index =>
            {
                await gate.Task;
                await sender.SendAsync(new Payload(), options => options.ConfigureNative<Native>(native => native.Attempt = index));
            }).ToArray();
            gate.SetResult();
            await Task.WhenAll(sends);
        };
        var pipeline = Pipeline(provider);

        for (var iteration = 0; iteration < 2; iteration++)
        {
            transport.Sends.Clear();
            await pipeline.ProcessAsync(new());
            await Assert.That(transport.Sends.Count).IsEqualTo(70);
            await Assert.That(transport.Sends.Select(s => s.NativeAttempt).Distinct().Count()).IsEqualTo(70);
            await Assert.That(transport.Sends.Select(s => s.Headers["ce_id"]).Distinct().Count()).IsEqualTo(70);
        }
    }

    [Test]
    public async Task Cancelled_flush_leaves_no_settlement_and_buffer_can_be_reused()
    {
        var transport = new Transport { Pending = new TaskCompletionSource().Task };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = context => context.Services.GetRequiredService<ISender>().SendAsync(new Payload());
        var pipeline = Pipeline(provider);
        using var cancellation = new CancellationTokenSource();
        var pending = pipeline.ProcessAsync(new(), cancellation.Token);
        await Assert.That(pending.IsCompleted).IsFalse();
        cancellation.Cancel();
        await Assert.That(async () => await pending).Throws<OperationCanceledException>();
        transport.Pending = null;
        await pipeline.ProcessAsync(new());
        await Assert.That(transport.Sends.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(DispositionKind.Complete)]
    [Arguments(DispositionKind.Redeliver)]
    [Arguments(DispositionKind.DeadLetter)]
    public async Task Manual_requests_apply_only_after_success_and_reset_on_pool_reuse(DispositionKind kind)
    {
        var transport = new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = TimeSpan.FromMinutes(1) } };
        using var provider = Provider(transport);
        var control = provider.GetRequiredService<Control>();
        ISettlementFeature? feature = null;
        control.Invoke = context =>
        {
            feature = context.Features.GetRequired<ISettlementFeature>();
            Request(feature, kind);
            return default;
        };
        var pipeline = Pipeline(provider);
        var result = await pipeline.ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(kind);

        if (kind == DispositionKind.Redeliver)
        {
            await Assert.That(result.Delay).IsEqualTo(TimeSpan.FromSeconds(5));
        }

        if (kind == DispositionKind.DeadLetter)
        {
            await Assert.That(result.DeadLetter.Reason).IsEqualTo("invalid order");
            var headers = result.DeadLetter.Headers.ToArray().ToDictionary(p => p.Key, p => p.Value.ToString());
            await Assert.That(headers[FailureHeaders.DeadLetterReason]).IsEqualTo("invalid order");
        }

        await Assert.That(() => feature!.Complete()).Throws<InvalidOperationException>();
        control.Invoke = static _ => default;
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.Complete);
    }

    [Test]
    [Arguments(DispositionKind.Complete)]
    [Arguments(DispositionKind.Redeliver)]
    [Arguments(DispositionKind.DeadLetter)]
    public async Task Handler_failure_overrides_request_and_retry_starts_without_request(DispositionKind kind)
    {
        using var provider = Provider(new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = TimeSpan.FromMinutes(1) } });
        var control = provider.GetRequiredService<Control>();
        control.Invoke = context =>
        {
            if (context.Attempt == 1)
            {
                Request(context.Features.GetRequired<ISettlementFeature>(), kind);
                throw new InvalidOperationException("failed after requesting settlement");
            }

            return default;
        };
        var result = await Pipeline(provider, new()
        {
            RetryDelays = new[] { TimeSpan.Zero }
        }).ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(control.Calls).IsEqualTo(2);
        control.Invoke = context =>
        {
            Request(context.Features.GetRequired<ISettlementFeature>(), kind);
            throw new InvalidOperationException("always fails");
        };
        result = await Pipeline(provider).ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(result.DeadLetter.Reason).IsEqualTo("Processing failed");
    }

    [Test]
    [Arguments(DispositionKind.Complete)]
    [Arguments(DispositionKind.Redeliver)]
    [Arguments(DispositionKind.DeadLetter)]
    public async Task Manual_complete_flushes_sends_but_retry_and_dead_letter_discard_them(DispositionKind kind)
    {
        var transport = new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = TimeSpan.FromMinutes(1) } };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = async context =>
        {
            await context.Services.GetRequiredService<ISender>().SendAsync(new Payload());
            Request(context.Features.GetRequired<ISettlementFeature>(), kind);
        };
        var result = await Pipeline(provider).ProcessAsync(new());
        await Assert.That(result.Kind).IsEqualTo(kind);
        await Assert.That(transport.Sends.Count).IsEqualTo(kind == DispositionKind.Complete ? 1 : 0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Manual_fallback_must_be_durable_before_completion(bool retry)
    {
        var transport = new Transport { Capabilities = new() { MaxDeliveryDelay = TimeSpan.FromMinutes(1) } };
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = context =>
        {
            Request(context.Features.GetRequired<ISettlementFeature>(), retry ? DispositionKind.Redeliver : DispositionKind.DeadLetter);
            return default;
        };
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.Pending = gate.Task;
        var instrumentation = provider.GetRequiredService<RelayerInstrumentation>();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        var pipeline = Pipeline(provider, new()
        {
            DeadLetterEndpoint = "errors"
        }, Copy, recordMetrics: true);
        var pending = pipeline.ProcessAsync(new());
        await Assert.That(pending.IsCompleted).IsFalse();
        await Assert.That(metrics.Values.Any(value => value.Name == "relayer.dead_lettered")).IsFalse();
        gate.SetResult();
        await Assert.That((await pending).Kind).IsEqualTo(DispositionKind.Complete);
        var copy = transport.Sends.Single();
        await Assert.That(copy.Destination).IsEqualTo(retry ? "source" : "errors");
        await Assert.That(copy.Headers["ce_id"]).IsEqualTo("original");

        if (!retry)
        {
            await Assert.That(copy.Headers[FailureHeaders.DeadLetterReason]).IsEqualTo("invalid order");
        }

        transport.Pending = Task.FromException(new ApplicationException("copy failed"));
        await Assert.That(async () => await pipeline.ProcessAsync(new())).Throws<ApplicationException>();
        await Assert.That(metrics.Values.Where(v => v.Name == "relayer.dead_lettered").Sum(v => v.Number)).IsEqualTo(retry ? 0 : 1);
        await Assert.That(metrics.Values.Any(value => value.Name == "relayer.retries")).IsFalse();
    }

    [Test]
    public async Task Invalid_and_duplicate_requests_fail_without_replacing_valid_request()
    {
        using var provider = Provider(new Transport());
        provider.GetRequiredService<Control>().Invoke = async context =>
        {
            var settlement = context.Features.GetRequired<ISettlementFeature>();
            await Assert.That(() => settlement.Retry(TimeSpan.FromTicks(-1))).Throws<ArgumentOutOfRangeException>();
            await Assert.That(() => settlement.DeadLetter(" ")).Throws<ArgumentException>();
            await Assert.That(() => settlement.Retry(TimeSpan.FromSeconds(1))).Throws<InvalidOperationException>();
            settlement.Complete();
            await Assert.That(() => settlement.DeadLetter("later request")).Throws<InvalidOperationException>();
        };
        await Assert.That((await Pipeline(provider).ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.Complete);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Manual_completion_waits_for_disposal_and_never_settles_failed_durability(bool failDisposal)
    {
        var transport = new Transport { FailAfter = failDisposal ? int.MaxValue : 0 };
        using var provider = Provider(transport);
        var control = provider.GetRequiredService<Control>();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        control.Dispose = () => new(gate.Task);
        control.Invoke = async context =>
        {
            context.Features.GetRequired<ISettlementFeature>().Complete();
            await context.Services.GetRequiredService<ISender>().SendAsync(new Payload());
        };
        var pending = Pipeline(provider).ProcessAsync(new());
        await Assert.That(pending.IsCompleted).IsFalse();
        await Assert.That(transport.Sends.Count).IsEqualTo(0);

        if (failDisposal)
        {
            gate.SetException(new ApplicationException("disposal failed"));
        }
        else
        {
            gate.SetResult();
        }

        await Assert.That(async () => await pending).Throws<ApplicationException>();
        await Assert.That(control.Calls).IsEqualTo(1);
        await Assert.That(transport.Sends.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Manual_requests_are_isolated_across_concurrent_deliveries()
    {
        using var provider = Provider(new Transport());
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        provider.GetRequiredService<Control>().Invoke = async context =>
        {
            if (context.MessageId == "first")
            {
                context.Features.GetRequired<ISettlementFeature>().DeadLetter("first only");
                await gate.Task;
            }
        };
        var first = new Incoming();
        first.Headers["ce_id"] = "first";
        var pipeline = Pipeline(provider);
        var pending = pipeline.ProcessAsync(first);
        await Assert.That((await pipeline.ProcessAsync(new())).Kind).IsEqualTo(DispositionKind.Complete);
        gate.SetResult();
        await Assert.That((await pending).Kind).IsEqualTo(DispositionKind.DeadLetter);
    }

    [Test]
    public async Task Cancellation_overrides_manual_completion()
    {
        using var provider = Provider(new Transport());
        using var cancellation = new CancellationTokenSource();
        provider.GetRequiredService<Control>().Invoke = context =>
        {
            context.Features.GetRequired<ISettlementFeature>().Complete();
            cancellation.Cancel();
            return default;
        };
        await Assert.That(async () => await Pipeline(provider).ProcessAsync(new(), cancellation.Token)).Throws<OperationCanceledException>();
    }

    [Test]
    public async Task Manual_retry_uses_durable_scheduler_and_preserves_prior_failure_history()
    {
        var transport = new Transport();
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = context =>
        {
            if (context.Attempt == 1)
            {
                throw new InvalidOperationException("first failure");
            }

            context.Features.GetRequired<ISettlementFeature>().Retry(TimeSpan.FromSeconds(5));
            return default;
        };
        var scheduler = new Scheduler();
        await Assert.That((await Pipeline(provider, new()
        {
            RetryDelays = new[] { TimeSpan.Zero }
        }, Copy, scheduler).ProcessAsync(new())).Kind)
            .IsEqualTo(DispositionKind.Complete);
        var copy = scheduler.Copies.Single();
        await Assert.That(copy.Headers[FailureHeaders.Attempts]).IsEqualTo("2");
        await Assert.That(copy.Headers[FailureHeaders.Redeliveries]).IsEqualTo("1");
        using var history = JsonDocument.Parse(copy.Headers[FailureHeaders.History]);
        await Assert.That(history.RootElement.GetProperty("Attempts").GetArrayLength()).IsEqualTo(1);
    }

    [Test]
    public async Task History_bounds_keep_first_and_latest_attempts_across_redeliveries()
    {
        using var provider = Provider(new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = TimeSpan.Zero } });
        provider.GetRequiredService<Control>().Invoke = _ => throw new LongFailure();
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[19],
            RedeliveryDelays = new[] { TimeSpan.Zero }
        });
        var first = await pipeline.ProcessAsync(new());
        var next = new Incoming();

        foreach (var pair in first.Headers.Span)
        {
            next.Headers[pair.Key] = pair.Value.ToString();
        }

        var final = await pipeline.ProcessAsync(next);
        await Assert.That(final.DeadLetter.Description!.Length <= 1024).IsTrue();
        var json = final.DeadLetter.Headers.ToArray().Single(p => p.Key == FailureHeaders.History).Value.ToString();
        await Assert.That(Encoding.UTF8.GetByteCount(json) <= FailureMetadata.MaxHistoryBytes).IsTrue();
        using var history = JsonDocument.Parse(json);
        var root = history.RootElement;
        var attempts = root.GetProperty("Attempts");
        await Assert.That(root.GetProperty("Truncated").GetBoolean()).IsTrue();
        await Assert.That(root.GetProperty("AttemptCount").GetInt32()).IsEqualTo(40);
        await Assert.That(attempts.GetArrayLength() <= FailureMetadata.MaxAttempts).IsTrue();
        await Assert.That(attempts[0].GetProperty("Attempt").GetInt32()).IsEqualTo(1);
        await Assert.That(attempts[attempts.GetArrayLength() - 1].GetProperty("Attempt").GetInt32()).IsEqualTo(40);

        foreach (var attempt in attempts.EnumerateArray())
        {
            await Assert.That(attempt.GetProperty("StackTrace").GetString()!.Length <= FailureMetadata.MaxStackTraceChars).IsTrue();
        }
    }

    [Test]
    [Arguments(0, false, 0)]
    [Arguments(1, false, 0)]
    [Arguments(1, true, 1)]
    public async Task Long_error_text_keeps_its_start_up_to_the_limit(int excess, bool pairAtLimit, int dropped)
    {
        const int MessageLimit = 1024;
        const int StackTraceLimit = 2048;
        var error = new TextFailure(Text(MessageLimit), Text(StackTraceLimit));
        using var provider = Provider(new Transport { Capabilities = new() { DeadLetter = true } });
        provider.GetRequiredService<Control>().Invoke = _ => throw error;
        var result = await Pipeline(provider, FailureOptions.None).ProcessAsync(new());

        await Assert.That(result.DeadLetter.Description).IsEqualTo(error.Message[..(MessageLimit - dropped)]);
        using var history = JsonDocument.Parse(result.DeadLetter.Headers.ToArray().Single(p => p.Key == FailureHeaders.History).Value.ToString());
        var attempt = history.RootElement.GetProperty("Attempts")[0];
        await Assert.That(attempt.GetProperty("Message").GetString()).IsEqualTo(error.Message[..(MessageLimit - dropped)]);
        await Assert.That(attempt.GetProperty("StackTrace").GetString()).IsEqualTo(error.StackTrace[..(StackTraceLimit - dropped)]);
        await Assert.That(history.RootElement.GetProperty("Truncated").GetBoolean()).IsEqualTo(excess > 0);

        // Varied text, so that only the start of the original matches. A surrogate pair can straddle the limit.
        string Text(int limit)
        {
            var text = string.Create(limit + excess, 0, static (span, _) =>
            {
                for (var i = 0; i < span.Length; i++)
                {
                    span[i] = (char)('a' + i % 23);
                }
            });
            return pairAtLimit ? text[..(limit - 1)] + "\U0001F600" : text;
        }
    }

    [Test]
    [Arguments(2)]
    [Arguments(10)]
    public async Task History_keeps_the_time_of_each_failure_across_a_redelivery(int attemptsPerDelivery)
    {
        using var provider = Provider(new Transport { Capabilities = new() { DeadLetter = true, MaxRedeliveryDelay = TimeSpan.Zero } });
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var clock = new SettableTime
        {
            Now = start
        };
        // Attempt n fails n minutes after the start.
        provider.GetRequiredService<Control>().Invoke = context =>
        {
            clock.Now += TimeSpan.FromMinutes(1);
            return Throw(context);
        };
        var pipeline = Pipeline(provider, new()
        {
            RetryDelays = new TimeSpan[attemptsPerDelivery - 1],
            RedeliveryDelays = new[] { TimeSpan.Zero }
        }, time: clock);
        var first = await pipeline.ProcessAsync(new());
        var next = new Incoming();

        foreach (var pair in first.Headers.Span)
        {
            next.Headers[pair.Key] = pair.Value.ToString();
        }

        var final = await pipeline.ProcessAsync(next);
        using var history = JsonDocument.Parse(final.DeadLetter.Headers.ToArray().Single(p => p.Key == FailureHeaders.History).Value.ToString());
        var root = history.RootElement;
        var total = attemptsPerDelivery * 2;
        await Assert.That(root.GetProperty("AttemptCount").GetInt32()).IsEqualTo(total);
        await Assert.That(root.GetProperty("Truncated").GetBoolean()).IsEqualTo(total > FailureMetadata.MaxAttempts);
        await Assert.That(root.GetProperty("FirstFailureTime").GetDateTimeOffset()).IsEqualTo(start.AddMinutes(1));
        await Assert.That(root.GetProperty("LastFailureTime").GetDateTimeOffset()).IsEqualTo(start.AddMinutes(total));
        await Assert.That(root.GetProperty("Attempts").GetArrayLength()).IsGreaterThan(1);

        foreach (var attempt in root.GetProperty("Attempts").EnumerateArray())
        {
            await Assert.That(attempt.GetProperty("Time").GetDateTimeOffset())
                .IsEqualTo(start.AddMinutes(attempt.GetProperty("Attempt").GetInt32()));
        }
    }

    [Test]
    [Arguments(2048)]
    [Arguments(256)]
    public async Task Poison_with_large_exceptions_reaches_size_limited_dead_letter_destination(int maximum)
    {
        await using var transport = new InMemoryTransport("test", new Dictionary<string, InMemoryEndpointOptions>
        {
            ["source"] = new() { Capabilities = new() },
            ["destination"] = new(),
            ["errors"] = new() { Capabilities = new() { MaxMessageBytes = maximum, OrderedByKey = true } },
        });
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = _ => throw new LongFailure();
        var received = new TaskCompletionSource<Snapshot>(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.RegisterConsumer("errors", (delivery, _) =>
        {
            received.TrySetResult(Snapshot.From(new("errors", delivery.Message.Body, delivery.Message.Headers, delivery.Message.OrderingKey)));
            return new(Disposition.Complete);
        });
        await transport.StartAsync(default);

        try
        {
            var incoming = new Incoming();
            // Old versions could have persisted an oversized history. It must not be resurrected
            // when the replacement cannot fit in the small destination.
            incoming.Headers[FailureHeaders.History] = new string('x', 20000);
            var result = await Pipeline(provider, new()
            {
                DeadLetterEndpoint = "errors",
                RetryDelays = new TimeSpan[39]
            }, Copy).ProcessAsync(incoming);
            await Assert.That(result.Kind).IsEqualTo(DispositionKind.Complete);
            var copy = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(copy.Body).IsEqualTo("{}");
            await Assert.That(copy.Headers["custom"]).IsEqualTo("preserved");
            await Assert.That(copy.Headers[FailureHeaders.Attempts]).IsEqualTo("40");

            if (maximum == 2048)
            {
                using var history = JsonDocument.Parse(copy.Headers[FailureHeaders.History]);
                await Assert.That(history.RootElement.GetProperty("Truncated").GetBoolean()).IsTrue();
                await Assert.That(history.RootElement.GetProperty("Attempts")[0].GetProperty("Attempt").GetInt32()).IsEqualTo(1);
            }
            else
            {
                await Assert.That(copy.Headers.ContainsKey(FailureHeaders.History)).IsFalse();
            }
        }
        finally
        {
            await transport.StopAsync(default);
        }
    }

    [Test]
    [Arguments("body")]
    [Arguments("key")]
    [Arguments("header name")]
    [Arguments("header value")]
    public async Task Dead_letter_copy_with_a_large_part_shortens_only_the_history(string large)
    {
        // Far more than the history needs, so that counting the part wrongly makes the copy too large.
        const int PartChars = 8192;
        const int HistoryRoom = 1500;
        // Three bytes per character in UTF-8. Header names are ASCII.
        var padding = new string('界', PartChars);
        var body = large == "body" ? $"{{\"note\":\"{padding}\"}}" : "{}";
        var key = large == "key" ? padding : "key";
        var headerName = large == "header name" ? new string('n', PartChars) : "extra";
        var headerValue = large == "header value" ? padding : "value";
        var maximum = Encoding.UTF8.GetByteCount(body + key + headerName + headerValue) + HistoryRoom;
        await using var transport = new InMemoryTransport("test", new Dictionary<string, InMemoryEndpointOptions>
        {
            ["source"] = new() { Capabilities = new() },
            ["destination"] = new(),
            ["errors"] = new() { Capabilities = new() { MaxMessageBytes = maximum, OrderedByKey = true } },
        });
        using var provider = Provider(transport);
        provider.GetRequiredService<Control>().Invoke = _ => throw new ReadableFailure();
        var received = new TaskCompletionSource<Snapshot>(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.RegisterConsumer("errors", (delivery, _) =>
        {
            received.TrySetResult(Snapshot.From(new("errors", delivery.Message.Body, delivery.Message.Headers, delivery.Message.OrderingKey)));
            return new(Disposition.Complete);
        });
        await transport.StartAsync(default);

        try
        {
            var incoming = new Incoming { Body = Encoding.UTF8.GetBytes(body) };
            incoming.Headers[headerName] = headerValue;
            var result = await Pipeline(provider, new()
            {
                DeadLetterEndpoint = "errors",
                RetryDelays = []
            }, _ => new("source", incoming.Body,
                incoming.Headers.Select(p => new KeyValuePair<string, WireString>(p.Key, new(p.Value))).ToArray(), new(key))).ProcessAsync(incoming);
            await Assert.That(result.Kind).IsEqualTo(DispositionKind.Complete);
            var copy = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(copy.Body).IsEqualTo(body);
            await Assert.That(copy.Key).IsEqualTo(key);

            foreach (var header in incoming.Headers)
            {
                await Assert.That(copy.Headers[header.Key]).IsEqualTo(header.Value);
            }

            var size = Encoding.UTF8.GetByteCount(copy.Body + copy.Key) +
                copy.Headers.Sum(static header => Encoding.UTF8.GetByteCount(header.Key + header.Value));
            await Assert.That(size).IsLessThanOrEqualTo(maximum);
            using var history = JsonDocument.Parse(copy.Headers[FailureHeaders.History]);
            await Assert.That(history.RootElement.GetProperty("Truncated").GetBoolean()).IsTrue();
            await Assert.That(history.RootElement.GetProperty("Attempts").GetArrayLength()).IsEqualTo(1);
        }
        finally
        {
            await transport.StopAsync(default);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Manual_settlement_bounds_preexisting_history(bool oversized)
    {
        using var provider = Provider(new Transport());
        provider.GetRequiredService<Control>().Invoke = context =>
        {
            context.Features.GetRequired<ISettlementFeature>().DeadLetter("poison");
            return default;
        };
        var incoming = new Incoming();
        var history = new FailureHistory { AttemptCount = 100 };

        for (var i = 1; i <= (oversized ? 100 : 20); i++)
        {
            history.Attempts.Add(new()
            {
                Attempt = i,
                StackTrace = new string('x', oversized ? 5000 : 100)
            });
        }

        incoming.Headers[FailureHeaders.History] = JsonSerializer.Serialize(history, FailureJsonContext.Default.FailureHistory);
        var result = await Pipeline(provider).ProcessAsync(incoming);
        var json = result.DeadLetter.Headers.ToArray().Single(p => p.Key == FailureHeaders.History).Value.ToString();
        await Assert.That(Encoding.UTF8.GetByteCount(json) <= FailureMetadata.MaxHistoryBytes).IsTrue();
        using var parsed = JsonDocument.Parse(json);
        await Assert.That(parsed.RootElement.GetProperty("Attempts").GetArrayLength() <= FailureMetadata.MaxAttempts).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Native_dead_letter_budget_includes_reason_and_description(bool manual)
    {
        const int Maximum = 640;
        using var provider = Provider(new Transport { Capabilities = new() { DeadLetter = true, MaxMessageBytes = Maximum } });
        provider.GetRequiredService<Control>().Invoke = context =>
        {
            if (!manual)
            {
                throw new InvalidOperationException(new string('界', 20));
            }

            context.Features.GetRequired<ISettlementFeature>().DeadLetter(new string('界', 30));
            return default;
        };
        var incoming = new Incoming();
        // A long incoming history forces the native settlement to shrink its replacement.
        incoming.Headers[FailureHeaders.History] = JsonSerializer.Serialize(new FailureHistory
        {
            AttemptCount = 1,
            Attempts = [new() { Attempt = 1, Message = new string('x', 1000) }],
        }, FailureJsonContext.Default.FailureHistory);
        var result = await Pipeline(provider, FailureOptions.None).ProcessAsync(incoming);
        await Assert.That(result.Kind).IsEqualTo(DispositionKind.DeadLetter);
        var bytes = Encoding.UTF8.GetByteCount("{}") + Encoding.UTF8.GetByteCount(result.DeadLetter.Reason) +
            Encoding.UTF8.GetByteCount(result.DeadLetter.Description ?? "");

        foreach (var header in result.DeadLetter.Headers.ToArray())
        {
            bytes += Encoding.UTF8.GetByteCount(header.Key) + Encoding.UTF8.GetByteCount(header.Value.ToString());
        }

        await Assert.That(bytes <= Maximum).IsTrue();
    }

    // Within the limits of each history field, so only the size limit of the endpoint can shorten it.
    private sealed class ReadableFailure : Exception
    {
        public override string Message => new('m', 1000);

        public override string StackTrace => new('s', FailureMetadata.MaxStackTraceChars);
    }

    private sealed class TextFailure(string message, string stackTrace) : Exception(message)
    {
        public override string StackTrace => stackTrace;
    }

    private sealed class LongFailure : Exception
    {
        public override string Message => new('界', 20000);

        public override string StackTrace => string.Concat(Enumerable.Repeat("\"\\界😀\n", 20000));
    }

    private static void Request(ISettlementFeature settlement, DispositionKind kind)
    {
        switch (kind)
        {
            case DispositionKind.Complete:
                settlement.Complete();
                break;
            case DispositionKind.Redeliver:
                settlement.Retry(TimeSpan.FromSeconds(5));
                break;
            case DispositionKind.DeadLetter:
                settlement.DeadLetter("invalid order");
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(kind));
        }
    }

    [Test]
    [Arguments(false, false, false)]
    [Arguments(true, false, false)]
    [Arguments(false, true, false)]
    [Arguments(false, false, true)]
    [Arguments(true, false, true)]
    [Arguments(false, true, true)]
    public async Task Pending_native_settlement_preserves_execution_context_and_failed_probe_cleanup(bool failSettlement, bool cancelSettlement, bool suspendDurable)
    {
        using var provider = Provider(new Transport());
        var control = provider.GetRequiredService<Control>();
        var ambient = new AsyncLocal<string>();
        var scopeDisposed = false;
        var handlerGate = new TaskCompletionSource();
        var disposalGate = new TaskCompletionSource();
        var disposalEntered = new TaskCompletionSource();
        control.Invoke = _ =>
        {
            ambient.Value = "handler";
            return suspendDurable ? new(handlerGate.Task) : default;
        };
        control.Dispose = () =>
        {
            ambient.Value = "disposed";
            scopeDisposed = true;
            disposalEntered.SetResult();
            return suspendDurable ? new(disposalGate.Task) : default;
        };
        var gate = new TaskCompletionSource();
        var entered = new TaskCompletionSource();
        var failures = new FailurePipeline(provider, "test", "source", "consumer");
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>(), failures)
            .Handler(provider.GetRequiredService<HandlerRegistry>().GetHandler<Payload, Handler>())
            .Settle(context =>
            {
                if (!scopeDisposed || ambient.Value != "disposed")
                {
                    throw new InvalidOperationException("Settlement lost durable-work context.");
                }

                entered.SetResult();
                return new(gate.Task);
            }).Build(1);
        var clock = new ConsumerCircuitTests.Clock();
        using var circuit = new ConsumerCircuit(1, 1, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1), clock);
        circuit.TryEnter(out var initialProbe);
        circuit.Complete(initialProbe, true);
        clock.Recovery.Fire();
        pipeline.Circuit = circuit;
        var receive = new ReceivePipeline<Incoming, Binding>(pipeline, new(), 1);
        ambient.Value = "caller";
        using var cancellation = new CancellationTokenSource();
        var processing = receive.ProcessAsync(new(), cancellation.Token);

        if (suspendDurable)
        {
            await Assert.That(ambient.Value).IsEqualTo("caller");
            handlerGate.SetResult();
            await disposalEntered.Task;
            await Assert.That(entered.Task.IsCompleted).IsFalse();
            disposalGate.SetResult();
        }

        await entered.Task;
        await Assert.That(processing.IsCompleted).IsFalse();
        await Assert.That(circuit.State).IsEqualTo(2);
        await Assert.That(ambient.Value).IsEqualTo("caller");
        await Task.Run(() =>
        {
            ambient.Value = "completing-worker";

            if (cancelSettlement)
            {
                cancellation.Cancel();
                gate.SetCanceled(cancellation.Token);
            }
            else if (failSettlement)
            {
                gate.SetException(new ApplicationException("settlement failed"));
            }
            else
            {
                gate.SetResult();
            }

            if (ambient.Value != "completing-worker")
            {
                throw new InvalidOperationException("Completion leaked execution context.");
            }
        });

        if (cancelSettlement)
        {
            await Assert.That(async () => await processing).Throws<OperationCanceledException>();
        }
        else if (failSettlement)
        {
            await Assert.That(async () => await processing).Throws<ApplicationException>();
        }
        else
        {
            await processing;
        }

        await Assert.That(circuit.State).IsEqualTo(failSettlement || cancelSettlement ? 1 : 0);
        await Assert.That(ambient.Value).IsEqualTo("caller");
    }

    [Test]
    public async Task Ten_pending_settlements_add_no_continuation_allocations_and_reuse_their_storage()
    {
        using var provider = Provider(new Transport(), static services =>
        {
            services.AddScoped(static scope => new Lifetime(scope.GetRequiredService<Control>()));
            services.AddScoped(static scope => new Handler(scope.GetRequiredService<Control>(), scope.GetRequiredService<Lifetime>()));
        });
        var gates = new SettlementGate[10];
        var processing = new ValueTask<Disposition>[10];

        for (var i = 0; i < gates.Length; i++)
        {
            gates[i] = new();
        }

        var next = 0;
        var failures = new FailurePipeline(provider, "test", "source", "consumer");
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>(), failures)
            .Handler(provider.GetRequiredService<HandlerRegistry>().GetHandler<Payload, Handler>())
            .Settle(_ => gates[next++].Wait()).Build(10);
        var receive = new ReceivePipeline<Incoming, Binding>(pipeline, new(), 10);
        var incoming = new Incoming();
        var serializer = provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>();
        var scopes = provider.GetRequiredService<IServiceScopeFactory>();

        void PipelineWindow()
        {
            next = 0;

            for (var i = 0; i < gates.Length; i++)
            {
                gates[i].Reset();
                processing[i] = receive.ProcessAsync(incoming);

                if (processing[i].IsCompleted)
                {
                    throw new InvalidOperationException("Settlement did not suspend.");
                }
            }

            for (var i = 0; i < gates.Length; i++)
            {
                gates[i].Complete();
            }

            for (var i = 0; i < gates.Length; i++)
            {
                // Every gate completes inline above; this consumes a completed ValueTask, never blocks.
                if (!processing[i].IsCompletedSuccessfully)
                {
                    throw new InvalidOperationException("Settlement failed.");
                }

                _ = processing[i].GetAwaiter().GetResult();
            }
        }

        void NativeWindow()
        {
            for (var i = 0; i < gates.Length; i++)
            {
                var scope = new AsyncServiceScope(scopes.CreateScope());
                _ = scope.ServiceProvider.GetRequiredService<Handler>();
                _ = serializer.Deserialize<Payload>(new(incoming.Body));
                scope.DisposeAsync().GetAwaiter().GetResult(); // Lifetime completes synchronously in this test.
            }
        }

        for (var i = 0; i < 1000; i++)
        {
            NativeWindow();
            PipelineWindow();
        }

        var start = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            NativeWindow();
        }

        var nativeBytes = GC.GetAllocatedBytesForCurrentThread() - start;
        start = GC.GetAllocatedBytesForCurrentThread();

        for (var i = 0; i < 1000; i++)
        {
            PipelineWindow();
        }

        var pipelineBytes = GC.GetAllocatedBytesForCurrentThread() - start;
        await Assert.That(pipelineBytes).IsEqualTo(nativeBytes);
    }

    private sealed class SettlementGate : System.Threading.Tasks.Sources.IValueTaskSource
    {
        private System.Threading.Tasks.Sources.ManualResetValueTaskSourceCore<bool> _completion;

        internal void Reset()
        {
            _completion.Reset();
        }

        internal ValueTask Wait()
        {
            return new(this, _completion.Version);
        }

        internal void Complete()
        {
            _completion.SetResult(true);
        }

        public void GetResult(short token)
        {
            _completion.GetResult(token);
        }

        public System.Threading.Tasks.Sources.ValueTaskSourceStatus GetStatus(short token)
        {
            return _completion.GetStatus(token);
        }

        public void OnCompleted(Action<object?> continuation, object? state, short token, System.Threading.Tasks.Sources.ValueTaskSourceOnCompletedFlags flags)
        {
            _completion.OnCompleted(continuation, state, token, flags);
        }
    }

    private static ValueTask Throw(MessageContext context)
    {
        throw new InvalidOperationException("failed attempt");
    }

    private static ServiceProvider Provider(ITransport transport, Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton<ITransport>(transport);
        services.AddSingleton<Control>();
        services.AddScoped<Lifetime>();
        services.AddSingleton<SingletonHandler>();
        services.AddRelayer(r =>
        {
            r.AddMessageTypesFromThisAssembly();
            new ConsumerBuilder<object>(r.Services, r.Infrastructure().Handlers, "manual").Handler<Handler>();
            new ConsumerBuilder<object>(r.Services, r.Infrastructure().Handlers, "manual").Handler<SingletonHandler>();
            r.DeclareRoute<Payload>("test", "destination");
        });
        configure?.Invoke(services);
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    private static ReceivePipeline<Incoming, Binding> Pipeline(ServiceProvider provider, FailureOptions? options = null,
        FailureMessageCopyDelegate? copy = null, IFailureScheduler? scheduler = null,
        IFailureClassifier? classifier = null, TimeProvider? time = null, bool recordMetrics = false, Random? jitterSource = null)
    {
        var failure = new FailurePipeline(provider, "test", "source", "consumer", options, copy, scheduler, time)
        {
            JitterSource = jitterSource ?? Random.Shared
        };
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>(), failure, classifier)
            .Handler(provider.GetRequiredService<HandlerRegistry>().GetHandler<Payload, Handler>());

        if (recordMetrics)
        {
            pipeline.Telemetry(provider.GetRequiredService<RelayerInstrumentation>().CreateEndpoint(new()
            {
                System = "test",
                Destination = "source"
            }));
        }

        return new(pipeline.Build(1), new HeaderNames(), 1);
    }

    private static ReceivePipeline<Incoming, Binding> SingletonPipeline(ServiceProvider provider, IServiceScopeFactory scopes,
        FailureOptions? options = null)
    {
        var failure = new FailurePipeline(provider, "test", "source", "consumer", options);
        var pipeline = new ConsumePipelineBuilder(scopes, provider.GetRequiredService<MessageTypeRegistry>(),
                provider.GetRequiredService<Relayer.Serialization.IMessageSerializer>(), failure)
            .Handler(provider.GetRequiredService<HandlerRegistry>().GetHandler<Payload, SingletonHandler>()).Build(1);
        return new(pipeline, new HeaderNames(), 1);
    }

    private sealed class CountingScopes(IServiceScopeFactory inner) : IServiceScopeFactory
    {
        private int _created;

        internal int Created => Volatile.Read(ref _created);

        public IServiceScope CreateScope()
        {
            Interlocked.Increment(ref _created);
            return inner.CreateScope();
        }
    }

    private static OutgoingMessage Copy(MessageContext context)
    {
        var incoming = context.Features.Get<NativeMessage<Incoming>>()!.Message;
        return new("source", incoming.Body, incoming.Headers.Select(p => new KeyValuePair<string, WireString>(p.Key, new(p.Value))).ToArray(), new("ordering-key"));
    }

    [Message("failure.payload")]
    public sealed class Payload;

    public sealed class Control
    {
        public Func<MessageContext, ValueTask>? Invoke
        {
            get; set;
        }

        public int Calls
        {
            get; set;
        }

        public Func<ValueTask>? Dispose
        {
            get; set;
        }
    }

    public sealed class Handler(Control control, Lifetime lifetime) : IHandler<Payload>
    {
        public ValueTask HandleAsync(Payload message, MessageContext context, CancellationToken cancellationToken)
        {
            _ = lifetime;
            control.Calls++;
            return control.Invoke?.Invoke(context) ?? default;
        }
    }

    public sealed class SingletonHandler(Control control) : IHandler<Payload>
    {
        public ValueTask HandleAsync(Payload message, MessageContext context, CancellationToken cancellationToken)
        {
            control.Calls++;
            return control.Invoke?.Invoke(context) ?? default;
        }
    }

    public sealed class Lifetime(Control control) : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            return control.Dispose?.Invoke() ?? default;
        }
    }

    private sealed class InactiveOutbox : IOutboxEnlistment
    {
        public bool IsActive => false;

        public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }
    }

    private sealed class Incoming
    {
        internal byte[] Body
        {
            get; init;
        } = "{}"u8.ToArray();

        internal bool Utf8Counters
        {
            get; init;
        }

        internal Dictionary<string, string> Headers
        {
            get;
        } = new()
        {
            ["ce_id"] = "original",
            ["ce_type"] = "failure.payload;v=1",
            ["traceparent"] = "creation-context",
            ["custom"] = "preserved",
        };
    }

    private readonly struct Binding : IMessageBinding<Incoming>
    {
        public static ReadOnlySequence<byte> GetBody(Incoming message)
        {
            return new(message.Body);
        }

        public static int? GetDeliveryCount(Incoming message)
        {
            return 1;
        }

        public static bool TryGetHeader(Incoming message, string name, out WireString value)
        {
            var found = message.Headers.TryGetValue(name, out var text);

            if (found && message.Utf8Counters && name is FailureHeaders.Attempts or FailureHeaders.Redeliveries)
            {
                value = new(Encoding.UTF8.GetBytes(text!));
                return true;
            }

            value = found ? new(text!) : default;
            return found;
        }
    }

    private sealed class Native
    {
        internal int Attempt
        {
            get; set;
        }
    }

    private sealed record Snapshot(string Destination, string Body, Dictionary<string, string> Headers, string? Key, DateTimeOffset? DeliverAt, int NativeAttempt)
    {
        internal static Snapshot From(OutgoingMessage message)
        {
            var native = new Native();
            message.ApplyNative(native);
            return new(message.Destination, Encoding.UTF8.GetString(message.Body.Span),
                message.Headers.ToArray().ToDictionary(p => p.Key, p => p.Value.ToString()), message.OrderingKey?.ToString(), message.DeliverAt, native.Attempt);
        }
    }

    private sealed class Transport : ITransport
    {
        public string Name => "test";

        internal TransportCapabilities Capabilities
        {
            get; set;
        } = new()
        {
            DeadLetter = true
        };

        internal List<Snapshot> Sends
        {
            get;
        } = [];

        internal int CapabilityReads
        {
            get; private set;
        }

        internal Task? Pending
        {
            get; set;
        }

        internal int FailAfter
        {
            get; init;
        } = int.MaxValue;

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            CapabilityReads++;
            return Capabilities;
        }

        public async ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            if (Pending is not null)
            {
                await Pending.WaitAsync(cancellationToken);
            }

            if (Sends.Count >= FailAfter)
            {
                throw new ApplicationException("partial send failure");
            }

            Sends.Add(Snapshot.From(message));
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return ValueTask.FromResult(new TopologyReport([]));
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return default;
        }
    }

    private sealed class Scheduler : IFailureScheduler
    {
        internal List<Snapshot> Copies
        {
            get;
        } = [];

        internal Task? Pending
        {
            get; init;
        }

        public async ValueTask ScheduleAsync(string transportName, OutgoingMessage message, CancellationToken cancellationToken)
        {
            if (Pending is not null)
            {
                await Pending.WaitAsync(cancellationToken);
            }

            Copies.Add(Snapshot.From(message));
        }
    }

    private sealed class FixedRandom(double value) : Random
    {
        public override double NextDouble()
        {
            return value;
        }
    }

    private sealed class SettableTime : TimeProvider
    {
        internal DateTimeOffset Now
        {
            get; set;
        }

        public override DateTimeOffset GetUtcNow()
        {
            return Now;
        }
    }

    private sealed class ControlledTime(bool autoFire = false) : TimeProvider
    {
        internal List<TimeSpan> Delays
        {
            get;
        } = [];

        internal TimeSpan Delay
        {
            get; private set;
        }

        internal bool TimerDisposed
        {
            get; private set;
        }
        private TimerCallback? _callback;
        private object? _state;

        internal void Fire()
        {
            _callback!(_state);
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Delay = dueTime;
            Delays.Add(dueTime);
            TimerDisposed = false;
            _callback = callback;
            _state = state;

            if (autoFire)
            {
                callback(state);
            }

            return new Timer(this);
        }

        private sealed class Timer(ControlledTime time) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                return true;
            }

            public void Dispose()
            {
                time.TimerDisposed = true;
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return default;
            }
        }
    }
}
