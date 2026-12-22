using System.Buffers;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Relayer.Pipeline;
using Relayer.Serialization;
using Relayer.Transports;

namespace Relayer.Tests;

public class BatchPipelineTests
{
    private static BatchResult Fail(BatchItem<Payload> item, Exception error)
    {
        item.Fail(error);
        return BatchResult.Success;
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Returned_whole_batch_failure_overrides_item_failure_and_preserves_deserialization_error(bool nullResult)
    {
        await using var provider = Provider();
        var wholeError = new ApplicationException("whole batch");
        provider.GetRequiredService<Control>().Invoke = (batch, _) =>
        {
            batch.Items[0].Fail(new Exception("item"));
            return new(nullResult ? null! : BatchResult.Failure(wholeError));
        };
        var errors = new List<(string Id, Exception Error)>();
        var input = Input(3);
        input[1] = input[1] with
        {
            Type = "unknown;v=1"
        };
        await Pipeline(provider, (context, error, _) =>
        {
            errors.Add((context.MessageId, error));
            return default;
        })
            .ProcessBatchAsync(input, new Disposition[3]);
        await Assert.That(errors.Count).IsEqualTo(3);
        await Assert.That(errors.Single(item => item.Id == "1").Error).IsTypeOf<UnknownMessageTypeException>();

        foreach (var item in errors.Where(item => item.Id != "1"))
        {
            if (nullResult)
            {
                await Assert.That(item.Error).IsTypeOf<ArgumentNullException>();
            }
            else
            {
                await Assert.That(item.Error).IsSameReferenceAs(wholeError);
            }
        }

        await Assert.That(() => BatchResult.Failure(null!)).Throws<ArgumentNullException>();
    }

    [Test]
    public async Task Repeated_item_failure_uses_last_exception()
    {
        await using var provider = Provider();
        var lastError = new ApplicationException("last");
        provider.GetRequiredService<Control>().Invoke = (batch, _) =>
        {
            batch.Items[0].Fail(new Exception("first"));
            batch.Items[0].Fail(lastError);
            return new(BatchResult.Success);
        };
        Exception? observed = null;
        await Pipeline(provider, (_, error, _) =>
        {
            observed = error;
            return default;
        })
            .ProcessBatchAsync(Input(2), new Disposition[2]);
        await Assert.That(observed).IsSameReferenceAs(lastError);
    }

    [Test]
    public async Task Tombstones_fail_individually_without_reaching_the_handler()
    {
        await using var provider = Provider();
        var handled = new List<string>();
        provider.GetRequiredService<Control>().Invoke = (batch, _) =>
        {
            handled.AddRange(batch.Items.Select(item => item.Context.MessageId));
            return new(BatchResult.Success);
        };
        var failed = new List<(string Id, Exception Error)>();
        var messages = Input(3).ToArray();
        messages[1] = messages[1] with
        {
            IsTombstone = true
        };
        await Pipeline(provider, (context, error, _) =>
        {
            failed.Add((context.MessageId, error));
            return default;
        }).ProcessBatchAsync(messages, new Disposition[3]);
        await Assert.That(string.Join(",", handled)).IsEqualTo("0,2");
        await Assert.That(failed.Single().Id).IsEqualTo("1");
        await Assert.That(failed.Single().Error).IsTypeOf<MessageDeserializationException>();
    }

    [Test]
    public async Task Reordered_items_fail_their_original_delivery_and_reuse_clears_failures()
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        control.Invoke = (batch, _) =>
        {
            var reordered = batch.Items.Reverse().ToArray();
            reordered[0].Fail(new ApplicationException("last"));
            return new(BatchResult.Success);
        };
        var failedIds = new List<string>();
        var pipeline = Pipeline(provider, (context, _, _) =>
        {
            failedIds.Add(context.MessageId);
            return default;
        });
        await pipeline.ProcessBatchAsync(Input(3), new Disposition[3]);
        await Assert.That(string.Join(",", failedIds)).IsEqualTo("2");
        control.Invoke = null;
        failedIds.Clear();
        var output = new Disposition[3];
        await pipeline.ProcessBatchAsync(Input(3), output);
        await Assert.That(failedIds.Count).IsEqualTo(0);
        await Assert.That(output.All(item => item.Kind == DispositionKind.Complete)).IsTrue();
    }

    [Test]
    public async Task Retained_items_reject_failure_after_return_and_during_pooled_reuse()
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        BatchItem<Payload> retained = default;
        control.Invoke = (batch, _) =>
        {
            retained = batch.Items[0];
            return new(BatchResult.Success);
        };
        var pipeline = Pipeline(provider);
        await pipeline.ProcessBatchAsync(Input(2), new Disposition[2]);
        await Assert.That(() => retained.Fail(new Exception())).Throws<InvalidOperationException>();
        control.Invoke = async (batch, _) =>
        {
            await Assert.That(() => retained.Fail(new Exception())).Throws<InvalidOperationException>();
            await Assert.That(() => default(BatchItem<Payload>).Fail(new Exception())).Throws<InvalidOperationException>();
            await Assert.That(() => new BatchItem<Payload>(batch.Items[0].Message, batch.Items[0].Context).Fail(new Exception()))
                .Throws<InvalidOperationException>();
            await Assert.That(() => batch.Items[0].Fail(null!)).Throws<ArgumentNullException>();
            return BatchResult.Success;
        };
        var output = new Disposition[2];
        await pipeline.ProcessBatchAsync(Input(2), output);
        await Assert.That(output.All(item => item.Kind == DispositionKind.Complete)).IsTrue();
    }

    [Test]
    public async Task Batch_composition_rejects_declared_single_message_middleware()
    {
        await using var provider = Provider();
        var declaration = new ConsumerBuilder<object>(new ServiceCollection(), new HandlerRegistry(), "source");
        declaration.ConfigurePipeline(pipeline => pipeline.Use(new SingleMiddleware()));
        var builder = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<IMessageSerializer>(),
            static (_, error, _) => ValueTask.FromException(error));
        builder.ConfigureConsumer(provider, declaration.Build());
        var error = await Assert.That(() => builder.BuildBatch(
            provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<Payload, Handler>(), Definition(provider)))
            .Throws<InvalidOperationException>().WithMessageContaining("single-message handlers and middleware");
        await Assert.That(error!.Message).Contains(" EntityFrameworkCore<TContext>(...) on PostgreSQL");
        await Assert.That(error.Message).Contains(" SqlServerEntityFrameworkCore<TContext>(...) on SQL Server");
        await Assert.That(error.Message).Contains(" MySqlEntityFrameworkCore<TContext>(...) on MySQL");
    }

    private sealed class SingleMiddleware : IConsumeMiddleware
    {
        public ValueTask InvokeAsync(MessageContext context, ConsumeDelegate next)
        {
            return next(context);
        }
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Native_dead_letters_are_counted_once_after_their_settlement_succeeds(bool concurrent, bool failSettlement)
    {
        await using var provider = Provider();
        provider.GetRequiredService<Control>().Invoke = static (batch, _) =>
        {
            batch.Items[0].Fail(new InvalidOperationException("failed"));
            batch.Items[2].Context.Features.GetRequired<ISettlementFeature>().DeadLetter("manual");
            return new(BatchResult.Success);
        };
        using var instrumentation = new RelayerInstrumentation();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        var countedBeforeSettlement = 0;
        ConsumeDelegate settle = async context =>
        {
            await Task.Yield();
            var native = context.Features.GetRequired<NativeMessage<Incoming>>();

            if (native.Message.Id == "0")
            {
                countedBeforeSettlement = metrics.Values.Count(static value => value.Name is "relayer.dead_lettered" or "messaging.process.duration");
            }

            if (failSettlement && native.Message.Id == "2")
            {
                throw new ApplicationException("settlement");
            }

            // Transports mark the delivery during settlement, so the count cannot depend on the native disposition.
            native.Disposition = Disposition.SettledByHandler;
        };
        var receive = CountedPipeline(provider, instrumentation, new()
        {
            RetryDelays = []
        }, builder => _ = concurrent ? builder.SettleBatchConcurrently(settle, static _ =>
        {
        }) : builder.Settle(settle));

        if (failSettlement)
        {
            await Assert.That(async () => await receive.ProcessBatchAsync(Input(3), new Disposition[3])).Throws<ApplicationException>();
        }
        else
        {
            await receive.ProcessBatchAsync(Input(3), new Disposition[3]);
        }

        await Assert.That(countedBeforeSettlement).IsEqualTo(0);
        await Assert.That(metrics.Total("relayer.dead_lettered")).IsEqualTo(failSettlement ? 1 : 2);
        await Assert.That(metrics.Values.Count(static value => value.Name == "messaging.process.duration")).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Dead_letter_copies_are_counted_once(bool settle)
    {
        await using var provider = Provider();
        provider.GetRequiredService<Transport>().NativeDeadLetter = false;
        provider.GetRequiredService<Control>().Invoke = static (batch, _) =>
            new(Fail(batch.Items[^1], new InvalidOperationException("failed")));
        using var instrumentation = new RelayerInstrumentation();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        var receive = CountedPipeline(provider, instrumentation, new()
        {
            DeadLetterEndpoint = "dead",
            RetryDelays = [TimeSpan.Zero]
        }, builder =>
        {
            if (settle)
            {
                builder.Settle(static _ => default);
            }
        });

        await receive.ProcessBatchAsync(Input(3), new Disposition[3]);

        await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(1);
        await Assert.That(metrics.Values.Count(static value => value.Name == "relayer.dead_lettered")).IsEqualTo(1);
        await Assert.That(metrics.Total("relayer.dead_lettered")).IsEqualTo(1);
    }

    [Test]
    [Arguments("success", 0, false)]
    [Arguments("recovers", 2, false)]
    [Arguments("stays failed", 2, true)]
    [Arguments("unreadable", 0, true)]
    [Arguments("cancelled", 0, false)]
    [Arguments("settlement fails", 0, true)]
    public async Task Batch_metrics_are_recorded_once_per_batch_or_retry(string outcome, int retried, bool failed)
    {
        await using var provider = Provider();
        using var cancellation = new CancellationTokenSource();
        var attempts = 0;
        provider.GetRequiredService<Control>().Invoke = (batch, token) =>
        {
            attempts++;

            if (outcome == "cancelled")
            {
                cancellation.Cancel();
                return ValueTask.FromCanceled<BatchResult>(token);
            }

            if (outcome == "stays failed" || (outcome == "recovers" && attempts == 1))
            {
                // The first attempt holds three messages and its retry the two that failed.
                batch.Items[^1].Fail(new InvalidOperationException("failed"));
                batch.Items[^2].Fail(new InvalidOperationException("failed"));
            }

            return new(BatchResult.Success);
        };
        using var instrumentation = new RelayerInstrumentation();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        var receive = CountedPipeline(provider, instrumentation, new()
        {
            RetryDelays = [TimeSpan.Zero]
        }, builder => builder.Settle(_ => outcome == "settlement fails" ? ValueTask.FromException(new ApplicationException("settlement")) : default));
        var input = Input(3);

        if (outcome == "unreadable")
        {
            input[1] = input[1] with
            {
                Value = 0
            };
        }

        async Task Process()
        {
            await receive.ProcessBatchAsync(input, new Disposition[3], cancellation.Token);
        }

        switch (outcome)
        {
            case "cancelled":
                await Assert.That(Process).Throws<OperationCanceledException>();
                break;
            case "settlement fails":
                await Assert.That(Process).Throws<ApplicationException>();
                break;
            default:
                await Process();
                break;
        }

        // The dimensions of a single-message consumer that has the same endpoint options.
        var tags = new Dictionary<string, object?>
        {
            ["messaging.system"] = "test",
            ["messaging.operation.name"] = "process",
            ["messaging.destination.name"] = "source",
            ["messaging.consumer.group.name"] = "consumer"
        };
        var consumed = metrics.Values.Single(static value => value.Name == "messaging.client.consumed.messages");
        await Assert.That(consumed.Number).IsEqualTo(3);
        await Assert.That(consumed.Tags).IsEquivalentTo(tags);
        var retries = metrics.Values.Where(static value => value.Name == "relayer.retries").ToArray();
        await Assert.That(retries.Length).IsEqualTo(retried == 0 ? 0 : 1);

        if (retried != 0)
        {
            await Assert.That(retries[0].Number).IsEqualTo(retried);
            await Assert.That(retries[0].Tags).IsEquivalentTo(tags);
        }

        if (failed)
        {
            tags["error.type"] = "_OTHER";
        }

        var duration = metrics.Values.Single(static value => value.Name == "messaging.process.duration");
        await Assert.That(duration.Number).IsGreaterThan(0);
        await Assert.That(duration.Tags).IsEquivalentTo(tags);
        await Assert.That(metrics.Values.Any(static value => value.Name == "relayer.critical_time")).IsFalse();
    }

    [Test]
    [Arguments("unknown type", "1")]
    [Arguments("unreadable", "1")]
    [Arguments("reported by the handler", "1")]
    [Arguments("settled by the handler", "1")]
    [Arguments("scope disposal", "0")] // Fails the whole batch, which is logged with its first message.
    public async Task Batch_failure_is_logged_once_with_the_failed_message(string failure, string messageId)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var error = new ApplicationException(failure);
        control.Invoke = (batch, _) =>
        {
            if (failure == "settled by the handler")
            {
                batch.Items[1].Context.Features.GetRequired<NativeMessage<Incoming>>().Disposition = Disposition.SettledByHandler;
            }

            return new(failure is "settled by the handler" or "reported by the handler" ? Fail(batch.Items[1], error) : BatchResult.Success);
        };

        if (failure == "scope disposal")
        {
            control.Disposal = Task.FromException(error);
        }

        var input = Input(3);
        input[1] = failure switch
        {
            "unknown type" => input[1] with { Type = "unknown;v=1" },
            "unreadable" => input[1] with { Value = 0 },
            _ => input[1]
        };
        var logger = new TelemetryTests.Logger();
        using var instrumentation = new RelayerInstrumentation(new TelemetryTests.LoggerFactory(logger));
        var receive = CountedPipeline(provider, instrumentation, FailureOptions.None, static _ =>
        {
        });

        async Task Process()
        {
            await receive.ProcessBatchAsync(input, new Disposition[3]);
        }

        if (failure is "settled by the handler" or "scope disposal")
        {
            await Assert.That(await Assert.That(Process).Throws<ApplicationException>()).IsSameReferenceAs(error);
        }
        else
        {
            await Process();
        }

        await Assert.That(logger.Entries.Count).IsEqualTo(1);
        var entry = logger.Entries[0];
        await Assert.That(entry.Level).IsEqualTo(LogLevel.Error);
        await Assert.That(entry.Category).IsEqualTo("Relayer.Pipeline.ConsumePipeline");
        await Assert.That(entry.Id.Id).IsEqualTo(1);
        await Assert.That(entry.Scope["MessageId"]).IsEqualTo(messageId);
        await Assert.That(entry.Scope["MessageType"]).IsEqualTo(input[int.Parse(messageId)].Type);

        switch (failure)
        {
            case "unknown type":
                await Assert.That(entry.Exception).IsTypeOf<UnknownMessageTypeException>();
                break;
            case "unreadable":
                await Assert.That(entry.Exception).IsTypeOf<MessageDeserializationException>();
                break;
            default:
                await Assert.That(entry.Exception).IsSameReferenceAs(error);
                break;
        }
    }

    [Test]
    [Arguments(false, 0)]
    [Arguments(false, 2)]
    [Arguments(true, 0)]
    [Arguments(true, 2)]
    public async Task Failing_classifier_is_logged_and_the_default_policy_handles_each_original_error(bool undefined, int retries)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        control.Invoke = static (batch, _) => new(Fail(batch.Items.Single(static item => item.Context.MessageId == "1"), new ApplicationException("item failed")));
        var input = Input(3);
        // Fails before the handler, so it is classified on its own path.
        input[2] = input[2] with
        {
            Type = "unknown;v=1"
        };
        var logger = new TelemetryTests.Logger();
        using var instrumentation = new RelayerInstrumentation(new TelemetryTests.LoggerFactory(logger));
        var classifier = new FailureClassifierTests.Faulty(undefined);
        var receive = CountedPipeline(provider, instrumentation, new()
        {
            RetryDelays = new TimeSpan[retries]
        }, static _ =>
        {
        }, classifier);
        var output = new Disposition[3];
        await receive.ProcessBatchAsync(input, output);

        await Assert.That(control.Scopes.Count).IsEqualTo(retries + 1);
        await Assert.That(output[0].Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(output[1].Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(output[1].DeadLetter.Description).Contains("item failed");
        await Assert.That(output[2].Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(output[2].DeadLetter.Description).Contains("unknown");
        var classification = logger.Entries.Where(static entry => entry.Id.Id == 3).ToArray();
        await Assert.That(classification.All(entry => entry.Exception!.Message == classifier.Message)).IsTrue();
        await Assert.That(classification.Select(static entry => (string)entry.Scope["MessageId"]!))
            .IsEquivalentTo(["2", .. Enumerable.Repeat("1", retries + 1)]);
        await Assert.That(logger.Entries.Count(static entry => entry.Id.Id == 1)).IsEqualTo(classification.Length);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Cancellation_while_classifying_a_batch_propagates_without_a_decision(bool delivery, bool beforeHandler)
    {
        await using var provider = Provider();
        provider.GetRequiredService<Control>().Invoke = static (batch, _) => new(Fail(batch.Items[0], new ApplicationException("item failed")));
        using var cancellation = new CancellationTokenSource();
        var logger = new TelemetryTests.Logger();
        using var instrumentation = new RelayerInstrumentation(new TelemetryTests.LoggerFactory(logger));
        var consumer = CountedConsumer(provider, instrumentation, new()
        {
            RetryDelays = new TimeSpan[2]
        }, static _ =>
        {
        }, new FailureClassifierTests.Cancelling(cancellation));
        var message = new ConsumeMessage
        {
            MessageId = "id",
            MessageType = new(beforeHandler ? "unknown" : "batch.payload", 1),
            Body = new(new byte[] { 1 })
        };
        using var context = consumer.RentContext(message, delivery ? cancellation.Token : default);
        await Assert.That(async () => await consumer.ProcessBatchAsync(new[] { context }, delivery ? default : cancellation.Token))
            .Throws<OperationCanceledException>();
        await Assert.That(logger.Entries.Select(static entry => entry.Id.Id)).IsEquivalentTo([1]);
    }

    private static ReceivePipeline<Incoming, Binding> CountedPipeline(ServiceProvider provider, RelayerInstrumentation instrumentation,
        FailureOptions options, Action<ConsumePipelineBuilder> configure, IFailureClassifier? classifier = null)
    {
        return new(CountedConsumer(provider, instrumentation, options, configure, classifier), new HeaderNames(), 8);
    }

    private static ConsumePipeline CountedConsumer(ServiceProvider provider, RelayerInstrumentation instrumentation,
        FailureOptions options, Action<ConsumePipelineBuilder> configure, IFailureClassifier? classifier = null)
    {
        var failures = new FailurePipeline(provider, "test", "source", "consumer", options, static _ => new("source", new byte[] { 1 }));
        var builder = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<IMessageSerializer>(), failures, classifier);
        builder.Telemetry(instrumentation.CreateEndpoint(new()
        {
            System = "test",
            Destination = "source",
            ConsumerGroup = "consumer"
        }));
        configure(builder);
        return builder.BuildBatch(provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<Payload, Handler>(), Definition(provider));
    }

    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task Full_partial_and_thrown_failure_settle_only_after_scope_and_failure_work(int failureMode)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var handlerDone = new TaskCompletionSource<BatchResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposalDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        control.Disposal = disposalDone.Task;
        control.DisposalStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        control.Invoke = async (batch, _) =>
        {
            var result = await handlerDone.Task;

            if (failureMode == 1)
            {
                batch.Items[1].Fail(new InvalidOperationException("partial"));
            }

            return result;
        };
        var failedIds = new List<string>();
        var failureDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failureStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pipeline = Pipeline(provider, async (context, _, _) =>
        {
            failedIds.Add(context.MessageId);
            context.Features.GetRequired<NativeMessage<Incoming>>().Disposition = Disposition.DeadLettered(new("failed"));
            failureStarted.TrySetResult();
            await failureDone.Task;
        });
        var output = Sentinels(3);
        var pending = pipeline.ProcessBatchAsync(Input(3), output);
        await Assert.That(pending.IsCompleted).IsFalse();

        if (failureMode == 2)
        {
            handlerDone.SetException(new InvalidOperationException("total failure"));
        }
        else
        {
            handlerDone.SetResult(BatchResult.Success);
        }

        await control.DisposalStarted.Task;
        await Assert.That(output.All(d => d.Kind == DispositionKind.SettledByHandler)).IsTrue();
        await Assert.That(failedIds.Count).IsEqualTo(0);
        disposalDone.SetResult();

        if (failureMode > 0)
        {
            await failureStarted.Task;
            await Assert.That(pending.IsCompleted).IsFalse();
            await Assert.That(output.All(d => d.Kind == DispositionKind.SettledByHandler)).IsTrue();
        }

        failureDone.SetResult();
        await pending;
        await Assert.That(string.Join(",", failedIds)).IsEqualTo(failureMode switch
        {
            0 => "",
            1 => "1",
            _ => "0,1,2"
        });

        for (var i = 0; i < 3; i++)
        {
            await Assert.That(output[i].Kind).IsEqualTo(failureMode == 2 || failureMode == 1 && i == 1 ? DispositionKind.DeadLetter : DispositionKind.Complete);
        }

        await Assert.That(control.Scopes.Count).IsEqualTo(1);
        await Assert.That(control.Disposed).IsEqualTo(1);
    }

    [Test]
    public async Task Retry_invokes_only_failed_items_in_fresh_scope_with_native_durable_dispositions()
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var batches = new List<string>();
        control.Invoke = (batch, _) =>
        {
            batches.Add(string.Join(",", batch.Items.Select(item => item.Context.MessageId + ":" + item.Context.Attempt)));
            return new(Fail(batch.Items[batch.Count - 1], new InvalidOperationException("failed")));
        };
        var failures = new FailurePipeline(provider, "test", "source", "batch", new()
        {
            RetryDelays = new[] { TimeSpan.Zero },
            Jitter = 0
        });
        var pipeline = Pipeline(provider, failures: failures);
        var output = new Disposition[3];
        await pipeline.ProcessBatchAsync(Input(3), output);
        await Assert.That(string.Join(";", batches)).IsEqualTo("0:1,1:1,2:1;2:2");
        await Assert.That(output[0].Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(output[1].Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(output[2].Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(control.Scopes.Count).IsEqualTo(2);
        await Assert.That(control.Scopes[0]).IsNotSameReferenceAs(control.Scopes[1]);
        await Assert.That(control.Disposed).IsEqualTo(2);
        await Assert.That(provider.GetRequiredService<Transport>().Reads).IsEqualTo(2); // source and route, cached across retry
    }

    [Test]
    public async Task Items_enforce_visible_bounds_after_deserialization_failure()
    {
        await using var provider = Provider();
        var input = Input(3);
        input[1] = input[1] with
        {
            Value = 0
        };
        var output = Sentinels(3);
        var invoked = false;
        provider.GetRequiredService<Control>().Invoke = async (batch, _) =>
        {
            await Assert.That(batch.Count).IsEqualTo(2);
            await Assert.That(batch.Items[0].Context.MessageId).IsEqualTo("0");
            await Assert.That(batch.Items[1].Context.MessageId).IsEqualTo("2");
            await Assert.That(() => batch.Items[-1]).Throws<ArgumentOutOfRangeException>();
            await Assert.That(() => batch.Items[batch.Count]).Throws<ArgumentOutOfRangeException>();
            invoked = true;
            return BatchResult.Success;
        };

        var failures = new FailurePipeline(provider, "test", "source", "batch", FailureOptions.None);
        await Pipeline(provider, failures: failures).ProcessBatchAsync(input, output);

        await Assert.That(invoked).IsTrue();
        await Assert.That(output[0].Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(output[1].Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(output[2].Kind).IsEqualTo(DispositionKind.Complete);
    }

    [Test]
    public async Task Poison_items_are_excluded_and_failed_items_map_to_original_deliveries()
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        control.Invoke = (batch, _) =>
        {
            if (string.Join(",", batch.Items.Select(item => item.Context.MessageId)) != "0,3")
            {
                throw new Exception("Wrong batch");
            }

            return new(Fail(batch.Items[1], new ApplicationException("handler")));
        };
        var errors = new List<(string Id, Exception Error, FailureAction Action)>();
        var input = Input(4);
        input[1] = input[1] with
        {
            Type = "unknown;v=1"
        };
        input[2] = input[2] with
        {
            Value = 0
        };
        var output = new Disposition[4];
        await Pipeline(provider, (context, error, action) =>
        {
            errors.Add((context.MessageId, error, action));
            return default;
        }).ProcessBatchAsync(input, output);
        await Assert.That(string.Join(",", errors.Select(e => e.Id))).IsEqualTo("1,2,3");
        await Assert.That(errors[0].Error is UnknownMessageTypeException).IsTrue();
        await Assert.That(errors[1].Error is MessageDeserializationException).IsTrue();
        await Assert.That(errors[0].Action).IsEqualTo(FailureAction.DeadLetter);
        await Assert.That(errors[1].Action).IsEqualTo(FailureAction.DeadLetter);
        await Assert.That(errors[2].Action).IsEqualTo(FailureAction.Retry);
    }

    [Test]
    public async Task Invalid_items_fail_every_item_without_dropping_failures()
    {
        await using var provider = Provider();
        provider.GetRequiredService<Control>().Invoke = (batch, _) => new(Fail(default, new Exception()));
        var failures = 0;
        await Pipeline(provider, (_, _, _) =>
        {
            failures++;
            return default;
        }).ProcessBatchAsync(Input(3), new Disposition[3]);
        await Assert.That(failures).IsEqualTo(3);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Disposal_or_failure_executor_errors_leave_output_untouched(bool failDisposal)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();

        if (failDisposal)
        {
            control.Disposal = Task.FromException(new ApplicationException("dispose"));
        }
        else
        {
            control.Invoke = (_, _) => ValueTask.FromException<BatchResult>(new Exception("handler"));
        }

        var output = Sentinels(3);
        await Assert.That(async () => await Pipeline(provider, (_, _, _) => ValueTask.FromException(new ApplicationException("durability")))
            .ProcessBatchAsync(Input(3), output)).Throws<ApplicationException>();
        await Assert.That(output.All(d => d.Kind == DispositionKind.SettledByHandler)).IsTrue();
    }

    [Test]
    public async Task Feature_changes_by_one_batch_do_not_reach_the_next_batch()
    {
        await using var provider = Provider(size: 2);
        var control = provider.GetRequiredService<Control>();
        var pipeline = new ReceivePipeline<Incoming, Binding>(Consumer(provider), new HeaderNames(), contextPoolCapacity: 2);
        control.Invoke = (batch, _) =>
        {
            batch.Items[0].Context.Features.Set(new NativeMessage<Incoming>(new("replaced")));
            batch.Items[0].Context.Features.Set(control);
            batch.Items[1].Context.Features.Clear();
            return new(BatchResult.Success);
        };
        await pipeline.ProcessBatchAsync(Input(2), new Disposition[2]);

        var native = new List<string>();
        var leaked = false;
        control.Invoke = (batch, _) =>
        {
            foreach (var item in batch.Items)
            {
                native.Add(item.Context.Features.GetRequired<NativeMessage<Incoming>>().Message.Id);
                leaked |= item.Context.Features.Get<Control>() is not null;
                item.Context.Features.GetRequired<ISettlementFeature>().Retry(TimeSpan.Zero);
            }

            return new(BatchResult.Success);
        };
        var output = new Disposition[2];
        await pipeline.ProcessBatchAsync(new Incoming[] { new("a"), new("b") }, output);

        await Assert.That(native.SequenceEqual(["a", "b"])).IsTrue();
        await Assert.That(leaked).IsFalse();
        await Assert.That(output.All(item => item.Kind == DispositionKind.Redeliver)).IsTrue();
    }

    [Test]
    public async Task Body_read_failure_during_batch_setup_releases_every_rented_state_before_reuse()
    {
        await using var provider = Provider(size: 3);
        var control = provider.GetRequiredService<Control>();
        var pipeline = new ReceivePipeline<Incoming, Binding>(Consumer(provider), new HeaderNames(), contextPoolCapacity: 3);

        // Observe the entire pool so a replacement for the partially initialized state cannot hide a leak.
        var pooled = new HashSet<NativeMessage<Incoming>>(ReferenceEqualityComparer.Instance);
        control.Invoke = (batch, _) =>
        {
            pooled.UnionWith(batch.Items.Select(item => item.Context.Features.GetRequired<NativeMessage<Incoming>>()));
            return new(BatchResult.Success);
        };
        await pipeline.ProcessBatchAsync(Input(3), new Disposition[3]);
        await Assert.That(pooled.Count).IsEqualTo(3);

        var error = new InvalidOperationException("Cannot read body");
        var reads = new List<string>();

        void ReadBody(string id)
        {
            reads.Add(id);

            if (id == "second")
            {
                throw error;
            }
        }

        Incoming[] failing =
        [
            new("first") { OnRead = ReadBody },
            new("second") { OnRead = ReadBody },
            new("third") { OnRead = ReadBody }
        ];
        var output = Sentinels(3);
        var thrown = await Assert.That(async () => await pipeline.ProcessBatchAsync(failing, output))
            .Throws<InvalidOperationException>();

        await Assert.That(thrown).IsSameReferenceAs(error);
        await Assert.That(reads.SequenceEqual(["first", "second"])).IsTrue();
        await Assert.That(control.Scopes.Count).IsEqualTo(1);
        await Assert.That(output.SequenceEqual(Sentinels(3))).IsTrue();
        await Assert.That(pooled.All(native => native.Message is null)).IsTrue();

        var seen = new List<(string Id, byte Body)>();
        var reused = new List<NativeMessage<Incoming>>();
        control.Invoke = (batch, _) =>
        {
            foreach (var item in batch.Items)
            {
                var context = (DefaultMessageContext)item.Context;
                seen.Add((context.MessageId, context.Body.FirstSpan[0]));
                reused.Add(context.Features.GetRequired<NativeMessage<Incoming>>());
            }

            return new(BatchResult.Success);
        };
        Incoming[] valid = [new("a") { Value = 2 }, new("b") { Value = 3 }, new("c") { Value = 4 }];
        await pipeline.ProcessBatchAsync(valid, output);

        await Assert.That(seen.SequenceEqual(valid.Select(message => (message.Id, message.Value)))).IsTrue();
        await Assert.That(pooled.SetEquals(reused)).IsTrue();
        await Assert.That(output.All(item => item.Kind == DispositionKind.Complete)).IsTrue();
    }

    [Test]
    public async Task Cancellation_keeps_output_untouched_and_releases_all_native_references()
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var retained = new List<NativeMessage<Incoming>>();
        using var cancellation = new CancellationTokenSource();
        control.Invoke = (batch, _) =>
        {
            retained.AddRange(batch.Items.Select(item => item.Context.Features.GetRequired<NativeMessage<Incoming>>()));
            cancellation.Cancel();
            return ValueTask.FromCanceled<BatchResult>(cancellation.Token);
        };
        var output = Sentinels(3);
        var pipeline = Pipeline(provider);
        await Assert.That(async () => await pipeline.ProcessBatchAsync(Input(3), output, cancellation.Token)).Throws<OperationCanceledException>();
        await Assert.That(output.All(d => d.Kind == DispositionKind.SettledByHandler)).IsTrue();
        await Assert.That(retained.All(item => item.Message is null)).IsTrue();
        control.Invoke = null;
        await pipeline.ProcessBatchAsync(Input(3), output);
        await Assert.That(output.All(d => d.Kind == DispositionKind.Complete)).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Delivery_cancellation_during_handler_or_disposal_discards_sends_and_releases_contexts(bool duringDisposal)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var transport = provider.GetRequiredService<Transport>();
        using var cancellation = new CancellationTokenSource();
        var disposalDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        if (duringDisposal)
        {
            control.Disposal = disposalDone.Task;
            control.DisposalStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        control.Invoke = async (batch, _) =>
        {
            await batch.Items[0].Context.Services.GetRequiredService<ISender>().SendWithoutOutboxAsync(new Payload());

            if (!duringDisposal)
            {
                cancellation.Cancel();
            }

            return BatchResult.Success;
        };
        var failures = 0;
        var pipeline = Consumer(provider, (_, _, _) =>
        {
            failures++;
            return default;
        });
        var message = new ConsumeMessage { MessageId = "cancelled", MessageType = new("batch.payload", 1), Body = new(new byte[] { 1 }) };
        {
            using var first = pipeline.RentContext(message);
            using var second = pipeline.RentContext(message, cancellation.Token);
            var contexts = new[] { first, second };
            var pending = pipeline.ProcessBatchAsync(contexts);

            if (duringDisposal)
            {
                await control.DisposalStarted!.Task;
                cancellation.Cancel();
                disposalDone.SetResult();
            }

            await Assert.That(async () => await pending).Throws<OperationCanceledException>();
            await Assert.That(transport.Sends).IsEqualTo(0);
            await Assert.That(failures).IsEqualTo(0);
            await Assert.That(control.Disposed).IsEqualTo(1);
        }

        control.Invoke = null;
        using var reused = pipeline.RentContext(message);
        await pipeline.ProcessBatchAsync(new[] { reused });
        await Assert.That(transport.Sends).IsEqualTo(0);
    }

    [Test]
    [Arguments(0, false)]
    [Arguments(1, false)]
    [Arguments(2, false)]
    [Arguments(0, true)]
    [Arguments(1, true)]
    [Arguments(2, true)]
    public async Task Cancellation_during_flush_reaches_transport_and_prevents_batch_success(int tokenIndex, bool lastSend)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var transport = provider.GetRequiredService<Transport>();
        using var cancellation = new CancellationTokenSource();
        using var otherDelivery = new CancellationTokenSource();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        control.Invoke = async (batch, _) =>
        {
            var sender = batch.Items[0].Context.Services.GetRequiredService<ISender>();

            for (var i = 0; i < 3; i++)
            {
                await sender.SendWithoutOutboxAsync(new Payload());
            }

            return BatchResult.Success;
        };
        transport.Send = async (_, token) =>
        {
            if (transport.Sends != (lastSend ? 3 : 1))
            {
                return;
            }

            using var registration = token.Register(() => observed.TrySetResult());
            started.TrySetResult();
            // Deliberately return success after cancellation, as a native client may do.
            await release.Task;
        };
        var failures = 0;
        var pipeline = Consumer(provider, (_, _, _) =>
        {
            failures++;
            return default;
        });
        var message = new ConsumeMessage { MessageId = "flush", MessageType = new("batch.payload", 1), Body = new(new byte[] { 1 }) };
        {
            using var first = pipeline.RentContext(message, tokenIndex == 0 ? cancellation.Token : otherDelivery.Token);
            using var second = pipeline.RentContext(message, tokenIndex == 1 ? cancellation.Token : otherDelivery.Token);
            var pending = pipeline.ProcessBatchAsync(new[] { first, second }, tokenIndex == 2 ? cancellation.Token : default);
            await started.Task;
            cancellation.Cancel();
            var reachedTransport = observed.Task.IsCompleted;
            release.SetResult();
            await Assert.That(async () => await pending).Throws<OperationCanceledException>();
            await Assert.That(reachedTransport).IsTrue();
            await Assert.That(transport.Sends).IsEqualTo(lastSend ? 3 : 1);
            await Assert.That(failures).IsEqualTo(0);
            await Assert.That(control.Disposed).IsEqualTo(1);
        }
        // A cancelled flush must release registrations and reset pooled state for a later flush.
        using var reused = pipeline.RentContext(message, otherDelivery.Token);
        await pipeline.ProcessBatchAsync(new[] { reused });
        await Assert.That(transport.Sends).IsEqualTo((lastSend ? 3 : 1) + 3);
        otherDelivery.Cancel();
    }

    [Test]
    public async Task Delivery_cancelled_between_attempts_is_not_dispatched_again()
    {
        await using var provider = Provider();
        using var cancellation = new CancellationTokenSource();
        var control = provider.GetRequiredService<Control>();
        control.Invoke = (batch, _) => new(Fail(batch.Items[1], new Exception("retry")));
        var failures = new FailurePipeline(provider, "test", "source", "batch", new()
        {
            RetryDelays = new[] { TimeSpan.Zero },
            Jitter = 0
        });
        var pipeline = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<IMessageSerializer>(),
            failures, new CancelOnClassify(cancellation))
            .BuildBatch(provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<Payload, Handler>(), Definition(provider));
        var message = new ConsumeMessage { MessageId = "retry", MessageType = new("batch.payload", 1), Body = new(new byte[] { 1 }) };
        using var first = pipeline.RentContext(message);
        using var second = pipeline.RentContext(message, cancellation.Token);
        await Assert.That(async () => await pipeline.ProcessBatchAsync(new[] { first, second })).Throws<OperationCanceledException>();
        await Assert.That(control.Scopes.Count).IsEqualTo(1);
        await Assert.That(control.Disposed).IsEqualTo(1);
        await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(0);
    }

    [Test]
    public async Task Each_batch_owns_one_scope_and_concurrent_batches_do_not_share_storage()
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var release = new TaskCompletionSource<BatchResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var batches = new List<Batch<Payload>>();
        control.Invoke = (batch, _) =>
        {
            batches.Add(batch);
            return new(release.Task);
        };
        var pipeline = Pipeline(provider);
        var first = pipeline.ProcessBatchAsync(Input(3), new Disposition[3]);
        var secondInput = Input(2);
        secondInput[0] = secondInput[0] with
        {
            Id = "second"
        };
        var second = pipeline.ProcessBatchAsync(secondInput, new Disposition[2]);
        await Assert.That(batches[0]).IsNotSameReferenceAs(batches[1]);
        await Assert.That(batches[0].Count).IsEqualTo(3);
        await Assert.That(batches[1].Items[0].Context.MessageId).IsEqualTo("second");
        release.SetResult(BatchResult.Success);
        await first;
        await second;
        await Assert.That(control.Disposed).IsEqualTo(2);
        await Assert.That(batches.All(batch => batch.Count == 0)).IsTrue();
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Batch_span_links_every_creation_context_and_uses_only_ambient_parent(bool ambient, bool utf8)
    {
        await using var provider = Provider();
        using var source = new ActivitySource("Relayer");
        Activity? observed = null;
        var sampledCount = 0;
        using var listener = new ActivityListener
        {
            ShouldListenTo = candidate => ReferenceEquals(candidate, source),
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
            {
                foreach (var tag in options.Tags!)
                {
                    if (tag.Key == "messaging.batch.message_count")
                    {
                        sampledCount = (int)tag.Value!;
                    }
                }

                return ActivitySamplingResult.AllDataAndRecorded;
            },
            ActivityStopped = activity => observed = activity
        };
        ActivitySource.AddActivityListener(listener);
        using var parent = ambient ? new Activity("ambient").Start() : null;
        var expectedActivity = Activity.Current;
        var expectedParent = expectedActivity?.Context ?? default;
        var input = Input(3);

        if (utf8)
        {
            for (var i = 0; i < input.Length; i++)
            {
                input[i] = input[i] with
                {
                    TraceParent = new("00-11111111111111111111111111111111-2222222222222222-01"u8.ToArray())
                };
            }
        }

        var pipeline = Pipeline(provider, source: source);
        await pipeline.ProcessBatchAsync(input, new Disposition[3]);
        await Assert.That(observed!.DisplayName).IsEqualTo("process source");
        await Assert.That(observed.Kind).IsEqualTo(ActivityKind.Consumer);
        await Assert.That(observed.ParentSpanId).IsEqualTo(expectedParent.SpanId);
        await Assert.That((int)observed.GetTagItem("messaging.batch.message_count")!).IsEqualTo(3);
        await Assert.That(observed.GetTagItem("messaging.operation.type") as string).IsEqualTo("process");
        await Assert.That(observed.Links.Count()).IsEqualTo(3);
        await Assert.That(observed.Links.All(link => link.Context.IsRemote)).IsTrue();
        await Assert.That(observed.Links.All(link => link.Context.TraceId.ToString() == "11111111111111111111111111111111" &&
            link.Context.SpanId.ToString() == "2222222222222222" && link.Context.TraceFlags == ActivityTraceFlags.Recorded)).IsTrue();
        await Assert.That(sampledCount).IsEqualTo(3);
        await Assert.That(Activity.Current).IsSameReferenceAs(expectedActivity);
        await pipeline.ProcessBatchAsync(input.AsMemory(0, 1), new Disposition[1]);
        await Assert.That(sampledCount).IsEqualTo(1);
        await Assert.That((int)observed!.GetTagItem("messaging.batch.message_count")!).IsEqualTo(1);
        await Assert.That(observed.Links.Count()).IsEqualTo(1);
    }

    [Test]
    public async Task Batch_size_output_and_empty_boundaries_are_enforced()
    {
        await using var provider = Provider(size: 3);
        var pipeline = Pipeline(provider);
        await pipeline.ProcessBatchAsync(Input(3), new Disposition[3]);
        await pipeline.ProcessBatchAsync(Array.Empty<Incoming>(), Memory<Disposition>.Empty);
        await Assert.That(async () => await pipeline.ProcessBatchAsync(Input(4), new Disposition[4])).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await pipeline.ProcessBatchAsync(Input(3), new Disposition[2])).Throws<ArgumentException>();
        await Assert.That(provider.GetRequiredService<Control>().Scopes.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Buffered_sends_flush_only_after_whole_batch_success_and_disposal()
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var transport = provider.GetRequiredService<Transport>();
        control.Invoke = async (batch, _) =>
        {
            await batch.Items[0].Context.Services.GetRequiredService<ISender>().SendWithoutOutboxAsync(new Payload());
            await Assert.That(transport.Sends).IsEqualTo(0);
            return BatchResult.Success;
        };
        await Pipeline(provider).ProcessBatchAsync(Input(3), new Disposition[3]);
        await Assert.That(transport.Sends).IsEqualTo(1);
        await Assert.That(control.Disposed).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Buffered_send_success_after_cancellation_preserves_route_success_but_honors_receive_cancellation(bool cancelReceive)
    {
        await using var provider = Provider(sendTimeout: cancelReceive ? null : TimeSpan.FromSeconds(1));
        using var receiveCancellation = new CancellationTokenSource();
        var transport = provider.GetRequiredService<Transport>();
        transport.Send = async (_, token) =>
        {
            if (cancelReceive)
            {
                receiveCancellation.Cancel();
            }

            // The transport accepted the send and returns success after observing cancellation.
            await Task.Delay(Timeout.InfiniteTimeSpan, token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await Assert.That(token.IsCancellationRequested).IsTrue();
        };
        provider.GetRequiredService<Control>().Invoke = async (batch, _) =>
        {
            await batch.Items[0].Context.Services.GetRequiredService<ISender>().SendAsync(new Payload());
            return BatchResult.Success;
        };
        var output = Sentinels(2);
        var pending = Pipeline(provider).ProcessBatchAsync(Input(2), output, receiveCancellation.Token)
            .AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        if (cancelReceive)
        {
            await Assert.That(async () => await pending).Throws<OperationCanceledException>();
            await Assert.That(output.All(item => item.Kind == DispositionKind.SettledByHandler)).IsTrue();
        }
        else
        {
            await pending;
            await Assert.That(output.All(item => item.Kind == DispositionKind.Complete)).IsTrue();
        }

        await Assert.That(transport.Sends).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Partial_failure_with_buffered_sends_retries_whole_attempt_and_reaches_bounded_settlement(bool poison)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var transport = provider.GetRequiredService<Transport>();
        var calls = 0;
        var attempts = new List<string>();
        control.Invoke = async (batch, _) =>
        {
            calls++;
            attempts.Add(string.Join(",", batch.Items.Select(item => item.Context.MessageId + ":" + item.Context.Attempt)));

            for (var i = 0; i < batch.Count; i++)
            {
                await batch.Items[i].Context.Services.GetRequiredService<ISender>().SendWithoutOutboxAsync(new Payload());
            }

            return poison || calls == 1
                ? Fail(batch.Items[1], new Exception("partial"))
                : BatchResult.Success;
        };
        var failures = new FailurePipeline(provider, "test", "source", "batch", new()
        {
            RetryDelays = new[] { TimeSpan.Zero },
            Jitter = 0
        });
        var output = Sentinels(3);
        await Pipeline(provider, failures: failures).ProcessBatchAsync(Input(3), output);
        await Assert.That(string.Join(";", attempts)).IsEqualTo("0:1,1:1,2:1;0:2,1:2,2:2");
        await Assert.That(output.All(item => item.Kind == (poison ? DispositionKind.DeadLetter : DispositionKind.Complete))).IsTrue();
        await Assert.That(transport.Sends).IsEqualTo(poison ? 0 : 3);
        await Assert.That(control.Disposed).IsEqualTo(2);
    }

    [Test]
    public async Task Exhausted_attempts_dead_letter_only_the_failed_batch_item()
    {
        await using var provider = Provider();
        var input = Input(3);
        input[1] = input[1] with
        {
            Attempts = new("2147483646")
        };
        var output = Sentinels(3);
        var failures = new FailurePipeline(provider, "test", "source", "batch", new()
        {
            RetryDelays = [TimeSpan.Zero]
        });
        var attempt = 0;
        provider.GetRequiredService<Control>().Invoke = (batch, _) =>
        {
            attempt = batch.Items[1].Context.Attempt;
            return new(Fail(batch.Items[1], new InvalidOperationException("failed")));
        };

        await Pipeline(provider, failures: failures).ProcessBatchAsync(input, output);

        await Assert.That(attempt).IsEqualTo(int.MaxValue);
        await Assert.That(output[0].Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(output[1].Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(output[2].Kind).IsEqualTo(DispositionKind.Complete);
    }

    [Test]
    [Arguments(0.5, DispositionKind.DeadLetter)]
    [Arguments(0.3, DispositionKind.Redeliver)]
    public async Task Circuit_counts_the_whole_batch_before_it_handles_a_failure(double ratio, DispositionKind expected)
    {
        await using var provider = Provider();
        // The first item fails, so counting in batch order would open the circuit for both ratios.
        provider.GetRequiredService<Control>().Invoke = (batch, _) => new(Fail(batch.Items[0], new Exception("failed")));
        using var circuit = Circuit(ratio);
        var changes = new List<bool>();
        var output = Sentinels(3);

        await Pipeline(provider, circuit, changes).ProcessBatchAsync(Input(3), output);

        await Assert.That(output[0].Kind).IsEqualTo(expected);
        await Assert.That(output[1].Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(output[2].Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(changes.Count).IsEqualTo(expected == DispositionKind.Redeliver ? 1 : 0);
    }

    [Test]
    [Arguments(4, false)]
    [Arguments(3, true)]
    public async Task Circuit_compares_the_failure_ratio_after_adding_the_whole_batch(int successes, bool opens)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        control.Invoke = (_, _) => throw new Exception("failed");
        using var circuit = Circuit(0.5, minimumThroughput: 4);
        var changes = new List<bool>();
        var pipeline = Pipeline(provider, circuit, changes);
        await pipeline.ProcessBatchAsync(Input(3), Sentinels(3));
        await Assert.That(circuit.State).IsEqualTo(0);

        // The first success reaches the minimum throughput at 3/4 failures. The whole batch gives 3/7 or 3/6.
        control.Invoke = (_, _) => new(BatchResult.Success);
        await pipeline.ProcessBatchAsync(Input(successes), Sentinels(successes));

        await Assert.That(circuit.State).IsEqualTo(opens ? 1 : 0);
        await Assert.That(changes.Count).IsEqualTo(opens ? 1 : 0);
    }

    [Test]
    public async Task Open_circuit_returns_a_batch_without_running_its_handler()
    {
        await using var provider = Provider();
        var calls = 0;
        provider.GetRequiredService<Control>().Invoke = (_, _) =>
        {
            calls++;
            throw new Exception("failed");
        };
        using var circuit = Circuit(1);
        using var instrumentation = new RelayerInstrumentation();
        using var metrics = new TelemetryTests.Capture(instrumentation);
        var pipeline = Pipeline(provider, circuit, [], instrumentation: instrumentation);
        var output = Sentinels(3);

        for (var batch = 0; batch < 2; batch++)
        {
            await pipeline.ProcessBatchAsync(Input(3), output);
            await Assert.That(output.All(item => item.Kind == DispositionKind.Redeliver && item.Delay == TimeSpan.Zero)).IsTrue();
        }

        await Assert.That(calls).IsEqualTo(1);

        // Only the first batch was processed.
        await Assert.That(metrics.Values.Single(static value => value.Name == "messaging.client.consumed.messages").Number).IsEqualTo(3);
        await Assert.That(metrics.Values.Count(static value => value.Name == "messaging.process.duration")).IsEqualTo(1);
    }

    [Test]
    public async Task Circuit_counts_messages_that_fail_before_the_handler_by_their_classification()
    {
        await using var provider = Provider();
        var input = Input(2);
        input[0] = input[0] with
        {
            Type = "unknown;v=1"
        };
        var output = Sentinels(2);

        // A permanent failure is dead-lettered and counts as handled.
        using var permanent = Circuit(0.1);
        await Pipeline(provider, permanent, []).ProcessBatchAsync(input, output);
        await Assert.That(output[0].Kind).IsEqualTo(DispositionKind.DeadLetter);
        await Assert.That(permanent.State).IsEqualTo(0);

        using var retryable = Circuit(0.1);
        await Pipeline(provider, retryable, [], new RetryAll()).ProcessBatchAsync(input, output);
        await Assert.That(output[0].Kind).IsEqualTo(DispositionKind.Redeliver);
        await Assert.That(output[1].Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(retryable.State).IsEqualTo(1);
    }

    [Test]
    [Arguments("success", false)]
    [Arguments("failure", true)]
    [Arguments("retry", true)]
    [Arguments("disposal", true)]
    public async Task Batch_probe_closes_the_circuit_only_when_every_message_is_handled(string scenario, bool reopens)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        control.Invoke = (batch, _) =>
        {
            if (scenario == "failure")
            {
                batch.Items[1].Fail(new Exception("failed"));
            }
            else if (scenario == "retry")
            {
                batch.Items[1].Context.Features.GetRequired<ISettlementFeature>().Retry(TimeSpan.Zero);
            }

            return new(BatchResult.Success);
        };
        control.Disposal = scenario == "disposal" ? Task.FromException(new Exception("disposal")) : null;
        var clock = new ConsumerCircuitTests.Clock();
        using var circuit = Circuit(1, clock);
        circuit.TryEnter(out var probe);
        circuit.Complete(probe, true);
        clock.Recovery.Fire();
        var changes = new List<bool>();
        var pipeline = Pipeline(provider, circuit, changes);

        if (scenario == "disposal")
        {
            await Assert.That(async () => await pipeline.ProcessBatchAsync(Input(2), Sentinels(2))).Throws<Exception>().WithMessage("disposal");
        }
        else
        {
            await pipeline.ProcessBatchAsync(Input(2), Sentinels(2));
        }

        await Assert.That(changes).IsEquivalentTo([reopens]);
        await Assert.That(circuit.State).IsEqualTo(reopens ? 1 : 0);
    }

    private static ConsumerCircuit Circuit(double ratio, ConsumerCircuitTests.Clock? clock = null, int minimumThroughput = 1)
    {
        return new(ratio, minimumThroughput, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1), clock ?? new());
    }

    private static ReceivePipeline<Incoming, Binding> Pipeline(ServiceProvider provider, ConsumerCircuit circuit, List<bool> changes,
        IFailureClassifier? classifier = null, RelayerInstrumentation? instrumentation = null)
    {
        var failures = new FailurePipeline(provider, "test", "source", "batch", new()
        {
            RetryDelays = []
        });
        var builder = new ConsumePipelineBuilder(provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<MessageTypeRegistry>(), provider.GetRequiredService<IMessageSerializer>(), failures, classifier);

        if (instrumentation is not null)
        {
            builder.Telemetry(instrumentation.CreateEndpoint(new()
            {
                System = "test"
            }));
        }

        var consumer = builder.BuildBatch(provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<Payload, Handler>(), Definition(provider));
        consumer.Circuit = circuit;
        consumer.CircuitChanged = changes.Add;
        consumer.CircuitCountsRetryFailuresOnly = true;
        return new(consumer, new HeaderNames(), 8);
    }

    private sealed class RetryAll : IFailureClassifier
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            return FailureAction.Retry;
        }
    }

    [Test]
    public async Task Durable_copy_must_finish_before_any_batch_disposition_is_published()
    {
        await using var provider = Provider();
        var transport = provider.GetRequiredService<Transport>();
        transport.NativeDeadLetter = false;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var durable = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.Send = (_, _) =>
        {
            started.SetResult();
            return new(durable.Task);
        };
        provider.GetRequiredService<Control>().Invoke = (batch, _) => new(Fail(batch.Items[1], new Exception("failed")));
        var failures = new FailurePipeline(provider, "test", "source", "batch", new()
        {
            DeadLetterEndpoint = "dead"
        },
            context => new("source", new byte[] { 1 }, new[] { new KeyValuePair<string, WireString>("ce_id", new(context.MessageId)) }));
        var output = Sentinels(3);
        var pending = Pipeline(provider, failures: failures).ProcessBatchAsync(Input(3), output);
        await started.Task;
        await Assert.That(pending.IsCompleted).IsFalse();
        await Assert.That(output.All(item => item.Kind == DispositionKind.SettledByHandler)).IsTrue();
        durable.SetResult();
        await pending;
        await Assert.That(output.All(item => item.Kind == DispositionKind.Complete)).IsTrue();
        await Assert.That(transport.Sends).IsEqualTo(1);
    }

    [Test]
    [Arguments(false, 0)]
    [Arguments(true, 0)]
    [Arguments(false, 1)]
    [Arguments(true, 1)]
    [Arguments(false, 2)]
    [Arguments(true, 2)]
    public async Task Manual_batch_outcomes_follow_per_item_exception_precedence(bool executable, int failureMode)
    {
        await using var provider = Provider();
        provider.GetRequiredService<Transport>().RedeliveryDelay = TimeSpan.FromSeconds(5);
        var control = provider.GetRequiredService<Control>();
        control.Invoke = (batch, _) =>
        {
            batch.Items[0].Context.Features.GetRequired<ISettlementFeature>().Complete();
            batch.Items[1].Context.Features.GetRequired<ISettlementFeature>().Retry(TimeSpan.FromSeconds(5));
            batch.Items[2].Context.Features.GetRequired<ISettlementFeature>().DeadLetter("manual");

            if (failureMode == 2)
            {
                throw new InvalidOperationException("whole batch failed");
            }

            return new(failureMode == 1 ? Fail(batch.Items[0], new InvalidOperationException("first failed")) : BatchResult.Success);
        };
        var failures = executable ? new FailurePipeline(provider, "test", "source", "consumer") : null;
        var pipeline = Pipeline(provider, static (context, _, _) =>
        {
            context.Features.GetRequired<NativeMessage<Incoming>>().Disposition = Disposition.DeadLettered(new("failure"));
            return default;
        }, failures);
        var output = new Disposition[3];
        await pipeline.ProcessBatchAsync(Input(3), output);
        await Assert.That(output[0].Kind).IsEqualTo(failureMode == 0 ? DispositionKind.Complete : DispositionKind.DeadLetter);
        await Assert.That(output[1].Kind).IsEqualTo(failureMode == 2 ? DispositionKind.DeadLetter : DispositionKind.Redeliver);
        var failureReason = executable ? "Processing failed" : "failure";
        await Assert.That(output[2].DeadLetter.Reason).IsEqualTo(failureMode == 2 ? failureReason : "manual");
        control.Invoke = static (_, _) => new(BatchResult.Success);
        await pipeline.ProcessBatchAsync(Input(3), output);
        await Assert.That(output.All(item => item.Kind == DispositionKind.Complete)).IsTrue();
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Native_batch_settlement_is_final_when_the_handler_fails(bool executable, bool itemFailure)
    {
        await using var provider = Provider();
        var control = provider.GetRequiredService<Control>();
        var error = new InvalidOperationException("Handler failed after acknowledgement.");
        control.Invoke = (batch, _) =>
        {
            var item = batch.Items[0];
            item.Context.Features.GetRequired<NativeMessage<Incoming>>().Disposition = Disposition.SettledByHandler;

            if (itemFailure)
            {
                return new(Fail(item, error));
            }

            throw error;
        };
        var failures = executable ? new FailurePipeline(provider, "test", "source", "consumer", new()
        {
            RetryDelays = new[] { TimeSpan.Zero }
        }) : null;
        var failureCalls = 0;
        var pipeline = Pipeline(provider, (context, _, _) =>
        {
            failureCalls++;
            context.Features.GetRequired<NativeMessage<Incoming>>().Disposition = Disposition.Redeliver(TimeSpan.Zero);
            return default;
        }, failures);
        var output = new[] { Disposition.DeadLettered(new("sentinel")), Disposition.DeadLettered(new("sentinel")) };

        var thrown = await Assert.That(async () => await pipeline.ProcessBatchAsync(Input(2), output)).Throws<InvalidOperationException>();

        await Assert.That(thrown).IsSameReferenceAs(error);
        await Assert.That(failureCalls).IsEqualTo(0);
        await Assert.That(control.Scopes.Count).IsEqualTo(1);
        await Assert.That(control.Disposed).IsEqualTo(1);
        await Assert.That(output.All(item => item.DeadLetter.Reason == "sentinel")).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Later_native_settlement_failure_prevents_earlier_item_failure_handling(bool executable)
    {
        await using var provider = Provider();
        var transport = provider.GetRequiredService<Transport>();
        transport.NativeDeadLetter = false;
        var settledError = new InvalidOperationException("Handler failed after acknowledgement.");
        provider.GetRequiredService<Control>().Invoke = (batch, _) =>
        {
            batch.Items[0].Fail(new InvalidOperationException("Earlier item failed."));
            var settled = batch.Items[1];
            settled.Context.Features.GetRequired<NativeMessage<Incoming>>().Disposition = Disposition.SettledByHandler;
            settled.Fail(settledError);
            return new(BatchResult.Success);
        };
        var failures = executable ? new FailurePipeline(provider, "test", "source", "consumer", new()
        {
            DeadLetterEndpoint = "dead",
            RetryDelays = []
        }, static _ => new("source", new byte[] { 1 })) : null;
        var failureCalls = 0;
        var pipeline = Pipeline(provider, (_, _, _) =>
        {
            failureCalls++;
            return default;
        }, failures);
        var output = new[] { Disposition.DeadLettered(new("sentinel")), Disposition.DeadLettered(new("sentinel")) };

        var thrown = await Assert.That(async () => await pipeline.ProcessBatchAsync(Input(2), output)).Throws<InvalidOperationException>();

        await Assert.That(thrown).IsSameReferenceAs(settledError);
        await Assert.That(failureCalls).IsEqualTo(0);
        await Assert.That(transport.Sends).IsEqualTo(0);
        await Assert.That(output.All(item => item.DeadLetter.Reason == "sentinel")).IsTrue();
    }

    [Test]
    public async Task Batch_manual_retry_clears_request_before_exception_retry()
    {
        await using var provider = Provider();
        provider.GetRequiredService<Control>().Invoke = (batch, _) =>
        {
            var context = batch.Items[0].Context;
            context.Features.GetRequired<ISettlementFeature>().Complete();

            if (context.Attempt > 1)
            {
                return new(BatchResult.Success);
            }

            return new(Fail(batch.Items[0], new InvalidOperationException("retry")));
        };
        var failures = new FailurePipeline(provider, "test", "source", "consumer", new()
        {
            RetryDelays = new[] { TimeSpan.Zero }
        });
        var output = new Disposition[1];
        await Pipeline(provider, failures: failures).ProcessBatchAsync(Input(1), output);
        await Assert.That(output[0].Kind).IsEqualTo(DispositionKind.Complete);
        await Assert.That(provider.GetRequiredService<Control>().Scopes.Count).IsEqualTo(2);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Buffered_batch_sends_are_discarded_and_mixed_manual_outcomes_fail_explicitly(bool mixed)
    {
        await using var provider = Provider();
        provider.GetRequiredService<Control>().Invoke = async (batch, _) =>
        {
            batch.Items[0].Context.Features.GetRequired<ISettlementFeature>().DeadLetter("manual");

            if (!mixed)
            {
                batch.Items[1].Context.Features.GetRequired<ISettlementFeature>().DeadLetter("manual");
            }

            await batch.Items[0].Context.Services.GetRequiredService<ISender>().SendAsync(new Payload());
            return BatchResult.Success;
        };
        var output = new Disposition[2];
        var failures = new FailurePipeline(provider, "test", "source", "consumer");
        await Pipeline(provider, failures: failures).ProcessBatchAsync(Input(2), output);
        await Assert.That(provider.GetRequiredService<Transport>().Sends).IsEqualTo(0);
        await Assert.That(output.All(item => item.Kind == DispositionKind.DeadLetter)).IsTrue();
        await Assert.That(output[0].DeadLetter.Reason).IsEqualTo(mixed ? "Processing failed" : "manual");
    }

    [Test]
    public async Task Batch_context_ownership_and_single_message_entry_are_validated_before_dispatch()
    {
        await using var provider = Provider();
        var first = Consumer(provider);
        var second = Consumer(provider);
        var message = new ConsumeMessage { MessageId = "id", MessageType = new("batch.payload", 1), Body = new(new byte[] { 1 }) };
        using var owned = first.RentContext(message);
        using var foreign = second.RentContext(message);
        await Assert.That(() =>
        {
            _ = first.ProcessAsync(owned);
        }).Throws<InvalidOperationException>();
        await Assert.That(async () => await first.ProcessBatchAsync(new[] { owned, foreign })).Throws<InvalidOperationException>();
        // Rejection must not consume the foreign rental.
        await second.ProcessBatchAsync(new[] { foreign });
        await Assert.That(provider.GetRequiredService<Control>().Scopes.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Executable_receive_and_generated_batch_share_existing_size_wait_and_scope_declaration(bool native)
    {
        await using var provider = Provider(size: 3, nativeSize: native ? 10 : 1);
        var incoming = Input(3);
        var offset = 0;
        BatchReceiveDelegate<Incoming> read = (destination, wait, _) =>
        {
            if (wait > Definition(provider).BatchWait)
            {
                throw new Exception("Wait exceeds declaration");
            }

            incoming.AsMemory(offset, destination.Length).CopyTo(destination);
            offset += destination.Length;
            return new(destination.Length);
        };
        var executor = new BatchReceiveExecutor<Incoming>(provider, "test", Definition(provider), "audit", native ? read : null, native ? null : read);
        var storage = new Incoming[executor.MaximumSize];
        var count = await executor.ReceiveAsync(storage);
        var output = Sentinels(4);
        await Pipeline(provider).ProcessBatchAsync(storage.AsMemory(0, count), output);
        await Assert.That(count).IsEqualTo(3);
        await Assert.That(provider.GetRequiredService<Control>().Scopes.Count).IsEqualTo(1);
        await Assert.That(output.Take(3).All(item => item.Kind == DispositionKind.Complete)).IsTrue();
        await Assert.That(output[3].Kind).IsEqualTo(DispositionKind.SettledByHandler);
    }

    [Test]
    public async Task Handled_batch_failures_mark_error_without_exception_events()
    {
        await using var provider = Provider();
        using var source = new ActivitySource("Relayer");
        Activity? observed = null;
        using var listener = new ActivityListener
        {
            ShouldListenTo = candidate => ReferenceEquals(candidate, source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => observed = activity
        };
        ActivitySource.AddActivityListener(listener);
        provider.GetRequiredService<Control>().Invoke = (_, _) => ValueTask.FromException<BatchResult>(new ApplicationException("handler"));
        await Pipeline(provider, static (_, _, _) => default, source: source).ProcessBatchAsync(Input(3), new Disposition[3]);
        await Assert.That(observed!.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(observed.GetTagItem("error.type") as string).IsEqualTo("_OTHER");
        await Assert.That(observed.Events.Count()).IsEqualTo(0);
    }

    internal sealed class ScopedBaseline
    {
        internal static readonly ScopedBaseline Shared = new();
    }

    internal static ServiceProvider Provider(int size = 4, int nativeSize = 10, TimeSpan? sendTimeout = null, TimeSpan? batchWait = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton<Control>();
        services.AddSingleton(new Transport(nativeSize));
        services.AddSingleton<ITransport>(provider => provider.GetRequiredService<Transport>());
        services.AddSingleton<IMessageSerializer, Serializer>();
        services.AddScoped<Lifetime>();
        // Same DI bookkeeping as the attached sender, without allocating a service instance.
        services.AddScoped(static _ => ScopedBaseline.Shared);
        services.AddSingleton<AllocationHandler>();
        services.AddRelayer(builder =>
        {
            builder.Infrastructure().MessageTypes.Add<Payload>("batch.payload");
            new ConsumerBuilder<object>(builder.Services, builder.Infrastructure().Handlers, "manual").Handler<AllocationHandler>();
            builder.AddTransport<Options, Options>("test", transport =>
            {
                transport.Send<Payload>("destination", route =>
                {
                    if (sendTimeout is { } timeout)
                    {
                        route.SendOptions = new()
                        {
                            Timeout = timeout
                        };
                    }
                });
                transport.Consume("source", consumer => consumer.Handler<Handler>().Batch(size, batchWait ?? TimeSpan.FromSeconds(10)));
            });
        });
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    internal static IConsumerDefinition Definition(ServiceProvider provider)
    {
        return provider.GetRequiredService<RelayerConfiguration>().Transports[0].Consumers[0];
    }

    internal static ConsumePipeline Consumer(ServiceProvider provider, ConsumeFailureDelegate? failure = null, FailurePipeline? failures = null, ActivitySource? source = null)
    {
        var scopes = provider.GetRequiredService<IServiceScopeFactory>();
        var messages = provider.GetRequiredService<MessageTypeRegistry>();
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var builder = failures is null ? new ConsumePipelineBuilder(scopes, messages, serializer, failure ?? (static (_, error, _) => ValueTask.FromException(error)))
            : new ConsumePipelineBuilder(scopes, messages, serializer, failures);
        return builder.BuildBatch(provider.GetRequiredService<HandlerRegistry>().GetBatchHandler<Payload, Handler>(), Definition(provider), source);
    }

    private static ReceivePipeline<Incoming, Binding> Pipeline(ServiceProvider provider, ConsumeFailureDelegate? failure = null, FailurePipeline? failures = null, ActivitySource? source = null)
    {
        return new(Consumer(provider, failure, failures, source), new HeaderNames(), 8);
    }

    internal static Incoming[] Input(int count)
    {
        return Enumerable.Range(0, count).Select(i => new Incoming(i.ToString())).ToArray();
    }

    private static Disposition[] Sentinels(int count)
    {
        return Enumerable.Repeat(Disposition.SettledByHandler, count).ToArray();
    }

    public sealed class Options;

    [Message("batch.payload")]
    public sealed class Payload;

    public sealed class Control
    {
        public Func<Batch<Payload>, CancellationToken, ValueTask<BatchResult>>? Invoke
        {
            get; set;
        }

        public List<IServiceProvider> Scopes
        {
            get;
        } = [];
        // Concurrent batches dispose their scopes on different threads.
        private int _disposed;

        public int Disposed => Volatile.Read(ref _disposed);

        public void ScopeDisposed()
        {
            Interlocked.Increment(ref _disposed);
        }

        public Task? Disposal
        {
            get; set;
        }

        public TaskCompletionSource? DisposalStarted
        {
            get; set;
        }
    }

    private sealed class CancelOnClassify(CancellationTokenSource cancellation) : IFailureClassifier
    {
        public FailureAction Classify(Exception exception, MessageContext context)
        {
            cancellation.Cancel();
            return FailureAction.Retry;
        }
    }

    public sealed class Lifetime(Control control) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            control.DisposalStarted?.TrySetResult();

            if (control.Disposal is { } disposal)
            {
                await disposal;
            }

            control.ScopeDisposed();
        }
    }

    public sealed class Handler(Control control, Lifetime lifetime) : IBatchHandler<Payload>
    {
        public ValueTask<BatchResult> HandleAsync(Batch<Payload> batch, CancellationToken cancellationToken)
        {
            _ = lifetime;
            var scope = batch.Items[0].Context.Services;

            if (batch.Items.Any(item => !ReferenceEquals(scope, item.Context.Services)))
            {
                throw new Exception("Scopes differ");
            }

            control.Scopes.Add(scope);
            return control.Invoke?.Invoke(batch, cancellationToken) ?? new(BatchResult.Success);
        }
    }

    public sealed class AllocationHandler : IBatchHandler<Payload>
    {
        public bool BufferedSends
        {
            get; set;
        }

        public async ValueTask<BatchResult> HandleAsync(Batch<Payload> batch, CancellationToken cancellationToken)
        {
            if (BufferedSends)
            {
                var sender = batch.Items[0].Context.Services.GetRequiredService<ISender>();

                foreach (var item in batch)
                {
                    await sender.SendWithoutOutboxAsync(item.Message, cancellationToken);
                }
            }

            return BatchResult.Success;
        }
    }

    internal sealed class Serializer : IMessageSerializer
    {
        private readonly Payload _payload = new();

        public string ContentType => "test/cached";

        public TMessage Deserialize<TMessage>(ReadOnlySequence<byte> source)
        {
            return source.FirstSpan[0] == 0 ? throw new FormatException() : (TMessage)(object)_payload;
        }

        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            destination.GetSpan(1)[0] = 1;
            destination.Advance(1);
        }
    }

    internal sealed record Incoming(string Id)
    {
        internal bool IsTombstone
        {
            get; init;
        }

        public WireString Attempts
        {
            get; init;
        }

        public WireString TraceParent
        {
            get; init;
        } = new("00-11111111111111111111111111111111-2222222222222222-01");

        public string Type
        {
            get; init;
        } = "batch.payload;v=1";

        public Action<string>? OnRead
        {
            get; init;
        }

        public byte Value
        {
            get; init;
        } = 1;
    }

    internal readonly struct Binding : IMessageBinding<Incoming>
    {
        public static ReadOnlySequence<byte> GetBody(Incoming message)
        {
            message.OnRead?.Invoke(message.Id);
            return new(new[] { message.Value });
        }

        public static int? GetDeliveryCount(Incoming message)
        {
            return 1;
        }

        public static bool IsTombstone(Incoming message)
        {
            return message.IsTombstone;
        }

        public static bool TryGetHeader(Incoming message, string name, out WireString value)
        {
            value = name switch
            {
                "ce_id" => new(message.Id),
                "ce_type" => new(message.Type),
                "traceparent" => message.TraceParent,
                FailureHeaders.Attempts => message.Attempts,
                _ => default
            };
            return !value.IsEmpty;
        }
    }

    internal sealed class Transport(int nativeSize) : ITransport
    {
        public string Name => "test";

        public int Reads
        {
            get; private set;
        }

        public int Sends
        {
            get; private set;
        }

        public bool NativeDeadLetter
        {
            get; set;
        } = true;

        public TimeSpan? RedeliveryDelay
        {
            get; set;
        }

        public Func<OutgoingMessage, CancellationToken, ValueTask>? Send
        {
            get; set;
        }

        public TransportCapabilities GetCapabilities(string endpoint)
        {
            Reads++;
            return new()
            {
                DeadLetter = NativeDeadLetter,
                MaxBatchSize = nativeSize,
                MaxRedeliveryDelay = RedeliveryDelay
            };
        }

        public ValueTask SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
        {
            Sends++;
            return Send?.Invoke(message, cancellationToken) ?? default;
        }

        public ValueTask SendBatchAsync(ReadOnlyMemory<OutgoingMessage> messages, CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }

        public ValueTask<TopologyReport> ApplyTopologyAsync(TopologyMode mode, CancellationToken cancellationToken)
        {
            return new(new TopologyReport([]));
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
}
