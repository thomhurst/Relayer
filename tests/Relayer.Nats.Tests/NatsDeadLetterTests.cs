using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Primitives;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Relayer.AspNetCore;
using Relayer.Transports;
using TUnit.Assertions.Enums;

namespace Relayer.Nats.Tests;

public sealed class NatsDeadLetterTests
{
    private const string OriginalSubject = "relayer.failure.subject";

    [Test]
    public async Task List_returns_each_dead_letter_subject_once_and_names_the_streams_of_its_consumers()
    {
        await using var provider = new ServiceCollection().AddLogging().AddRelayer(relayer => relayer.Nats("events", transport =>
        {
            transport.Options.Configure(options =>
            {
                options.Consumers.Add(new("orders", "first"));
                options.Consumers.Add(new("orders", "second"));
                options.Consumers.Add(new("billing", "third"));
                options.Consumers.Add(new("billing", "fourth"));
            });

            foreach (var (stream, name, dead) in new[]
            {
                ("orders", "first", "dead.shared"), ("orders", "second", "dead.shared"),
                ("billing", "third", "dead.shared"), ("billing", "fourth", "dead.billing")
            })
            {
                transport.Consume(name, consumer =>
                {
                    consumer.Options.Stream = stream;
                    consumer.Failures(new()
                    {
                        DeadLetterEndpoint = dead
                    });
                    consumer.Handler<Handler>();
                });
            }
        })).BuildServiceProvider();
        var manager = provider.GetRequiredKeyedService<IDeadLetterManager>("events");

        await Assert.That(manager.List()).IsEquivalentTo(new DeadLetterSource[]
        {
            new("dead.shared", "orders, billing"), new("dead.billing", "billing")
        });
        await Assert.That(async () => await manager.PeekAsync("dead.other")).Throws<ArgumentException>().WithMessageContaining("List()");
        await Assert.That(async () => await manager.PeekAsync("dead.shared", 0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await manager.PurgeAsync("dead.shared", 101)).Throws<ArgumentOutOfRangeException>();

        foreach (var cursor in new[] { "dead.billing:1", "dead.shared", "dead.shared:", "dead.shared:0", "dead.shared:x" })
        {
            await Assert.That(async () => await manager.PeekAsync("dead.shared", cursor: cursor)).Throws<ArgumentException>()
                .WithMessageContaining("cursor");
            await Assert.That(async () => await manager.RedriveFromAsync("dead.shared", cursor)).Throws<ArgumentException>()
                .WithMessageContaining("PeekAsync returned for this subject");
        }

        await Assert.That(async () => await manager.RedriveFromAsync("dead.shared", null!)).Throws<ArgumentNullException>();
        await Assert.That(async () => await manager.PeekAsync("dead.shared")).Throws<InvalidOperationException>()
            .WithMessageContaining("Start the NATS transport");
    }

    [Test]
    public async Task Peek_pages_through_one_subject_of_a_shared_stream_and_changes_nothing()
    {
        await using var fixture = await Fixture.StartAsync();
        var first = await fixture.DeadAsync("first");
        await fixture.DeadAsync("other", subject: fixture.OtherDead);
        // A stored message travels as base64 JSON, which is larger than the server's message limit here.
        var large = new string('x', 900_000);
        var second = await fixture.DeadAsync(large);
        var third = await fixture.DeadAsync("third");

        var page = await fixture.Manager.PeekAsync(fixture.Dead, 2, cancellationToken: fixture.Token);

        await Assert.That(Ids(page)).IsEquivalentTo(new[] { $"{first}", $"{second}" }, CollectionOrdering.Matching);
        await Assert.That(Encoding.UTF8.GetString(page.Messages[1].Body.Span)).IsEqualTo(large);
        await Assert.That(page.Messages[0].Features.GetRequired<StoredMessage>().Subject).IsEqualTo(fixture.Dead);
        await Assert.That(page.Messages[0].Features.GetRequired<NatsHeaders>()["list"]).IsEqualTo(new StringValues(["a", "b"]));
        await Assert.That(page.NextCursor).IsNotNull();

        var rest = await fixture.Manager.PeekAsync(fixture.Dead, 2, page.NextCursor, fixture.Token);

        await Assert.That(Ids(rest)).IsEquivalentTo(new[] { $"{third}" });
        await Assert.That(rest.NextCursor).IsNull();
        await fixture.AssertDeadAsync(first, second, third);
        await Assert.That(Ids(await fixture.Manager.PeekAsync(fixture.OtherDead, cancellationToken: fixture.Token)).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Redrive_publishes_matching_messages_to_their_subject_and_keeps_their_content()
    {
        await using var fixture = await Fixture.StartAsync(configure: options => options.PublishOptions = new()
        {
            // Valid only for the application's own sends.
            MsgId = "configured",
            ExpectedLastSequence = 0
        });
        var first = await fixture.DeadAsync("first");
        var selected = await fixture.DeadAsync("selected", new()
        {
            ["Nats-Expected-Stream"] = fixture.DeadStream,
            ["nats-msg-id"] = "dead"
        });
        var third = await fixture.DeadAsync("third");
        var examined = new List<string>();
        var creationContext = "";

        var count = await fixture.Manager.RedriveAsync(fixture.Dead, message =>
        {
            examined.Add(message.MessageId!);

            if (message.MessageId != $"{selected}")
            {
                return false;
            }

            creationContext = message.Features.GetRequired<NatsHeaders>()["traceparent"].ToString();
            return true;
        }, cancellationToken: fixture.Token);

        await Assert.That(count).IsEqualTo(1);
        await Assert.That(examined).IsEquivalentTo(new[] { $"{first}", $"{selected}", $"{third}" }, CollectionOrdering.Matching);
        var message = await fixture.LastAsync(fixture.Created);
        await Assert.That(message.Data).IsEqualTo("selected");
        await Assert.That(message.Headers!["list"]).IsEqualTo(new StringValues(["a", "b"]));
        // The native client traces this publish and would otherwise replace the stored creation context.
        await Assert.That(creationContext).IsNotEmpty();
        await Assert.That(message.Headers["traceparent"].ToString()).IsEqualTo(creationContext);
        // Redrive adds its own check in place of the recorded and configured ones.
        await Assert.That(message.Headers.Keys.Where(key => key.StartsWith("Nats-Expected", StringComparison.OrdinalIgnoreCase) ||
            key.Equals("Nats-Msg-Id", StringComparison.OrdinalIgnoreCase))).IsEquivalentTo(new[] { "Nats-Expected-Stream" });
        await Assert.That(message.Headers["Nats-Expected-Stream"].ToString()).IsEqualTo(fixture.Stream);
        await fixture.AssertDeadAsync(first, third);
    }

    [Test]
    public async Task Redrive_from_a_peek_cursor_reaches_a_message_beyond_the_first_100()
    {
        await using var fixture = await Fixture.StartAsync();
        var sequences = new List<ulong>();

        for (var i = 0; i < 103; i++)
        {
            sequences.Add(await fixture.DeadAsync($"message {i}"));
        }

        var page = await fixture.Manager.PeekAsync(fixture.Dead, 100, cancellationToken: fixture.Token);
        var examined = new List<string>();

        var count = await fixture.Manager.RedriveFromAsync(fixture.Dead, page.NextCursor!, message =>
        {
            examined.Add(message.MessageId!);
            return message.MessageId == $"{sequences[101]}";
        }, 100, fixture.Token);

        await Assert.That(count).IsEqualTo(1);
        await Assert.That(examined).IsEquivalentTo(sequences.Skip(100).Select(sequence => $"{sequence}"), CollectionOrdering.Matching);
        await Assert.That((await fixture.LastAsync(fixture.Created)).Data).IsEqualTo("message 101");
        await fixture.AssertDeadAsync([.. sequences.Take(100)]);
        await Assert.That(Ids(await fixture.Manager.PeekAsync(fixture.Dead, 100, page.NextCursor, fixture.Token)))
            .IsEquivalentTo(new[] { $"{sequences[100]}", $"{sequences[102]}" }, CollectionOrdering.Matching);

        // The limit counts from the cursor, and nothing is left after the last page.
        await Assert.That(await fixture.Manager.RedriveFromAsync(fixture.Dead, page.NextCursor!, maxMessages: 1, cancellationToken: fixture.Token)).IsEqualTo(1);
        await Assert.That((await fixture.LastAsync(fixture.Created)).Data).IsEqualTo("message 100");
        await Assert.That(await fixture.Manager.RedriveFromAsync(fixture.Dead, $"{fixture.Dead}:{sequences[102] + 1}", cancellationToken: fixture.Token)).IsEqualTo(0);
        await Assert.That(await fixture.CountAsync(fixture.Dead)).IsEqualTo(101L);
    }

    [Test]
    public async Task Failed_redrive_leaves_the_message_in_place()
    {
        await using var fixture = await Fixture.StartAsync();
        var invalid = await fixture.DeadAsync("invalid", new()
        {
            [OriginalSubject] = fixture.Root + ".>"
        });

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead,
            _ => throw new FormatException("filter"), cancellationToken: fixture.Token)).Throws<FormatException>();
        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead,
            message => message.MessageId == $"{invalid}", cancellationToken: fixture.Token)).Throws<InvalidOperationException>()
            .WithMessageContaining("not a valid subject");

        var valid = await fixture.DeadAsync("valid");
        using var cancellation = new CancellationTokenSource();
        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, message =>
        {
            if (message.MessageId != $"{valid}")
            {
                return false;
            }

            cancellation.Cancel();
            return true;
        }, cancellationToken: cancellation.Token)).Throws<OperationCanceledException>();

        await fixture.AssertDeadAsync(invalid, valid);
        await Assert.That(await fixture.CountAsync(fixture.Created)).IsEqualTo(0L);
    }

    [Test]
    [Arguments(".*")]
    [Arguments(null)]
    public async Task Forged_original_subject_is_never_published(string? filter)
    {
        await using var fixture = await Fixture.StartAsync(filter);
        var outside = fixture.Root + "_outside";
        var inbox = fixture.Root + "_forged_reply";
        // The connection may publish here and a stream captures the subject, but no consumer of the source receives it.
        await fixture.JetStream.CreateStreamAsync(new(fixture.Stream + "_outside", [outside]), fixture.Token);
        await using var replies = await fixture.JetStream.Connection.SubscribeCoreAsync<string>(inbox, cancellationToken: fixture.Token);
        var sequences = new List<ulong>();

        foreach (var forged in new[] { outside, inbox, "$JS.API.STREAM.DELETE." + fixture.Stream })
        {
            var sequence = await fixture.DeadAsync("forged", new()
            {
                [OriginalSubject] = forged
            });
            sequences.Add(sequence);

            await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead,
                message => message.MessageId == $"{sequence}", cancellationToken: fixture.Token)).Throws<InvalidOperationException>()
                .WithMessageContaining($"to '{forged}': no consumer");
        }

        await fixture.AssertDeadAsync([.. sequences]);
        var stream = await fixture.JetStream.GetStreamAsync(fixture.Stream + "_outside", cancellationToken: fixture.Token);
        await Assert.That(stream.Info.State.Messages).IsEqualTo(0L);
        await Assert.That(replies.Msgs.TryRead(out _)).IsFalse();
        await Assert.That(await fixture.CountAsync(fixture.Created)).IsEqualTo(0L);
    }

    [Test]
    [Arguments("orders.*", null, false, "orders.a", true)]
    [Arguments("orders.*", null, false, "billing.a", false)]
    [Arguments("orders.*", "orders.b", false, "orders.a", false)]
    [Arguments("orders.*", "orders.a,orders.b", false, "orders.b", true)]
    [Arguments("orders.*", ">", false, "billing.a", false)]
    // A wildcard does not include server subjects.
    [Arguments(">", null, false, "$JS.API.INFO", false)]
    [Arguments("*.API.>", ">", false, "$JS.API.INFO", false)]
    [Arguments("$KV.orders.>", null, false, "$KV.orders.a", true)]
    // A mirror has no subjects of its own.
    [Arguments(null, "orders.*", true, "orders.a", true)]
    [Arguments(null, "billing.a,orders.*", true, "orders.a", true)]
    [Arguments(null, "orders.*", true, "billing.a", false)]
    [Arguments(null, ">", true, "orders.a", false)]
    [Arguments(null, null, true, "orders.a", false)]
    [Arguments(null, "orders.*", false, "orders.a", false)]
    public async Task Redrive_destination_is_limited_to_subjects_the_consumer_receives(string? subjects, string? filters, bool mirror,
        string subject, bool allowed)
    {
        var stream = new StreamConfig
        {
            Name = "orders",
            Subjects = subjects?.Split(','),
            Mirror = mirror ? new()
            {
                Name = "origin"
            } : null
        };
        var consumer = new ConsumerConfig("worker");

        if (filters?.Split(',') is { Length: > 1 } several)
        {
            consumer.FilterSubjects = several;
        }
        else
        {
            consumer.FilterSubject = filters;
        }

        await Assert.That(NatsConsumerWorker.CanReceive(consumer, stream, subject)).IsEqualTo(allowed);
    }

    [Test]
    // The consumer filters the stored subject, not the published one.
    [Arguments("orders.>", "orders.>", "orders.processed.>", "orders.processed.*", "orders.processed.a", false)]
    [Arguments("orders.*", "orders.*", "processed", "orders.*", "orders.a", false)]
    [Arguments("orders.*", "orders.*", "processed", "processed", "orders.a", true)]
    [Arguments("orders.*", "orders.*", "processed", "processed", "processed", false)]
    [Arguments("orders.*", "orders.*", "orders.all", "orders.all", "orders.all", true)]
    [Arguments("orders.*", null, "orders.all", "orders.all", "orders.all", true)]
    [Arguments("orders.*", "orders.b", "orders.all", "orders.a", "orders.a", true)]
    public async Task Redrive_destination_must_reach_the_consumer_after_the_stream_transform(string subjects, string? from, string to,
        string filter, string subject, bool allowed)
    {
        var stream = new StreamConfig("orders", [subjects])
        {
            SubjectTransform = new()
            {
                Src = from,
                Dest = to
            }
        };

        await Assert.That(NatsConsumerWorker.CanReceive(new("worker")
        {
            FilterSubject = filter
        }, stream, subject)).IsEqualTo(allowed);
    }

    [Test]
    [Arguments(null, null, null, true)]
    [Arguments("orders.a", null, null, true)]
    [Arguments("orders.b", null, null, false)]
    [Arguments(null, "orders.*", "orders.all", false)]
    [Arguments(null, "orders.>", "orders.copy.>", false)]
    [Arguments(null, "orders.*", "orders.a", true)]
    // A source with transforms copies only the subjects that they match.
    [Arguments(null, "orders.b", "orders.b", false)]
    public async Task Redrive_destination_must_keep_its_subject_through_a_mirror_or_source(string? filter, string? from, string? to, bool allowed)
    {
        var origin = new StreamSource
        {
            Name = "origin",
            FilterSubject = filter,
            SubjectTransforms = to is null ? null : [new()
            {
                Src = from,
                Dest = to
            }]
        };
        var consumer = new ConsumerConfig("worker")
        {
            FilterSubject = "orders.>"
        };

        await Assert.That(NatsConsumerWorker.CanReceive(consumer, new()
        {
            Name = "copy",
            Mirror = origin
        }, "orders.a")).IsEqualTo(allowed);
        await Assert.That(NatsConsumerWorker.CanReceive(consumer, new()
        {
            Name = "copy",
            Sources = [origin]
        }, "orders.a")).IsEqualTo(allowed);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Redrive_keeps_a_message_that_a_stream_transform_would_hide_from_its_consumer(bool mirrored)
    {
        StreamConfig? origin = null;
        await using var fixture = await Fixture.StartAsync(".processed.*", streamConfiguration: config =>
        {
            var root = config.Subjects!.Single()[..^2];
            var transformed = new StreamConfig(mirrored ? config.Name + "_origin" : config.Name!, [root + ".>"])
            {
                SubjectTransform = new()
                {
                    Src = root + ".>",
                    Dest = root + ".processed.>"
                }
            };

            if (mirrored)
            {
                origin = transformed;
                config.Subjects = null;
                config.Mirror = new()
                {
                    Name = transformed.Name!
                };
                return;
            }

            config.Subjects = transformed.Subjects;
            config.SubjectTransform = transformed.SubjectTransform;
        });

        if (origin is not null)
        {
            await fixture.JetStream.CreateStreamAsync(origin, fixture.Token);
        }

        // The consumer received this subject after the transform. Publishing to it applies the transform again.
        var sequence = await fixture.DeadAsync("kept", new()
        {
            [OriginalSubject] = fixture.Root + ".processed.created"
        });

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token))
            .Throws<InvalidOperationException>().WithMessageContaining(mirrored ? "can rewrite that subject" : "no consumer");

        await fixture.AssertDeadAsync(sequence);
        var stream = await fixture.JetStream.GetStreamAsync(origin?.Name ?? fixture.Stream, cancellationToken: fixture.Token);
        await Assert.That(stream.Info.State.Messages).IsEqualTo(0L);
    }

    [Test]
    public async Task Redrive_returns_a_message_of_a_mirror_through_its_origin()
    {
        await using var fixture = await Fixture.StartAsync(streamConfiguration: config =>
        {
            config.Subjects = null;
            config.Mirror = new()
            {
                Name = config.Name + "_origin"
            };
        });
        await fixture.JetStream.CreateStreamAsync(new(fixture.Stream + "_origin", [fixture.Root + ".*"]), fixture.Token);
        await fixture.DeadAsync("mirrored");

        await Assert.That(await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token)).IsEqualTo(1);

        var stream = await fixture.JetStream.GetStreamAsync(fixture.Stream + "_origin", cancellationToken: fixture.Token);
        await Assert.That(stream.Info.State.Messages).IsEqualTo(1L);
        await fixture.AssertDeadAsync();
    }

    [Test]
    public async Task Redrive_returns_a_message_through_a_chain_of_mirrors_and_sources()
    {
        await using var fixture = await Fixture.StartAsync(streamConfiguration: config =>
        {
            config.Subjects = null;
            // The first source does not exist.
            config.Sources = [new()
            {
                Name = config.Name + "_missing"
            }, new()
            {
                Name = config.Name + "_middle"
            }];
        });
        await fixture.JetStream.CreateStreamAsync(new(fixture.Stream + "_origin", [fixture.Root + ".*"]), fixture.Token);
        await fixture.JetStream.CreateStreamAsync(new()
        {
            Name = fixture.Stream + "_middle",
            Mirror = new()
            {
                Name = fixture.Stream + "_origin"
            }
        }, fixture.Token);
        await fixture.DeadAsync("chained");

        await Assert.That(await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token)).IsEqualTo(1);

        var stream = await fixture.JetStream.GetStreamAsync(fixture.Stream + "_origin", cancellationToken: fixture.Token);
        await Assert.That(stream.Info.State.Messages).IsEqualTo(1L);
        await fixture.AssertDeadAsync();
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    // The unrelated stream has the name of an origin in another domain.
    [Arguments(false, true)]
    public async Task Redrive_keeps_a_message_whose_subject_belongs_to_an_unrelated_stream(bool sourced, bool external)
    {
        await using var fixture = await Fixture.StartAsync(streamConfiguration: config =>
        {
            var origin = new StreamSource
            {
                Name = config.Name + (external ? "_unrelated" : "_origin"),
                External = external ? new()
                {
                    Api = "$JS.hub.API"
                } : null
            };
            config.Subjects = null;
            config.Mirror = sourced ? null : origin;
            config.Sources = sourced ? [origin] : null;
        });
        var moved = fixture.Root + ".moved";
        await fixture.JetStream.CreateStreamAsync(new(fixture.Stream + "_origin", [fixture.Created]), fixture.Token);
        await fixture.JetStream.CreateStreamAsync(new(fixture.Stream + "_unrelated", [moved]), fixture.Token);
        var sequence = await fixture.DeadAsync("kept", new()
        {
            [OriginalSubject] = moved
        });

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token))
            .Throws<InvalidOperationException>().WithMessageContaining($"'{fixture.Stream}_unrelated' captures that subject, but no consumer");

        await fixture.AssertDeadAsync(sequence);
        var stream = await fixture.JetStream.GetStreamAsync(fixture.Stream + "_unrelated", cancellationToken: fixture.Token);
        await Assert.That(stream.Info.State.Messages).IsEqualTo(0L);
    }

    [Test]
    [Arguments(0, "no JetStream stream captures that subject")]
    [Arguments(1, null)]
    [Arguments(2, "several streams of other accounts or domains")]
    public async Task Redrive_to_another_domain_names_the_only_possible_origin(int origins, string? error)
    {
        await using var fixture = await Fixture.StartAsync(streamConfiguration: config =>
        {
            config.Subjects = null;
            config.Sources = origins == 0 ? [new()
            {
                Name = config.Name + "_missing"
            }] : [.. Enumerable.Range(1, origins).Select(index => new StreamSource
            {
                Name = $"hub{index}",
                External = new()
                {
                    Api = $"$JS.hub{index}.API"
                }
            })];
        });
        // Stands in for the stream of the other domain, which this account reaches only through its subject.
        await using var hub = await fixture.JetStream.Connection.SubscribeCoreAsync<string>(fixture.Created, cancellationToken: fixture.Token);
        await fixture.JetStream.Connection.PingAsync(fixture.Token);
        var sequence = await fixture.DeadAsync("external");
        var redrive = fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token).AsTask();

        if (error is not null)
        {
            await Assert.That(async () => await redrive).Throws<InvalidOperationException>().WithMessageContaining(error);
            await Assert.That(hub.Msgs.TryRead(out _)).IsFalse();
            await fixture.AssertDeadAsync(sequence);
            return;
        }

        var message = await hub.Msgs.ReadAsync(fixture.Token);
        await message.ReplyAsync("{\"stream\":\"hub1\",\"seq\":1}", cancellationToken: fixture.Token);

        await Assert.That(await redrive).IsEqualTo(1);
        await Assert.That(message.Headers!["Nats-Expected-Stream"].ToString()).IsEqualTo("hub1");
        await fixture.AssertDeadAsync();
    }

    [Test]
    public async Task Redrive_keeps_a_message_whose_subject_moves_to_another_stream_during_the_call()
    {
        await using var fixture = await Fixture.StartAsync();
        await fixture.DeadAsync("first");
        var second = await fixture.DeadAsync("second");

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, message =>
        {
            if (message.MessageId == $"{second}")
            {
                // The call has already read the stream configuration for the first message.
                MoveAsync().GetAwaiter().GetResult();
            }

            return true;
        }, cancellationToken: fixture.Token)).Throws<NatsJSApiException>();

        await fixture.AssertDeadAsync(second);
        var stream = await fixture.JetStream.GetStreamAsync(fixture.Stream + "_new", cancellationToken: fixture.Token);
        await Assert.That(stream.Info.State.Messages).IsEqualTo(0L);

        async Task MoveAsync()
        {
            await fixture.JetStream.DeleteStreamAsync(fixture.Stream, fixture.Token);
            await fixture.JetStream.CreateStreamAsync(new(fixture.Stream + "_new", [fixture.Root + ".*"]), fixture.Token);
        }
    }

    [Test]
    public async Task Redrive_keeps_a_message_that_no_stream_acknowledges()
    {
        await using var fixture = await Fixture.StartAsync();
        await fixture.DeadAsync("first");
        var second = await fixture.DeadAsync("second");

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, message =>
        {
            if (message.MessageId == $"{second}")
            {
                // The call has already read the stream configuration for the first message.
                fixture.JetStream.DeleteStreamAsync(fixture.Stream, fixture.Token).AsTask().GetAwaiter().GetResult();
            }

            return true;
        }, cancellationToken: fixture.Token)).Throws<InvalidOperationException>()
            .WithMessageContaining("No JetStream stream acknowledged");

        await fixture.AssertDeadAsync(second);
    }

    [Test]
    public async Task Redrive_reports_a_published_message_whose_deletion_fails()
    {
        await using var fixture = await Fixture.StartAsync();
        var sequence = await fixture.DeadAsync("published");

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, _ =>
        {
            // Another operator removes the message after this call has read it.
            fixture.JetStream.DeleteMessageAsync(fixture.DeadStream, new()
            {
                Seq = sequence
            }, fixture.Token).AsTask().GetAwaiter().GetResult();
            return true;
        }, cancellationToken: fixture.Token)).Throws<InvalidOperationException>()
            .WithMessageContaining($"Message {sequence} was redriven to '{fixture.Created}'");

        await Assert.That(await fixture.CountAsync(fixture.Created)).IsEqualTo(1L);
    }

    [Test]
    [Arguments(".created", true)]
    [Arguments(".*", false)]
    [Arguments(null, false)]
    public async Task Message_without_a_recorded_subject_uses_only_a_literal_consumer_filter(string? filter, bool redrives)
    {
        await using var fixture = await Fixture.StartAsync(filter);
        var sequence = await fixture.DeadAsync("older", new()
        {
            [OriginalSubject] = StringValues.Empty
        });

        if (redrives)
        {
            await Assert.That(await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token)).IsEqualTo(1);
            await Assert.That((await fixture.LastAsync(fixture.Created)).Data).IsEqualTo("older");
            await fixture.AssertDeadAsync();
            return;
        }

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token))
            .Throws<InvalidOperationException>().WithMessageContaining("one literal subject");
        await fixture.AssertDeadAsync(sequence);
    }

    [Test]
    public async Task Purge_removes_at_most_the_requested_number_and_only_from_its_subject()
    {
        await using var fixture = await Fixture.StartAsync();
        await fixture.DeadAsync("other", subject: fixture.OtherDead);
        await fixture.DeadAsync("first");
        await fixture.DeadAsync("other", subject: fixture.OtherDead);
        await fixture.DeadAsync("second");
        var third = await fixture.DeadAsync("third");

        await Assert.That(await fixture.Manager.PurgeAsync(fixture.Dead, 2, fixture.Token)).IsEqualTo(2);
        await fixture.AssertDeadAsync(third);
        await Assert.That(await fixture.Manager.PurgeAsync(fixture.Dead, 2, fixture.Token)).IsEqualTo(1);
        await Assert.That(await fixture.Manager.PurgeAsync(fixture.Dead, 2, fixture.Token)).IsEqualTo(0);
        await Assert.That(await fixture.CountAsync(fixture.OtherDead)).IsEqualTo(2L);
    }

    [Test]
    public async Task Stream_that_denies_deletes_and_purges_is_named_before_anything_changes()
    {
        await using var fixture = await Fixture.StartAsync(deadConfiguration: config =>
        {
            config.DenyDelete = true;
            config.DenyPurge = true;
        });
        var sequence = await fixture.DeadAsync("kept");

        await Assert.That(async () => await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token))
            .Throws<InvalidOperationException>().WithMessageContaining("StreamConfig.DenyDelete");
        await Assert.That(async () => await fixture.Manager.PurgeAsync(fixture.Dead, cancellationToken: fixture.Token))
            .Throws<InvalidOperationException>().WithMessageContaining("StreamConfig.DenyPurge");

        await fixture.AssertDeadAsync(sequence);
        await Assert.That(await fixture.CountAsync(fixture.Created)).IsEqualTo(0L);
    }

    [Test]
    public async Task Rewritten_dead_letter_subject_is_read_under_its_stored_subject()
    {
        await using var fixture = await Fixture.StartAsync(deadConfiguration: config => config.SubjectTransform = new()
        {
            Src = config.Subjects!.First(),
            Dest = "stored." + config.Name
        });
        var first = await fixture.DeadAsync("first");
        await fixture.DeadAsync("second");

        var page = await fixture.Manager.PeekAsync(fixture.Dead, 1, cancellationToken: fixture.Token);
        await Assert.That(Ids(page)).IsEquivalentTo(new[] { $"{first}" });
        await Assert.That(page.Messages[0].Features.GetRequired<StoredMessage>().Subject).IsEqualTo("stored." + fixture.DeadStream);
        await Assert.That(await fixture.Manager.RedriveAsync(fixture.Dead, maxMessages: 1, cancellationToken: fixture.Token)).IsEqualTo(1);
        await Assert.That((await fixture.LastAsync(fixture.Created)).Data).IsEqualTo("first");
        await Assert.That(await fixture.Manager.PurgeAsync(fixture.Dead, cancellationToken: fixture.Token)).IsEqualTo(1);
        await fixture.AssertDeadAsync();
    }

    [Test]
    public async Task Transform_that_merges_dead_letter_subjects_is_rejected_before_anything_changes()
    {
        await using var fixture = await Fixture.StartAsync(deadConfiguration: config => config.SubjectTransform = new()
        {
            Src = config.Subjects!.First().Replace(".worker", ".*", StringComparison.Ordinal),
            Dest = "stored." + config.Name
        });
        await fixture.DeadAsync("worker");
        await fixture.DeadAsync("other", subject: fixture.OtherDead);

        foreach (var call in new Func<Task>[]
        {
            async () => await fixture.Manager.PeekAsync(fixture.Dead, cancellationToken: fixture.Token),
            async () => await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token),
            async () => await fixture.Manager.PurgeAsync(fixture.Dead, cancellationToken: fixture.Token)
        })
        {
            await Assert.That(call).Throws<InvalidOperationException>().WithMessageContaining("can store other subjects under");
        }

        var stream = await fixture.JetStream.GetStreamAsync(fixture.DeadStream, cancellationToken: fixture.Token);
        await Assert.That(stream.Info.State.Messages).IsEqualTo(2L);
        await Assert.That(await fixture.CountAsync(fixture.Created)).IsEqualTo(0L);
    }

    [Test]
    [Arguments("dead.a,dead.b", null, null, false)]
    [Arguments("dead.a,dead.b", "dead.a", "stored", false)]
    [Arguments("dead.a", "dead.*", "stored", false)]
    [Arguments("dead.a", null, "stored", false)]
    [Arguments("dead.a,events.*", "dead.*", "stored", false)]
    [Arguments("dead.a,dead.b", "dead.*", "stored", true)]
    [Arguments("dead.a,dead.b", null, "stored", true)]
    [Arguments("dead.*", "dead.*", "stored", true)]
    [Arguments("dead.>", "dead.a", "stored", false)]
    // Wider patterns that have only dead.a in common.
    [Arguments("dead.*", "*.a", "stored", false)]
    [Arguments("dead.>", "*.a", "stored", false)]
    [Arguments("*.a", "dead.>", "stored", false)]
    [Arguments("dead.*,other.*", "*.a", "stored", true)]
    [Arguments("dead.>", "*.*", "stored", true)]
    [Arguments("dead.>", "*.>", "stored", true)]
    // The stored subject is also published directly.
    [Arguments("dead.a,stored", "dead.a", "stored", true)]
    // The transform leaves dead.a alone but can rewrite another subject to it.
    [Arguments("dead.a,old.*", "old.*", "dead.a", true)]
    [Arguments("dead.a,old.*", "old.*", "dead.$1", true)]
    [Arguments("dead.a,old.*", "old.*", "{{wildcard(1)}}.a", true)]
    [Arguments("dead.a,old.*", "old.*", "archive.$1", false)]
    public async Task Shared_stored_subject_is_detected(string subjects, string? source, string? destination, bool shared)
    {
        var config = new StreamConfig("dead", subjects.Split(','))
        {
            SubjectTransform = destination is null ? null : new()
            {
                Src = source,
                Dest = destination
            }
        };
        var stored = NatsConsumerWorker.GetStoredSubject("dead.a", config.SubjectTransform)!;

        await Assert.That(NatsConsumerWorker.SharesStoredSubject("dead.a", stored, config)).IsEqualTo(shared);
    }

    [Test]
    public async Task Source_that_adds_messages_to_the_dead_letter_subject_is_rejected_before_anything_changes()
    {
        await using var fixture = await Fixture.StartAsync();
        var origin = fixture.DeadStream + "-origin";
        var other = fixture.Dead + ".origin";
        await fixture.JetStream.CreateStreamAsync(new(origin, [other]), fixture.Token);
        await fixture.JetStream.PublishAsync(other, "other", cancellationToken: fixture.Token);
        await fixture.DeadAsync("own");

        var stream = await fixture.JetStream.GetStreamAsync(fixture.DeadStream, cancellationToken: fixture.Token);
        var config = stream.Info.Config;
        config.Sources = [new()
        {
            Name = origin,
            SubjectTransforms = [new()
            {
                Src = other,
                Dest = fixture.Dead
            }]
        }];
        await fixture.JetStream.UpdateStreamAsync(config, fixture.Token);

        // The server stores the message of the other subject under the dead-letter subject.
        while (stream.Info.State.Messages < 2)
        {
            await Task.Delay(20, fixture.Token);
            await stream.RefreshAsync(fixture.Token);
        }

        foreach (var call in new Func<Task>[]
        {
            async () => await fixture.Manager.PeekAsync(fixture.Dead, cancellationToken: fixture.Token),
            async () => await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token),
            async () => await fixture.Manager.PurgeAsync(fixture.Dead, cancellationToken: fixture.Token)
        })
        {
            await Assert.That(call).Throws<InvalidOperationException>().WithMessageContaining($"its source '{origin}' can add messages");
        }

        await stream.RefreshAsync(fixture.Token);
        await Assert.That(stream.Info.State.Messages).IsEqualTo(2L);
        await Assert.That(await fixture.CountAsync(fixture.Created)).IsEqualTo(0L);
    }

    [Test]
    // Without a filter or transform, the source delivers every subject of its origin.
    [Arguments(null, null, null, null, null, true)]
    [Arguments("orders.>", null, null, null, null, false)]
    [Arguments("dead.*", null, null, null, null, true)]
    [Arguments(null, "dead.b", "dead.a", null, null, true)]
    [Arguments(null, "dead.b", "archive.b", null, null, false)]
    [Arguments(null, "old.*", "dead.$1", null, null, true)]
    [Arguments(null, "old.*", "{{wildcard(1)}}.a", null, null, true)]
    [Arguments(null, "old.*", "archive.$1", null, null, false)]
    // A transform without a destination only filters.
    [Arguments(null, "dead.*", "", null, null, true)]
    [Arguments(null, "orders.*", "", null, null, false)]
    // The stream's own transform then applies to the sourced subject.
    [Arguments("orders.>", null, null, "orders.*", "dead.a", true)]
    [Arguments("orders.>", null, null, null, "dead.a", true)]
    [Arguments("orders.>", null, null, "events.*", "dead.a", false)]
    [Arguments("orders.>", null, null, "orders.*", "archive.$1", false)]
    public async Task Source_of_the_stored_subject_is_detected(string? filter, string? from, string? to, string? streamFrom, string? streamTo,
        bool found)
    {
        var config = new StreamConfig("dead", ["dead.a"])
        {
            SubjectTransform = streamTo is null ? null : new()
            {
                Src = streamFrom,
                Dest = streamTo
            },
            // The first source matches only through a stream transform of every subject, so the second must be checked too.
            Sources = [new()
            {
                Name = "unrelated",
                FilterSubject = "unrelated"
            }, new()
            {
                Name = "origin",
                FilterSubject = filter,
                SubjectTransforms = to is null ? null : [new()
                {
                    Src = from,
                    Dest = to
                }]
            }]
        };

        await Assert.That(NatsConsumerWorker.FindSourceOf("dead.a", config) is not null).IsEqualTo(found);
    }

    [Test]
    public async Task Dead_letter_subject_that_cannot_be_located_is_reported()
    {
        await using var template = await Fixture.StartAsync(deadConfiguration: config => config.SubjectTransform = new()
        {
            Src = ">",
            Dest = "stored.>"
        });
        await Assert.That(async () => await template.Manager.PeekAsync(template.Dead, cancellationToken: template.Token))
            .Throws<InvalidOperationException>().WithMessageContaining("is a template");

        await template.JetStream.DeleteStreamAsync(template.DeadStream, template.Token);
        await Assert.That(async () => await template.Manager.PeekAsync(template.Dead, cancellationToken: template.Token))
            .Throws<InvalidOperationException>().WithMessageContaining("No JetStream stream captures");
    }

    [Test]
    public async Task Http_endpoints_return_failed_messages_of_a_wildcard_consumer_to_their_own_subjects()
    {
        var control = new Control();
        await using var fixture = await Fixture.StartAsync(".*", control);
        await fixture.SendAsync(fixture.Created);
        await fixture.SendAsync(fixture.Updated);

        // Every message fails once before its dead-letter copy exists.
        await Assert.That(await control.ReadAsync(2, fixture.Token)).IsEquivalentTo(new[] { fixture.Created, fixture.Updated });
        var ids = await fixture.WaitForDeadAsync(2);

        // A second failure records the subject again instead of adding to the header.
        await Assert.That(await fixture.Manager.RedriveAsync(fixture.Dead, cancellationToken: fixture.Token)).IsEqualTo(2);
        await Assert.That(await control.ReadAsync(2, fixture.Token)).IsEquivalentTo(new[] { fixture.Created, fixture.Updated });
        var again = await fixture.WaitForDeadAsync(2);
        await Assert.That(again.Intersect(ids)).IsEmpty();
        var copies = await fixture.Manager.PeekAsync(fixture.Dead, cancellationToken: fixture.Token);
        await Assert.That(copies.Messages.Select(message => message.Features.GetRequired<NatsHeaders>()[OriginalSubject].ToString()))
            .IsEquivalentTo(new[] { fixture.Created, fixture.Updated });
        control.Fail = false;

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddKeyedSingleton("events", fixture.Manager);
        await using var app = builder.Build();
        app.MapRelayerDeadLetters("events", "/dead-letters");
        await app.StartAsync(fixture.Token);
        using var client = app.GetTestClient();

        var sources = await client.GetFromJsonAsync<JsonElement>("/dead-letters/", fixture.Token);
        await Assert.That(sources.EnumerateArray().Select(source => source.GetProperty("id").GetString())).Contains(fixture.Dead);
        var page = await client.GetFromJsonAsync<JsonElement>($"/dead-letters/messages?source={fixture.Dead}&maxMessages=1", fixture.Token);
        var cursor = page.GetProperty("nextCursor").GetString()!;
        var rest = await client.GetFromJsonAsync<JsonElement>(
            $"/dead-letters/messages?source={fixture.Dead}&cursor={Uri.EscapeDataString(cursor)}", fixture.Token);
        await Assert.That(rest.GetProperty("messages").GetArrayLength()).IsEqualTo(1);

        using var redriven = await client.PostAsJsonAsync("/dead-letters/redrive", new
        {
            source = fixture.Dead,
            cursor,
            messageIds = new[] { rest.GetProperty("messages")[0].GetProperty("messageId").GetString() }
        }, fixture.Token);
        await Assert.That(await AffectedAsync(redriven, fixture.Token)).IsEqualTo(1);
        await Assert.That((await control.ReadAsync(1, fixture.Token)).Length).IsEqualTo(1);
        using var purged = await client.PostAsJsonAsync("/dead-letters/purge", new
        {
            source = fixture.Dead
        }, fixture.Token);
        await Assert.That(await AffectedAsync(purged, fixture.Token)).IsEqualTo(1);
        await fixture.AssertDeadAsync();
    }

    private static async Task<int> AffectedAsync(HttpResponseMessage response, CancellationToken token)
    {
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<JsonElement>(token)).GetProperty("affectedMessages").GetInt32();
    }

    private static string[] Ids(DeadLetterPage page)
    {
        return page.Messages.Select(message => message.MessageId!).ToArray();
    }

    public sealed class Control
    {
        private readonly Channel<string> _subjects = Channel.CreateUnbounded<string>();
        private volatile bool _fail = true;

        internal bool Fail
        {
            set
            {
                _fail = value;
            }
        }

        internal void Handle(string subject)
        {
            _subjects.Writer.TryWrite(subject);

            if (_fail)
            {
                throw new FormatException("poison");
            }
        }

        internal async Task<string[]> ReadAsync(int count, CancellationToken token)
        {
            var subjects = new string[count];

            for (var i = 0; i < count; i++)
            {
                subjects[i] = await _subjects.Reader.ReadAsync(token);
            }

            return subjects;
        }
    }

    public sealed class Handler(Control control) : IHandler<ExecutionMessage>
    {
        public ValueTask HandleAsync(ExecutionMessage message, MessageContext context, CancellationToken cancellationToken)
        {
            control.Handle(context.Nats().Message.Subject);
            return default;
        }
    }

    // Without a control, the host has no consumer loop: tests store the dead letters themselves.
    private sealed class Fixture : IAsyncDisposable
    {
        private readonly CancellationTokenSource _timeout = new(TimeSpan.FromMinutes(2));
        private readonly NatsConnection _native;
        private IHost? _host;

        private Fixture(NatsOpts options)
        {
            var isolation = TestContext.Current!.Isolation;
            // One test can start more than one fixture.
            var suffix = "_" + Guid.NewGuid().ToString("N")[..8];
            Root = isolation.GetIsolatedName("dlq_orders") + suffix;
            Stream = isolation.GetIsolatedName("dlq_events") + suffix;
            _native = new(options);
            JetStream = new(_native);
        }

        internal NatsJSContext JetStream
        {
            get;
        }

        internal string Root
        {
            get;
        }

        internal string Stream
        {
            get;
        }

        internal string Created => Root + ".created";

        internal string Updated => Root + ".updated";

        internal string DeadStream => Stream + "_dead";

        internal string Dead => Root + "_dead.worker";

        internal string OtherDead => Root + "_dead.other";

        internal CancellationToken Token => _timeout.Token;

        internal IDeadLetterManager Manager => _host!.Services.GetRequiredKeyedService<IDeadLetterManager>("events");

        internal static async Task<Fixture> StartAsync(string? filter = ".*", Control? control = null,
            Action<StreamConfig>? deadConfiguration = null, Action<NatsTransportOptions>? configure = null,
            Action<StreamConfig>? streamConfiguration = null)
        {
            var broker = await NatsSessionBroker.Current;
            var fixture = new Fixture(broker.Options());

            try
            {
                await fixture.StartAsync(broker.Options(), filter, control, deadConfiguration, configure, streamConfiguration);
                return fixture;
            }
            catch
            {
                await fixture.DisposeAsync();
                throw;
            }
        }

        private async Task StartAsync(NatsOpts connection, string? filter, Control? control,
            Action<StreamConfig>? deadConfiguration, Action<NatsTransportOptions>? configure, Action<StreamConfig>? streamConfiguration)
        {
            var events = new StreamConfig(Stream, [Root + ".*"]);
            streamConfiguration?.Invoke(events);
            await JetStream.CreateStreamAsync(events, Token);
            var dead = new StreamConfig(DeadStream, [Dead, OtherDead]);
            deadConfiguration?.Invoke(dead);
            await JetStream.CreateStreamAsync(dead, Token);

            foreach (var name in new[] { "worker", "other" })
            {
                await JetStream.CreateConsumerAsync(Stream, new(name)
                {
                    FilterSubject = filter is null ? null : Root + filter
                }, Token);
            }

            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(control ?? new());
            builder.Services.AddRelayer(relayer =>
            {
                relayer.AddMessageTypesFromThisAssembly();
                relayer.UseJsonSerializer(NatsExecutionJson.Default);
                relayer.Nats("events", transport =>
                {
                    transport.TopologyMode = TopologyMode.None;
                    transport.Options.Configure(options =>
                    {
                        options.ConnectionOptions = connection;
                        options.Consumers.Add(new(Stream, "worker"));
                        options.Consumers.Add(new(Stream, "other"));
                        configure?.Invoke(options);
                    });
                    Consume(transport, "worker", Dead);

                    if (control is null)
                    {
                        Consume(transport, "other", OtherDead);
                    }
                });
            });
            _host = builder.Build();

            if (control is null)
            {
                // Connects without starting the consumers, which would take the redriven messages.
                await _host.Services.GetRequiredKeyedService<NatsNativeTransport>("events").StartAsync(Token);
            }
            else
            {
                await _host.StartAsync(Token);
            }
        }

        private void Consume(TransportBuilder<NatsTransportOptions, NatsConsumerOptions> transport, string name, string dead)
        {
            transport.Consume(name, consumer =>
            {
                consumer.Options.Stream = Stream;
                consumer.Failures(new()
                {
                    RetryDelays = [],
                    DeadLetterEndpoint = dead
                });
                consumer.Handler<Handler>();
            });
        }

        internal async Task SendAsync(string subject)
        {
            var ack = await JetStream.PublishAsync(subject, "{\"Value\":1}"u8.ToArray(), headers: new()
            {
                ["ce-specversion"] = "1.0",
                ["ce-id"] = subject,
                ["ce-type"] = "nats.execution;v=1",
                ["ce-source"] = "/tests",
                ["content-type"] = "application/json"
            }, cancellationToken: Token);
            ack.EnsureSuccess();
        }

        // Overrides the default headers; an empty value removes one.
        internal async Task<ulong> DeadAsync(string body, Dictionary<string, StringValues>? overrides = null, string? subject = null)
        {
            var headers = new NatsHeaders
            {
                [OriginalSubject] = Created,
                ["list"] = new StringValues(["a", "b"])
            };

            foreach (var (name, value) in overrides ?? [])
            {
                if (value.Count == 0)
                {
                    headers.Remove(name);
                }
                else
                {
                    headers[name] = value;
                }
            }

            var ack = await JetStream.PublishAsync(subject ?? Dead, body, headers: headers, cancellationToken: Token);
            ack.EnsureSuccess();
            return ack.Seq;
        }

        internal async Task AssertDeadAsync(params ulong[] sequences)
        {
            await Assert.That(Ids(await Manager.PeekAsync(Dead, 100, cancellationToken: Token)))
                .IsEquivalentTo(sequences.Select(sequence => $"{sequence}"), CollectionOrdering.Matching);
        }

        internal async Task<string[]> WaitForDeadAsync(int count)
        {
            while (true)
            {
                var ids = Ids(await Manager.PeekAsync(Dead, 100, cancellationToken: Token));

                if (ids.Length >= count)
                {
                    return ids;
                }

                await Task.Delay(20, Token);
            }
        }

        internal async Task<long> CountAsync(string subject)
        {
            var name = subject.StartsWith(Root + "_dead", StringComparison.Ordinal) ? DeadStream : Stream;
            var stream = await JetStream.GetStreamAsync(name, new()
            {
                SubjectsFilter = subject
            }, Token);
            return stream.Info.State.Subjects is { } subjects && subjects.TryGetValue(subject, out var count) ? count : 0;
        }

        internal async Task<INatsJSMsg<string>> LastAsync(string subject)
        {
            var consumer = await JetStream.CreateOrderedConsumerAsync(Stream, new()
            {
                FilterSubjects = [subject],
                DeliverPolicy = ConsumerConfigDeliverPolicy.Last
            }, Token);
            return await consumer.NextAsync<string>(cancellationToken: Token) ?? throw new InvalidOperationException("Expected a redriven message.");
        }

        public async ValueTask DisposeAsync()
        {
            if (_host is IAsyncDisposable host)
            {
                await host.DisposeAsync();
            }

            await _native.DisposeAsync();
            _timeout.Dispose();
        }
    }
}
