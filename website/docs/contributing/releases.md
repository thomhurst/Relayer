---
title: Packages and releases
description: "Build, inspect and publish Relayer packages from version tags."
---

Relayer publishes pre-1.0 packages to [NuGet](https://www.nuget.org/packages/Relayer) from published GitHub releases. Some transport
packages still contain scaffolding. Check the [roadmap](../roadmap.md) before choosing a transport.

## Proposed 1.0 compatibility checklist

**Pending maintainer review in [#2116](https://github.com/thomhurst/Relayer/issues/2116).** This proposal sets no release date and changes no feature status.
For a pre-1.0 upgrade, check the release notes, replay representative messages and test migrations on a copy of your database before deploying.

### Stable candidates

For each row, record the candidate commit, package and dependency versions, test results and unresolved failures in the release review.
A link identifies where to check a contract. It does not certify that the candidate passed.
Hold the affected promise until the checks pass or the maintainer explicitly narrows its scope.

| Proposed contract | Required evidence and remaining checks |
| --- | --- |
| **Recovery and durability**. At-least-once delivery permits duplicates. Handler sends buffered during a failed attempt are discarded. A successful direct send has no database atomicity. | Check [failure handling](../guides/failure-handling.md) against the retry, outage, restart and dead-letter scenarios in [#2112](https://github.com/thomhurst/Relayer/issues/2112). Record what survives a crash before and after settlement and where duplicates can occur. |
| **Outbox and inbox**. Enlisted writes commit with application data. Recovery can resend after a crash. Inbox deduplication depends on stable identity and retention. | Exercise [transaction rollback and recovery](../guides/outbox.md), including [Kafka inbox crash tests](https://github.com/thomhurst/Relayer/blob/main/tests/Relayer.Outbox.PostgreSql.Tests/KafkaInboxCrashTests.cs). Verify concurrent claims, duplicate delivery and poison handling for each [supported store](../reference/outbox-stores.md). |
| **Schema upgrades**. Cover persisted messages, headers, schedules, ordering and inbox records in PostgreSQL, SQL Server and MySQL. Applications own migrations. | Name supported starting versions. Test fresh installs and upgrades with pending rows using the [PostgreSQL](../reference/postgres-schema.md), [SQL Server](../reference/sqlserver-store.md#upgrade-pre-sequence-tables) and [MySQL](../reference/mysql-store.md) scripts. Verify dispatch and deduplication afterwards. Document required downtime and rollback limits per provider. |
| **Wire identity**. Preserve the declared message name and version, CloudEvents attributes and native header mappings. Applications own payload evolution. | Replay older [envelopes](../transports/envelopes.md) through [explicit upcasters](../guides/messages.md#versioning-and-unknown-types). Verify unknown versions and malformed payloads take the documented failure path. Test [existing JSON producers](../transports/envelopes.md#existing-json-producers) with and without explicit mapping, including missing inbox identity ([#2111](https://github.com/thomhurst/Relayer/issues/2111)). |
| **Public APIs and startup**. Cover explicit registration, `IHandler<T>`, `ISender`, context and native configuration access, including existing Terraform and Bicep export. | Review the [public surface](https://github.com/thomhurst/Relayer/blob/main/tests/Relayer.Tests/PublicApiSurfaceTests.cs) and [handler decision](https://github.com/thomhurst/Relayer/issues/2113). Compare public signatures against the previous packages. Compile representative consumers and verify [diagnostics](../reference/diagnostics.md) and startup rejection of unsupported routes and topology. |
| **Broker support**. Cover documented capabilities of Kafka, Azure Service Bus, RabbitMQ, SQS with SNS publishing, NATS JetStream and Google Pub/Sub. In-memory remains a test and sample transport. | Run [conformance](../transports/conformance.md) per [adapter and native client](../transports/index.md). Record broker or emulator versions and justify capability skips. Investigate any skipped supported behavior. Track [Pub/Sub client verification](https://github.com/thomhurst/Relayer/issues/896) separately from [emulator coverage](https://github.com/thomhurst/Relayer/issues/876). |
| **Native AOT**. Scope support to verified combinations of runtime, adapter, serializer and store. | Check the [CI publish and smoke jobs](https://github.com/thomhurst/Relayer/blob/main/.github/workflows/ci.yml) and run a generated handler round trip for each claimed combination. Record uncovered paths. [SQL Server warning-clean AOT](https://github.com/thomhurst/Relayer/issues/309) remains unresolved. |

### Preview and deferred scope

Keep [compile-time opt-in](../reference/diagnostics.md#preview-feature-opt-in) for sagas including diagrams, persistence and timeouts (`RLYEXP001`),
PostgreSQL local transport (`RLYEXP002`), change capture (`RLYEXP003`) and tenant catalog dispatch (`RLYEXP004`).
Require separate recovery and upgrade evidence before promotion. The standard PostgreSQL outbox and native scoped tenant selection stay stable.

Evaluate additional transports such as [Pulsar](../transports/pulsar.md) and [RabbitMQ Streams](../transports/rabbitmq-streams.md)
and stores such as [MongoDB](https://github.com/thomhurst/Relayer/issues/42) separately.
Keep mediator dispatch, HTTP routing, CQRS conventions, event sourcing and general-purpose job scheduling outside the messaging contract.
[Scheduled delivery](../guides/sending.md) concerns messages only. Register handlers and routes explicitly. There is no implicit handler discovery.

### Separate adoption work

Track [Aspire diagnostics](https://github.com/thomhurst/Relayer/issues/2107), [route inspection](https://github.com/thomhurst/Relayer/issues/2108),
[dead-letter operations](https://github.com/thomhurst/Relayer/issues/2109) and [saga inspection](https://github.com/thomhurst/Relayer/issues/2110)
alongside [migration examples](../roadmap.md#implemented) and [comparative benchmarks](https://github.com/thomhurst/Relayer/issues/2115).
These help teams evaluate adoption. They do not gate the compatibility review or replace [performance checks](performance.md).

## Dependency updates

Renovate opens dependency updates as draft pull requests. It cannot merge updates itself or arm
GitHub auto-merge. The repository configuration applies this policy to all packages, overriding
inherited package rules that enable auto-merge.

Dependency updates require the same review as other changes: Claude and Codex must each approve
the exact current head, and every review finding must have a disposition. Claude reviews drafts
automatically, including Renovate branches and dependency bot actors. Request Codex on a draft
with `@codex review`, following the repository's issue/PR loop instructions. After both reviews
approve that head, promote and arm the PR with `scripts/Enable-AutoMerge.ps1 -Pr <N> -MarkReady`.
GitHub merges only after the protected `CI Passed` check succeeds. A new push requires a new review
cycle before auto-merge can be armed again.

This configuration does not convert existing PRs to drafts or cancel an auto-merge request already
registered with GitHub. When taking over an older dependency PR, disable any existing auto-merge
request and restore the draft under its PR lock before applying this review lifecycle.

## Package contents

Every packable project under `src/` includes the repository README, the Relayer icon, MIT license
metadata and the source repository commit. The SDK supplies GitHub SourceLink, and each package has
a matching `.snupkg` containing portable PDBs. Debuggers can retrieve the source for that exact commit.

The packages are `Relayer`, `Relayer.Testing`, `Relayer.AspNetCore`, `Relayer.Aspire`, `Relayer.HealthChecks`,
`Relayer.Kafka`, `Relayer.Kafka.HealthChecks`, `Relayer.AzureServiceBus`, `Relayer.AzureServiceBus.HealthChecks`,
`Relayer.AmazonSqs`, `Relayer.AmazonSqs.HealthChecks`, `Relayer.RabbitMQ`, `Relayer.RabbitMQ.HealthChecks`,
`Relayer.Nats`, `Relayer.Nats.HealthChecks`, `Relayer.GooglePubSub`, `Relayer.GooglePubSub.HealthChecks`,
`Relayer.Outbox.PostgreSql`, `Relayer.Outbox.SqlServer`, `Relayer.Outbox.MySql`,
`Relayer.Outbox.EntityFrameworkCore`, `Relayer.Outbox.PostgreSql.EntityFrameworkCore`,
`Relayer.Outbox.SqlServer.EntityFrameworkCore`, `Relayer.Outbox.MySql.EntityFrameworkCore`, `Relayer.Sagas`,
`Relayer.Sagas.EntityFrameworkCore`, `Relayer.Sagas.EntityFrameworkCore.Relational`,
`Relayer.Sagas.SqlServer.EntityFrameworkCore`, `Relayer.Sagas.MySql.EntityFrameworkCore` and `Relayer.Cli`, the tool that installs the `dotnet-relayer` command.
Every package ID starts with `Relayer`, because the nuget.org trusted publishing policy only accepts that pattern.
`Relayer.Kafka.SchemaRegistry`, `Relayer.Serialization.Protobuf`, `Relayer.Serialization.MessagePack` and
`Relayer.Kafka.Serialization.Avro` are optional integration packages.
`Relayer.Sagas` provides [process diagram declarations and export](../guides/saga-diagrams.md) and
typed execution. [Transactional state transitions](../guides/sagas.md) use the optional EF Core
integration; [durable process timeouts](../guides/saga-timeouts.md) reuse transactional scheduled sends.
The source generator and code fixes ship inside `Relayer`; they are not separate packages.
`Relayer.RabbitMQ.Streams` is not packaged or published until native send and receive are supported;
its source and tests remain in the repository.

## Versions and local verification

MinVer derives package and assembly versions from Git tags for every build except a release, which
takes its version from the release's tag. Tags have the form `v1.2.3` or `v1.2.3-preview.1`. Untagged
commits get a preview version with a commit height, starting at `0.1.0` before the first release. Use a
full checkout with tags; shallow history can produce a different version. Do not edit a project version
to make a release. Build metadata (`+...`), a missing `v` prefix, leading zeros in numeric version
identifiers, empty prerelease identifiers and version parts above 65534 (the file version limit) are not
accepted by the release workflow.

Before the first publish, pack and verify locally with the SDK selected by `global.json`:

```powershell
dotnet pack -c Release -o .artifacts/packages -p:ContinuousIntegrationBuild=true
python .github/scripts/verify_packages.py .artifacts/packages --commit (git rev-parse HEAD)
```

Use an empty output directory so an earlier version cannot be mistaken for the current build.
To centralize build outputs, pass `--artifacts-path <directory>` to `dotnet pack`. The `Relayer`
package takes the source generator, code fixes and JSON generator notices from that build's outputs.
`ContinuousIntegrationBuild=true` normalizes source paths for reproducible builds; GitHub Actions
sets this automatically. Deterministic compilation is enabled for all builds.

The verification checks the full package inventory, matching versions and internal dependencies,
README and PNG icon assets, repository commits, portable symbols, SourceLink and bundled compiler
components. CI runs this check after building and testing.

## One-time publishing setup

The publishing job uses the GitHub environment `release`, `id-token: write` and `NuGet/login@v1`
to exchange GitHub OIDC credentials for a short-lived NuGet API key. No permanent NuGet API key is needed.

A maintainer must configure these before publishing:

1. Create the `release` GitHub environment. Restrict its deployment tags and add required reviewers
   if releases need a separate approval.
2. Add the environment secret `NUGET_USER` containing the nuget.org profile name, not an email address.
3. Create a [NuGet trusted publishing policy](https://www.nuget.org/account/trustedpublishing) with
   repository owner `thomhurst`, repository `Relayer`, workflow file **`release.yml`** and environment
   `release`. The policy uses the exact filename, not the workflow display name or its full path.
4. Ensure that the policy account owns the existing package IDs and that its scopes permit the
   intended publishing operations, including new packages for an initial release.

See [NuGet's trusted publishing documentation](https://learn.microsoft.com/en-us/nuget/nuget-org/trusted-publishing)
for account and policy requirements. Confirm the policy is configured before triggering a release.

## Release behavior

The `Release Draft` workflow (`release-draft.yml`) keeps one draft GitHub release for `main`.
It updates the draft when a CI run on `main` passes, and points it at the commit that run tested. Publishing
requires a successful `CI Passed` check on that commit. A pending, failed or cancelled run leaves the draft
unchanged, so its target can be older than the tip of `main`. A late or repeated run for an older commit
never moves the draft back.

The draft's tag is one patch above the latest release (`v0.2.0` suggests `v0.2.1`), however many
commits were merged; after a prerelease such as `v1.0.0-rc.1` it suggests `v1.0.0`. The latest release
is the highest version tag in the target's history, so tags pushed before drafts were introduced count. The
notes are GitHub's generated notes from that release up to the target.
Commit messages do not choose the version. The workflow recognizes its draft by a hidden marker
(`<!-- relayer-release-draft -->`) at the end of the notes and never changes other drafts or releases.
Keep the marker when editing the notes: without it, the next update creates a second draft. The workflow
also leaves the draft alone when a tag or release already exists for the suggested version.

To release, check that the draft's target includes the changes you want, then edit the draft on GitHub and publish it.
If you change the target yourself, choose a commit on `main` with a successful `CI Passed` check.
Change the draft's tag to override the version (for example `v0.3.0` or `v1.0.0`, or a prerelease such as
`v1.0.0-rc.1`, marked as a pre-release); later updates keep a higher version you set. Set it back to the
suggestion (or lower) to return to the default. If another CI run passes on `main` before you publish,
the draft moves to that commit and its notes are regenerated, discarding edits to the notes. Publishing
creates the tag on the draft's commit and starts the `Release NuGet packages` workflow (`release.yml`).

The notes are grouped by PR label, as configured in `.github/release.yml`: Breaking Changes, New Features,
Bug Fixes, Performance, Documentation, Other Changes and Dependencies. Label a PR `breaking` for a breaking
change, so it is listed first, or `ignore-for-release` to leave it out. Dependency PRs carry the
`dependencies` label from Renovate and are grouped together automatically, last.

That workflow rejects malformed tags, commits outside `main`, and commits without a successful
`CI Passed` check from GitHub Actions. It packs with full Git history and the tag's version, verifies
that every artifact version matches the tag and uploads the `.nupkg` and `.snupkg` artifacts before
requesting publishing credentials. It then pushes packages and symbols to nuget.org. Once the packages
are pushed, it renames the release after its tag and points the generated **Full Changelog** link at that
tag if the tag was edited; other text in the notes is left as written.

The workflow uses `--skip-duplicate` and explicitly pushes symbols as well as packages. To finish a
failed or partial release, re-run that workflow run: packages already on nuget.org are skipped and
nothing is overwritten. Never move a release tag to change an existing NuGet version: use a new version instead.

Releases run one at a time. New releases leave the active release running and can queue up to
100 pending releases. GitHub Actions cancels additional runs if the queue is full.

### Update the quick start after a release

The quick start names exact package versions, and no workflow updates them. After a stable release is listed on
[NuGet](https://www.nuget.org/packages/Relayer.Kafka), open a PR that updates them:

1. Take the Dekaf version from the dependencies of the new `Relayer.Kafka` package. `main` can already use a later one.
2. Build both programs in the [quick start](../intro.md#try-one-kafka-consumer) from the published packages, not from
   project references, and run them against Kafka. Check that the order is handled. Then make the handler throw, and check
   that it is retried once and that a copy arrives in `orders.dead-letter`.
3. Update the versions in `website/docs/intro.md`, the sample title in `website/src/pages/index.js` and `README.md`.
4. Search those files for text that says a feature is only on `main`, and remove it if the release includes the feature.

### Recover a release whose CI did not pass

If a release was published on a commit whose CI was cancelled or failed for a reason unrelated to the code,
`Verify tag and required CI` fails with `Release commit requires a successful CI Passed check from GitHub Actions`.
Re-running the release workflow alone fails again. Run CI on the tagged commit first, then re-run the release:

1. Start CI on the release's tag: `gh workflow run ci.yml --ref v1.2.3`. Use the tag rather than re-running the
   original `main` run: runs on `main` share a concurrency group, so the next push would cancel it again, and
   re-running it would cancel CI for a newer commit.
2. Wait for `CI Passed` to succeed on that commit.
3. Re-run the failed release workflow run: `gh run rerun <run-id>`.

If CI fails because of the code, fix it on `main` and publish a new version instead.
