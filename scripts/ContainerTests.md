# Linux container tests

After the Release build, CI prepares its dedicated Linux runner when the selected
tests or the Pub/Sub Native AOT smoke need Docker. For example, to run the
PostgreSQL inbox crash tests on a dedicated runner, use the following commands.

```bash
# Use Docker 28.5.1 or later. Restart it so that it has not published a port yet.
sudo systemctl restart docker
bash scripts/Prepare-ContainerTests.sh
bash scripts/Test-ContainerPortAllocation.sh
bash scripts/Pull-ContainerImage.sh apache/kafka:4.0.2
bash scripts/Pull-ContainerImage.sh postgres:18-alpine
dotnet test -c Release --project tests/Relayer.Outbox.PostgreSql.Tests --treenode-filter '/*/*/KafkaInboxCrashTests/*'
```

Do not run this setup on a shared Docker host: it changes host networking settings
and restarts Docker. Ordinary local test runs do not require this setup.

CI starts the Docker version pinned in [ci.yml](../.github/workflows/ci.yml) with `docker/setup-docker-action` before
preparation. Its `set-host: true` exports `DOCKER_HOST`, so both Testcontainers
and the PostgreSQL fixture's Docker CLI use that daemon. Docker 28.0.4 does not
track conflicts between its loopback and wildcard publications correctly: ten
PostgreSQL ports can exhaust Kafka's wildcard bind attempts in the same
range. Docker 28.5.1's allocator checks all addresses when allocating a wildcard
port. The smoke script holds ten Docker-owned loopback publications, starts
custom-range and automatic wildcard publications, and checks host-to-container
IPv4 forwarding for both binding styles. It removes its two containers on exit.
See the upstream
[allocator implementation](https://github.com/moby/moby/blob/v28.5.1/libnetwork/portallocator/portallocator.go).

CI sets `userland-proxy: false` on its dedicated Docker daemon. Linux forwards
published ports through Docker's firewall rules, so container network teardown
does not wait for a `docker-proxy` process. A stalled proxy reproduced the removal
timeout locally in [#1197](https://github.com/thomhurst/Relayer/issues/1197).

Docker copies Linux's outbound port range when it first publishes a port, not when it
starts, and takes automatic ports from that copy until it stops. After Docker starts,
the script sets the range to 20000–29999, publishes one port from a short-lived
container, then sets the range to 32768–60999. Docker keeps 20000–29999 for automatic
ports, and outbound sockets opened afterwards use the higher range. If another
container publishes a port first, Docker keeps the wrong range and the smoke script
fails. The smoke script also fails if the outbound range overlaps Docker's.

Reserving the ports with `ip_local_reserved_ports` does not work: Docker v29.10.2 skips
reserved ports when it assigns one automatically
([#2197](https://github.com/thomhurst/Relayer/issues/2197)). An outbound socket opened
while the script runs can still hold a port in Docker's range. Docker tries up to ten
ports for each publication, so a few such sockets do not fail a container start.

Aspire chooses host ports for the order recovery test, which connects without
Aspire's proxy. It checks that a port is free and releases it until the service
starts. Its default range, 10000–32767, overlaps Docker's automatic ports, so another
container could take the port first
([#2196](https://github.com/thomhurst/Relayer/issues/2196)). CI's test step sets
`ASPIRE_PROXYLESS_ENDPOINT_PORT_RANGE` to 10000–19999, below every port that Docker
or the kernel assigns. Keep the two ranges apart when changing either one.

The separate ranges mitigate [moby/moby#54079](https://github.com/moby/moby/issues/54079),
where Docker can exhaust ten bind attempts on occupied outbound ports. The resource
reaper stays enabled; tests retain dynamic Docker port reservation, parallel
execution and all broker assertions. It does not promise that an explicitly bound
host listener or actual port exhaustion cannot fail.

Preparation failures and container startup failures remain test failures. There
is no automatic retry for either. Hosted failure logs do not identify their conflicting
socket owners; an isolated reproduction establishes the allocator mechanism,
not the destroyed runner's exact socket state.

CI pulls the pinned Kafka and PostgreSQL images before starting suites that need them.
On a cold runner, downloading and unpacking Kafka consumed 48 seconds of its
lifecycle tests' two-minute deadline (#195). PostgreSQL's `docker run` commands
also have a 60-second deadline that includes any missing-image acquisition.
Preparing both images removes acquisition from these budgets; it does not
guarantee container startup completes within them.
[Pull-ContainerImage.sh](Pull-ContainerImage.sh) tries each image up to three times,
three minutes per attempt, because Docker does not time out a stalled layer download.
The job fails when every attempt fails. Keep these image tags aligned with
their fixtures. CI also pulls the Aspire sample's images, listed in
[sample-images.txt](../tests/Relayer.Aspire.Tests/sample-images.txt), before the order
recovery test, whose four-minute deadline otherwise includes the downloads
([#2216](https://github.com/thomhurst/Relayer/issues/2216)). A test fails when that list
differs from the images the sample starts. Tests retain their deadlines, parallel
execution, both restart cycles, and native protocol assertions. Ordinary local runs still let
Testcontainers and the Docker CLI pull missing images; use the commands above
when validating lifecycle timing.
