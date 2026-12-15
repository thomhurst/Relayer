#!/usr/bin/env bash
set -euo pipefail

# Run only on a dedicated Linux test host, after starting Docker 28.5.1 or later
# and before any container publishes a port. Docker copies ip_local_port_range when
# it first publishes a port, not when it starts, and keeps that copy until it stops.
# Publish one port while the range is 20000-29999, then move outbound sockets above it.
# Docker's automatic ports then never meet outbound sockets. This also covers
# Testcontainers' Ryuk, whose builder does not expose a host-port range (moby/moby#54079).
# Do not reserve the range instead: Docker 29.10.2 skips reserved ports (#2197).
image=busybox:1.37.0
docker pull "$image" # Keep the download's connections out of the Docker range.
sudo sysctl -w 'net.ipv4.ip_local_port_range=20000 29999'
docker run --rm --publish 80 "$image" true
sudo sysctl -w 'net.ipv4.ip_local_port_range=32768 60999'
