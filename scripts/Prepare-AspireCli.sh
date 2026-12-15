#!/usr/bin/env bash
set -euo pipefail

# Install the Aspire CLI bundle that building the sample AppHost needs. Run after `dotnet restore`.
# The build would otherwise download it once, with a two-minute limit and no retry.
# Aspire's own target picks the CLI version from the restored package, skips the download when
# the bundle is already installed, and fails when the installed layout is unusable.
attempts=3
limit=180 # seconds for each attempt
delay=${ASPIRE_SETUP_RETRY_DELAY:-5}
project="$(dirname "${BASH_SOURCE[0]}")/../samples/RelayerSample.AppHost/RelayerSample.AppHost.csproj"

for ((attempt = 1; attempt <= attempts; attempt++)); do
    echo "Preparing the Aspire CLI bundle (attempt $attempt of $attempts)"
    status=0
    # Raise Aspire's own two-minute limit instead of wrapping the command in `timeout`, which leaves
    # the download running. A stalled download that survives blocks every later attempt.
    dotnet msbuild "$project" -t:ResolveAspireCliBundlePaths -p:Configuration=Release \
        "-p:_AspireCliBundleSetupTimeout=$((limit * 1000))" -nologo -nodeReuse:false || status=$?
    if ((status == 0)); then
        exit 0
    fi

    if ((attempt < attempts)); then
        echo "::warning::Attempt $attempt of $attempts to prepare the Aspire CLI bundle failed (exit $status, limit ${limit}s); retrying"
        sleep "$delay"
    fi
done

echo "::error::Failed to prepare the Aspire CLI bundle after $attempts attempts (exit $status, limit ${limit}s)"
exit "$status"
