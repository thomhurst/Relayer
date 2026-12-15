#!/usr/bin/env bash
set -euo pipefail

# Pull one image, retrying a failed or stalled download. Docker retries broken layer
# transfers itself, but does not time out a transfer that stays open without data.
# The timeout cancels that transfer so the next attempt opens a new one.
image=$1
attempts=3
limit=${PULL_TIMEOUT:-3m}
delay=${PULL_RETRY_DELAY:-5s}

for ((attempt = 1; attempt <= attempts; attempt++)); do
    echo "Pulling $image (attempt $attempt of $attempts)"
    status=0
    timeout --kill-after=10s "$limit" docker pull "$image" || status=$?
    if ((status == 0)); then
        exit 0
    fi

    if ((attempt < attempts)); then
        echo "::warning::Attempt $attempt of $attempts to pull $image failed (exit $status, timeout $limit); retrying"
        sleep "$delay"
    fi
done

echo "::error::Failed to pull $image (exit $status, timeout $limit)"
exit "$status"
