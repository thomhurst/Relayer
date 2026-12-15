import os
import subprocess
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "Pull-ContainerImage.sh"

# Runs the line of $BEHAVIORS that matches this call's number, and records the image.
DOCKER_STUB = """#!/usr/bin/env bash
echo "$*" >> "$CALLS"
eval "$(sed -n "$(wc -l < "$CALLS")p" <<< "$BEHAVIORS")"
"""
STALL = "exec sleep 30"


@unittest.skipIf(os.name == "nt", "The script runs on Linux CI runners")
class PullContainerImageTests(unittest.TestCase):
    def pull(self, images, behaviors, limit="30s"):
        with tempfile.TemporaryDirectory() as directory:
            stub = Path(directory, "docker")
            stub.write_text(DOCKER_STUB, encoding="utf-8")
            stub.chmod(0o755)
            calls = Path(directory, "calls")
            # GitHub runs `shell: bash` steps with these options.
            step = "\n".join(f'bash "$SCRIPT" {image}' for image in images)
            result = subprocess.run(
                ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", step],
                env={**os.environ, "PATH": f"{directory}{os.pathsep}{os.environ['PATH']}",
                     "SCRIPT": str(SCRIPT), "CALLS": str(calls), "BEHAVIORS": "\n".join(behaviors),
                     "PULL_TIMEOUT": limit, "PULL_RETRY_DELAY": "0s"},
                capture_output=True, text=True, timeout=60)
            return result, calls.read_text(encoding="utf-8").splitlines()

    def test_success_pulls_once(self):
        result, calls = self.pull(["first:1"], ["exit 0"])

        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(["pull first:1"], calls)
        self.assertNotIn("::", result.stdout)

    def test_stalled_attempt_is_retried_and_the_step_continues(self):
        result, calls = self.pull(["first:1", "second:2"], [STALL, "exit 0", "exit 0"], limit="1s")

        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(["pull first:1", "pull first:1", "pull second:2"], calls)
        self.assertIn("::warning::Attempt 1 of 3 to pull first:1 failed (exit 124, timeout 1s)", result.stdout)
        self.assertNotIn("::error::", result.stdout)

    def test_repeated_failure_stops_the_step(self):
        result, calls = self.pull(["first:1", "second:2"], ["exit 1", "exit 1", "exit 42"])

        self.assertEqual(42, result.returncode)
        self.assertEqual(["pull first:1"] * 3, calls)
        self.assertIn("::warning::Attempt 1 of 3 to pull first:1 failed (exit 1,", result.stdout)
        self.assertIn("::warning::Attempt 2 of 3 to pull first:1 failed (exit 1,", result.stdout)
        self.assertIn("::error::Failed to pull first:1 (exit 42, timeout 30s)", result.stdout)


if __name__ == "__main__":
    unittest.main()
