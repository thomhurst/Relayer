import os
import subprocess
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "Prepare-AspireCli.sh"

# Runs the line of $BEHAVIORS that matches this call's number, and records the arguments.
DOTNET_STUB = """#!/usr/bin/env bash
echo "$*" >> "$CALLS"
eval "$(sed -n "$(wc -l < "$CALLS")p" <<< "$BEHAVIORS")"
"""


@unittest.skipIf(os.name == "nt", "The script runs on Linux CI runners")
class PrepareAspireCliTests(unittest.TestCase):
    def prepare(self, behaviors):
        with tempfile.TemporaryDirectory() as directory:
            stub = Path(directory, "dotnet")
            stub.write_text(DOTNET_STUB, encoding="utf-8")
            stub.chmod(0o755)
            calls = Path(directory, "calls")
            result = subprocess.run(
                ["bash", str(SCRIPT)],
                env={**os.environ, "PATH": f"{directory}{os.pathsep}{os.environ['PATH']}",
                     "CALLS": str(calls), "BEHAVIORS": "\n".join(behaviors),
                     "ASPIRE_SETUP_RETRY_DELAY": "0"},
                capture_output=True, text=True, timeout=60)
            return result, calls.read_text(encoding="utf-8").splitlines()

    def test_success_runs_once(self):
        result, calls = self.prepare(["exit 0"])

        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(1, len(calls))
        self.assertIn("-t:ResolveAspireCliBundlePaths", calls[0])
        self.assertIn("-p:_AspireCliBundleSetupTimeout=180000", calls[0])
        self.assertNotIn("::", result.stdout)

    def test_timed_out_attempt_is_retried(self):
        # Aspire stops a download at the limit it is given, then the command exits with 1.
        result, calls = self.prepare(["echo 'error ASPIRE009: The command timed out'; exit 1", "exit 0"])

        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(2, len(calls))
        self.assertEqual(calls[0], calls[1])
        self.assertIn("error ASPIRE009: The command timed out", result.stdout)
        self.assertIn("::warning::Attempt 1 of 3 to prepare the Aspire CLI bundle failed (exit 1, limit 180s)", result.stdout)
        self.assertNotIn("::error::", result.stdout)

    def test_repeated_failure_stops_the_step(self):
        result, calls = self.prepare(["exit 1", "exit 1", "exit 42"])

        self.assertEqual(42, result.returncode)
        self.assertEqual(3, len(calls))
        self.assertIn("::warning::Attempt 1 of 3", result.stdout)
        self.assertIn("::warning::Attempt 2 of 3", result.stdout)
        self.assertIn("::error::Failed to prepare the Aspire CLI bundle after 3 attempts (exit 42,", result.stdout)


if __name__ == "__main__":
    unittest.main()
