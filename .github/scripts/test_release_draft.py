import contextlib
import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import release_draft
from release_draft import ineligible, is_greater, kept_override, moves_back, owned_drafts, suggest


class SuggestVersionTests(unittest.TestCase):
    def test_one_patch_above_latest_release(self):
        self.assertEqual(suggest(["v0.1.0", "v0.1.4", "v0.2.0", "v0.1.10"]), ("0.2.1", "v0.2.0"))
        self.assertEqual(suggest(["v0.1.9", "v0.1.10"]), ("0.1.11", "v0.1.10"))

    def test_first_release(self):
        self.assertEqual(suggest([]), ("0.1.0", None))

    def test_ignores_tags_that_are_not_release_versions(self):
        tags = ["v0.2.0", "performance-evidence-555", "v9", "v1.0.0+build", "v01.0.0", "1.5.0"]
        self.assertEqual(suggest(tags), ("0.2.1", "v0.2.0"))

    def test_prerelease_suggests_the_release_it_leads_to(self):
        self.assertEqual(suggest(["v0.2.0", "v1.0.0-rc.1"]), ("1.0.0", "v1.0.0-rc.1"))
        self.assertEqual(suggest(["v1.0.0-rc.1", "v1.0.0"]), ("1.0.1", "v1.0.0"))

    def test_prerelease_precedence(self):
        tags = ["v1.0.0-alpha", "v1.0.0-alpha.1", "v1.0.0-alpha.beta", "v1.0.0-beta.2", "v1.0.0-beta.11"]
        self.assertEqual(suggest(tags), ("1.0.0", "v1.0.0-beta.11"))
        self.assertEqual(suggest(["v1.0.0-rc.1", "v1.0.0-alpha.beta"])[1], "v1.0.0-rc.1")
        self.assertEqual(suggest(["v1.0.0-2", "v1.0.0-alpha"])[1], "v1.0.0-alpha")


class OverrideTests(unittest.TestCase):
    def test_semver_precedence(self):
        ordered = [("1.10.1", "1.11.0"), ("1.9.0", "1.10.0"), ("2.0.0-rc.9", "2.0.0-rc.10"),
                   ("2.0.0-rc.1", "2.0.0"), ("1.0.0-alpha", "1.0.0-alpha.1"),
                   ("1.0.0-alpha.1", "1.0.0-beta"), ("1.0.0-1", "1.0.0-alpha"),
                   ("1.0.0-alpha.beta", "1.0.0-beta"), ("1.0.0-beta.2", "1.0.0-beta.11"),
                   ("1.0.0-BETA", "1.0.0-alpha")]
        for lower, higher in ordered:
            with self.subTest(lower=lower, higher=higher):
                self.assertTrue(is_greater(higher, lower))
                self.assertFalse(is_greater(lower, higher))
        self.assertFalse(is_greater("1.2.3", "1.2.3"))
        self.assertFalse(is_greater("1.2.3-rc.1", "1.2.3-rc.1"))

    def test_keeps_a_higher_version_set_on_the_draft(self):
        self.assertEqual(kept_override("v1.11.0", "1.10.1"), "v1.11.0")
        self.assertEqual(kept_override("v2.0.0-rc.1", "1.10.1"), "v2.0.0-rc.1")

    def test_returns_to_the_suggestion_otherwise(self):
        for tag in ("v1.10.1", "v1.10.0", "v1.10.1-rc.1", "1.11.0", "v1.11", "v01.11.0",
                    "v65535.0.0", "performance-evidence-555", ""):
            with self.subTest(tag=tag):
                self.assertIsNone(kept_override(tag, "1.10.1"))


class OwnedDraftTests(unittest.TestCase):
    MARKER = "<!-- relayer-release-draft -->"

    def release(self, id, created, draft=True, body="notes\n\n<!-- relayer-release-draft -->"):
        return {"id": id, "created_at": created, "draft": draft, "body": body}

    def test_only_marked_drafts_newest_first(self):
        pages = [[self.release(1, "2026-11-01T00:00:00Z"),
                  self.release(2, "2026-11-20T00:00:00Z", body="Performance evidence"),
                  self.release(3, "2026-11-22T00:00:00Z", draft=False),
                  self.release(4, "2026-11-10T00:00:00Z", body=None)],
                 [self.release(5, "2026-11-15T00:00:00Z")]]
        self.assertEqual(owned_drafts(pages, self.MARKER), [5, 1])

    def test_none(self):
        self.assertEqual(owned_drafts([[]], self.MARKER), [])
        self.assertEqual(owned_drafts([], self.MARKER), [])


class TargetTests(unittest.TestCase):
    """Run against a real repository: main has commits 0 to 3, and a side branch starts at commit 1."""

    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        cls.addClassCleanup(directory.cleanup)
        cls.addClassCleanup(os.chdir, os.getcwd())
        os.chdir(directory.name)
        cls.git("init", "-q")
        cls.main = [cls.commit(f"main {number}") for number in range(2)]
        cls.side = cls.commit("side")
        cls.git("checkout", "-q", cls.main[1])
        cls.main += [cls.commit(f"main {number}") for number in range(2, 4)]
        cls.git("update-ref", "refs/remotes/origin/main", cls.main[3])

    @staticmethod
    def git(*args):
        identity = ["-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"]
        return subprocess.check_output(["git", *identity, *args], text=True).strip()

    @classmethod
    def commit(cls, message):
        cls.git("commit", "-q", "--allow-empty", "-m", message)
        return cls.git("rev-parse", "HEAD")

    def tag(self, name, commit):
        self.git("update-ref", f"refs/tags/{name}", commit)
        self.addCleanup(self.git, "update-ref", "-d", f"refs/tags/{name}")

    @staticmethod
    def checks(commit, status="completed", conclusion="success"):
        return [{"check_runs": [{"name": "CI Passed", "head_sha": commit, "app": {"id": 15368},
                                 "status": status, "conclusion": conclusion}]}]

    def test_accepts_a_passed_commit_behind_the_tip_of_main(self):
        self.assertIsNone(ineligible(self.main[2], self.checks(self.main[2])))

    def test_rejects_a_commit_whose_ci_has_not_passed(self):
        commit = self.main[2]
        for pages in ([], self.checks(commit, "in_progress", None), self.checks(commit, conclusion="failure"),
                      self.checks(commit, conclusion="cancelled"), self.checks(self.main[3])):
            with self.subTest(pages=pages):
                self.assertIn("CI Passed has not succeeded", ineligible(commit, pages))

    def test_rejects_a_commit_outside_main(self):
        self.assertIn("not on main", ineligible(self.side, self.checks(self.side)))

    def test_rejects_a_released_commit_and_its_ancestors(self):
        self.tag("v0.1.0", self.main[2])
        for commit in self.main[1:3]:
            self.assertIn("already released in v0.1.0", ineligible(commit, self.checks(commit)))
        self.assertIsNone(ineligible(self.main[3], self.checks(self.main[3])))

    def test_only_version_tags_on_main_release_a_commit(self):
        self.tag("v0.1.0", self.side)
        self.tag("v9", self.main[2])
        self.tag("performance-evidence-555", self.main[2])
        self.assertIsNone(ineligible(self.main[1], self.checks(self.main[1])))

    def test_only_an_older_commit_moves_the_draft_back(self):
        self.assertTrue(moves_back(self.main[2], self.main[1]))
        self.assertFalse(moves_back(self.main[2], self.main[2]))
        self.assertFalse(moves_back(self.main[2], self.main[3]))

    def test_a_draft_target_that_is_not_a_commit_of_main_can_be_replaced(self):
        for target in ("main", "", "--help", "0" * 40, self.side):
            with self.subTest(target=target):
                self.assertFalse(moves_back(target, self.main[0]))

    def run_main(self, commit, pages):
        with tempfile.TemporaryDirectory() as directory:
            files = {name: Path(directory, name) for name in ("GITHUB_OUTPUT", "GITHUB_STEP_SUMMARY")}
            for file in files.values():
                file.touch()
            environment = {name: str(file) for name, file in files.items()} | {"TARGET_SHA": commit}
            with (mock.patch.dict(os.environ, environment), mock.patch("sys.argv", ["release_draft.py"]),
                  mock.patch.object(release_draft, "check_run_pages", return_value=pages),
                  contextlib.redirect_stdout(io.StringIO())):
                release_draft.main()
            return tuple(file.read_text(encoding="utf-8") for file in files.values())

    def test_version_comes_from_the_tested_commit_not_the_checkout(self):
        self.tag("v0.1.0", self.main[0])
        output, _ = self.run_main(self.main[1], self.checks(self.main[1]))
        self.assertEqual(output, "version=0.1.1\nprevious_tag=v0.1.0\n")

    def test_no_version_is_output_when_ci_has_not_passed(self):
        output, summary = self.run_main(self.main[1], [])
        self.assertEqual(output, "")
        self.assertIn("Leaving the draft unchanged", summary)


if __name__ == "__main__":
    unittest.main()
