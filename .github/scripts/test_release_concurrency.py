"""Guard the serial, multi-run queues of the release and release draft workflows."""

from pathlib import Path
import unittest


WORKFLOWS = Path(__file__).resolve().parents[1] / 'workflows'


class ReleaseConcurrencyTests(unittest.TestCase):
    def assert_queue(self, file, group):
        workflow = (WORKFLOWS / file).read_text(encoding='utf-8')
        concurrency = workflow.split('\nconcurrency:\n', 1)[1].split('\njobs:', 1)[0]
        self.assertRegex(concurrency, rf'(?m)^  group: {group}$')
        self.assertRegex(concurrency, r'(?m)^  cancel-in-progress: false$')
        self.assertRegex(concurrency, r'(?m)^  queue: max$')

    def test_release_tags_share_a_queue_that_retains_pending_runs(self):
        self.assert_queue('release.yml', 'nuget-release')

    def test_a_late_ci_run_does_not_cancel_the_draft_update_of_a_newer_one(self):
        self.assert_queue('release-draft.yml', 'release-draft')
