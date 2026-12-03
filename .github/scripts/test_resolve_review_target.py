import unittest
from unittest.mock import Mock

from resolve_review_target import resolve_target


class ReviewTargetTests(unittest.TestCase):
    def setUp(self):
        self.sha = 'a' * 40
        self.run = {'display_title': '42', 'pull_requests': [], 'head_repository': {'id': 8},
                    'head_branch': 'topic', 'head_sha': self.sha}
        self.event = {'repository': {'id': 7, 'full_name': 'example/base'}, 'workflow_run': self.run}
        self.pr = {'state': 'open', 'base': {'repo': {'id': 7}},
                   'head': {'repo': {'id': 8}, 'ref': 'topic', 'sha': self.sha}}
        self.fetch = Mock(return_value=self.pr)

    def test_fork_without_association(self):
        self.assertEqual(resolve_target(self.event, self.fetch), ('42', self.sha))
        self.fetch.assert_called_once_with('repos/example/base/pulls/42')

    def test_associated_same_repository_pr(self):
        self.run.update(head_repository={'id': 7}, pull_requests=[{'number': 42}])
        self.pr['head']['repo']['id'] = 7
        self.assertEqual(resolve_target(self.event, self.fetch), ('42', self.sha))

    def test_closed_pr_or_stale_or_unrelated_signal_skips_review(self):
        for field, other in (('head_sha', 'b' * 40), ('head_branch', 'other'),
                             ('head_repository', {'id': 9}), ('pull_requests', [{'number': 43}])):
            with self.subTest(field=field):
                event = dict(self.event, workflow_run=dict(self.run, **{field: other}))
                self.assertIsNone(resolve_target(event, self.fetch))
        self.pr['state'] = 'closed'
        self.assertIsNone(resolve_target(self.event, self.fetch))

    def test_invalid_hint_rejected_before_lookup(self):
        self.run['display_title'] = '42\nsha=bogus'
        with self.assertRaises(ValueError):
            resolve_target(self.event, self.fetch)
        self.fetch.assert_not_called()

    def test_manual_recovery_pins_current_head(self):
        del self.event['workflow_run']
        self.event['inputs'] = {'pr_number': '42'}
        self.assertEqual(resolve_target(self.event, self.fetch), ('42', self.sha))
