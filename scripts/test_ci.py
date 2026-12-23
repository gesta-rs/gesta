import os
import subprocess
import unittest
from unittest.mock import patch

import ci


class PlanTests(unittest.TestCase):
    def setUp(self):
        self.parents = ['a' * 40, 'b' * 40]
        self.commit = 'c' * 40
        self.tree = 'd' * 40
        self.enterContext(patch.dict(os.environ, GITHUB_SHA=self.commit))
        self.run = dict(conclusion='success', display_title='CI ' + self.commit,
                        head_repository=dict(full_name='gesta-rs/gesta'))
        self.merge = dict(tree=dict(sha=self.tree), parents=[dict(sha=p) for p in self.parents])
        self.lookup = self.enterContext(patch.object(ci, 'api'))
        self.metadata = self.enterContext(patch.object(ci, 'release_only', return_value=True))

    def plan(self, event='push', parents=None):
        self.lookup.side_effect = [dict(workflow_runs=[self.run]), self.merge]
        return ci.plan(event, self.parents if parents is None else parents, self.tree)

    def test_matching_merge_reuses_only_the_verified_tree(self):
        self.assertEqual(self.plan(), 'reuse')
        self.merge['tree']['sha'] = 'e' * 40
        self.assertEqual(self.plan(), 'full')
        self.merge['tree']['sha'] = self.tree
        self.merge['parents'].reverse()
        self.assertEqual(self.plan(), 'full')

    def test_no_evidence_or_no_merge_requires_full_checks(self):
        for event in ('schedule', 'workflow_dispatch'):
            self.assertEqual(self.plan(event), 'full')
        for parents in ([], self.parents[:1], self.parents * 2):
            self.assertEqual(self.plan(parents=parents), 'full')
        self.lookup.assert_not_called()
        for error in (dict(workflow_runs=[]), subprocess.CalledProcessError(1, 'gh')):
            self.lookup.side_effect = [error]
            self.assertEqual(ci.plan('push', self.parents, self.tree), 'full')

    def test_untrusted_or_stale_run_does_not_authorize_reuse(self):
        for override in (dict(head_repository=dict(full_name='fork/gesta')), dict(display_title='old workflow'),
                         dict(conclusion='cancelled'), dict(conclusion='failure'), dict(conclusion=None)):
            with self.subTest(override=override), patch.dict(self.run, override):
                self.assertEqual(self.plan(), 'full')

    def test_release_metadata_requires_green_base_and_no_source_change(self):
        self.run.update(head_branch='main', display_title='CI ' + self.parents[0])
        self.assertEqual(self.plan('pull_request'), 'release')
        self.run['head_branch'] = 'other'
        self.assertEqual(self.plan('pull_request'), 'full')
        self.run['head_branch'] = 'main'
        self.run['display_title'] = 'CI ' + self.commit
        self.assertEqual(self.plan('pull_request'), 'full')
        self.run['display_title'] = 'CI ' + self.parents[0]
        self.run['conclusion'] = 'failure'
        self.assertEqual(self.plan('pull_request'), 'full')
        self.run['conclusion'] = 'success'
        self.metadata.return_value = False
        self.assertEqual(self.plan('pull_request'), 'full')
