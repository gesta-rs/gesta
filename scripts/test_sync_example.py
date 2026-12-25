import base64
import json
import os
import unittest
from unittest.mock import patch

import sync_example
from sync_example import EXAMPLE, pin_example


class ExampleTests(unittest.TestCase):
    def test_pin_only_workspace_gesta_dependencies(self):
        manifest = '''[workspace.dependencies]
first-domain = { path = "domain" }
gesta-core = "=0.1.0"  # keep the comment
gesta-iac = "0.1.5"
gesta-memory = "=0.1.1"
other = "=0.1.0"
'''
        pinned = pin_example(manifest, "0.2.0", "0.1.5")
        self.assertEqual(pinned, '''[workspace.dependencies]
first-domain = { path = "domain" }
gesta-core = "=0.2.0"  # keep the comment
gesta-iac = "0.1.5"
gesta-memory = "=0.2.0"
other = "=0.1.0"
''')
        self.assertEqual(pin_example(pinned, "0.2.0", "0.1.5"), pinned)

    def test_never_commit_a_partial_update_or_change_another_table(self):
        for extra in ('gesta-memory = { path = "../memory" }',
                      '[workspace.metadata]\ngesta-extra = "=0.1.0"'):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                pin_example('[workspace.dependencies]\ngesta-core = "=0.1.0"\ngesta-iac = "0.2.0"\n' + extra,
                            "0.2.0", "0.2.0")

    def test_a_release_cannot_overwrite_a_conflicting_engine_requirement(self):
        manifest = '[workspace.dependencies]\ngesta-iac-cloudflare = "=0.1.0"\n'
        for requirement in ("=0.3.0", "0.1.0", "*"):
            with self.subTest(requirement=requirement), self.assertRaisesRegex(ValueError, "gesta-iac"):
                pin_example(manifest + f'gesta-iac = "{requirement}"\n', "0.2.0", "0.3.0")

    def test_a_release_branch_is_read_at_one_commit(self):
        head = "a" * 40
        files = {
            "Cargo.toml": '[workspace.package]\nversion = "0.2.0"\n[workspace.dependencies]\ngesta-iac = "0.1.5"\n',
            EXAMPLE: '[workspace.dependencies]\ngesta-core = "=0.1.0"\ngesta-iac = "0.1.5"\n',
        }

        def read(command, text):
            if command[2].endswith("/git/ref/heads/release-plz-1"):
                return head + "\n"
            path, commit = command[2].removeprefix("repos/gesta-rs/gesta/contents/").split("?ref=")
            self.assertEqual(commit, head)
            return files[path]

        with (patch.dict(os.environ, GITHUB_REPOSITORY="gesta-rs/gesta"),
              patch.object(sync_example.subprocess, "check_output", read),
              patch.object(sync_example.subprocess, "run") as sent):
            sync_example.sync("release-plz-1")
        commit = json.loads(sent.call_args.kwargs["input"])["variables"]["input"]
        self.assertEqual(commit["expectedHeadOid"], head)
        [change] = commit["fileChanges"]["additions"]
        self.assertEqual((change["path"], base64.b64decode(change["contents"]).decode()), (
            EXAMPLE, '[workspace.dependencies]\ngesta-core = "=0.2.0"\ngesta-iac = "0.1.5"\n'))
