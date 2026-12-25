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
gesta-iac = "=0.1.0"
gesta-memory = "=0.1.1"
other = "=0.1.0"
'''
        pinned = pin_example(manifest, "0.2.0", "0.1.5")
        self.assertEqual(pinned, '''[workspace.dependencies]
first-domain = { path = "domain" }
gesta-core = "=0.2.0"  # keep the comment
gesta-iac = "=0.1.5"
gesta-memory = "=0.2.0"
other = "=0.1.0"
''')
        self.assertEqual(pin_example(pinned, "0.2.0", "0.1.5"), pinned)

    def test_never_commit_a_partial_update_or_change_another_table(self):
        for extra in ('gesta-memory = { path = "../memory" }',
                      '[workspace.metadata]\ngesta-extra = "=0.1.0"'):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                pin_example('[workspace.dependencies]\ngesta-core = "=0.1.0"\n' + extra, "0.2.0", "0.2.0")

    def test_the_engine_moves_only_with_its_own_version(self):
        manifest = '[workspace.dependencies]\ngesta-iac = "=0.1.0"\ngesta-iac-cloudflare = "=0.1.0"\n'
        for own in ("0.1.0", "0.1.1", "0.3.0"):
            with self.subTest(own=own):
                self.assertEqual(pin_example(manifest, "0.2.0", own), manifest.replace(
                    'cloudflare = "=0.1.0"', 'cloudflare = "=0.2.0"').replace(
                    'iac = "=0.1.0"', f'iac = "={own}"'))
        with self.assertRaises(ValueError):
            pin_example(manifest, "0.2.0", "0.3.0-rc1")

    def test_a_release_branch_is_read_at_one_commit(self):
        head = "a" * 40
        files = {
            "Cargo.toml": '[workspace.package]\nversion = "0.2.0"\n',
            "crates/gesta-iac/Cargo.toml": '[package]\nname = "gesta-iac"\nversion = "0.1.5"\n',
            EXAMPLE: '[workspace.dependencies]\ngesta-core = "=0.1.0"\ngesta-iac = "=0.1.0"\n',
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
            EXAMPLE, '[workspace.dependencies]\ngesta-core = "=0.2.0"\ngesta-iac = "=0.1.5"\n'))
