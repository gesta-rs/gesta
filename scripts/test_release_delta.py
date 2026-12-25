from contextlib import chdir
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import ci

from release_delta import release_only


EXAMPLE = "examples/first-project/Cargo.toml"


def release(version, own="0.1.0"):
    return {
        "Cargo.toml": f'''[workspace]
members = ["crates/gesta-core", "crates/gesta-iac", "website/snippets"]
[workspace.package]
version = "{version}"
[workspace.dependencies]
gesta-core = {{ path = "crates/gesta-core", version = "={version}" }}
gesta-iac = {{ path = "crates/gesta-iac", version = "{own}" }}
other = {{ version = "=0.1.0" }}
''',
        "Cargo.lock": f'''version = 4

[[package]]
name = "gesta-core"
version = "{version}"
dependencies = ["other"]

[[package]]
name = "gesta-docs"
version = "{version}"

[[package]]
name = "gesta-iac"
version = "{own}"

[[package]]
name = "other"
version = "0.1.0"
source = "registry+https://example.org"
checksum = "1234"
''',
        EXAMPLE: f'''[workspace.dependencies]
gesta-core = "={version}"
gesta-iac = "={own}"
other = "=0.1.0"
''',
    }


def engine(version):
    return f'[package]\nname = "gesta-iac"\nversion = "{version}"\n'


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def snapshot(files):
    for name, text in files.items():
        path = Path(name)
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_text(text)
    git("add", "-A")
    return git("commit-tree", git("write-tree"), "-m", "fixture")


class ReleaseDeltaTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(chdir(self.enterContext(tempfile.TemporaryDirectory())))
        git("init", "-q")
        git("config", "user.name", "Test")
        git("config", "user.email", "test@example.org")
        self.base = snapshot({
            **release("0.1.0"),
            "crates/gesta-core/Cargo.toml": '[package]\nname = "gesta-core"\nversion.workspace = true\n',
            "crates/gesta-iac/Cargo.toml": engine("0.1.0"),
            "website/snippets/Cargo.toml": '[package]\nname = "gesta-docs"\nversion.workspace = true\n',
            "CHANGELOG.md": "Unreleased\n",
        })

    def test_plan_checks_the_merged_files_not_just_the_contributor_branch(self):
        notes = snapshot({"CHANGELOG.md": "Release 0.1.0\n"})
        merged = snapshot({"crates/gesta-core/src/lib.rs": "fn changed() {}"})
        with patch.object(ci, "successful_run", return_value=self.base):
            with patch.dict(os.environ, GITHUB_SHA=notes):
                self.assertEqual(ci.plan("pull_request", [self.base, notes], ""), "release")
            with patch.dict(os.environ, GITHUB_SHA=merged):
                self.assertEqual(ci.plan("pull_request", [self.base, notes], ""), "full")

    def test_compares_commits_not_the_checkout(self):
        notes = snapshot({"CHANGELOG.md": "First release\n"})
        bump = snapshot(release("0.2.0"))
        code = snapshot({"crates/gesta-core/src/lib.rs": "fn changed() {}"})
        self.assertTrue(release_only(self.base, notes))
        self.assertTrue(release_only(notes, bump))
        self.assertTrue(release_only(self.base, bump))
        self.assertFalse(release_only(self.base, code))
        self.assertFalse(release_only(bump, notes))
        self.assertFalse(release_only(self.base, self.base))
        self.assertFalse(release_only("0" * 40, bump))

    def test_requires_a_complete_stable_update(self):
        for version in ("0.2.0-rc1", "00.2.0", "0.0.9"):
            with self.subTest(version=version):
                self.assertFalse(release_only(self.base, snapshot(release(version))))
        for path, stale in release("0.1.0").items():
            with self.subTest(path=path):
                self.assertFalse(release_only(self.base, snapshot({**release("0.2.0"), path: stale})))

    def test_a_release_that_moves_the_engine_runs_the_full_suite(self):
        moved = {**release("0.2.0", own="0.1.1"), "crates/gesta-iac/Cargo.toml": engine("0.1.1")}
        self.assertFalse(release_only(self.base, snapshot(moved)))

    def test_the_example_must_pin_the_engine_to_its_own_version(self):
        for pin in ("=0.2.0", "=0.1.1", "0.1.0"):
            with self.subTest(pin=pin):
                files = release("0.2.0")
                files[EXAMPLE] = files[EXAMPLE].replace('gesta-iac = "=0.1.0"', f'gesta-iac = "{pin}"')
                self.assertFalse(release_only(self.base, snapshot(files)))

    def test_an_engine_that_trails_the_shared_version_does_not_hide_a_release(self):
        base = snapshot(release("0.2.0"))
        self.assertTrue(release_only(base, snapshot(release("0.3.0"))))
        # The example was already wrong before this release: check it in full.
        files = release("0.2.0")
        files[EXAMPLE] = files[EXAMPLE].replace('gesta-iac = "=0.1.0"', 'gesta-iac = "=0.2.0"')
        self.assertFalse(release_only(snapshot(files), snapshot(release("0.3.0"))))

    def test_no_other_manifest_or_lock_edits(self):
        for path, old, new in [
            ("Cargo.toml", "=0.2.0", "^0.2.0"),
            ("Cargo.toml", "=0.1.0", "=0.2.0"),
            ("Cargo.toml", 'crates/gesta-iac", version = "0.1.0"', 'crates/gesta-iac", version = "0.2.0"'),
            ("Cargo.lock", '"gesta-iac"\nversion = "0.1.0"', '"gesta-iac"\nversion = "0.2.0"'),
            ("Cargo.toml", "crates/gesta-core", "other/path"),
            ("Cargo.toml", "[workspace]", "[workspace"),
            (EXAMPLE, "=0.2.0", "=0.3.0"),
            (EXAMPLE, "=0.1.0", "=0.2.0"),
            (EXAMPLE, "[workspace.dependencies]", "# edited\n[workspace.dependencies]"),
            ("Cargo.lock", "0.1.0", "0.2.0"),
            ("Cargo.lock", "example.org", "other.org"),
            ("Cargo.lock", "1234", "5678"),
            ("Cargo.lock", '["other"]', "[]"),
            ("Cargo.lock", '"gesta-docs"\nversion = "0.2.0"', '"gesta-docs"\nversion = "0.1.0"'),
        ]:
            with self.subTest(path=path, old=old):
                files = release("0.2.0")
                files[path] = files[path].replace(old, new)
                self.assertFalse(release_only(self.base, snapshot(files)))

    def test_changelog_cannot_be_deleted_or_replaced_with_a_link_or_executable(self):
        notes = Path("CHANGELOG.md")
        notes.chmod(0o755)
        self.assertFalse(release_only(self.base, snapshot({})))
        notes.unlink()
        self.assertFalse(release_only(self.base, snapshot({})))
        notes.symlink_to("Cargo.toml")
        self.assertFalse(release_only(self.base, snapshot({})))
