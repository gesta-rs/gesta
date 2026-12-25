import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch

import publish


VERSION = "0.1.0"
COMMIT = "c" * 40
OWNER = "nrf110"
FIRST, SECOND = "gesta-macros", "gesta-core"


def archive(name, package=None, version=VERSION):
    manifest = f'[package]\nname = "{package or name}"\nversion = "{version}"\n'.encode()
    result = io.BytesIO()
    with tarfile.open(fileobj=result, mode="w:gz") as tar:
        member = tarfile.TarInfo(f"{name}-{version}/Cargo.toml")
        member.size = len(manifest)
        tar.addfile(member, io.BytesIO(manifest))
    return result.getvalue()


class Registry:
    """A release can reach the API before the sparse index sees the version."""

    def __init__(self):
        self.owners = {}
        self.versions = {}
        self.index = {}
        self.delay = {}
        self.sent = []
        self.failures = []

    def send(self, crate):
        name = crate.name
        if name == SECOND and self.delay.get(FIRST, 0):
            raise AssertionError("dependent sent before its dependency resolved")
        self.sent.append(name)
        self.owners.setdefault(name, [OWNER])
        self.versions[name] = dict(crate=name, num=crate.version, yanked=False, checksum=crate.checksum)
        self.index[name] = dict(name=name, vers=crate.version, yanked=False, cksum=crate.checksum)

    def request(self, host, path):
        if self.failures:
            status, retry = self.failures.pop(0)
            return status, retry, b'private'
        if host == "index.crates.io":
            name = path.removeprefix("/ge/st/")
            if name in self.index:
                if self.delay.get(name, 0):
                    self.delay[name] -= 1
                else:
                    return 200, None, json.dumps(self.index[name]).encode()
        elif host == "crates.io":
            name, action = path.removeprefix("/api/v1/crates/").split("/")
            if action == "owners" and name in self.owners:
                users = [dict(login=login) for login in self.owners[name]]
                return 200, None, json.dumps(dict(users=users)).encode()
            if action == VERSION and name in self.versions:
                return 200, None, json.dumps(dict(version=self.versions[name])).encode()
        return 404, None, b''


class PublishTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.workspace = [dict(name=name, version=VERSION) for name in (FIRST, SECOND)]
        self.crates = self.stage()
        self.registry = Registry()
        self.enterContext(patch.object(publish, "https", self.registry.request))
        self.sleep = self.enterContext(patch.object(publish.time, "sleep"))

    def stage(self, second_package=None):
        entries = []
        crates = []
        for name in (FIRST, SECOND):
            data = archive(name, second_package if name == SECOND else None)
            (self.directory / f"{name}-{VERSION}.crate").write_bytes(data)
            checksum = hashlib.sha256(data).hexdigest()
            entries.append(dict(name=name, version=VERSION, sha256=checksum))
            crates.append(publish.Crate(name, VERSION, checksum))
        (self.directory / "manifest.json").write_text(json.dumps(
            dict(commit=COMMIT, version=VERSION, packages=entries)))
        return crates

    def artifacts(self, tag="v0.1.0", commit=COMMIT):
        return publish.artifacts(self.directory, tag, commit, self.workspace)

    def release(self):
        publish.verify(self.crates, OWNER, self.registry.send)

    def test_checks_whole_release_before_send(self):
        self.assertEqual(self.artifacts(), self.crates)
        with self.assertRaises(ValueError):
            self.artifacts(tag="v0.1.1")
        with self.assertRaises(ValueError):
            self.artifacts(commit="a" * 40)
        self.workspace.reverse()
        with self.assertRaises(ValueError):
            self.artifacts()
        self.workspace.reverse()
        (self.directory / f"{SECOND}-{VERSION}.crate").write_bytes(b"substitution")
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.artifacts()
        self.stage(second_package=FIRST)
        with self.assertRaisesRegex(ValueError, "wrong package"):
            self.artifacts()

    def test_each_crate_goes_out_at_its_own_version(self):
        engine, version = "gesta-iac", "0.4.2"
        data = archive(engine, version=version)
        (self.directory / f"{engine}-{version}.crate").write_bytes(data)
        path = self.directory / "manifest.json"
        manifest = json.loads(path.read_text())
        entry = dict(name=engine, version=version, sha256=hashlib.sha256(data).hexdigest())
        manifest["packages"].append(entry)
        path.write_text(json.dumps(manifest))
        self.workspace.append(dict(name=engine, version=version))
        self.assertEqual(self.artifacts(),
                         [*self.crates, publish.Crate(engine, version, entry["sha256"])])
        # The checkout says what a version should be, not the artifact.
        self.workspace[-1]["version"] = "0.4.1"
        with self.assertRaisesRegex(ValueError, "versions differ"):
            self.artifacts()

    def test_lost_response_waits_for_index_and_rerun_skips_both(self):
        def send(crate):
            self.registry.send(crate)
            if crate.name == FIRST:
                raise subprocess.CalledProcessError(1, "release-plz")

        self.registry.delay[FIRST] = 4
        publish.verify(self.crates, OWNER, send)
        self.release()
        self.assertEqual(self.registry.sent, [FIRST, SECOND])

    def test_unresolved_send_stops_and_rerun_recovers_during_index_lag(self):
        self.registry.delay[FIRST] = 1000
        with self.assertRaisesRegex(ValueError, "unresolved"):
            self.release()
        self.assertEqual(self.registry.sent, [FIRST])
        self.registry.delay[FIRST] = 2
        self.release()
        self.assertEqual(self.registry.sent, [FIRST, SECOND])

    def test_ambiguous_failure_never_repeats_send_or_advances(self):
        def fail(crate):
            self.registry.sent.append(crate.name)
            raise subprocess.CalledProcessError(1, "release-plz")

        with self.assertRaisesRegex(ValueError, "unresolved"):
            publish.verify(self.crates, OWNER, fail)
        self.assertEqual(self.registry.sent, [FIRST])
        self.assertGreater(self.sleep.call_count, 0)
        self.assertLess(self.sleep.call_count, 20)

    def test_read_only_requires_every_version_and_waits_for_index(self):
        self.registry.send(self.crates[0])
        with self.assertRaisesRegex(ValueError, SECOND):
            publish.verify(self.crates, OWNER, None)
        self.registry.send(self.crates[1])
        self.registry.delay[SECOND] = 2
        publish.verify(self.crates, OWNER, None)
        self.assertEqual(self.registry.delay[SECOND], 0)

    def test_rejects_conflicting_archive_and_yank(self):
        self.release()
        version = self.registry.versions[FIRST]
        original = version["checksum"]
        version["checksum"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.release()
        version.update(checksum=original, yanked=True)
        with self.assertRaisesRegex(ValueError, "yanked"):
            self.release()
        self.assertEqual(self.registry.sent, [FIRST, SECOND])

    def test_sparse_conflict_after_send_blocks_dependent(self):
        def send(crate):
            self.registry.send(crate)
            self.registry.index[crate.name]["cksum"] = "0" * 64

        with self.assertRaisesRegex(ValueError, "checksum"):
            publish.verify(self.crates, OWNER, send)
        self.assertEqual(self.registry.sent, [FIRST])

    def test_bad_owner_setting_cannot_claim_a_new_name(self):
        with self.assertRaisesRegex(ValueError, "owner"):
            publish.verify(self.crates, " ", self.registry.send)
        self.assertFalse(self.registry.sent)

    def test_wrong_crate_identity_is_not_a_matching_release(self):
        self.release()
        self.registry.versions[FIRST]["crate"] = "gesta_macros"
        with self.assertRaisesRegex(ValueError, "identity"):
            self.release()

    def test_conflict_late_in_release_prevents_even_first_send(self):
        self.registry.owners[SECOND] = ["other"]
        with self.assertRaisesRegex(ValueError, "owner"):
            self.release()
        self.assertFalse(self.registry.sent)

    def test_rechecks_owner_after_preflight(self):
        def send(crate):
            self.registry.send(crate)
            self.registry.owners[SECOND] = ["other"]

        with self.assertRaisesRegex(ValueError, "owner"):
            publish.verify(self.crates, OWNER, send)
        self.assertEqual(self.registry.sent, [FIRST])

    def test_unexpected_owner_blocks_send_and_skip(self):
        self.registry.owners[FIRST] = ["other"]
        with self.assertRaisesRegex(ValueError, "owner"):
            self.release()
        self.assertFalse(self.registry.sent)
        self.registry.owners[FIRST] = [OWNER]
        self.release()
        self.registry.owners[FIRST].append("other")
        with self.assertRaisesRegex(ValueError, "owner"):
            self.release()

    def test_rate_limit_is_bounded_and_honors_retry_after(self):
        self.registry.failures = [(429, "480")]
        self.release()
        self.assertTrue(any(call.args[0] >= 480 for call in self.sleep.call_args_list))
        self.registry.failures = [(429, "5")] * 20
        with self.assertRaisesRegex(ValueError, "rate limit"):
            self.release()
        self.assertEqual(self.registry.sent, [FIRST, SECOND])

    def test_http_date_and_excessive_wait(self):
        self.registry.failures = [(429, "Thu, 01 Jan 1970 00:01:40 GMT"), (429, "86400")]
        with patch.object(publish.time, "time", return_value=25):
            with self.assertRaisesRegex(ValueError, "rate limit"):
                self.release()
        self.sleep.assert_called_once_with(75)
        self.assertFalse(self.registry.sent)

    def test_refused_read_does_not_print_registry_response(self):
        self.registry.failures = [(403, None)]
        with self.assertRaisesRegex(ValueError, "403") as caught:
            self.release()
        self.assertNotIn("private", str(caught.exception))
        self.assertFalse(self.registry.sent)
