import hashlib
import io
import json
import tarfile
import unittest
from unittest.mock import patch

import published
from published import refuse_hidden_break, reusable

SOURCE = {"Cargo.toml": "[package]", "src/lib.rs": "pub trait Provider {}", "README.md": "An engine"}


def archive(files, version="0.3.0"):
    result = io.BytesIO()
    with tarfile.open(fileobj=result, mode="w:gz") as tar:
        for name, text in files.items():
            member = tarfile.TarInfo(f"gesta-iac-{version}/{name}")
            member.size = len(text.encode())
            tar.addfile(member, io.BytesIO(text.encode()))
    return result.getvalue()


def cloudflare(version, engine, yanked=False):
    # A dev dependency of the same name must not answer for the real one.
    deps = [dict(name="gesta-iac", req="^9.0.0", kind="dev"), dict(name="gesta-core", req="=0.3.0", kind="normal"),
            dict(name="gesta-iac", req=engine, kind="normal")]
    return dict(name="gesta-iac-cloudflare", vers=version, yanked=yanked, deps=deps)


class PublishedTests(unittest.TestCase):
    def setUp(self):
        self.index = {}
        self.archives = {}
        self.enterContext(patch.object(published, "get", self.get))

    def get(self, host, path):
        if host == "index.crates.io":
            entries = self.index.get(path.removeprefix("/ge/st/"))
            return entries and "\n".join(map(json.dumps, entries)).encode()
        self.assertEqual(host, "static.crates.io")
        return self.archives.get(path)

    def publish(self, files, version="0.3.0", yanked=False):
        data = archive(files, version)
        entry = dict(name="gesta-iac", vers=version, cksum=hashlib.sha256(data).hexdigest(), yanked=yanked)
        self.index.setdefault("gesta-iac", []).append(entry)
        self.archives[f"/crates/gesta-iac/gesta-iac-{version}.crate"] = data
        return data, entry

    def test_a_new_version_is_staged(self):
        self.assertIsNone(reusable("0.3.0", archive(SOURCE)))
        self.publish(SOURCE, "0.2.0")
        self.assertIsNone(reusable("0.3.0", archive(SOURCE)))

    def test_an_unchanged_version_keeps_its_published_archive(self):
        # The commit, the lockfile and the manifest before normalizing differ from one package to the next.
        generated = {".cargo_vcs_info.json", "Cargo.lock", "Cargo.toml.orig"}
        found = self.publish(SOURCE | dict.fromkeys(generated, "then"))
        self.assertEqual(reusable("0.3.0", archive(SOURCE | dict.fromkeys(generated, "now"))), found)
        self.assertEqual(reusable("0.3.0", archive(SOURCE)), found)

    def test_any_change_to_a_published_version_is_staged(self):
        self.publish(SOURCE)
        for name, files in {
            "edited": SOURCE | {"src/lib.rs": "pub trait Provider { fn read(); }"},
            "added": SOURCE | {"src/kms.rs": ""},
            "removed": {k: v for k, v in SOURCE.items() if k != "README.md"},
            "a lockfile that is not the crate's": SOURCE | {"tests/Cargo.lock": "now"},
        }.items():
            with self.subTest(name):
                self.assertIsNone(reusable("0.3.0", archive(files)))

    def test_a_release_with_a_changed_engine_needs_its_new_version(self):
        # release-plz does not see every change: an inherited rust-version, or a dev dependency's.
        found = self.publish(SOURCE)
        edited = archive(SOURCE | {"Cargo.toml": '[package]\nrust-version = "1.92"'})
        with self.assertRaisesRegex(ValueError, "gesta-iac 0.3.0 is published with other contents"):
            reusable("0.3.0", edited, releasing=True)
        self.assertEqual(reusable("0.3.0", archive(SOURCE), releasing=True), found)
        self.assertIsNone(reusable("0.3.1", edited, releasing=True))

    def test_a_download_must_match_the_index(self):
        self.publish(SOURCE)
        path = "/crates/gesta-iac/gesta-iac-0.3.0.crate"
        for data in (archive(SOURCE | {"src/lib.rs": "other"}), None):
            with self.subTest(missing=data is None), self.assertRaisesRegex(ValueError, "index"):
                self.archives[path] = data
                reusable("0.3.0", data or archive(SOURCE))

    def test_a_yanked_version_cannot_be_released_again(self):
        self.publish(SOURCE, yanked=True)
        with self.assertRaisesRegex(ValueError, "yanked"):
            reusable("0.3.0", archive(SOURCE))

    def test_a_break_in_the_engine_needs_a_breaking_shared_version(self):
        self.index["gesta-iac-cloudflare"] = [cloudflare("0.2.0", "=0.2.0"), cloudflare("0.3.0", "^0.3.0")]
        with self.assertRaisesRegex(ValueError, "0.4.0"):
            refuse_hidden_break("0.3.1", "0.4.0")
        for shared, engine in (("0.4.0", "0.4.0"), ("0.4.0", "0.3.0"), ("0.3.1", "0.3.1"),
                               ("0.3.1", "0.3.0"), ("1.0.0", "0.4.0")):
            with self.subTest(shared=shared, engine=engine):
                refuse_hidden_break(shared, engine)

    def test_versions_from_one_on_break_only_with_the_first_number(self):
        self.index["gesta-iac-cloudflare"] = [cloudflare("1.9.0", "^1.2.0")]
        refuse_hidden_break("1.10.0", "1.3.0")
        refuse_hidden_break("2.0.0", "2.0.0")
        with self.assertRaisesRegex(ValueError, "2.0.0"):
            refuse_hidden_break("1.10.0", "2.0.0")

    def test_the_exact_pins_before_the_split_are_read_the_same_way(self):
        self.index["gesta-iac-cloudflare"] = [cloudflare("0.1.1", "=0.1.1"), cloudflare("0.2.0", "=0.2.0")]
        refuse_hidden_break("0.3.0", "0.3.0")
        with self.assertRaises(ValueError):
            refuse_hidden_break("0.2.1", "0.3.0")

    def test_the_last_version_is_by_number_and_not_yanked(self):
        self.index["gesta-iac-cloudflare"] = [
            cloudflare("0.10.0", "^0.4.0"), cloudflare("0.9.0", "^0.3.0"), cloudflare("0.11.0", "^0.5.0", True)]
        refuse_hidden_break("0.10.1", "0.4.1")
        with self.assertRaisesRegex(ValueError, "0.11.0"):
            refuse_hidden_break("0.10.1", "0.5.0")

    def test_a_first_release_has_nothing_to_break(self):
        refuse_hidden_break("0.1.0", "0.1.0")
        self.index["gesta-iac-cloudflare"] = [cloudflare("0.1.0", "^0.1.0", True)]
        refuse_hidden_break("0.1.0", "0.2.0")
