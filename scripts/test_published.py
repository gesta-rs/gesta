import json
import unittest
from unittest.mock import patch

import published
from published import refuse_hidden_break


def cloudflare(version, engine, yanked=False):
    # A dev dependency of the same name must not answer for the real one.
    deps = [dict(name="gesta-iac", req="^9.0.0", kind="dev"), dict(name="gesta-core", req="=0.3.0", kind="normal"),
            dict(name="gesta-iac", req=engine, kind="normal")]
    return dict(name="gesta-iac-cloudflare", vers=version, yanked=yanked, deps=deps)


class PublishedTests(unittest.TestCase):
    def setUp(self):
        self.index = {}
        self.enterContext(patch.object(published, "get", self.get))

    def get(self, host, path):
        self.assertEqual(host, "index.crates.io")
        entries = self.index.get(path.removeprefix("/ge/st/"))
        return entries and "\n".join(map(json.dumps, entries)).encode()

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
