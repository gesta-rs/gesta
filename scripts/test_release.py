import unittest

from release import order, validate_tag


def crate(name, deps=(), public=True):
    return dict(name=name, version="0.1.0", publish=None if public else [], dependencies=[
        dict(name=dep, kind=None, path=dep, req="=0.1.0") for dep in deps
    ])


class ReleaseTests(unittest.TestCase):
    def test_only_an_exact_stable_tag_can_release(self):
        validate_tag("v0.1.0", "0.1.0")
        for tag in ("v0.1.1", "0.1.0", "v0.1.0-rc1", "v00.1.0", "v0.1.0+build", "v0.1"):
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                validate_tag(tag, "0.1.0")
        with self.assertRaises(ValueError):
            validate_tag("v0.1.0-rc1", "0.1.0-rc1")

    def test_runtime_dependency_precedes_the_provider(self):
        packages = [crate("gesta-iac-cloudflare"), crate("gesta-state-worker", ["gesta-state"]),
                    crate("gesta-state"), crate("bank-worker", public=False)]
        self.assertEqual(order(packages, "0.1.0"),
                         ["gesta-state", "gesta-state-worker", "gesta-iac-cloudflare"])

    def test_versioned_dev_dependency_resolves_before_cargo_verifies_package(self):
        suite = crate("gesta-conformance", ["gesta-client"])
        suite["dependencies"][0]["kind"] = "dev"
        self.assertEqual(order([suite, crate("gesta-client")], "0.1.0"),
                         ["gesta-client", "gesta-conformance"])

    def test_missing_runtime_worker_is_not_an_implicit_public_package(self):
        with self.assertRaisesRegex(ValueError, "gesta-state-worker"):
            order([crate("gesta-iac-cloudflare")], "0.1.0")

    def test_private_or_unpinned_dependencies_cannot_escape(self):
        app = crate("gesta-core", ["gesta-macros"])
        macros = crate("gesta-macros", public=False)
        app["dependencies"][0]["optional"] = True
        with self.assertRaisesRegex(ValueError, "gesta-macros"):
            order([app, macros], "0.1.0")
        macros["publish"] = None
        app["dependencies"][0]["req"] = "^0.1.0"
        with self.assertRaisesRegex(ValueError, "gesta-macros"):
            order([app, macros], "0.1.0")

    def test_mixed_versions_and_cycles_are_refused(self):
        with self.assertRaises(ValueError):
            order([crate("gesta-state")], "0.2.0")
        with self.assertRaises(ValueError):
            order([crate("a", ["b"]), crate("b", ["a"])], "0.1.0")
