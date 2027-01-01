from http.client import HTTPConnection
from pathlib import Path
import tempfile
import tomllib
import unittest
from urllib.parse import urlsplit

from rehearse import registry

from release import engine_requirement, order, release_names, validate_tag


def crate(name, deps=(), public=True, version="0.1.0"):
    return dict(name=name, version=version, publish=None if public else [], dependencies=[
        dict(name=dep, kind=None, path=dep, req="=0.1.0")
        for dep in deps
    ])


class ReleaseTests(unittest.TestCase):
    def test_only_an_exact_stable_tag_can_release(self):
        validate_tag("v0.1.0", "0.1.0")
        for tag in ("v0.1.1", "0.1.0", "v0.1.0-rc1", "v00.1.0", "v0.1.0+build", "v0.1"):
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                validate_tag(tag, "0.1.0")
        with self.assertRaises(ValueError):
            validate_tag("v0.1.0-rc1", "0.1.0-rc1")

    def test_engine_alpha_cannot_enter_a_stable_release(self):
        with self.assertRaisesRegex(ValueError, "stable release tag"):
            engine_requirement({"dependencies": {"gesta-iac": "0.5.0-alpha.1"}})

    def test_worker_and_client_precede_state_init(self):
        packages = [crate("gesta-state-cloudflare", ["gesta-iac-cloudflare", "gesta-state-client"]),
                    crate("gesta-iac-cloudflare"), crate("gesta-state-client", ["gesta-state"]),
                    crate("gesta-state-worker", ["gesta-state"]), crate("gesta-state"),
                    crate("bank-worker", public=False)]
        names = order(packages, "0.1.0", "0.4.0")
        self.assertEqual(set(names), {p["name"] for p in packages if p["publish"] != []})
        for dep in ("gesta-state-worker", "gesta-state-client", "gesta-iac-cloudflare"):
            self.assertLess(names.index(dep), names.index("gesta-state-cloudflare"))

    def test_native_and_memory_share_one_sqlite_package_before_either_host(self):
        members = ["crates/gesta-deploy-native", "crates/gesta-native", "crates/gesta-memory",
                   "crates/gesta-sqlite", "crates/gesta-host", "crates/gesta-conformance",
                   "crates/gesta-conformance/native", "examples/bank/bank-native"]
        packages = [crate("gesta-deploy-native", ["gesta-native"]),
                    crate("gesta-native", ["gesta-sqlite"]),
                    crate("gesta-memory", ["gesta-sqlite"]),
                    crate("gesta-sqlite", ["gesta-host"]), crate("gesta-host"),
                    crate("gesta-conformance"), crate("gesta-conformance-native", public=False),
                    crate("bank-native", public=False)]
        names = order(packages, "0.1.0", "0.4.0")
        self.assertEqual(set(names), release_names({"members": members}))
        for host in ("gesta-memory", "gesta-native"):
            self.assertLess(names.index("gesta-sqlite"), names.index(host))
        self.assertLess(names.index("gesta-native"), names.index("gesta-deploy-native"))

    def test_versioned_dev_dependency_resolves_before_cargo_verifies_package(self):
        suite = crate("gesta-conformance", ["gesta-client"])
        suite["dependencies"][0]["kind"] = "dev"
        self.assertEqual(order([suite, crate("gesta-client")], "0.1.0", "0.3.0"),
                         ["gesta-client", "gesta-conformance"])

    def test_missing_runtime_worker_is_not_an_implicit_public_package(self):
        with self.assertRaisesRegex(ValueError, "gesta-state-worker"):
            order([crate("gesta-state-cloudflare")], "0.1.0", "0.4.0")

    def test_private_or_unpinned_dependencies_cannot_escape(self):
        app = crate("gesta-core", ["gesta-macros"])
        macros = crate("gesta-macros", public=False)
        app["dependencies"][0]["optional"] = True
        with self.assertRaisesRegex(ValueError, "gesta-macros"):
            order([app, macros], "0.1.0", "0.3.0")
        macros["publish"] = None
        app["dependencies"][0]["req"] = "^0.1.0"
        with self.assertRaisesRegex(ValueError, "gesta-macros"):
            order([app, macros], "0.1.0", "0.3.0")

    def test_mixed_versions_and_cycles_are_refused(self):
        with self.assertRaises(ValueError):
            order([crate("gesta-state")], "0.2.0", "0.3.0")
        with self.assertRaises(ValueError):
            order([crate("a", ["b"]), crate("b", ["a"])], "0.1.0", "0.3.0")

    def test_rehearsal_fetches_engine_from_crates_io_but_never_substitutes_a_missing_release(self):
        with tempfile.TemporaryDirectory() as temp:
            home = Path(temp)
            with registry(home, home, {"gesta-iac-cloudflare"}):
                config = tomllib.loads((home / "config.toml").read_text())
                url = urlsplit(config["source"]["rehearsal"]["registry"])
                client = HTTPConnection(url.netloc, timeout=5)
                for path, host in [("/ge/st/gesta-iac", "index.crates.io"),
                                   ("/crates/gesta-iac/gesta-iac-0.3.1.crate", "static.crates.io")]:
                    client.request("GET", path)
                    with client.getresponse() as response:
                        self.assertEqual(response.status, 302)
                        self.assertEqual(response.getheader("Location"), f"https://{host}{path}")
                client.request("GET", "/ge/st/gesta-iac-cloudflare")
                with client.getresponse() as response:
                    self.assertEqual(response.status, 404)
                client.close()

    def test_provider_requires_the_external_engine_by_range(self):
        provider = crate("gesta-iac-cloudflare")
        engine = dict(name="gesta-iac", kind=None, source="registry+https://example.org", req="^0.3.0")
        provider["dependencies"].append(engine)
        members = [provider]
        self.assertEqual(order(members, "0.1.0", "0.3.0"), ["gesta-iac-cloudflare"])
        for change in (dict(req="=0.3.0"), dict(req="^0.2.0"), dict(req="*"),
                       dict(source="git+https://example.org"), dict(source=None, path="../engine")):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "gesta-iac "):
                provider["dependencies"] = [engine | change]
                order(members, "0.1.0", "0.3.0")
