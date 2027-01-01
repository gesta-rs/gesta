"""Run the installation example outside the checkout, against staged or published crates."""

import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import tempfile
from threading import Thread
import tomllib
from urllib.parse import urlsplit

from release import ENGINE, ROOT, packages, stage
from state_graph import CLIENT, DEPLOY, MIGRATIONS, NAMED, NATIVE_TARGET, PROVIDER, check_graph


class Registry(BaseHTTPRequestHandler):
    """Serve only staged Gesta crates. Cargo fetches all other packages from crates.io."""

    def log_message(self, *args):
        pass

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/config.json":
            data = json.dumps({"dl": f"{self.server.url}/crates/{{crate}}/{{crate}}-{{version}}.crate"}).encode()
        elif (match := re.fullmatch(r"/ge/st/(gesta-[a-z-]+)", path)) and match[1] in self.server.names:
            file = self.server.directory / "index/ge/st" / match[1]
            if not file.is_file():
                return self.send_error(404)
            data = file.read_bytes() + b"\n"
        elif (match := re.fullmatch(r"/crates/(gesta-[a-z-]+)/(\1-[0-9.]+\.crate)", path)) and match[1] in self.server.names:
            file = self.server.directory / match[2]
            if not file.is_file():
                return self.send_error(404)
            data = file.read_bytes()
        else:
            host = "static.crates.io" if path.startswith("/crates/") else "index.crates.io"
            self.send_response(302)
            self.send_header("Location", f"https://{host}{path}")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("ETag", '"staged"')
        self.end_headers()
        self.wfile.write(data)


class Endpoint(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, value):
        data = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class Projection(Endpoint):
    status = {"stopped": 0, "lanes": []}

    def do_GET(self):
        if self.path != "/_gesta/projection/Example":
            return self.send_error(404)
        if self.headers.get("Authorization") != "Bearer rehearsal":
            return self.send_error(401)
        self.reply(self.status)


class Inventory(Endpoint):
    """A remote-only stage. No Worker or account is needed to run the URL binary."""

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/v1/version":
            reply = {"protocol": 1}
        elif self.headers.get("Authorization") != "Bearer rehearsal":
            return self.send_error(401)
        elif path == "/v1/stages":
            reply = {"stages": [{"stack": "external", "stage": "inventory"}]}
        elif path == "/v1/s/external/inventory/summary":
            reply = {"rows": 2, "holder": None, "expires_at": None, "moved": None}
        else:
            return self.send_error(404)
        self.reply(reply)


@contextmanager
def serving(handler):
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        server.url = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def registry(directory, home, names):
    if not directory:
        yield
        return
    with serving(Registry) as server:
        server.directory = directory
        server.names = names
        (home / "config.toml").write_text(
            '[source.crates-io]\nreplace-with = "rehearsal"\n'
            f'[source.rehearsal]\nregistry = "sparse+{server.url}/"\n')
        yield


def standalone(work, workspace, env, provider_source, dev):
    version = workspace["package"]["version"]
    minimum = workspace["package"]["rust-version"]
    engine = workspace["dependencies"][ENGINE]
    runtime = 'tokio = { version = "1", features = ["rt", "macros"] }\n'

    def build(name, source, dependencies, root, build_env=env):
        project = work / name
        src = project / "src"
        src.mkdir(parents=True)
        (project / "Cargo.toml").write_text(
            f'[package]\nname="{name}"\nversion="0.0.0"\nedition="2024"\nrust-version="{minimum}"\n'
            '[workspace]\n[dependencies]\n' + dependencies)
        shutil.copyfile(ROOT / "scripts" / source, src / "main.rs")
        if root in (PROVIDER, NAMED):
            shutil.copytree(provider_source / "tests/support", src / "support")
        print(f"Building standalone {name}", flush=True)
        subprocess.run(["cargo", "build"], cwd=project, env=build_env, check=True)
        if root:
            check_graph(root, project, build_env)
        return Path(build_env["CARGO_TARGET_DIR"]) / "debug" / name

    # A separate workspace keeps the Worker and Memory out of the native application's graph.
    native = build("native-booking", "native_booking.rs", runtime +
                   'first-domain={path="../first-project/domain"}\n'
                   f'gesta-host="={version}"\ngesta-native="={version}"\n{NATIVE_TARGET}="={version}"\n',
                   NATIVE_TARGET)
    native_env = env | {"GESTA_TOKEN_KEY": secrets.token_urlsafe(32)}
    for phase in ("book", "resume"):
        subprocess.run([native, phase], cwd=work / "native-booking", env=native_env,
                       check=True, timeout=30)

    account = (runtime + f'{ENGINE}="{engine}"\n{PROVIDER}="={version}"\n{MIGRATIONS}="={version}"\n'
               'base64="0.23"\nfutures-util="0.3"\nserde_json="1"\npollster="1"\n')
    local = build("local-provider", "local_provider.rs", account, PROVIDER)
    subprocess.run([local], cwd=work / "local-provider", env=env, check=True)
    subprocess.run([local, "dev", "--stage", "check", "--render-only"],
                   cwd=work / "local-provider", env=env, check=True)
    named = build("named-state", "named_state.rs", account + f'{NAMED}="={version}"\n', NAMED)
    subprocess.run([named], cwd=work / "named-state", env=env, check=True)
    admin = build("portable-admin", "portable_admin.rs", runtime + f'{DEPLOY}="={version}"\n', DEPLOY)
    with serving(Projection) as service:
        status = subprocess.check_output([admin, "projection", "status", "Example", "--url", service.url],
                                         cwd=work / "portable-admin", env=env | {"GESTA_ADMIN": "rehearsal"})
        if json.loads(status) != Projection.status:
            raise ValueError("portable admin did not report the explicit endpoint's projection")
    url = build("url-state", "url_state.rs", runtime +
                f'{ENGINE}="{engine}"\n{CLIENT}="={version}"\n[features]\nlegacy=[]\n', CLIENT)
    with serving(Inventory) as service:
        listing = subprocess.check_output([url, "state", "list", "--state", service.url, "--stage", "check"],
                                          cwd=work / "url-state", env=env | {"GESTA_STATE_TOKEN": "rehearsal"})
        if b"external/inventory" not in listing:
            raise ValueError("URL consumer did not list the remote stage")
    if dev:
        # Bypass the staged registry, which deliberately serves only the proposed versions.
        build("old-state", "url_state.rs", runtime +
              'gesta-iac="0.3.0"\ngesta-iac-cloudflare="=0.3.0"\n[features]\ndefault=["legacy"]\nlegacy=[]\n',
              None, env | {"CARGO_HOME": str(work / "old-cargo")})


def consumer(work, directory, dev, *, m32=False):
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]
    minimum = workspace["package"]["rust-version"]
    version = workspace["package"]["version"]
    engine = workspace["dependencies"][ENGINE]
    release = packages(m32=m32)
    if m32:
        directory = work / "m32-packages"
        stage(directory, False, release, version)
    names = {p["name"] for p in release}
    if directory:
        from publish import artifacts
        commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        artifacts(directory, f"v{version}", commit, release)
    home = work / "cargo"
    home.mkdir()
    app = work / "first-project"
    shutil.copytree(ROOT / "examples/first-project", app, ignore=shutil.ignore_patterns(
        "Cargo.lock", "target", "build", "node_modules", ".env*", ".gesta", ".wrangler", ".dev.vars*"))
    if m32:
        # The downloadable example still targets the stable Cloudflare provider.
        manifest = app / "Cargo.toml"
        source = manifest.read_text()
        old = tomllib.loads(source)["workspace"]["dependencies"][ENGINE]
        manifest.write_text(source.replace(f'{ENGINE} = "{old}"', f'{ENGINE} = "{engine}"'))
    env = {k: v for k, v in os.environ.items() if not k.startswith(
        ("CLOUDFLARE_", "GESTA_", "CARGO_REGISTR", "CARGO_TARGET_DIR", "FIRST_"))}
    env.update(CARGO_HOME=str(home), CARGO_PROFILE_DEV_DEBUG="0", CARGO_PROFILE_TEST_DEBUG="0",
               RUSTUP_TOOLCHAIN=f"{minimum}.0", CARGO_TERM_QUIET="true")

    def cargo(*args, cwd=app, capture=False):
        print("cargo", *args, flush=True)
        return subprocess.run(["cargo", *args], cwd=cwd, env=env, check=True,
                              stdout=subprocess.PIPE if capture else None).stdout

    with registry(directory, home, names):
        cargo("test", "-p", "first-domain")
        cargo("check", "-p", "first-worker", "--target", "wasm32-unknown-unknown")
        cargo("build", "-p", "first-infra")
        # Also resolve packages the example does not need, including the Worker that state init fetches.
        probe = work / "probe"
        (probe / "src").mkdir(parents=True)
        (probe / "Cargo.toml").write_text(
            f'[package]\nname="consumer"\nversion="0.0.0"\nedition="2024"\nrust-version="{minimum}"\n'
            f'[workspace]\n[dependencies]\n{ENGINE}="{engine}"\n'
            + ''.join(f'{n}="={version}"\n' for n in sorted(names)))
        shutil.copyfile(ROOT / "scripts/state_bundle.rs", probe / "src/main.rs")
        metadata = json.loads(cargo("metadata", "--format-version=1", cwd=probe, capture=True))
        found = [p for p in metadata["packages"] if p["name"].startswith("gesta-")]
        # Each once: a second gesta-iac would mean two crates that ask for different versions of it.
        if sorted(p["name"] for p in found) != sorted(names | {ENGINE}) or any(
                (p["name"] in names and p["version"] != version) or
                (m32 and p["name"] == ENGINE and p["version"] != engine) or
                not (p["source"] or "").startswith("registry+") or
                not Path(p["manifest_path"]).is_relative_to(home) for p in found):
            raise ValueError("consumer did not resolve the exact release set from the registry")
        env["CARGO_TARGET_DIR"] = str(app / "target")
        provider = next(p for p in found if p["name"] == PROVIDER)
        standalone(work, workspace, env, Path(provider["manifest_path"]).parent, dev)
        cargo("check", "--features", "gesta-memory/postgres,gesta-native/postgres,gesta-cloudflare/postgres",
              cwd=probe)
        cargo("check", "-p", "first-worker", "--features", "gesta-cloudflare/postgres",
              "--target", "wasm32-unknown-unknown")
        state = next(p for p in found if p["name"] == "gesta-state")
        state_tests = work / "crates/gesta-state"
        shutil.copytree(Path(state["manifest_path"]).parent, state_tests)
        fixtures = Path("docs/superpowers/fixtures/m32-1/v9")
        shutil.copytree(ROOT / fixtures, work / fixtures)
        cargo("test", cwd=state_tests)
        if dev:
            from smoke import smoke
            cargo("build", cwd=probe)
            del env["CARGO_TARGET_DIR"]
            smoke(app, work, env)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--staged", type=Path)
    source.add_argument("--published", action="store_true")
    source.add_argument("--m32", action="store_true", help="stage temporary M32 packages against the published engine alpha")
    parser.add_argument("--dev", action="store_true", help="also run the counter, first project and state Worker locally")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="gesta-consumer-") as temp:
        consumer(Path(temp).resolve(), args.staged, args.dev, m32=args.m32)
