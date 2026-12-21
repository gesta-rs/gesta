"""Manual workerd rung for rehearse.py --dev. No Cloudflare account required."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
import secrets
import signal
import socket
import subprocess
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from release import ROOT


@contextmanager
def serve(command, cwd, env):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    proc = subprocess.Popen([*command, "--port", str(port)], cwd=cwd, env=env,
                            start_new_session=True, stdout=subprocess.DEVNULL)
    try:
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"{command[0]} exited before accepting requests")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    break
            except OSError:
                time.sleep(0.25)
        else:
            raise TimeoutError(f"{command[0]} did not start")
        yield f"http://127.0.0.1:{port}"
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()


def check_app(url, key):
    def request(path, command=None):
        headers = {"Authorization": f"Bearer {key}"}
        if command:
            headers.update({"Content-Type": "application/json", "Idempotency-Key": command})
        req = Request(url + path, data=b"{}" if command else None, headers=headers)
        with urlopen(req, timeout=30) as response:
            return response.status, json.load(response)

    view = "/view/Availability/A1"
    command = "/cmd/Seat/A1/Book"
    if request(view) != (200, {"version": 0, "state": True}):
        raise ValueError("seat was not initially available")
    code, result = request(command, "book-a1")
    if code != 200 or result["outcome"] != "accepted" or result["receipt"]["version"] != 1:
        raise ValueError("booking was not accepted")
    expected = result | {"receipt": result["receipt"] | {"duplicate": True}}
    if request(command, "book-a1") != (code, expected):
        raise ValueError("retry returned a different receipt")
    after = urlencode({"after": result["receipt"]["token"]})
    for _ in range(10):
        code, state = request(f"{view}?{after}")
        if code != 202:
            break
    if code != 200 or state != {"version": 1, "state": False}:
        raise ValueError("availability did not catch up")
    try:
        request(command, "book-again")
    except HTTPError as err:
        if err.code != 422:
            raise
    else:
        raise ValueError("a second booking succeeded")
    print("dev: booking, retry, consistent read and rejection passed", flush=True)


def build_state(binary, work, env):
    def build(name, **extra):
        subprocess.run([binary, work / name], cwd=work, env=env | extra, check=True)

    def refuse(name, reason, **extra):
        result = subprocess.run([binary, work / name], cwd=work, stderr=subprocess.PIPE,
                                env=env | extra | {"CARGO_NET_OFFLINE": "true"}, text=True)
        if result.returncode == 0 or reason not in result.stderr or (work / name).exists():
            raise ValueError(f"{name}: expected {reason}, got {result.stderr[-500:]}")
        print(f"{name}: rejected at {reason}", flush=True)

    empty = work / "empty-cache"
    empty.mkdir()
    refuse("unavailable", "cargo metadata could not resolve", CARGO_HOME=str(empty))
    build("build")
    # Both builders must be able to finish from the same read-only source cache.
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(build, name, CARGO_NET_OFFLINE="true") for name in ("a", "b")]
        for future in futures:
            future.result()
    for name in ("a", "b"):
        if not (work / name / "index.js").is_file():
            raise ValueError("offline build lost its bundle")
    refuse("failed", "worker-build failed", CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_LINKER=str(work / "missing-linker"))
    build("checkout", GESTA_STATE_WORKER_DIR=str(ROOT / "crates/gesta-state-worker"))


def smoke(app, work, env):
    env = env | dict(CI="1", WRANGLER_SEND_METRICS="false", X_LOCAL_OBSERVABILITY="false")
    key = secrets.token_urlsafe(32)
    binaries = app / "target/debug"
    with serve([binaries / "first-infra", "dev", "--stage", "check"], app,
               env | {"FIRST_ACCESS_KEY": key}) as url:
        check_app(url, key)
    build_state(binaries / "consumer", work, env)
    # Reuse the local bindings but serve the bundle as built by state init, without rebuilding.
    config = (ROOT / "crates/gesta-state-worker/wrangler.toml").read_text()
    (work / "wrangler.toml").write_text(config.split("[build]")[0] + "[[durable_objects.bindings]]" +
        config.split("[[durable_objects.bindings]]", 1)[1])
    token = secrets.token_urlsafe(32)
    (work / ".dev.vars").write_text(f"GESTA_STATE_TOKEN={token}\n")
    with serve(["npx", "wrangler@4", "dev"], work, env) as url:
        subprocess.run(["cargo", "test", "--locked", "-p", "gesta-iac-cloudflare",
                        "--test", "remote", "--test", "store",
                        "--", "--ignored", "--test-threads", "1"], cwd=ROOT, check=True,
                       env=os.environ | {"GESTA_STATE_TOKEN": token, "GESTA_STATE_URL": url})
