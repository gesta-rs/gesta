"""Kill the native bank after holder registration and rewrap, then retire the old root."""

from contextlib import closing
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import tempfile
import urllib.error

from native_crash import Bank, until
from release import ROOT


ROTATE = "/_gesta/vault/rotate/"


def build(root, env, features):
    command = ["cargo", "build", "--locked", "-p", "bank-native", "--features", features,
               "--message-format=json-render-diagnostics"]
    output = subprocess.check_output(command, cwd=ROOT, env=env, text=True, timeout=600)
    binary, = [Path(m["executable"]) for m in map(json.loads, output.splitlines())
               if m.get("executable") and m["target"]["name"] == "bank-native"]
    return shutil.copy2(binary, root / features)


class VaultBank(Bank):
    def open_account(self, name):
        holder = {"$gesta:sealed": {"to": f"s:owner:{name}", "plain": f"holder-{name}"}}
        return self.send(name, "Open", owner=name, holder=holder)

    def status(self):
        return self.call(ROTATE + "status")

    def start(self):
        status = self.status()
        return self.call(ROTATE + "start", dict(run="rotate", epoch=status["epoch"], target=status["active"]))

    def trigger(self, point):
        try:
            if point == "registration":
                self.open_account("a")
            else:
                self.start()
        except (http.client.RemoteDisconnected, ConnectionResetError, urllib.error.URLError):
            # A blocked child may never have sent the HTTP response.
            pass

    def completed(self):
        status = self.status()
        assert status["run"] == "rotate" and not status["failure"]
        if status["complete"]:
            assert status["epoch"] == 1 and not status["inventory_unverified"]
            assert status["target"] == status["active"] != status["source"]
            return status

    def refuse_retirement(self):
        command = [self.binary, "serve", "--data", self.data, "--listen", "127.0.0.1:0",
                   "--recorder", "127.0.0.1:0"]
        result = subprocess.run(command, env=self.env, capture_output=True, timeout=10)
        assert result.returncode == 1 and b"dropping a vault root requires" in result.stderr

    def snapshot(self):
        result = {}
        for name in ("a", "b"):
            holder = self.call(f"/accounts/{name}/holder")
            assert holder == {"holder": f"holder-{name}"}
            assert self.open_account(name)["duplicate"]
            kinds = [e["kind"] for e in self.call(f"/_gesta/events/Account/{name}")]
            assert kinds == ["Opened", "Deposited"]
            result[name] = holder, kinds
        return result


def registered(data):
    # Count before retry: a second Open can repair a lost registration and mask the crash.
    total = 0
    for path in data.rglob("*.sqlite"):
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='gesta_holders'").fetchone():
                total += db.execute("SELECT count(*) FROM gesta_holders").fetchone()[0]
    return total


def exercise(binary, overlap_binary, data, env, crash):
    original = VaultBank(binary, data, env)
    next_env = env | dict(BANK_VAULT_ROOT=secrets.token_urlsafe(32))
    overlap = VaultBank(overlap_binary, data, next_env | dict(BANK_VAULT_OLDER=env["BANK_VAULT_ROOT"]))
    retired = VaultBank(binary, data, next_env)
    if crash:
        with original.run("registration"):
            assert registered(data) == 1
    with original.run():
        for name in ("a", "b"):
            assert not original.open_account(name)["duplicate"]
        until(lambda: original.balances() == {"a": 10, "b": 10})
        before = original.snapshot()
    if crash:
        with overlap.run("rotation-visit"):
            retired.refuse_retirement()
    with overlap.run():
        if not crash:
            overlap.start()
        # Never resubmit start on recovery. The coordinator must resume its own cursor.
        proof = until(overlap.completed)
    with retired.run():
        status = retired.completed()
        assert len(status["roots"]) == 1 and status["namespace"] == proof["namespace"]
        assert retired.snapshot() == before
    # Reintroducing overlap cannot make the already consumed proof fresh again.
    with overlap.run():
        assert overlap.completed()["epoch"] == proof["epoch"]
    retired.refuse_retirement()
    return before


def main():
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GESTA_", "BANK_", "CLOUDFLARE_"))}
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        root = Path(directory).resolve()
        binary = build(root, env, "test-hooks")
        overlap = build(root, env, "test-hooks,vault-overlap")
        env.update(BANK_TOKEN_KEY=secrets.token_urlsafe(32), BANK_ACCESS_KEY=secrets.token_urlsafe(32),
                   BANK_VAULT_ROOT=secrets.token_urlsafe(32), GESTA_ADMIN="1")
        baseline = exercise(binary, overlap, root / "baseline", env, False)
        recovered = exercise(binary, overlap, root / "recovered", env, True)
        assert recovered == baseline
        print("recovered registration and rotation-visit; verified retirement and stale proof refusal")


if __name__ == "__main__":
    main()
