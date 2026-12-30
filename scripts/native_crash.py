"""Kill the native bank at committed boundaries and reopen the same private stage."""

from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
from queue import Queue
import secrets
import shutil
import subprocess
import tempfile
from threading import Thread
import time
import urllib.request

from release import ROOT


def until(check, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.05)
    raise TimeoutError(f"no progress: {check.__name__}")


class Bank:
    def __init__(self, binary, data, env):
        self.binary = binary
        self.data = data
        self.env = env

    @contextmanager
    def run(self, barrier=None, *, flush=False):
        command = [self.binary, "serve", "--data", self.data, "--listen", "127.0.0.1:0",
                   "--recorder", "127.0.0.1:0"]
        env = self.env | ({"GESTA_TEST_BARRIER": barrier} if barrier else {})
        with subprocess.Popen(command, env=env, stdout=subprocess.PIPE, text=True) as proc:
            lines = Queue()

            def read():
                for line in proc.stdout:
                    lines.put(line.strip())
                lines.put("exit")

            reader = Thread(target=read)
            reader.start()
            try:
                first = lines.get(timeout=30)
                if first.startswith("READY "):
                    _, self.url, self.recorder = first.split()
                    if barrier:
                        operation = Thread(target=self.trigger, args=(barrier,))
                        operation.start()
                        first = lines.get(timeout=30)
                    else:
                        yield
                        if flush:
                            proc.terminate()
                            if proc.wait(timeout=15):
                                raise RuntimeError("bank failed during telemetry flush")
                        return
                if not barrier or first != f"barrier {barrier}":
                    raise RuntimeError(f"bank failed before {barrier}")
                proc.kill()
                proc.wait(timeout=5)
                if 'operation' in locals():
                    operation.join(timeout=5)
                yield
            finally:
                proc.kill()
                proc.wait(timeout=5)
                reader.join()

    def call(self, path, body=None, key=None, recorder=False):
        headers = {"Authorization": "Bearer " + self.env["BANK_ACCESS_KEY"]}
        if key:
            headers["Idempotency-Key"] = key
        if body is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(body).encode()
        req = urllib.request.Request((self.recorder if recorder else self.url) + path, body, headers)
        with urllib.request.urlopen(req, timeout=15) as response:
            return json.load(response)

    def send(self, name, command, **args):
        return self.call(f"/cmd/Account/{name}/{command}", args, name + command)["receipt"]

    def entries(self, name):
        return self.call(f"/entries?stream=Account/{name}", recorder=True)

    def create(self, name):
        self.send(name, "Open", owner=name)
        until(lambda: len(self.entries(name)) == 2)

    def moved(self):
        return self.call("/decide/Move", {"from": "a", "to": "b", "amount": 4}, "move")["receipt"]

    def trigger(self, point):
        try:
            if point in ("queue_accept", "ledger_insert"):
                self.send("a", "Withdraw", amount=1000)
            elif point == "recorder-commit":
                self.send("a", "Deposit", amount=42)
            else:
                self.moved()
        except (http.client.RemoteDisconnected, ConnectionResetError, urllib.error.URLError):
            # The source can die before the response. The post-restart receipt is the proof.
            pass

    def balances(self):
        return {row["id"]: row["balance"] for row in self.call("/accounts")}

    def recover(self, point):
        bootstrap = point in ("migrate", "deploy-pending", "deploy-provisioned")
        queue = point in ("queue_accept", "ledger_insert")
        if not bootstrap:
            with self.run():
                self.create("a")
                if queue:
                    self.send("a", "Deposit", amount=2000)
                else:
                    self.create("b")
        with self.run(point):
            pass
        with self.run():
            if bootstrap:
                self.create("a")
                until(lambda: self.balances() == {"a": 10})
            elif queue:
                until(lambda: self.call("/alerts"))
                assert self.send("a", "Withdraw", amount=1000)["duplicate"]
                until(lambda: self.balances() == {"a": 1010})
                assert [(row["account"], row["amount"]) for row in self.call("/alerts")] == [("a", 1000)]
            elif point == "recorder-commit":
                until(lambda: len(self.entries("a")) == 3)
                assert self.send("a", "Deposit", amount=42)["duplicate"]
                assert [row["seq"] for row in self.entries("a")] == [1, 2, 3]
            else:
                until(lambda: self.balances() == {"a": 6, "b": 14})
                assert self.moved()["duplicate"]
                for name in ("a", "b"):
                    until(lambda: len(self.entries(name)) == 3)
            print("recovered", point, flush=True)

    def refund(self):
        with self.run():
            self.create("payer")
            pay = dict(to="absent", amount=4)
            original = self.send("payer", "Pay", **pay)
            until(lambda: self.entries("payer")[-1]["kind"] == "Debited")
        # Keep the owner down past PAYMENT_TIMEOUT. No source, saga or view request can
        # initiate recovery. The only observer after restart is the independent recorder.
        time.sleep(20.1)
        with self.run():
            until(lambda: self.entries("payer")[-1]["kind"] == "Refunded")
            assert [e["kind"] for e in self.entries("payer")][-3:] == ["PaymentRequested", "Debited", "Refunded"]
            assert self.send("payer", "Pay", **pay) == original | {"duplicate": True}
            until(lambda: self.balances() == {"payer": 10})
            print("recovered overdue payment", flush=True)


def main():
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GESTA_", "BANK_", "CLOUDFLARE_"))}
    env.update(BANK_ACCESS_KEY=secrets.token_urlsafe(32), BANK_VAULT_ROOT=secrets.token_urlsafe(32),
               BANK_TOKEN_KEY=secrets.token_urlsafe(32), GESTA_ADMIN="1")
    cmd = ["cargo", "build", "--locked", "-p", "bank-native", "--features", "test-hooks", "--message-format=json-render-diagnostics"]
    out = subprocess.check_output(cmd, env=env, cwd=ROOT, text=True)
    binary, = [m["executable"] for m in map(json.loads, out.splitlines()) if m.get("executable") and m["target"]["name"] == "bank-native"]
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        root = Path(directory)
        binary = shutil.copy2(binary, root / "bank-native")
        for point in ("deploy-pending", "migrate", "deploy-provisioned", "participant-prepared",
                      "primary-committed", "verdict-applied", "recorder-commit", "queue_accept", "ledger_insert"):
            Bank(binary, root / point, env).recover(point)
        Bank(binary, root / "refund", env).refund()


if __name__ == "__main__":
    main()
