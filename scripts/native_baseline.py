"""Measure the local native bank. For longer runs use --release --runs 5 --samples 200."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import platform
import resource
import secrets
import shutil
import subprocess
import tempfile
import time
import urllib.request

from native import BANK
from native_crash import Bank, until
from release import ROOT


def build(root, release, telemetry):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("BANK_", "GESTA_", "CLOUDFLARE_", "OTEL_"))}
    command = ["cargo", "build", "--locked", "-p", BANK, "--message-format=json-render-diagnostics"]
    if release:
        command.append("--release")
    if telemetry:
        command.extend(["--features", "telemetry", "--bin", BANK, "--example", "measure_otlp"])
    output = subprocess.check_output(command, cwd=ROOT, env=env, text=True)
    targets = {m["target"]["name"]: m for m in map(json.loads, output.splitlines())
               if m.get("executable")}
    if telemetry:
        shutil.copy2(targets["measure_otlp"]["executable"], root / "measure_otlp")
    artifact = targets[BANK]
    binary = shutil.copy2(artifact["executable"], root / BANK)
    cpu = platform.processor()
    if platform.system() == "Darwin":
        cpu = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
    metadata = dict(binary=BANK, bytes=binary.stat().st_size, features=artifact["features"],
                    profile="release" if release else "dev", cargo_profile=artifact["profile"],
                    rustc=subprocess.check_output(["rustc", "-V"], cwd=ROOT, text=True).strip(),
                    os=platform.system(), kernel=platform.release(), arch=platform.machine(),
                    cpu=cpu, logical_cpus=os.cpu_count())
    return binary, metadata


def command(bank, operation, index, **body):
    receipt = bank.call(f"/cmd/Account/a/{operation}", body, f"{operation}-{index}")["receipt"]
    if receipt["duplicate"] or receipt["events"] != 1:
        raise RuntimeError(f"{operation} did not append one new event")
    return receipt


def poll(check):
    # The crash suite's 50 ms polling interval would dominate local latencies.
    deadline = time.monotonic() + 30
    while not check():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"no progress: {check.__name__}")
        time.sleep(0.001)


def verify_feed(bank, account, kinds):
    expected = ["Opened", "Deposited", *kinds]

    def delivered():
        rows = bank.entries(account)
        return rows if len(rows) >= len(expected) else None

    entries = until(delivered)
    for seq, (row, kind) in enumerate(zip(entries, expected, strict=True), 1):
        if row["seq"] != seq or row["kind"] != kind:
            raise RuntimeError("unexpected Feed history")


def payment(bank, count):
    bank.create("b")
    command(bank, "Deposit", 0, amount=count)
    until(lambda: bank.balances() == {"a": 10 + count, "b": 10})
    samples = []
    for i in range(count):
        start = time.perf_counter_ns()
        receipt = command(bank, "Pay", i, to="b", amount=1)
        payment_id = receipt["reply"]["payment"]

        def paid():
            snapshot = bank.call(f"/_gesta/read/saga/Payment/{payment_id}")
            if not snapshot.get("finished"):
                return False
            state = snapshot["state"]
            if state["phase"] != "Paid" or state["credits"] != 1 or state["payment"] != payment_id:
                raise RuntimeError("payment did not settle with one credit")
            return True

        poll(paid)
        samples.append((time.perf_counter_ns() - start) / 1e6)
    until(lambda: bank.balances() == {"a": 10, "b": 10 + count})
    verify_feed(bank, "a", ["Deposited"] + ["PaymentRequested", "Debited"] * count)
    verify_feed(bank, "b", ["Credited"] * count)
    return samples


def hot_key(bank, count, concurrency):
    def deposit(i):
        start = time.perf_counter_ns()
        command(bank, "Deposit", i, amount=1)
        return (time.perf_counter_ns() - start) / 1e6

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        return list(pool.map(deposit, range(count)))


def feed_catchup(bank, count):
    samples = []
    for i in range(count):
        receipt = command(bank, "Deposit", i, amount=1)
        start = time.perf_counter_ns()

        def acknowledged():
            status = bank.call("/projection/Feed?after=" + receipt["token"])
            if status.get("skipped") or status.get("stopped"):
                raise RuntimeError("Feed skipped an event or stopped")
            return status["caught_up"]

        poll(acknowledged)
        samples.append((time.perf_counter_ns() - start) / 1e6)
    return samples


def cpu_ms():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return (usage.ru_utime + usage.ru_stime) * 1000


@contextmanager
def receiver(binary, mode, traffic):
    if mode == "disabled":
        yield {}
        return
    # The collector remains alive for the entire child CPU interval. Each workload
    # gets an empty receiver and one provider lifetime, including its final flush.
    with subprocess.Popen([binary.parent / "measure_otlp"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as proc:
        try:
            endpoint = proc.stdout.readline().strip()
            if not endpoint.startswith("http://127.0.0.1:"):
                raise RuntimeError("receiver failed before bind")
            yield dict(BANK_TELEMETRY="1", OTEL_SERVICE_NAME="bank-measurement",
                       OTEL_EXPORTER_OTLP_ENDPOINT=endpoint,
                       OTEL_TRACES_SAMPLER="always_on" if mode == "sampled" else "always_off")
            output, _ = proc.communicate(input="finish\n", timeout=15)
            if proc.returncode:
                raise RuntimeError("receiver failed")
            traffic.update(json.loads(output))
            if (traffic["spans"] > 0) != (mode == "sampled"):
                raise RuntimeError("unexpected trace sampling")
        finally:
            if proc.poll() is None:
                proc.kill()


def measure(binary, stage, workload, args, export):
    env = dict(BANK_ACCESS_KEY=secrets.token_urlsafe(32), BANK_VAULT_ROOT=secrets.token_urlsafe(32),
               BANK_TOKEN_KEY=secrets.token_urlsafe(32), GESTA_ADMIN="1")
    bank = Bank(binary, stage, env | export)
    # Only the bank and its in-process recorder are reaped during this interval.
    before = cpu_ms()
    with bank.run(flush=bool(export)):
        bank.create("a")
        if workload == "payment":
            samples = payment(bank, args.samples)
        else:
            until(lambda: bank.balances() == {"a": 10})
            if workload == "hot_key":
                samples = hot_key(bank, args.samples, args.concurrency)
            else:
                samples = feed_catchup(bank, args.samples)
            until(lambda: bank.balances() == {"a": 10 + args.samples})
            verify_feed(bank, "a", ["Deposited"] * args.samples)
    cpu = cpu_ms() - before
    ordered = sorted(samples)
    return samples, (ordered[math.ceil(len(samples) * .50) - 1],
                     ordered[math.ceil(len(samples) * .99) - 1], cpu)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=2, help="fresh stages per workload")
    parser.add_argument("--samples", type=int, default=8, help="operations per workload per run")
    parser.add_argument("--concurrency", type=int, default=4, help="parallel hot-key callers")
    parser.add_argument("--release", action="store_true", help="build with Cargo's release profile")
    parser.add_argument("--samples-json", type=Path, help="write individual durations in ms")
    parser.add_argument("--mode", choices=("disabled", "unsampled", "sampled"), default="disabled")
    args = parser.parse_args()
    if min(args.samples, args.runs, args.concurrency) < 1:
        parser.error("samples, runs and concurrency must be positive")
    # Never send local credentials through a proxy configured on the workstation.
    urllib.request.install_opener(urllib.request.build_opener(urllib.request.ProxyHandler({})))
    totals = {name: [] for name in ("payment", "hot_key", "feed_catchup")}
    runs = []
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        root = Path(directory).resolve()
        binary, metadata = build(root, args.release, args.mode != "disabled")
        metadata.update(samples=args.samples, concurrency=args.concurrency, poll_ms=1, mode=args.mode)
        print(json.dumps(metadata), flush=True)
        print(f"runs={args.runs} samples={args.samples} concurrency={args.concurrency} poll_ms=1 "
              "nearest-rank ms; bank CPU includes startup, setup and verification")
        print("payment: Pay to Paid; hot_key: Deposit to receipt; feed_catchup: receipt to Feed ack")
        for run in range(1, args.runs + 1):
            raw = {"cpu_ms": {}}
            for name, metrics in totals.items():
                traffic = {}
                with receiver(binary, args.mode, traffic) as export:
                    samples, result = measure(binary, root / f"{name}-{run}", name, args, export)
                if traffic:
                    raw.setdefault("traffic", {})[name] = traffic
                    print(name, json.dumps(traffic), flush=True)
                metrics.append(result)
                if args.samples_json:
                    raw[name] = samples
                    raw["cpu_ms"][name] = result[2]
                p50, p99, cpu = result
                print(f"{run} {name:12} p50={p50:.3f} p99={p99:.3f} cpu={cpu:.3f}", flush=True)
            if args.samples_json:
                runs.append(raw)
    if args.runs > 1:
        for name, metrics in totals.items():
            ranges = [f"{label}={min(values):.3f}..{max(values):.3f}"
                      for label, values in zip(("p50", "p99", "cpu"), zip(*metrics))]
            print("range", name, *ranges)
    if args.samples_json:
        args.samples_json.write_text(json.dumps({"unit": "ms", "build": metadata, "runs": runs}) + "\n")


if __name__ == "__main__":
    main()
