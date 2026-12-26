"""Run one offline native shard. The postgres shard needs GESTA_PG pointing at a fresh database."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
from queue import SimpleQueue
import re
import secrets
import shutil
import signal
import subprocess
import tempfile
from threading import Thread

from release import ROOT

FIXTURE = "gesta-conformance-native"
BANK = "bank-native"


def cargo(action, package, env, features="", args=()):
    command = ["cargo", action, "--locked", "-p", package]
    if features:
        command.extend(["--features", features])
    command.extend(args)
    print(*command, flush=True)
    # Killing cargo alone leaves a wedged integration test running against the next stage.
    with subprocess.Popen(command, env=env, cwd=ROOT, start_new_session=True) as proc:
        try:
            status = proc.wait(timeout=1200)
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
        if status:
            raise subprocess.CalledProcessError(status, command)


def http(env, *suites, features="", case=None):
    args = [arg for suite in suites for arg in ("--test", suite)]
    args.extend(["--", "--ignored", "--test-threads", "1"])
    if case:
        args.extend(["--exact", case])
    cargo("test", "gesta-conformance" if suites == ("http",) else "bank-e2e", env, features, args)


@contextmanager
def serve(binary, data, env, features=""):
    cargo("build", binary.name, env, features)
    binary = shutil.copy2(binary, data.parent / binary.name)
    command = [binary, "serve", "--data", data, "--listen", "127.0.0.1:0"]
    names = ["GESTA_URL"]
    if binary.name == BANK:
        command.extend(["--recorder", "127.0.0.1:0"])
        existed = data.exists()
        subprocess.run([binary, "check", *command[2:]], env=env, check=True, timeout=30)
        if data.exists() != existed:
            raise RuntimeError("bank-native check changed the stage directory")
        names = ["BANK_URL", "BANK_RECORDER_URL"]
    with subprocess.Popen(command, env=env, stdout=subprocess.PIPE, text=True) as proc:
        # Bound even a partial readiness line, then keep draining stdout during the tests.
        ready = SimpleQueue()

        def drain():
            ready.put(proc.stdout.readline().split())
            for line in proc.stdout:
                print(line, end="", flush=True)

        reader = Thread(target=drain)
        reader.start()
        try:
            fields = ready.get(timeout=60)
            if (len(fields) != len(names) + 1 or fields[0] != "READY" or
                    not all(re.fullmatch(r"http://127\.0\.0\.1:[1-9][0-9]*", url) for url in fields[1:])):
                raise RuntimeError(f"{binary.name} did not announce its loopback listeners")
            yield env | dict(zip(names, fields[1:], strict=True))
            if proc.poll() is not None:
                raise RuntimeError(f"{binary.name} exited during the suite")
        finally:
            proc.kill()
            proc.wait(timeout=10)
            reader.join()


def fixture(binary, root, env, variant):
    features = "" if variant == "fixture" else variant
    if variant == "faults":
        env = env | dict(GESTA_FAULT_DELIVER="0.3", GESTA_FAULT_ACK="0.3", GESTA_PATIENCE="400")
    cargo("test", FIXTURE, env, features)
    with serve(binary, root / "fixture", env, features) as client:
        http(client, "http", features="postgres" if variant == "postgres" else "")
    if variant == "fixture":
        for phase in ("fed", "refused", "erased"):
            features = "rolled-back" if phase == "refused" else ""
            with serve(binary, root / "rollback", env, features) as client:
                http(client | dict(GESTA_RUN="native", GESTA_ROLLBACK=phase), "http",
                     case="one_phase_of_a_rollback")


def bank(binary, root, env):
    data = root / "bank"
    env = env | dict(BANK_HISTORY_ACCOUNT="refold", BANK_WATCH_MAX_AGE_MS="5000",
                     BANK_WATCH_MAX_SOCKETS="200")
    with serve(binary, data, env) as client:
        http(client, "bank", "moves", "payments", "projections", "sealing", "watch")
        for args in (("projection", "status", "Feed"), ("directory", "seed"), ("vault", "inventory")):
            subprocess.run([root / binary.name, "admin", "--data", data, *args], env=env, check=True,
                           stdout=subprocess.DEVNULL, timeout=180)
    # Reopen the same account with its archived history and both prior keys available.
    overlap = env | dict(BANK_TOKEN_OLDER=env["BANK_TOKEN_KEY"], BANK_TOKEN_KEY=secrets.token_urlsafe(32),
                         BANK_VAULT_OLDER=env["BANK_VAULT_ROOT"], BANK_VAULT_ROOT=secrets.token_urlsafe(32))
    with serve(binary, data, overlap, "rev2,vault-overlap") as client:
        http(client, "bank", case="a_long_history_reads_back_whole_and_in_order")


def upgrades(binary, root, env):
    late = "late-consumers"
    backfill = env | dict(BANK_BACKFILL_RUN="native", BANK_BACKFILL_OWNERS="6")
    with serve(binary, root / "backfill", backfill) as client:
        http(client, "backfill", case="write_history")
    with serve(binary, root / "backfill", backfill, late) as client:
        http(client, "backfill", case="late_consumers_equal_a_replay_of_the_history")
        http(client, "compaction", case="an_account_is_compacted_and_a_delete_still_reaches_every_copy")
    notes = env | dict(BANK_NOTES_ACCOUNTS="8", BANK_NOTES_COMPACT="1")
    with serve(binary, root / "notes", notes, late) as client:
        http(client, "rewrites", case="write_notes")
    with serve(binary, root / "notes", notes, "late-consumers,sealed-notes") as client:
        http(client, "rewrites", features="sealed-notes")
    with serve(binary, root / "compact", env | {"BANK_COMPACT_AFTER": "12"}, late) as client:
        http(client, "compaction", case="an_account_compacts_itself_once_it_holds_enough_events")
    with serve(binary, root / "totals", env, "totals") as client:
        http(client | dict(BANK_TOTALS_WATCHERS="32"), "totals", features="totals")


def run(shard, root):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GESTA_", "BANK_", "CLOUDFLARE_"))}
    metadata = subprocess.check_output(["cargo", "metadata", "--locked", "--format-version=1", "--no-deps"],
                                       env=env, cwd=ROOT)
    binaries = Path(json.loads(metadata)["target_directory"]) / "debug"
    if shard == "postgres":
        env["GESTA_PG"] = os.environ["GESTA_PG"]
    if shard in ("fixture", "faults", "postgres"):
        fixture(binaries / FIXTURE, root, env, shard)
    if shard in ("bank", "upgrades", "postgres"):
        env.update(BANK_TOKEN_KEY=secrets.token_urlsafe(32), BANK_ACCESS_KEY=secrets.token_urlsafe(32),
                   BANK_VAULT_ROOT=secrets.token_urlsafe(32), GESTA_ADMIN="1", BANK_PATIENCE_SECS="120",
                   BANK_ARCHIVE_KEEP="4", BANK_SEGMENT_ROWS="5")
        binary = binaries / BANK
        if shard == "postgres":
            env["BANK_POSTGRES_URL"] = env.pop("GESTA_PG")
            with serve(binary, root / "bank", env, "postgres") as client:
                http(client, "projections", features="postgres")
        elif shard == "bank":
            bank(binary, root, env)
        else:
            upgrades(binary, root, env)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shard", choices=("fixture", "faults", "bank", "upgrades", "postgres"))
    # Use a short path for the stage's Unix control socket, including on macOS.
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="gesta-", dir="/tmp") as directory:
        run(args.shard, Path(directory).resolve())
