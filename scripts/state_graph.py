"""Check Cargo's normal and build edges, including target-specific dependencies."""

import subprocess

from release import ENGINE, ROOT

CLIENT = "gesta-state-client"
PROVIDER = "gesta-iac-cloudflare"
MIGRATIONS = "gesta-sqlite-migrations"
DEPLOY = "gesta-deploy"
TARGET = "gesta-deploy-cloudflare"
NATIVE_TARGET = "gesta-deploy-native"
NAMED = "gesta-state-cloudflare"

CORE = {"gesta-core", "gesta-macros"}
HOST = CORE | {"gesta-host"}
SQLITE = HOST | {"gesta-sqlite"}
NATIVE = SQLITE | {MIGRATIONS, "gesta-native"}
APPLICATION = NATIVE | {DEPLOY, NATIVE_TARGET}
GENERIC = {PROVIDER, ENGINE, MIGRATIONS}
CLOUDFLARE_STORE = GENERIC | {NAMED, CLIENT, "gesta-state"}
GRAPHS = {
    MIGRATIONS: {MIGRATIONS},
    "gesta-core": CORE,
    "gesta-host": HOST,
    "gesta-sqlite": SQLITE,
    "gesta-memory": SQLITE | {MIGRATIONS, "gesta-memory"},
    "gesta-native": NATIVE,
    NATIVE_TARGET: APPLICATION,
    "bank-native": APPLICATION,
    "gesta-conformance-native": APPLICATION | {"gesta-conformance", "gesta-conformance-native"},
    "gesta-cloudflare": HOST | {"gesta-cloudflare"},
    "gesta-state": {"gesta-state"},
    "gesta-state-worker": {"gesta-state-worker", "gesta-state"},
    CLIENT: {CLIENT, ENGINE, "gesta-state"},
    PROVIDER: GENERIC,
    NAMED: CLOUDFLARE_STORE,
    DEPLOY: CORE | {DEPLOY},
    TARGET: CORE | GENERIC | {DEPLOY, TARGET},
    "bank-ops": CLOUDFLARE_STORE,
    "bank-domain": HOST | {MIGRATIONS},
    "bank-worker": HOST | {MIGRATIONS, "gesta-cloudflare"},
    "bank-infra": HOST | CLOUDFLARE_STORE | {DEPLOY, TARGET},
}


def check_graph(root, cwd=ROOT, env=None):
    # In a standalone consumer inspect the whole binary, not just one dependency.
    package = ["-p", root] if cwd == ROOT else []
    if root in ("gesta-native", "gesta-conformance-native", "bank-native"):
        package.append("--all-features")
    tree = subprocess.check_output([
        "cargo", "tree", "--locked", "--color", "never", "--target", "all", "-e", "normal,build",
        "--prefix", "none", *package,
    ], cwd=cwd, env=env, text=True)
    names = {line.split()[0] for line in tree.splitlines() if line.strip()}
    gesta = {name for name in names if name.startswith("gesta-")}
    forbidden = set()
    if root not in ("gesta-state-worker", "gesta-cloudflare", "bank-worker"):
        forbidden.update({"worker", "worker-build", "worker-sys"})
    if root in (MIGRATIONS, "gesta-core", "gesta-host", "gesta-sqlite", "bank-domain", "gesta-state", "gesta-state-worker"):
        forbidden.update({"reqwest", "ureq"})
    if root in (MIGRATIONS, "gesta-core", "gesta-host", "bank-domain", "bank-worker", "gesta-cloudflare"):
        forbidden.update({"rusqlite", "libsqlite3-sys", "sqlx", "diesel"})
    if unexpected := (gesta ^ GRAPHS[root]) | (names & forbidden):
        raise ValueError(f"{root}: dependency boundary changed: {sorted(unexpected)}")


if __name__ == "__main__":
    for package in GRAPHS:
        check_graph(package)
