"""Check Cargo's normal and build edges, including target-specific dependencies."""

import subprocess

from release import ENGINE, ROOT

CLIENT = "gesta-state-client"
PROVIDER = "gesta-iac-cloudflare"
GRAPHS = {
    "gesta-state": {"gesta-state"},
    "gesta-state-worker": {"gesta-state-worker", "gesta-state"},
    CLIENT: {CLIENT, ENGINE, "gesta-state"},
    PROVIDER: {PROVIDER, ENGINE, "gesta-core", "gesta-macros"},
}


def check_graph(root, cwd=ROOT, env=None):
    # In a standalone consumer inspect the whole binary, not just one dependency.
    package = ["-p", root] if cwd == ROOT else []
    tree = subprocess.check_output([
        "cargo", "tree", "--locked", "--color", "never", "--target", "all", "-e", "normal,build",
        "--prefix", "none", *package,
    ], cwd=cwd, env=env, text=True)
    names = {line.split()[0] for line in tree.splitlines() if line.strip()}
    gesta = {name for name in names if name.startswith("gesta-")}
    forbidden = set()
    if root != "gesta-state-worker":
        forbidden.update({"worker", "worker-build", "worker-sys"})
    if root in ("gesta-state", "gesta-state-worker"):
        forbidden.update({"reqwest", "ureq"})
    if unexpected := (gesta ^ GRAPHS[root]) | (names & forbidden):
        raise ValueError(f"{root}: dependency boundary changed: {sorted(unexpected)}")


if __name__ == "__main__":
    for package in GRAPHS:
        check_graph(package)
