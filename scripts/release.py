"""Stage the workspace release for external testing and registry checksum checks."""

import argparse
import graphlib
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]
REPO = "gesta-rs/gesta"
ENGINE = "gesta-iac"


def validate_tag(tag, version):
    if tag != f"v{version}" or not re.fullmatch(r"v(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}", tag):
        raise ValueError(f"expected stable release tag v{version}, got {tag!r}")


def shared_version():
    return tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["package"]["version"]


def engine_requirement(workspace):
    requirement = workspace["dependencies"][ENGINE]
    validate_tag(f"v{requirement}", requirement)
    return requirement


def order(members, version, engine):
    public = {p["name"]: p for p in members if p["publish"] != []}
    graph = {}
    for name, package in public.items():
        if package["version"] != version:
            raise ValueError(f"{name} must have workspace version {version}")
        deps = set()
        for dep in package["dependencies"]:
            if dep["name"] == ENGINE:
                if dep.get("path") or dep["req"] != f"^{engine}" or not (dep["source"] or "").startswith("registry+"):
                    raise ValueError(f"{name}: require {ENGINE} from the registry as ^{engine}")
                continue
            # Cargo keeps versioned dev dependencies in the registry manifest.
            if not dep.get("path") and dep["name"] not in public:
                continue
            if dep.get("path") and dep["kind"] == "dev" and dep["req"] == "*":
                continue
            if dep["name"] not in public or dep["req"] != f"={version}":
                raise ValueError(f"{name}: {dep['name']} must be published and required as ={version}")
            deps.add(dep["name"])
        graph[name] = sorted(deps)
    # state init resolves this Worker at run time, outside Cargo's dependency graph.
    if "gesta-state-cloudflare" in graph:
        if "gesta-state-worker" not in public:
            raise ValueError("state init requires a public gesta-state-worker")
        graph["gesta-state-cloudflare"].append("gesta-state-worker")
    return list(graphlib.TopologicalSorter(graph).static_order())


def packages(*, m32=False):
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--format-version=1", "--locked", "--no-deps"], cwd=ROOT))
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]
    members = {p["name"]: p for p in metadata["packages"]}
    engine = "0.5.0-alpha.1" if m32 else engine_requirement(workspace)
    names = order(members.values(), workspace["package"]["version"], engine)
    expected = release_names(workspace)
    if set(names) != expected:
        raise ValueError(f"unexpected release membership: {set(names) ^ expected}")
    return [members[n] for n in names]


def release_names(workspace):
    return {path.split("/")[1] for path in workspace["members"]
            if re.fullmatch(r"crates/gesta-[^/]+", path)}


def inspect_archive(path):
    with tarfile.open(path) as archive:
        files = set()
        for item in archive:
            relative = Path(item.name).relative_to(path.stem)
            if (not item.isfile() or ".." in relative.parts or
                    any(part.startswith((".env", ".dev.vars")) or part in
                        {".gesta", "target", "build", ".wrangler", "credentials.toml"}
                        for part in relative.parts)):
                raise ValueError(f"unexpected archive entry: {item.name}")
            files.add(str(relative))
        missing = {"Cargo.toml", "src/lib.rs", "LICENSE-APACHE", "LICENSE-MIT"} - files
        if missing:
            raise ValueError(f"{path}: missing {missing}")
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def package(names, target, dirty):
    cmd = ["cargo", "package", "--locked", "--no-verify", "--target-dir", target]
    if dirty:
        cmd.append("--allow-dirty")
    for name in names:
        cmd.extend(["-p", name])
    subprocess.run(cmd, cwd=ROOT, check=True)
    return Path(target) / "package"


def prepare(destination, dirty):
    from published import refuse_hidden_break

    release = packages()
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]
    version = workspace["package"]["version"]
    validate_tag(f"v{version}", version)
    refuse_hidden_break(version, engine_requirement(workspace))
    stage(destination, dirty, release, version)


def stage(destination, dirty, release, version):
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    destination.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as target:
        staged = package([crate["name"] for crate in release], target, dirty) / "tmp-registry"
        shutil.copytree(staged / "index", destination / "index")
        artifacts = []
        for crate in release:
            name = crate["name"]
            path = staged / f"{name}-{version}.crate"
            checksum = inspect_archive(path)
            entry = json.loads((staged / "index" / "ge" / "st" / name).read_text())
            if entry["cksum"] != checksum or entry["vers"] != version or entry["name"] != name:
                raise ValueError(f"staged registry disagrees with {path.name}")
            shutil.copyfile(path, destination / path.name)
            artifacts.append({"name": name, "version": version, "sha256": checksum})
    manifest = dict(version=version, commit=commit, packages=artifacts)
    (destination / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--allow-dirty", action="store_true", help="local rehearsal only")
    args = parser.parse_args()
    prepare(args.directory.resolve(), args.allow_dirty)
