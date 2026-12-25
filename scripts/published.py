"""What crates.io already holds of the engine, the one crate a release may leave alone."""

import hashlib
import io
import json
from pathlib import PurePosixPath
import tarfile

from publish import INDEX, get
from release import OWN

# Cargo writes these three when it packages.
GENERATED = {".cargo_vcs_info.json", "Cargo.lock", "Cargo.toml.orig"}


def entries(name):
    index = get(INDEX, f"/ge/st/{name}")
    return {entry["vers"]: entry for entry in map(json.loads, (index or b"").splitlines())}


def contents(data):
    files = {}
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        for item in archive:
            name = str(PurePosixPath(*PurePosixPath(item.name).parts[1:]))
            if name not in GENERATED:
                files[name] = archive.extractfile(item).read()
    return files


def reusable(version, staged, releasing=False):
    """The published archive and its index entry, if crates.io has this version with these files.

    A crate that depends on the engine records the engine's checksum in its own lockfile. Packaged
    beside a fresh copy, it would record a checksum that crates.io never had.

    Between releases a changed engine waits for release-plz to raise its version. In a release it
    should have one: release-plz overlooks what the manifest inherits and dev dependencies."""
    entry = entries(OWN).get(version)
    if entry is None:
        return None
    if entry["yanked"]:
        raise ValueError(f"{OWN} {version} is yanked: it needs a new version")
    data = get("static.crates.io", f"/crates/{OWN}/{OWN}-{version}.crate")
    if data is None or hashlib.sha256(data).hexdigest() != entry["cksum"]:
        raise ValueError(f"{OWN} {version}: the published archive does not match its index entry")
    if contents(data) == contents(staged):
        return data, entry
    if releasing:
        raise ValueError(f"{OWN} {version} is published with other contents. On main, raise its version in "
                         f"crates/{OWN}/Cargo.toml and in the workspace's requirement.")
    return None


def number(version):
    return tuple(map(int, version.lstrip("=^").split(".")))


def breaking(version):
    """The part of a version that a compatible release keeps: 0.3 of 0.3.1, and 1 of 1.3.0."""
    parts = number(version)
    return parts[:next((i for i, part in enumerate(parts) if part), 2) + 1]


def refuse_hidden_break(shared, own):
    """The Cloudflare providers show the engine's traits, so a break in one is a break in both."""
    versions = [e for e in entries("gesta-iac-cloudflare").values() if not e["yanked"]]
    if not versions:
        return
    last = max(versions, key=lambda e: number(e["vers"]))
    asked = next(d["req"] for d in last["deps"] if d["name"] == OWN and d["kind"] == "normal")
    if breaking(asked) != breaking(own) and breaking(last["vers"]) == breaking(shared):
        major, minor, _ = number(last["vers"])
        needed = f"{major + 1}.0.0" if major else f"0.{minor + 1}.0"
        raise ValueError(
            f"{OWN} {own} breaks gesta-iac-cloudflare {last['vers']}, which asks for {asked}. "
            f"Set the shared version to {needed} in Cargo.toml, not {shared}.")
