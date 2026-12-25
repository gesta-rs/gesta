"""Check compatibility with the latest published Cloudflare provider."""

import json

from publish import INDEX, get
from release import ENGINE


def number(version):
    return tuple(map(int, version.lstrip("=^").split(".")))


def breaking(version):
    """The part of a version that a compatible release keeps: 0.3 of 0.3.1, and 1 of 1.3.0."""
    parts = number(version)
    return parts[:next((i for i, part in enumerate(parts) if part), 2) + 1]


def refuse_hidden_break(shared, engine):
    """The Cloudflare providers show the engine's traits, so a break in one is a break in both."""
    index = get(INDEX, "/ge/st/gesta-iac-cloudflare")
    versions = [e for e in map(json.loads, (index or b"").splitlines()) if not e["yanked"]]
    if not versions:
        return
    last = max(versions, key=lambda e: number(e["vers"]))
    asked = next(d["req"] for d in last["deps"] if d["name"] == ENGINE and d["kind"] == "normal")
    if breaking(asked) != breaking(engine) and breaking(last["vers"]) == breaking(shared):
        major, minor, _ = number(last["vers"])
        needed = f"{major + 1}.0.0" if major else f"0.{minor + 1}.0"
        raise ValueError(
            f"{ENGINE} {engine} breaks gesta-iac-cloudflare {last['vers']}, which asks for {asked}. "
            f"Set the shared version to {needed} in Cargo.toml, not {shared}.")
