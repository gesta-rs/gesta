"""Recognize a release by comparing committed files, never the checkout or a branch name."""

import re
import subprocess
import tomllib

from release import OWN, validate_tag
from sync_example import ENGINE, EXAMPLE, pin_example


def _git(*args):
    return subprocess.check_output(["git", *args], stderr=subprocess.DEVNULL).decode()


def _read(commit, path):
    return _git("cat-file", "blob", f"{commit}:{path}")


def _member_paths(base, workspace):
    paths = {}
    for path in workspace["members"]:
        package = tomllib.loads(_read(base, f"{path}/Cargo.toml"))["package"]
        if package["version"] == {"workspace": True}:
            paths[package["name"]] = path
    return paths


def _lock_matches(base, head, members, old, new):
    # Cargo writes the source immediately after the version for non-path packages.
    pending = set(members)

    def bump(match):
        name = match[1]
        if name not in pending:
            return match[0]
        pending.remove(name)
        return f'[[package]]\nname = "{name}"\nversion = "{new}"'

    pattern = rf'(?m)^\[\[package\]\]\nname = "([^"]+)"\nversion = "{re.escape(old)}"$(?!\nsource = )'
    expected = re.sub(pattern, bump, _read(base, "Cargo.lock"))
    return not pending and expected == _read(head, "Cargo.lock")


def _version_bump(base, head):
    before = _read(base, "Cargo.toml")
    after = _read(head, "Cargo.toml")
    expected = tomllib.loads(before)
    workspace = expected["workspace"]
    old = workspace["package"]["version"]
    proposed = tomllib.loads(after)
    new = proposed["workspace"]["package"]["version"]
    validate_tag(f"v{old}", old)
    validate_tag(f"v{new}", new)
    if tuple(map(int, new.split("."))) <= tuple(map(int, old.split("."))):
        return False

    members = _member_paths(base, workspace)
    workspace["package"]["version"] = new
    for name, dep in workspace["dependencies"].items():
        if name in members and "version" in dep:
            if dep["path"] != members[name] or dep["version"] != f"={old}":
                return False
            dep["version"] = f"={new}"

    # Check the exact edit as well as its TOML meaning, including comments and anchors.
    pattern = rf'(?m)^(version = "|gesta-[\w-]+ = {{ path = "[^"]+", version = "=){re.escape(old)}"'
    if proposed != expected or re.sub(pattern, rf'\g<1>{new}"', before) != after:
        return False
    # The engine keeps its version here: a release that moves it also edits its manifest.
    own = tomllib.loads(_read(base, ENGINE))["package"]["version"]
    expected_pins = {**dict.fromkeys(members, f"={old}"), OWN: f"={own}"}
    example = _read(base, EXAMPLE)
    pins = tomllib.loads(example)["workspace"]["dependencies"]
    if any(value != expected_pins.get(name)
           for name, value in pins.items() if name.startswith("gesta-")):
        return False
    return (pin_example(example, new, own) == _read(head, EXAMPLE)
            and _lock_matches(base, head, members, old, new))


def release_only(base: str, head: str) -> bool:
    """Accept only release notes or a complete stable version bump. Unknown means full CI."""
    if not all(re.fullmatch(r"[0-9a-f]{40}", sha) for sha in (base, head)):
        return False
    try:
        raw = _git("diff-tree", "-r", "-z", "--no-renames", "--ignore-submodules=none",
                   f"{base}^{{commit}}", f"{head}^{{commit}}", "--")
        fields = iter(raw.split("\0")[:-1])
        paths = set()
        for metadata, path in zip(fields, fields, strict=True):
            if not metadata.startswith(":100644 100644 "):
                if path != "CHANGELOG.md" or not metadata.startswith(":000000 100644 "):
                    return False
            paths.add(path)
        if paths == {"CHANGELOG.md"}:
            return True
        return paths - {"CHANGELOG.md"} == {"Cargo.toml", "Cargo.lock", EXAMPLE} and _version_bump(base, head)
    except (subprocess.CalledProcessError, ValueError, KeyError, TypeError, RecursionError):
        return False
