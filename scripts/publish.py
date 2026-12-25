"""Verify rehearsed crates against crates.io before and after release-plz runs."""

from dataclasses import dataclass
from email.utils import parsedate_to_datetime
import hashlib
import http.client
import json
import math
import re
import subprocess
import tarfile
import time
import tomllib

from release import REPO, validate_tag

API = "crates.io"
INDEX = "index.crates.io"


@dataclass(frozen=True)
class Crate:
    name: str
    version: str
    checksum: str


def artifacts(directory, tag, commit, workspace):
    manifest = json.loads((directory / "manifest.json").read_bytes())
    validate_tag(tag, manifest["version"])
    if manifest["commit"] != commit:
        raise ValueError("artifact commit does not match checkout")
    entries = manifest["packages"]
    if [(p["name"], p["version"]) for p in workspace] != [(p["name"], p["version"]) for p in entries]:
        raise ValueError("artifact packages, order or versions differ from checkout")
    crates = []
    for entry in entries:
        name, version = entry["name"], entry["version"]
        path = directory / f"{name}-{version}.crate"
        with path.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        if checksum != entry["sha256"]:
            raise ValueError(f"{name}: artifact checksum mismatch")
        with tarfile.open(path, "r:gz") as archive:
            package = tomllib.load(archive.extractfile(f"{path.stem}/Cargo.toml"))["package"]
        if (package["name"], package["version"]) != (name, version):
            raise ValueError(f"{name}: wrong package in archive")
        crates.append(Crate(name, version, checksum))
    return crates


def https(host, path):
    headers = {"User-Agent": f"gesta-release (https://github.com/{REPO})",
               "Accept": "application/json"}
    if host == API:
        time.sleep(1)  # crates.io API policy: one request per second.
    connection = http.client.HTTPSConnection(host, timeout=30)
    try:
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        return response.status, response.getheader("Retry-After"), response.read()
    finally:
        connection.close()


def rate_limit(attempt, retry_after):
    delay = 600
    if retry_after:
        try:
            if retry_after.isdecimal():
                delay = int(retry_after)
            else:
                delay = math.ceil(parsedate_to_datetime(retry_after).timestamp() - time.time())
        except (ValueError, OverflowError):
            raise ValueError("crates.io rate limit: invalid Retry-After header") from None
    if attempt >= 2 or delay > 660:
        raise ValueError("crates.io rate limit: resume with the same commit and artifacts")
    time.sleep(max(1, delay))


def get(host, path):
    for attempt in range(3):
        status, retry, data = https(host, path)
        if status == 200:
            return data
        if status == 404:
            return None
        if status != 429:
            raise ValueError(f"GET {host}{path}: HTTP {status}")
        rate_limit(attempt, retry)


def check(crate, name, version, checksum, yanked):
    if (name, version) != (crate.name, crate.version):
        raise ValueError(f"{crate.name}: wrong registry identity")
    if yanked is not False:
        raise ValueError(f"{crate.name} {crate.version} is yanked")
    if checksum != crate.checksum:
        raise ValueError(f"{crate.name} {crate.version}: registry checksum mismatch")


def state(crate, owner):
    # The API can already know about an interrupted upload while the index still says 404.
    base = f"/api/v1/crates/{crate.name}"
    owners = get(API, base + "/owners")
    if owners is not None and [u["login"] for u in json.loads(owners)["users"]] != [owner]:
        raise ValueError(f"{crate.name}: unexpected owner")
    version = get(API, f"{base}/{crate.version}")
    if version is not None:
        record = json.loads(version)["version"]
        check(crate, record["crate"], record["num"], record["checksum"], record["yanked"])
    index = get(INDEX, f"/ge/st/{crate.name}")
    for line in (index or b"").splitlines():
        entry = json.loads(line)
        if entry["vers"] == crate.version:
            check(crate, entry["name"], entry["vers"], entry["cksum"], entry["yanked"])
            return "ready" if owners is not None and version is not None else "pending"
    if version is not None or (index is not None and owners is None):
        return "pending"
    return "absent"


def wait_for_registry(crate, owner):
    for delay in (2, 4, 8, 16, 30, 30, 30):
        time.sleep(delay)
        if state(crate, owner) == "ready":
            return
    raise ValueError(f"{crate.name}: unresolved release; resume with the same commit and artifacts")


def verify(crates, owner, send):
    """Verify each version, calling send once per missing crate unless this is a read-only run."""
    if not re.fullmatch(r"[a-zA-Z0-9](?:-?[a-zA-Z0-9])*", owner or "") or len(owner) > 39:
        raise ValueError("invalid crates.io owner")

    # Resolve partial publications and find conflicts before the first irreversible write.
    missing = []
    for crate in crates:
        status = state(crate, owner)
        if status == "absent":
            if send is None:
                raise ValueError(f"{crate.name} {crate.version}: not published")
            missing.append(crate)
        else:
            if status == "pending":
                wait_for_registry(crate, owner)
            print(f"{crate.name} {crate.version} {crate.checksum} verified", flush=True)

    for crate in missing:
        # Another run may have published or claimed the name during preflight.
        status = state(crate, owner)
        if status == "absent":
            try:
                send(crate)
            except subprocess.CalledProcessError:
                # A lost response can fail release-plz after crates.io accepted the version.
                pass
        if status != "ready":
            wait_for_registry(crate, owner)
        print(f"{crate.name} {crate.version} {crate.checksum} verified", flush=True)
