"""Publish one reviewed workspace revision. Without a mode, only verify the registry."""

import argparse
import os
from pathlib import Path
import subprocess
import tempfile
import time

from publish import artifacts, verify
from release import REPO, ROOT, packages, shared_version


def release_plz(crate):
    # Run one package at a time: Cargo cannot see state init's dependency on the Worker.
    # Only the final workflow step can tag the entire set.
    with tempfile.TemporaryDirectory() as directory:
        config = Path(directory) / "release-plz.toml"
        config.write_text(f'''[workspace]
release = false
release_always = false
changelog_path = "CHANGELOG.md"
publish = false
git_tag_enable = false
git_release_enable = false

[[package]]
name = "{crate.name}"
release = true
publish = true
''')
        subprocess.run(["release-plz", "release", "--config", config], cwd=ROOT, check=True)


def bootstrap():
    # crates.io permits five new names, then one every ten minutes.
    sent = 0
    next_upload = 0

    def publish(crate):
        nonlocal sent, next_upload
        if sent >= 5:
            time.sleep(max(0, next_upload - time.monotonic()))
        sent += 1
        next_upload = time.monotonic() + 600
        subprocess.run(["cargo", "publish", "--locked", "--registry", "crates-io", "-p", crate.name],
                       cwd=ROOT, check=True)

    return publish


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--commit", required=True, help="reviewed full commit SHA")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--bootstrap", action="store_true", help="first release only, from a local checkout")
    mode.add_argument("--trusted", action="store_true", help="release-plz in the protected GitHub job")
    args = parser.parse_args()
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if head != args.commit or subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT):
        parser.error("use a clean checkout of the reviewed commit")
    workspace = packages()
    tag = "v" + shared_version()
    crates = artifacts(args.directory, tag, head, workspace)
    send = None
    if args.bootstrap:
        if os.getenv("GITHUB_ACTIONS") or tag != "v0.1.1":
            parser.error("bootstrap is local and only for v0.1.1")
        send = bootstrap()
    if args.trusted:
        if (os.getenv("GITHUB_SHA") != head or os.getenv("GITHUB_REPOSITORY") != REPO
                or os.getenv("GITHUB_REF") != "refs/heads/main" or not os.getenv("ACTIONS_ID_TOKEN_REQUEST_URL")):
            parser.error("trusted publishing requires the main workflow's OIDC identity")
        send = release_plz
    verify(crates, "nrf110", send)


if __name__ == "__main__":
    main()
