"""Pin the standalone example to the versions proposed by release-plz."""

import argparse
import base64
import json
import os
import re
import subprocess
import tomllib

from release import OWN, validate_tag

EXAMPLE = "examples/first-project/Cargo.toml"
ENGINE = f"crates/{OWN}/Cargo.toml"


def pin_example(manifest, version, own):
    def pin(name):
        return f"={own if name == OWN else version}"

    for number in (version, own):
        validate_tag(f"v{number}", number)
    expected = tomllib.loads(manifest)
    deps = expected["workspace"]["dependencies"]
    pins = {name: pin(name) for name in deps if name.startswith("gesta-")}
    deps.update(pins)
    # Preserve the guide's snippet anchors and comments. Reject any other TOML change.
    updated = re.sub(r'''(?m)^([ \t]*(gesta-[\w-]+)[ \t]*=[ \t]*["'])=[^"'\r\n]+''',
                     lambda line: line[1] + pin(line[2]), manifest)
    if not pins or tomllib.loads(updated) != expected:
        raise ValueError(f"expected exact Gesta pins in {EXAMPLE} workspace dependencies")
    return updated


def sync(branch):
    if not re.fullmatch(r"release-plz-[a-zA-Z0-9-]+", branch):
        raise ValueError("expected a release-plz branch")
    repo = os.environ["GITHUB_REPOSITORY"]
    head = subprocess.check_output(["gh", "api", f"repos/{repo}/git/ref/heads/{branch}",
                                    "--jq", ".object.sha"], text=True).strip()

    # Read every manifest at one immutable commit. Never execute code from the PR.
    def read(path):
        return subprocess.check_output(["gh", "api", f"repos/{repo}/contents/{path}?ref={head}",
                                        "-H", "Accept: application/vnd.github.raw+json"], text=True)

    version = tomllib.loads(read("Cargo.toml"))["workspace"]["package"]["version"]
    own = tomllib.loads(read(ENGINE))["package"]["version"]
    manifest = read(EXAMPLE)
    updated = pin_example(manifest, version, own)
    if updated == manifest:
        return

    commit = {
        "branch": {"repositoryNameWithOwner": repo, "branchName": branch},
        "expectedHeadOid": head,
        "message": {"headline": f"Pin the first project to Gesta {version}"},
        "fileChanges": {"additions": [{"path": EXAMPLE, "contents": base64.b64encode(updated.encode()).decode()}]},
    }
    query = """mutation($input: CreateCommitOnBranchInput!) {
        createCommitOnBranch(input: $input) { commit { oid } }
    }"""
    payload = json.dumps({"query": query, "variables": {"input": commit}})
    subprocess.run(["gh", "api", "graphql", "--input", "-"], input=payload, text=True, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("head_branch")
    sync(parser.parse_args().head_branch)
