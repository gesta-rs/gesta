"""Pin the standalone example to the versions proposed by release-plz."""

import argparse
import base64
import json
import os
import re
import subprocess
import tomllib

from release import ENGINE, engine_requirement, validate_tag

EXAMPLE = "examples/first-project/Cargo.toml"


def pin_example(manifest, version, engine):
    validate_tag(f"v{version}", version)
    expected = tomllib.loads(manifest)
    deps = expected["workspace"]["dependencies"]
    if deps.get(ENGINE) != engine:
        raise ValueError(f"{EXAMPLE} must require {ENGINE} as {engine}")
    pins = {name: f"={version}" for name in deps if name.startswith("gesta-") and name != ENGINE}
    deps.update(pins)
    # Preserve the guide's snippet anchors and comments. Reject any other TOML change.
    updated = re.sub(r'''(?m)^([ \t]*(gesta-[\w-]+)[ \t]*=[ \t]*["'])=[^"'\r\n]+''',
                     lambda line: line[1] + f"={version}", manifest)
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

    workspace = tomllib.loads(read("Cargo.toml"))["workspace"]
    version = workspace["package"]["version"]
    manifest = read(EXAMPLE)
    updated = pin_example(manifest, version, engine_requirement(workspace))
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
