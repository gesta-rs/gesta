"""Choose which checks a GitHub event needs. No evidence means full verification."""

import json
import os
import re
import subprocess
import sys

from release import REPO
from release_delta import release_only


def api(path):
    return json.loads(subprocess.check_output(['gh', 'api', f'repos/{REPO}/{path}'], timeout=20))


def successful_run(event, head):
    runs = api(f'actions/workflows/ci.yml/runs?event={event}&head_sha={head}&per_page=1')['workflow_runs']
    if not runs:
        return None
    run = runs[0]
    if run['conclusion'] != 'success' or (run['head_repository'] or {}).get('full_name') != REPO:
        return None
    if event == 'push' and run['head_branch'] != 'main':
        return None
    # The API indexes PR runs by the contributor's head, not the merge that CI checked out.
    match = re.fullmatch(r'CI ([a-f0-9]{40})', run['display_title'])
    return match[1] if match else None


def plan(event, parents, tree):
    if len(parents) != 2:
        return 'full'
    base, head = parents
    try:
        if event == 'pull_request' and release_only(base, os.environ['GITHUB_SHA']):
            if successful_run('push', base) == base:
                return 'release'
        if event == 'push' and (tested := successful_run('pull_request', head)):
            merge = api(f'git/commits/{tested}')
            if merge['tree']['sha'] == tree and [p['sha'] for p in merge['parents']] == parents:
                return 'reuse'
    except (subprocess.SubprocessError, OSError, KeyError, TypeError, ValueError) as error:
        print(f'Cannot verify earlier CI ({type(error).__name__}); running full checks.', file=sys.stderr)
    return 'full'


if __name__ == '__main__':
    tree, *parents = subprocess.check_output(['git', 'show', '-s', '--format=%T %P', 'HEAD'], text=True).split()
    mode = plan(os.environ['GITHUB_EVENT_NAME'], parents, tree) if os.environ['GITHUB_REPOSITORY'] == REPO else 'full'
    print(f'CI plan: {mode} for {tree}')
    with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
        print(f'mode={mode}', file=output)
