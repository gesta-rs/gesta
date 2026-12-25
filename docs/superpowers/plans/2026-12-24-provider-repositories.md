# Provider repositories: implementation plan

> For the agent carrying this out: work task by task, in order, and tick each step (`- [x]`) as it
> passes. The checkpoints need the user's word in chat.

**Goal:** Move the four provider crates outside Cloudflare to repositories of their own, give
`gesta-iac` its own version, and publish 0.3.0.

**Spec:** [`2026-12-23-provider-repositories-design.md`](../specs/2026-12-23-provider-repositories-design.md).

**Order.**
- Phase A is one pull request to gesta, with the four new repositories prepared beside it.
- The user merges it and publishes 0.3.0.
- Phase B pushes the repositories. They cannot build in CI before `gesta-iac` 0.3.0 is on crates.io.

## Conventions for this plan

- **Branch** `split-providers`, cut from `origin/main`, in this worktree.
- **Commits.** Approving this plan approves local commits on that branch. Pushing it, opening the pull
  request, creating repositories and publishing each wait for a checkpoint.
- **Tests first** for every script change: write the test, see it fail, write the code, see it pass.
- **Mutation checks.** Break each new check on purpose, confirm the named test fails, and restore the
  file with a new modification time.
- **No secrets.** Scan the branch before each push. No crates.io token goes into GitHub or a file.
- Every commit message ends with the session's attribution line.

## File map

| File | Change |
|---|---|
| `Cargo.toml`, `crates/gesta-iac/Cargo.toml`, `Cargo.lock` | `gesta-iac`'s own version and its caret requirement; the four crates go |
| `scripts/release.py`, `publish.py`, `rehearse.py`, `distribute.py` | a version for each crate |
| `scripts/published.py`, `test_published.py` | **new**: reuse a published `gesta-iac`; refuse a hidden break |
| `scripts/sync_example.py`, `release_delta.py` | the example's pin of `gesta-iac` |
| `crates/gesta-iac/src/{kms,oidc}.rs` | `#[non_exhaustive]` and constructors |
| `crates/gesta-{infisical,iac-aws,iac-gcp,iac-hashicorp-vault}` | constructors, then removed |
| `.github/workflows/provider.yml` | **new**: the reusable workflow provider repositories call |
| `website/`, `AGENTS.md`, `docs/PLAN.md`, `CHANGELOG.md`, `release-plz.toml` | what the spec's Part 3 lists |

---

## Phase A: the pull request to gesta

### Task 0: a clean branch

The worktree holds finished, uncommitted docs work on `docs-validated-types`. It is a separate topic.

- [x] Commit that work on `docs-validated-types`, locally, without this plan and its spec.
- [x] `git fetch origin`, then `git switch -c split-providers origin/main`. The plan and the spec come
  along, since they are untracked.
- [x] Baseline: `python3 -B -m unittest discover -s scripts` and `cargo test -p gesta-iac` pass.

### Task 1: a version for each crate

- [x] `crates/gesta-iac/Cargo.toml`: `version = "0.3.0"`. `Cargo.toml`:
  `gesta-iac = { path = "crates/gesta-iac", version = "0.3.0" }`. The lockfile does not change.
- [x] `test_release.py`, failing first:
  - `gesta-iac` at 0.3.0 beside shared crates at 0.4.0 is accepted, and required as `^0.3.0`;
  - `gesta-iac` required as `=0.3.0`, or as another version, is refused;
  - any other crate with a version of its own is refused, as today.
- [x] `release.py`:
  - `OWN = "gesta-iac"`, the one crate with its own version;
  - `order` checks each crate against its version, and each requirement against `=shared` or `^own`;
  - `shared_version()` reads it from the workspace, for `prepare` and `distribute.py`. Today both take
    the first crate's, which may now be `gesta-iac`'s;
  - `prepare` names each archive and index entry by its crate's version. The manifest gets a `version`
    in each package entry, beside the shared `version` at the top.
- [x] `publish.py`: `artifacts` takes each crate's version from its entry. `test_publish.py`: a mixed
  set passes, and an entry whose version differs from the checkout's is refused.
- [x] `rehearse.py`: the probe asks for each crate at `={its version}`, and checks what it resolved
  against the same.
- [x] `distribute.py`: the tag is `v{shared_version()}`.
- [x] `release.py --allow-dirty`, then `rehearse.py --staged`, with every version at 0.3.0.

### Task 2: try release-plz

This comes early because the design rests on it, and so far it has only been read.

- [x] Download `release-plz-aarch64-apple-darwin.tar.gz` 0.4.3 (16 MB, from release-plz's GitHub
  release) into a new directory in the scratchpad. Its SHA-256 must be
  `b2c6e636199c7fa9dae8838fbebb49cb99933908eb7dd67f25ec831bb38e1c52`, the digest GitHub reports.
- [x] Run `release-plz update` in scratch clones with Task 1 applied and the `[0.3.0]` entry removed.
  The last three compare with a local copy at 0.3.0, through `--registry-manifest-path`. CI finds a
  break with cargo-semver-checks; here its commit says `feat!:`, which release-plz reads the same way:

| Run | Compared with | Expected |
|---|---|---|
| Nothing else changed | crates.io, at 0.2.0 | every version stays 0.3.0; one `[0.3.0]` entry that covers M26, M24, M24.1 and M22 |
| A fix in `gesta-host` | 0.3.0 | shared 0.3.1; `gesta-iac` and its requirement stay 0.3.0 |
| A fix in `gesta-iac` | 0.3.0 | `gesta-iac` 0.3.1; the requirement says 0.3.1; shared 0.3.1 |
| A break in `gesta-iac` | 0.3.0 | `gesta-iac` 0.4.0, shared 0.3.1: what Task 3 refuses |

- [x] Write what each run did into the spec. **If one differs, stop and bring it to the user**: the
  design changes before more is built on it.

### Task 3: a published `gesta-iac`, and the hidden break

- [x] `test_published.py`, failing first, on archives built in memory and a fake registry:
  - the version is not published: the staged archive is used;
  - it is published, and only the three generated files differ: the published archive is used;
  - it is published, and a source file differs, is missing or is extra: the staged archive is used;
  - the downloaded archive does not match the index's checksum: refused;
  - `gesta-iac` 0.4.0 with shared 0.3.1 after 0.3.0: refused, and the message names 0.4.0;
  - `gesta-iac` 0.4.0 with shared 0.4.0, `gesta-iac` 0.3.1 with shared 0.3.1, and today's 0.2.0 to
    0.3.0: accepted;
  - a yanked `gesta-iac-cloudflare` is not the last published one.
- [x] `scripts/published.py`:

  ```python
  # Cargo writes these three when it packages. release-plz ignores them too.
  GENERATED = {".cargo_vcs_info.json", "Cargo.lock", "Cargo.toml.orig"}


  def reusable(version, staged):
      """The published archive and its index entry, if crates.io has this version with these files."""
      entry = entries(OWN).get(version)
      if entry is None:
          return None
      data = get("static.crates.io", f"/crates/{OWN}/{OWN}-{version}.crate")
      if data is None or hashlib.sha256(data).hexdigest() != entry["cksum"]:
          raise ValueError(f"{OWN} {version}: the published archive does not match its index entry")
      return (data, entry) if contents(data) == contents(staged) else None


  def refuse_hidden_break(shared, own):
      """gesta-iac-cloudflare shows gesta-iac's traits, so a break in one is a break in both."""
      versions = [e for e in entries("gesta-iac-cloudflare").values() if not e["yanked"]]
      last = max(versions, key=lambda e: number(e["vers"]))
      asked = next(d["req"] for d in last["deps"] if d["name"] == OWN and d["kind"] == "normal")
      if not compatible(asked, own) and compatible(last["vers"], shared):
          raise ValueError(...)  # names both versions, and the shared version to set
  ```

- [x] `release.py` `prepare` calls `refuse_hidden_break`, and packages `gesta-iac` alone. If
  `reusable` finds it, it stages the published archive and index entry, and packages the other crates
  without `-p gesta-iac`. Otherwise it packages all of them together, as today.
- [x] Trial in a clone where `gesta-iac` is the 0.2.0 source at 0.2.0 and the shared crates are 0.4.0:
  - the staged `gesta-iac` has crates.io's checksum;
  - `gesta-iac-cloudflare`'s `Cargo.lock` holds that checksum too;
  - with one line changed in `gesta-iac/src`, both hold the staged copy's.
- [x] Mutation checks, each failing a named test: drop the `contents` comparison; compare all files;
  skip the checksum of the download; swap either half of the condition in `refuse_hidden_break`.

### Task 4: the example's pin

- [x] `test_sync_example.py` and `test_release_delta.py`, failing first:
  - the shared version moves and `gesta-iac` does not: `gesta-iac` keeps its pin, and the change
    counts as release-only;
  - `gesta-iac` moves too: its pin moves to its own version, and the change runs the full suite;
  - an example that pins `gesta-iac` to the shared version, when the two differ, is not release-only.
- [x] `sync_example.py`: `pin_example(manifest, version, own)`. `sync` reads `own` from
  `crates/gesta-iac/Cargo.toml` at the same commit as the other two files.
- [x] `release_delta.py`: `_version_bump` reads `own` at `base`, and expects the example to pin it.
- [x] Mutation check: pin every crate to the shared version. A named test fails.

### Task 5: the interface

- [x] `kms.rs`: `Encrypted` and `ServiceError` become `#[non_exhaustive]`. `Encrypted::new(key: impl
  Into<String>, ciphertext: impl Into<Vec<u8>>)` has no version;
  `.version(impl Into<Option<String>>)` sets one. Google and Vault pass an `Option`.
- [x] `oidc.rs`: `Wanted` becomes `#[non_exhaustive]`, with `Wanted::new(token)`, `.file(variable)` and
  `.audience(impl Into<Option<String>>)`. The module's example uses them.
- [x] Rustdoc on each constructor. `ServiceError`'s says that a caller must handle new variants.
- [x] Change the sites: AWS `kms.rs` and `client.rs`, Google `kms.rs`, Vault `transit.rs` and
  `client.rs`, Infisical `lib.rs`, Cloudflare `dev.rs`, and `gesta-iac`'s `tests/http.rs` and
  `tests/support/service.rs`.
- [x] `cargo test -p gesta-iac -p gesta-iac-cloudflare -p gesta-iac-aws -p gesta-iac-gcp
  -p gesta-iac-hashicorp-vault -p gesta-infisical`, and clippy on the same.
- [x] **Commit 1**, Tasks 1 to 5. It is the last commit that holds the four crates, so their new
  repositories name it.

### Task 6: the four repositories, locally

In `~/dev/gesta/`, whose empty folders the user made for this. The missing
`gesta-iac-hashicorp-vault` is created. `gesta-iac-github` is not touched.

- [x] For each crate, from commit 1:
  - `src/`, `tests/` and the licences as they are, and `fake-http/` as a private member;
  - `Cargo.toml` with every value written out: `version = "0.1.0"`, `gesta-iac = "0.3"`, Rust 1.91, its
    own `repository`, and docs.rs as `documentation`;
  - `rust-toolchain.toml` (1.91.0), `.gitignore`, `CHANGELOG.md`, `release-plz.toml`, `ci.yml` and
    `release.yml` (Task 8).
- [x] Infisical: rename the crate and its import to `gesta-iac-infisical`. Its README says how to move
  from `gesta-infisical`.
- [x] Each README takes its setup from the site, before Task 7 removes it:

| README | From "Key services" | From "Secrets" |
|---|---|---|
| `gesta-iac-aws` | AWS KMS, and the GitHub Actions example | AWS Secrets Manager |
| `gesta-iac-gcp` | Google Cloud KMS | |
| `gesta-iac-hashicorp-vault` | HashiCorp Vault | HashiCorp Vault |
| `gesta-iac-infisical` | | Infisical |

- [x] `lib.rs` includes the README under `#[cfg(doctest)]`, so its Rust compiles. The examples use
  `gesta-iac` alone. Links to the site are absolute.
- [x] Until 0.3.0 is published, build with
  `--config 'patch.crates-io.gesta-iac.path="<worktree>/crates/gesta-iac"'`. Format, clippy, tests and
  docs pass on Rust 1.91. Across the four, 76 offline tests pass and 6 stay ignored, as before the move.
- [x] No commit yet: the lockfile needs the published `gesta-iac` (Phase B).

### Task 7: what leaves gesta

- [x] Remove the four crates, and their lines in `Cargo.toml`, `release-plz.toml`, `build-api.mjs` and
  `website/snippets/Cargo.toml`. `cargo metadata` updates the lockfile.
- [x] `website/snippets/tests/infrastructure.rs`: replace the four crates' examples with `Keeper`, a
  small `KeyService` that posts to a company's own key server through `gesta_iac::http`. A test seals
  and opens a stage with it against `fake-http`.
- [x] `infrastructure/key-services.mdx`:
  - `#key-services` shows `Keeper`, and "Another service" explains how it is written;
  - a table names the three crates, links their repositories and says which key each one takes;
  - the three setup sections go. "Credentials" and "In GitHub Actions" stay, for any service.
- [x] `infrastructure/secrets.mdx`: the three setup sections go, and a table links the three crates.
- [x] `reference/api.mdx`: the four entries become one sentence that links to the table.
- [x] An infrastructure page gets the short section from the spec's Risks: what two versions of
  `gesta-iac` look like in an error, and `cargo tree -d`.
- [x] `CHANGELOG.md`: remove the `[0.3.0]` entry.
- [x] `AGENTS.md`: the repository map, the dependency arrows, and the rules for versions, for new crates
  and for provider repositories.
- [x] `docs/PLAN.md`: the "Releases" and key service decisions say where providers live and that
  `gesta-iac` has its own version. M26's live tests move to the provider repositories.
- [x] The wrong release names:
  - "0.3" becomes "0.2" in `worker-script.mdx`, `worker.rs`, M24.1's record and `workers_api.rs`;
  - "0.4.0" becomes "0.3.0" in `compacting.mdx`, M22's and M24.1's records, M22's two specs, and the
    two specs of 24 December.
- [x] `git grep` finds the four crates' names only in records, specs, plans, and the pages and rules
  that say where they went.

### Task 8: the shared workflow

- [x] `.github/workflows/provider.yml`, on `workflow_call`, with `contents: read` and actions pinned by
  commit as in `ci.yml`: format, clippy, tests, docs with warnings denied, and `cargo package`.
- [x] In each repository:
  - `ci.yml` calls it on pull requests, at a pinned gesta commit;
  - `release.yml` runs on `main`: the shared workflow, then release-plz's `release-pr` with the App's
    token, or `release` when a release pull request merged. Only `release` uses the `release`
    environment and `id-token: write`, so an ordinary merge asks nobody for approval.
- [x] The pinned commit is filled in after the merge (Phase B). Until then a check of the repositories'
  files fails on the placeholder, so it cannot be pushed.

### Task 9: verify, and open the pull request

- [x] The offline rung, every command in AGENTS.md, with the Postgres suites. The site is built with
  `SITE_URL=https://gesta-rs.github.io/gesta/`.
- [x] `release.py`, then `rehearse.py --staged --dev`, with all versions at 0.3.0.
- [x] The same in a clone with the shared crates at 0.4.0 and `gesta-iac` at 0.3.0.
- [x] `release-plz update` again, on the finished branch: 0.3.0 stays, with one entry.
- [x] A review by an agent that has not seen this plan's reasoning, on the branch's diff. It led to
  `release.py --releasing`, a shallow checkout and per-job concurrency in the providers' `release.yml`,
  release-plz by checksum there, and a `Keeper` that never quotes a plaintext.
- [x] The secrets scan. **Commit 2**, Tasks 7 and 8.
- [x] **Checkpoint: ask to push the branch and open the pull request.** It names the affected crates,
  the `gesta-infisical` move, the constructors, and the checks run.

---

## Between the phases (the user)

1. Merge the pull request. release-plz then opens a release pull request that changes the changelog.
2. Merge that one, and approve the release. CI publishes 11 crates at 0.3.0, tags `v0.3.0`, and tests a
   project against crates.io.

If a real-account run of M22 is wanted before the release, it goes before step 2.

## Phase B: the provider repositories

### Task 10: against the published crate

- [x] `gesta-iac` 0.3.0 is on crates.io. Drop the patch, write each lockfile, date each changelog's 0.1.0,
  and run each repository's checks again.
- [x] A project with `gesta-iac-cloudflare` 0.3.0 and all four crates builds, and `cargo tree -d` lists
  no second `gesta-iac`.
- [x] Pin the workflow to the release commit, `v0.3.0`: its `provider.yml` is the merge commit's.
  `cargo publish --dry-run` in each.
- [x] One first commit in each, naming gesta's commit 1. The secrets scan runs on each.
- [x] **Checkpoint: ask to create four public repositories under `gesta-rs` and push them.**
- [x] CI passes in each.

### Task 11: publishing (the user, with this session's commands)

- [x] Give the `gesta-releases` App access to the four, with its variable and secret. The App covers every
  repository of the organization, which now holds both.
- [x] Create a `release` environment in each: `main` only, with a required reviewer. Each `main` has
  gesta's ruleset, and each 0.1.0 its tag and release.
- [x] `cargo publish` each crate's 0.1.0 by hand, then add its Trusted Publisher: owner `gesta-rs`, the
  repository's name, `release.yml`, environment `release`.
- [x] Yank `gesta-infisical` 0.1.1 and 0.2.0, and remove its Trusted Publisher.

### Task 12: loose ends

- [x] A small pull request to gesta: the README and `start/install.mdx` name 0.3.0 and its 11 crates.
  They named 0.1.1.
- [ ] Tell the `gesta-iac-github` session: `gesta-iac = "0.3"`, the shared workflow, and `release.yml`.
