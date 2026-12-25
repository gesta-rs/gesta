# Provider repositories: design

Status: approved 2026-12-24. The release scripts' part was corrected the same day, while the plan was
written: an unchanged `gesta-iac` is staged from its published archive.

The provider crates outside Cloudflare move to repositories of their own, one each, and publish on
their own schedule. `gesta-iac` stays here and gets its own version, so that a runtime release no
longer breaks every provider.

This is release and repository work. It changes no runtime behaviour and deploys nothing, so it
climbs only the offline rung of the ladder, and it is not a milestone.

## Why `gesta-iac` needs its own version

Every public crate here shares one version. Cargo treats each 0.x minor as incompatible, so 0.3.0 and
0.4.0 of `gesta-iac` are two crates with two unrelated `Provider` traits. A stack that mixes a
provider built for one with a `gesta-iac-cloudflare` built for the other does not compile.

`gesta-iac/src` did not change in 0.1.1 or in 0.2.0. Under one version, each of those releases would
still have forced a new release of every provider.

`gesta-iac-github` shows it today. It asks for `gesta-iac = "0.1.1"`. Beside `gesta-iac-cloudflare`
0.2.0, Cargo picks 0.1.1 and 0.2.0, and the build fails.

## Decisions

| Question | Decision |
|---|---|
| What moves | `gesta-iac-aws`, `gesta-iac-gcp`, `gesta-iac-hashicorp-vault`, and `gesta-infisical` as `gesta-iac-infisical`. |
| What stays | `gesta-iac` and `gesta-iac-cloudflare`. The Cloudflare crate depends on `gesta-core` and on the state Worker. |
| `gesta-iac`'s version | Its own, starting at 0.3.0. The other public crates keep the shared version. |
| What a provider asks for | One caret requirement: `gesta-iac = "0.3"`. Never a range. |
| Provider versions | Each starts at 0.1.0 and follows its own changes. |
| The fake server for tests | Copied into each repository as a private crate. |
| Docs | The site keeps the concepts. Each provider's setup moves to its README. |
| `gesta-infisical` | Yanked once `gesta-iac-infisical` is published. Never deleted. |
| 0.3.0 | Published after the split. Its first release run was cancelled. |

### What was not chosen

| Option | Why not |
|---|---|
| Keep one version; providers ask for a range, `>=0.3, <0.5` | Cargo takes the newest version a range allows, not the one the stack already uses. With `gesta-iac-cloudflare` 0.1.1 and a provider asking for `>=0.1.1, <0.4`, it picked both 0.1.1 and 0.2.0. |
| Move `gesta-iac` to its own repository too | The release scripts would need no change. But the engine and the Cloudflare providers change together: M17 and M26, the two milestones that changed `gesta-iac/src` since the rename, both changed the Cloudflare crate's source too. Each would become two pull requests and two releases. |
| Leave the providers here | They would release only when the runtime does, which is what this change is for. |

## Part 1: `gesta-iac` on its own version

`crates/gesta-iac/Cargo.toml` replaces `version.workspace = true` with `version = "0.3.0"`. The
workspace dependency becomes:

```toml
gesta-iac = { path = "crates/gesta-iac", version = "0.3.0" }
```

It is a caret requirement with all three numbers, not an exact pin.

- A provider asking for `0.3` and a Cloudflare crate asking for `0.3.1` settle on one version.
- release-plz rewrites the requirement whenever `gesta-iac` moves, even by a patch, and so releases
  the shared crates too. Every release therefore still has a new shared version, and the tag stays
  `v{shared version}`. `gesta-iac` moves only when it changed.
- The Cloudflare crate never asks for less than the `gesta-iac` it was tested with.

### A breaking `gesta-iac` needs a breaking shared version

`gesta-iac-cloudflare` shows `gesta-iac`'s traits to its users. If `gesta-iac` goes to 0.4.0, a
Cloudflare crate that goes from 0.3.0 to 0.3.1 would break them in a patch. release-plz would propose
exactly that: it counts a changed dependency as a patch.

A new check refuses it. It compares the `gesta-iac` requirement of the last published
`gesta-iac-cloudflare` with the new version. If they are incompatible, the shared version must be too.
The release PR fails and names the fix: a pull request that sets the shared version. release-plz keeps
a version that is already ahead of crates.io.

The same rule holds for each provider: raising `gesta-iac`'s minor raises the provider's.

### The release scripts

| File | Change |
|---|---|
| `release.py` | A crate has the shared version or, for `gesta-iac` alone, its own. Each pinned crate is still required as `=shared`; `gesta-iac` as its own version, with a caret. The manifest records each crate's version beside the shared one. |
| `published.py` | New. It finds a `gesta-iac` that is already published (below), and holds the new check. |
| `publish.py` | Reads each crate's version from the manifest. |
| `rehearse.py` | The probe asks for each crate at its own version. |
| `sync_example.py` | Pins `gesta-iac` in the first project to its own version. |
| `release_delta.py` | Accepts that pin. A release that also moves `gesta-iac` runs the full suite. |
| `distribute.py` | Takes the tag from the shared version, not from the first crate. |
| `ci.yml` | No change to the release jobs: the tag is still the shared version. |

**A version that is already published.** Most releases will not change `gesta-iac`. Its archive still
differs from the published one, because Cargo records the commit in `.cargo_vcs_info.json`. The 0.2.0
source packaged at a later commit differs from the archive on crates.io in that file alone.

Staging the new archive would break the release halfway. `gesta-iac-cloudflare`'s archive holds a
`Cargo.lock` with `gesta-iac`'s checksum. In a trial, staging wrote the new archive's checksum there.
The publish job, which builds against crates.io, would write the published one's. The two archives
would differ, and the release would stop after sending crates that can never be replaced.

So `release.py` packages `gesta-iac` first. If crates.io has that version and every file matches, it
stages the published archive and its index entry, and packages the other crates without it. Cargo then
takes `gesta-iac` from crates.io, and the lockfile agrees with the publish job's. Three files may
differ: `.cargo_vcs_info.json`, `Cargo.lock` and `Cargo.toml.orig`, the three release-plz ignores too.

- **The files match.** The staged checksum is the registry's, so the publish job finds `gesta-iac`
  verified and does not send it. This holds for a retry too.
- **They do not match.** Between releases that is normal: a pull request changed `gesta-iac` and
  release-plz has not raised its version. The changed copy is staged, so the rehearsal tests it. A
  release in that state stops before it sends any crate, with the checksum check it has today. A
  release pull request in that state fails its own check first (`release.py --releasing`), while the
  version is still easy to raise. It can happen: release-plz overlooks what the manifest inherits from
  the workspace, and dev dependencies.
- **The version is yanked.** It is refused: a crate that was withdrawn needs a new version.

## Part 2: the interface, before it is published

`gesta_iac::http`, `kms` and `oidc` came with M26 and are not on crates.io yet. Once they are, a change
that breaks them costs a minor of `gesta-iac` and a release of every provider. Two of their types
cannot grow as they are, because providers build them field by field:

| Type | Change |
|---|---|
| `kms::Encrypted` | `#[non_exhaustive]`, with `Encrypted::new(key, ciphertext)` and `.version(v)` |
| `oidc::Wanted` | `#[non_exhaustive]`, with `Wanted::new(token)`, `.file(f)` and `.audience(a)` |
| `kms::ServiceError` | `#[non_exhaustive]`. Providers only make its variants, so none of them changes. |

This touches six places that build an `Encrypted` and five that build a `Wanted`. `KeyService` and
`SecretSource` can already grow by a method that has a default.

## Part 3: what leaves this repository

Removed: the four crates and everything that names them.

| Where | What |
|---|---|
| `Cargo.toml`, `Cargo.lock` | members and workspace dependencies |
| `release-plz.toml` | their lines in `changelog_include` |
| `website/scripts/build-api.mjs` | their rustdoc |
| `website/snippets` | four dependencies, and the examples built on them |
| `CHANGELOG.md` | the `[0.3.0]` entry, which release-plz writes again (Part 5) |
| `AGENTS.md` | the repository map, the dependency arrows, and the rules for versions and new crates |
| `docs/PLAN.md` | a decision that says where providers live. M26's live tests move to the provider repositories. |

M7's and M26's records stay as they are: they say what was true then. `crates/fake-http` stays,
because `gesta-iac` and `gesta-iac-cloudflare` test with it.

### Docs

The site keeps what is true of every provider. The README of each crate holds what is true of one.

| Page | Keeps | Moves out |
|---|---|---|
| Key services | what a key service is, sealing a stage, keeping a key of your own, credentials, GitHub Actions, the keyring, writing another | the AWS, Google Cloud and HashiCorp Vault sections |
| Secrets | environment, dotenv, commands, writing a source | the Infisical, HashiCorp Vault and AWS Secrets Manager sections |
| API reference | `gesta_iac`, `gesta_iac_cloudflare` | the four crates' entries |

Each page gets a table of the known crates that links to their repositories. The examples on "Key
services" use a small `KeyService` written in `website/snippets`, which "Another service" then
explains.

The site cannot compile examples against the published providers. They would bring the published
`gesta-iac` beside the local one: the same two-version failure, on every breaking change here.

## Part 4: a provider repository

`gesta-rs/gesta-iac-aws`, `-gcp`, `-hashicorp-vault` and `-infisical`, all public, each with one public
crate:

```text
Cargo.toml          the crate, and a workspace that adds fake-http
src/  tests/        moved as they are
fake-http/          private, copied from gesta
README.md           setup, credentials and permissions; its Rust compiles as doctests
CHANGELOG.md  LICENSE-APACHE  LICENSE-MIT  rust-toolchain.toml  release-plz.toml
.github/workflows/  ci.yml, release.yml
```

In a trial, the four crates built outside this workspace with no change to their source, and all 76 of
their offline tests passed. The 6 live and emulator tests stay `#[ignore]`.

- **History.** The first commit is a copy that names the gesta commit it came from.
- **`fake-http`.** 228 lines, copied. It can lose an answer after the request took effect, which every
  provider's crash tests need. Publishing it would add an API to keep stable. If the copies start to
  differ, publish it then.
- **CI.** Format, clippy, tests and docs on Rust 1.91. The steps live in one reusable workflow in
  `gesta-rs/gesta`, which each `ci.yml` calls at a pinned commit.
- **Releases.** release-plz's own flow: a release PR, then `release-plz release` when it merges, with
  Trusted Publishing, in a `release` environment that asks for a reviewer. One crate needs none of
  gesta's scripts. `release.yml` stays in each repository, because crates.io's publisher names it.

`gesta-iac-github` is being built in a session of its own. It needs two things from this design:
`gesta-iac = "0.3"` in place of `"0.1.1"`, and the same workflows. It may keep `wiremock`.

### Infisical

| | Before | After |
|---|---|---|
| Dependency | `gesta-infisical = "0.2"` | `gesta-iac-infisical = "0.1"` |
| Import | `gesta_infisical::Infisical` | `gesta_iac_infisical::Infisical` |

Nothing else changes: the type, its methods and its environment variables stay the same. The old
crate has 10 downloads and no dependents. Yanking 0.1.1 and 0.2.0 stops new projects from choosing it,
and existing lockfiles keep working. Deleting it would free the name for anyone after 24 hours, which
is not safe for a crate that handles secrets.

## Part 5: publishing 0.3.0

0.3.0 is not published. Its release run, for `d734839`, was cancelled on 2026-12-23. Approving it would
have published four crates and then stopped: `gesta-iac-aws` is fifth in the order, it is not on
crates.io, and Trusted Publishing cannot create a crate.

As things stand, nothing can publish 0.3.0. When M24 merged, release-plz found 0.3.0 ahead of
crates.io and kept the version. It then found a `[0.3.0]` entry in the changelog, changed nothing and
opened no release PR. The publish job runs only when a release PR merges.

So the split removes the `[0.3.0]` entry, and that starts the release again. release-plz writes the
entry anew and opens a release PR that changes only the changelog. Merging that PR runs the publish
job, as for any release.

- The new entry covers everything since 0.2.0. Today's names only M26.
- Whatever merges before the release ships in 0.3.0, breaking changes included. M22, M24 and M24.1 are in
  it.
- The split corrects the pages and records that name the wrong release. M24.1's say "0.3 or earlier"
  where they mean 0.2, and M22's say 0.4.0 where they mean 0.3.0.
- The providers wait for 0.3.0, so it should not wait for long.

## Order of work

| # | Step | Who |
|---|---|---|
| 1 | One pull request to gesta: Parts 1, 2 and 3 | this session |
| 2 | Merge it, then the release PR, and approve the release | you |
| 3 | Create four public repositories, push, and see CI pass | this session, on your word |
| 4 | Give the release GitHub App access to them, with its variable and secret | you |
| 5 | Publish each crate's 0.1.0 by hand, then add its Trusted Publisher | you |
| 6 | Yank `gesta-infisical` 0.1.1 and 0.2.0, and remove its Trusted Publisher | you |

Each repository's history is scanned for secrets before its first push. Between steps 1 and 3 the
site's tables link to repositories that do not exist yet.

## Verification

**Offline, before the pull request**

- The whole offline rung, with the site built under its published base.
- The scripts' tests, plus new ones: a release where `gesta-iac` is new, unchanged, half sent, and
  published with different contents; and a breaking `gesta-iac` under a patch of the shared version.
- Each new check is broken on purpose, and a named test must fail.
- `rehearse.py --staged` with `gesta-iac` at the shared version, and with the shared crates at 0.4.0
  beside `gesta-iac` 0.3.0.
- A staging in a clone where `gesta-iac` is unchanged since 0.2.0: `gesta-iac-cloudflare`'s lockfile
  must hold the checksum crates.io has.
- `release-plz update` 0.4.3, the version CI uses, in a clone. It must keep 0.3.0, write one changelog
  entry, and carry a trial patch of `gesta-iac` into the requirement and the shared version.

The last check matters most, so it ran first, on 2026-12-24. Each run compared a clone that had Part 1
and no `[0.3.0]` entry. The last three used a local copy at 0.3.0 as the published release:

| Changed | Shared version | `gesta-iac` | Its requirement |
|---|---|---|---|
| Nothing (against crates.io, at 0.2.0) | 0.3.0, with one entry for all since 0.2.0 | 0.3.0 | `0.3.0` |
| A fix in `gesta-host` | 0.3.1 | 0.3.0 | `0.3.0` |
| A fix in `gesta-iac` | 0.3.1 | 0.3.1 | `0.3.1` |
| A break in `gesta-iac` | 0.3.1 | 0.4.0 | `0.4.0` |

The last row is the release that the new check refuses.

**In each provider repository, before its first publish**

- Its tests pass against `gesta-iac` 0.3.0 from crates.io.
- A project that uses all four crates with `gesta-iac-cloudflare` 0.3.0 resolves one `gesta-iac`.
- `cargo publish --dry-run`.

## Risks

- **Every breaking `gesta-iac` still costs a release of each provider.** The split makes that rarer,
  not free. Until all have released, a stack that uses a late one stays on the older `gesta-iac`.
- **A mixed stack fails with a confusing error.** The compiler says `Provider` is not implemented, and
  mentions two versions of `gesta_iac` in a note. The infrastructure pages get a short section that
  shows the error and its fix, `cargo tree -d`.
- **Four copies of `fake-http`** can drift apart.
