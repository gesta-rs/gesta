# M21 design: First release

Status: approved for implementation 2026-12-19. [Roadmap](../../PLAN.md), M21.

A project outside this repository must be able to build a model, test it, run it under `dev`,
build the state Worker and deploy without a Gesta checkout. The first crates.io release targets
`0.1.1` from `gesta-rs/gesta`. Keep the GitHub prerelease `v0.1.0` at its original commit.
Preparing the release does not create the tag, publish a crate or deploy a Worker.

## Release set

Keep the workspace private by default. Opt in the twelve top-level library and Worker packages
under `crates/`. Keep the conformance Worker, bank, docs snippets and spikes private. Publish
`gesta-conformance` so another platform can implement `Harness` and run the same scenarios.

Use one workspace version. Add the exact matching version beside each internal release dependency's
path, including optional dependencies. Cargo keeps the path locally and publishes the version.
Include repository, license, description and documentation metadata in each package. Inspect the
archives for missing source files, credentials, local state and build products. Test the packaged
`gesta-state` crate separately: its test-only self-dependency enables `rusqlite` by path and cannot
be assumed to survive packaging.

Use Cargo metadata for membership and dependency order. Include normal, build and optional edges
on every target. Include versioned dev dependencies because Cargo resolves them when packaging.
Check the graph against these expected layers:

1. `gesta-macros`, `gesta-iac`, `gesta-state`.
2. `gesta-core`, `gesta-infisical`, `gesta-state-worker`.
3. `gesta-host`, `gesta-iac-cloudflare`.
4. `gesta-memory`, `gesta-client`, `gesta-cloudflare`.
5. `gesta-conformance`.

Publish `gesta-state-worker` before `gesta-iac-cloudflare` even though the latter uses it only at
run time. Serialize uploads. Wait for the exact version to resolve before publishing a dependent.
The public sparse index returned 404 for all twelve names on 2026-12-19. That neither reserves the
names nor proves the publisher has permission. Recheck ownership and new-crate rate limits before
cutting the tag.

## Build the state Worker outside the repository

`gesta-iac-cloudflare/src/remote.rs` currently joins `../gesta-state-worker` to its compile-time
manifest directory. A registry installation has no such layout. The installed binary must also
work after the original Cargo cache is deleted.

Resolve `gesta-state-worker` at exactly the provider's package version. Create a temporary,
standalone Cargo project with its own `[workspace]`, a minimal target and that exact dependency.
Use `cargo metadata --format-version 1` to locate the direct dependency by package ID. Require the
expected registry source, name and version. Let Cargo handle authentication, checksums and its
cache. Do not guess a cache path, fetch `latest` or run a build in the registry source tree.

Copy the resolved package's normalized manifest and build inputs to a fresh writable directory.
Preserve the release profile used by the workspace. Build the actual `cdylib` with the existing
`Bundle::build`, on stable with `panic_unwind: false`. A wrapper that merely depends on the rlib
is not proof that the Worker exports survived linking. Check the bundle by serving it under
workerd and exercising the state protocol. Remove the temporary project on success and failure.
Concurrent initializations must not share a build directory.

For unreleased development, let an explicit local source override select a workspace Worker.
Keep the registry path as the default for consumers. Document the override for repository tests.
Never fall back to a sibling directory or an older version after a registry error. Keep token
resolution, confirmation, writing a generated token before upload, ownership checks and the
post-deploy probe unchanged. Fail before writing a token or contacting Cloudflare if the build
fails. Do not pass the state token or Cloudflare credentials to the build.

## Review, publish and tag

Run the credential-free registry rehearsal on PRs and `main`. Keep the checksums and archives
from the tested commit. A dry run against crates.io cannot check the first release before its
dependencies exist.

Use release-plz for release PRs, semver checks and the changelog. Keep one workspace version.
The standalone example must use the same exact pins. Protect `main` and require PR review.
A release PR never tags or publishes by itself.

Bootstrap the twelve new names with local Cargo after explicit approval. Trusted Publishing
requires a published crate. Enable CI publication only after every crate trusts the protected
GitHub environment. See `AGENTS.md` for the App, reviewer and publisher settings.

For later releases require a merged release PR at the tested SHA and environment approval.
Run release-plz on that SHA for each missing package in dependency order. Disable per-package
tags and GitHub Releases. Keep registry writes in Cargo. Cargo repackages the checkout, so check
each published checksum against the rehearsed archive before proceeding to the next package.

Check all owners and existing versions before the first write. On retry, skip only matching
versions. Require agreement between the crates.io API and sparse index. Stop on a conflicting
checksum, unexpected owner, yank or unresolved upload. Resume at the same commit with the same
archives. Never automatically yank. A bad published archive needs a new version.

Create one `vMAJOR.MINOR.PATCH` tag and GitHub Release on the tested SHA only after the public
consumer passes. Never move a tag.

## Release conventions and installation

Record the versioning, PR and release-note rules in `AGENTS.md` and keep the corresponding
repository guidance consistent. In `0.x`, bump the minor for incompatible API, stored data or
protocol changes. Use a patch for compatible fixes. A PR identifies affected crates, user-visible
changes, compatibility and checks run. Release notes name migration steps, rollout order, minimum
toolchain, known limits and the exact versions published. Announce the release only after every
crate resolves and the consumer check passes.

Write the README and install guide for a new project. Show registry dependencies, a small model,
a memory test, Worker and infra entry points, `dev` and teardown. Keep source-contributor setup
separate. Use the same compiled example for the guide and the external verification. Keep the
published site truthful until the crates are available.

## Acceptance

- Check the declared Rust 1.91 minimum independently of the pinned 1.93.1 development toolchain.
  Resolve a fresh lockfile. Check native builds and the wasm dependency restrictions. Test the
  optional macros and Postgres paths. Resolve any minimum-version mismatch before publishing.
- Exercise malformed and mismatched tags, private dependencies, an interrupted publish, a lost
  upload response, matching and conflicting retries, index delay and a refused owner. Prove a
  conflicting archive cannot be skipped by disabling the checksum comparison in a disposable copy.
- Run the consumer outside the repository with a clean Cargo home. Verify the Gesta packages come
  from the intended registry. Build the state Worker twice, including with a warm offline cache.
  Test an unavailable version, a failed build and concurrent builds. Run the state store HTTP suite
  against that bundle and the example's command and read through `dev`.
- After explicit release approval, publish from the reviewed SHA and repeat the clean consumer check against
  crates.io without overrides. Record each version and checksum. Keep M21 open until this succeeds.
- Measure the same small deployment locally. Only with separate live approval and fewer than 50,000
  projected row writes, deploy a unique test stage from the registry-only project. Check one write
  and its read, destroy the stage and verify the account inventory is clear of its resources. Do not
  replace an existing state Worker. Record the results and any remaining limits before closing M21.
