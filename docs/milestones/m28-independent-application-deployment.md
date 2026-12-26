# M28: Independent application deployment

Done 2026-12-26. Gesta 0.6.0 requires
[gesta-iac 0.4.1](https://github.com/gesta-rs/gesta-iac/releases/tag/v0.4.1).
Design: `docs/superpowers/specs/2026-12-26-m28-independent-application-deployment-design.md`.

## What changes

Plain Workers use `gesta-iac-cloudflare` without a model. The bank uses `DomainWorker` and
`Runner` from `gesta-deploy-cloudflare`. Both programs declare the same `Cloudflare.WorkerScript`
resource. The model runner installs a guard. Without it the provider refuses guarded state,
including an interrupted deployment's previous Worker.

`gesta-deploy` checks model requirements and runs application commands against an endpoint.
The Cloudflare target resolves stages, Workers and object inventories. SQLite migrations live
in `gesta-sqlite-migrations`. Models name SQLite, Postgres, queues, blob stores and secrets.
The target supplies D1, Hyperdrive, queues, R2 and secret bindings.

## Upgrade and rollback

The Rust imports change. The manifest's revision, serialized binding names, delivery lanes and
stored Worker fields do not. Keep the same bundle and inputs to check the infra upgrade alone.
A different build can plan a code update. No state migration, new state Worker or key rotation
is needed. Finish an interrupted operation with the version that started it. Close the session
before switching versions.

- A 0.5.1 bank program deployed to a fake account. With the same modules, the new program
  and then the old program planned no changes, both normally and with refresh. Refresh made
  only reads. All 10 sealed rows and the resolved outputs matched. The check ran with local
  files and again with a local state Worker and a fake key service.
- A pending SQLite delivery and a pending Postgres delivery from 0.5.1 drained in Memory
  against SQLite and Postgres 17. Both databases held the expected account. Neither lane
  had pending work left.
- Under Wrangler 4, the old and new bank returned identical manifest bytes. The dev directory
  kept both keys with mode 0600. The ops program resolved the bank URL and sealed access key
  in render-only mode.

## Checks

- Rust 1.93.1: workspace formatting and native Clippy, wasm Clippy including the Postgres
  Worker, 77 engine tests, 76 tests across four external providers, 25 Cloudflare provider
  tests and 44 deployment tests. The guarded Worker tests interrupt create, update,
  replacement and deletion at state writes and lose provider acknowledgements.
- Memory passed 29 backfill and 16 Postgres tests. The bank passed 28 story and late-consumer
  tests and two Postgres tests. Selecting the Postgres build without a database reported the
  missing `PG` binding.
- The release scripts passed 45 tests. Rust 1.91 resolved all 15 staged packages against
  the published engine. The standalone provider, named state, URL state and portable admin consumers
  passed their dependency checks. The Worker build used `worker-build` 0.9.0.
- A plain SQLite counter survived a Wrangler restart. Seat booking, retry, consistent read and
  rejection passed. The old and new state clients read the same sealed stage and history across
  a change. All five HTTP store and inventory tests passed in a separate run.
- The local bank passed seven bank and four sealing tests, a two-build backfill with one owner,
  compaction, transfers, ordered Feed delivery and a Postgres projection through Hyperdrive.
  Authenticated status commands reached the Feed, vault and Accounts backfill routes.
- The row log counted 3,819 billed writes for two move tests and one Feed test together.
  The separate Postgres run recorded 2,193. These are samples, not the cost of a live stage
  lifecycle.

## Mutation checks

Each change below made its named test fail in an isolated copy.

- Removing signing checks after reference resolution: `referenced_signing_keys_must_be_valid_and_distinct_after_resolution`.
- Skipping fresh rotation evidence after a lost upload acknowledgement: `retiring_a_root_needs_a_live_check_before_the_upload_that_drops_it`.
- Allowing an arbitrary Durable Object Worker to receive the admin key: `only_a_signed_application_can_receive_an_admin_key`.

## Live verification

The matching local run logged 4,491 billed writes for the bank and 18 for the recorder.
The plain counter incremented twice across a Wrangler restart. Both programs kept state in
local files. No state Worker or custom domain was needed.

On Cloudflare the standalone counter returned 1 and 2. The first HTTP client received 403.
After teardown, a new run with an identifying user agent succeeded. The first requests to
the new route returned 404 until it propagated.

The 0.5.1 program deployed the bank. Opening one account recorded `Opened` and the welcome
bonus `Deposited`. With the same 0.5.1 bundle, the 0.6.0 program reported six unchanged
resources both normally and with refresh. The outputs matched. Changing the maximum watch
age updated one Worker and replaced nothing. The summary and event history matched the
pre-update reads. A final refresh reported no changes.

The bank refused to destroy its protected archive. After `unprotect archive`, destroy
succeeded. REST listings found neither stage's prefix on Workers, Durable Object namespaces,
D1 databases, queues, R2 buckets, KV namespaces, custom domains or zone routes. Analytics
reported zero Durable Object writes before, during and after the run. Analytics lag and
exclude destroyed stages, so the live write count is unknown.

The run did not switch versions during an interrupted deployment or exercise ops over HTTP.
The three new crates started at 0.1.0 with SQLite migrations, HTTP administration and typed
binding names respectively. Use the shared 0.6.0 release for the full deployment APIs.
