# Plan: Gesta

Gesta is a Rust framework for domain-driven backends built with CQRS and event sourcing on Cloudflare.
A model's aggregates, views, policies and sagas live in Durable Objects, Workers serve the HTTP API, and
a native Rust infrastructure-as-code engine deploys it all through the Cloudflare REST API. It is
inspired by [Alchemy](https://alchemy.run) (TypeScript and Effect).

This file holds the decisions that shape gesta, the platform facts behind them, and the milestones. A
milestone is planned here (why, scope, verification), designed in its spec under
`docs/superpowers/specs/`, built on a branch `m<N>-<slug>`, and closed with its record under
`docs/milestones/`: what shipped, the results with numbers, decisions, findings and known limits.

## Decisions

Each names the milestone that made it. Its record and spec give the reasons in full.

### Project

- **The name** is `gesta`, Latin for "deeds, things done" (crate prefix `gesta-`). It was `crucible`
  until 2026-12-15, after M13, and was renamed because an API framework holds that name on crates.io.
  The records use the new names; what runs before then deployed was named `crucible-*`.
- **Our own core** (Phase 0, M1). Neither cqrs-es 0.5 nor ddd_cqrs_es 0.3 is a dependency. cqrs-es's
  `Send` bounds and async `handle` fight the Workers runtime's `!Send` futures and a synchronous commit;
  ddd_cqrs_es reads the system clock, which panics on `wasm32-unknown-unknown`. Gesta borrows their
  ideas: upcasters, story-style tests, expected versions, idempotency keys and contract tests for
  stores (the conformance suite).
- **A portable core** (M1, M2). `gesta-core` and `gesta-host` are platform-neutral. `gesta-memory`
  runs them on rusqlite for tests and `gesta-cloudflare` on Durable Objects. Both build for
  `wasm32-unknown-unknown` with no tokio, mio or getrandom.
- **Traits first, macros on top** (M5). The core is plain traits and enums. `#[derive(Event)]`,
  `#[derive(Command)]`, `#[aggregate]` and `#[saga]` came once the traits were stable.
- **CI** (M21.1). GitHub Actions checks implementation PRs, reuses verified merge trees and
  publishes the site from a green `main` to `https://gesta-rs.github.io/gesta/`. The
  `wrangler dev` and real-account rungs stay manual.
- **Releases** (M21). This workspace's public crates share one version on crates.io. A
  release-plz PR proposes the release. After review and environment approval, CI uses Trusted
  Publishing. It tags the release only after verifying the checksums and testing an external project.
- **The IaC engine and external providers publish independently** (2026-12-25). Each provider
  requires one compatible line of `gesta-iac` from crates.io. Release engine changes first.
  `gesta-state-cloudflare` builds the state Worker at its own exact version.
- **Application deployment is separate from the provider** (2026-12-26). `gesta-deploy` checks
  logical requirements and speaks the admin protocol. `gesta-deploy-cloudflare` maps a model to
  `Cloudflare.WorkerScript` and guards its deployment. The generic provider rejects a guarded
  Worker without its guard, including on recovery. The state Worker needs neither application crate.
- **The real account is on the free plan** (2026-12-18). It allows 100,000 Durable Object rows written
  a day, account-wide. A real-account run is measured under `wrangler dev` first, with `GESTA_ROW_LOG`,
  and read back with `usage` before its stage is destroyed. A day's runs stay at or under 50,000
  measured rows (M16). Work that needs more waits for a paid plan.

### Runtime

- **A commit is one synchronous transaction** (Phase 0, M1, M2). `decide`, `evolve`, `keys`, `react`
  and `project` are pure and synchronous, and the commit runs in `transactionSync`, called through
  `js_sys` because workers-rs does not bind it. Nothing awaits inside a commit; I/O runs between
  transactions in bounded, idempotent steps.
- **One object protocol, two SQLite engines** (M1). `gesta-host` implements commits, receipts, the
  outbox and delivery once, over a synchronous `SqlConn`: rusqlite in Memory and the native host,
  Durable Object SQLite on Cloudflare. Stories run the same SQL. Alchemy keeps separate
  in-memory and Durable Object platforms.
- **Share recovery, not scheduling** (M29). `gesta_host::driver` orders the steps of a drain
  and its jobs. A host serializes each address's transactions, releases storage for I/O and
  publishes only committed writes. It must recover a wake without another request, even when
  it loses the notification after commit. A continuation can disappear. The job cannot.
- **One owner per native stage** (M30). Lock the directory before provisioning. Store the wake
  in the object's transaction. A running pass survives as a claim, not a serialized plan.
  Rebuild the deadline index from registrations at startup. Never scan for jobs to make up
  for a missed registration.
- **One Durable Object class per model** (M2). Objects are named `{Model}.{kind}:{Name}/{key}` and are
  reached with `stub.fetch` and JSON, since Rust Durable Objects cannot be JavaScript RPC targets.
  `export_model!` expands the class in the user's crate.
- **A panic rolls back** (M2). Workers build with `worker-build --release --panic-unwind`, so a
  panicking `decide` rolls back and answers 500 instead of trapping the instance. Library crates deny
  `unwrap`, `expect`, `panic!` and indexing.
- **Delivery goes through an outbox** (M1, M2, M10). A commit writes what it must deliver, and the
  alarm drains it: one lane per target, in order, retried with backoff and dead-lettered after
  `max_attempts`. Consumers skip what their checkpoints cover. A policy's effects take ids derived
  from their cause, so each happens once. Timers and saga outcomes are local lanes of the same outbox.
- **Projections compute their SQL at commit** (M5, M15). The statements travel through the outbox,
  and a fence table applies each event exactly once to D1 or Postgres. Handler projections deliver at
  least once, in order per stream.
- **Three ordering guarantees** (2026-12-11). Per-source order. Causal order, a cause before its
  effect: stamps in M6, the ordered backfill merge in M8, parking in M10. Atomic visibility, a view
  never showing part of a decision (M13). Live delivery promises no order between unrelated sources.
- **Stamps fit in 53 bits** (M6). A stamp is `ms << 10 | counter`. Integers stored in Durable Object
  SQLite stay below 2^53, because they reach JavaScript as doubles.
- **Old history moves to R2 and is read back** (M6). Each object has a storage budget, and writes past
  it are refused with 507 until archiving makes room. A revision bump refolds in bounded steps over
  the archive and the local tail.
- **Backfill streams or merges** (M8). Each instance keeps a catch-up cursor per consumer, and a
  directory of objects lists every instance. Projections and source-keyed views stream history; other
  views merge it in `(stamp, stream, seq)` order. A new instance holds at its source until the merge's
  barrier.
- **An early event parks at its key** (M10). A view key stores and acknowledges an event whose causes
  it has not applied, so the source's lane moves on.
- **Personal data is sealed at ingress** (M12). The aggregate's object turns each `Sealed<T>` value
  into a box before `decide`, under its subject's data key, and forgetting a subject deletes the key.
  A client never sends a box.
- **A decision is a primary-driven two-phase commit** (M13). The involved instance whose name sorts
  first reads the others, decides, holds them and commits. A view key applies a decision's group in
  one transaction.
- **A watch writes no rows** (M14). A WebSocket's cursor lives in its hibernatable attachment, and a
  push pass after each writing transaction plans its frames.
- **What a client sends is untrusted** (M5, M10, M15, M19). `gesta-host` verifies each nonempty
  consistency token under a separate signing key before dispatch. A merge verifies both operands
  and signs the result. HTTP projection reads still need a hook and ask at most 32 streams.
- **Root retirement requires coverage** (M19). A holder registers before its first wrap commits.
  A rotation fences old writers, then visits every registered holder. An existing vault without
  proven coverage needs an authoritative inventory before retirement.
- **History is rewritten only by a declared rewrite or a delete** (M18), never to change a shape,
  and removed only by a delete or a declared compaction (M22). Shapes change through revisions and
  upcasters. A rewrite writes a new generation of an archived segment, never over the old one.
- **A compaction replaces history with events that rebuild the state** (M22). Consumers keep what
  they built and never hear those events; one added later starts from them. An instance records who
  holds copies of what it removed, and a later rewrite is sent to each.
- **A rewrite says that it is done only if every copy is reached.** An instance's events are the only
  way to them. So a rewrite or delete is refused while the build lacks a consumer that was sent any,
  and a delete that stops keeps its events. Retiring the consumer is the way past it.
  Designed in `docs/superpowers/specs/2026-12-24-undeclared-consumers-design.md`.
- **A rewrite's batch to a database is sent until it is taken.** Dead-lettered, it would leave the
  database what it erases. Refused, it opens its lane's breaker and is made again by the deployed
  handler, so the instance's outbox keeps the event's old version until then.
- **Whoever sent a rewrite or delete that fails is told**: a client by the answer, a run by its report,
  a saga by a handler it must declare, a policy by a dead letter. Only the instance keeps the error,
  which can quote what was to be erased: reports and dead letters say why in fixed words.
- **A hot view key gets helpers, not another name** (M22). Relays hold its watchers, and partitions,
  picked by source, apply its events; reads, tokens and watches still name the key. Only an unordered
  view can be split, with a number of partitions fixed by its first deploy.
- **Completion leaves a rewrite run open** (M20). Only an explicit close ends late pokes and
  removes the input from directory nodes. A listing that wins the race can still trigger a rewrite.
- **An outage is independent of a stop or breaker** (M20). A confirmed application clears a
  reported outage. A skip or replay request does not.

### Infrastructure

- **A native engine over the REST API** (M3, M4). Resources, providers, stacks and state are Rust, and
  wrangler runs only `dev`. The infra program links the domain crate and reads its manifest, so a
  missing binding or class fails at plan time.
- **One Worker provider** (M28). Models name logical bindings. The deployment target maps them
  to Cloudflare resources and installs a guard. Without it the provider refuses guarded Workers,
  including previous versions held for recovery. Plain Workers need no model.
- **State is written ahead** (M3). Each resource's row is written before every provider call, so an
  interrupted run resumes. The crash suites crash the store at every write.
- **The plan is a ceiling** (M3). The apply diffs again with every value known and may do less than
  planned, never more. `STABLE_ATTRS` let a plan resolve references through updates.
- **Durable Object classes are declared, not migrated** (M4, M17). Every upload sends the `exports`
  map, because a migration tag cannot be read back after a crash. Renames, deletes and transfers
  advance a step per deploy.
- **Observe before writing** (M11). `reconcile` starts with `read`, and `Cx::claim` refuses a resource
  that is not the stage's unless the step adopts it. Markers (a Worker's tags, a store secret's
  comment) and derived names decide ownership. A route or a custom domain has neither: the Worker it
  points at stands in (M24).
- **Physical names are derived** (M3) from stack, stage, id and instance id, never from time or
  randomness.
- **State is sealed** (M7) under a per-stage data key wrapped by state keys, passphrases or a key
  service's keys (M26), and **can live on a Durable Object** (M9) with leases, fencing tokens and a
  version log. A stack reference reads another stage's sealed outputs record.
- **Secrets come from sources in order** (M7): the environment first, then dotenv, a command or a
  store with a crate (Infisical, HashiCorp Vault, AWS Secrets Manager). Cloudflare Secrets Store binds
  them to Workers.
- **A key service's key is the one the program names** (M26), never the one a keyring names. Each
  provider has a crate of its own, `gesta-iac-<provider>`, and `gesta_iac::http` sends its requests.

## Platform facts

Checked 2026-12-11, and added to as milestones found more; each record gives its sources.

- **SQLite-backed Durable Objects:**
  - Storage: 10 GB per object on Paid (10⁹-byte GB), 1 GB on Free.
  - Size limits: 8 MB per row, string or BLOB (the docs and workerd agree). The 2 MB figure in older copies is
    D1's limit.
  - SQL limits: 100 KB per statement, 100 bound parameters.
  - A full object fails writes with `SQLITE_FULL`; reads and `DELETE` still work.
  - `sql.databaseSize` is `(page_count − freelist_count) × page_size`, so deleting rows shrinks it as pages empty.
    There is no `VACUUM`.
  - In workers-rs: `SqlStorage::database_size()`.
- **Alarms:** 30 s of CPU per invocation by default, raised with `limits.cpu_ms` up to 5 min. 15 min of wall clock.
  One alarm per object, never concurrent. workers-rs's `alarm()` cannot see `retryCount`.
- **Listing objects:** the REST endpoint `GET …/durable_objects/namespaces/{id}/objects` returns
  `{id, hasStoredData}`, paginated (`limit` ≤ 10,000 plus a cursor). Ids cannot be turned back into names, but each
  object records its own name in `gesta_meta`.
- **R2 from workers-rs:**
  - `Bucket` supports get (with ranges), put (with a sha256 checksum and `only_if` on ETags), list, delete and
    multipart.
  - Limits: a single PUT up to ~5 GiB; one write per second per key.
  - Strongly consistent.
- **Hibernatable WebSockets:** `#[durable_object]` binds `websocket_message/close/error`, but the trait's defaults are
  `unimplemented!()`, and `State`'s socket methods `unwrap()` JS errors. Per object: 32,768 sockets, 10 tags, 16 KB
  attachments.
- **Secrets Store** (open beta):
  - One store per account.
  - Values cannot be read back through the API.
  - Worker binding: `{type: "secrets_store_secret", name, store_id, secret_name}`, read with an async
    `env.secret_store(name)?.get()`.
- **Durable Object classes** can be renamed and transferred through the declarative `exports` map (since
  2026-06-30). The entry states are:
  - `renamed` + `renamed_to`;
  - `transferred` + `transferred_to`;
  - `expecting-transfer` + `transfer_from`;
  - `deleted`.

  `exports` and tag-based `migrations` cannot be mixed.
- **Colour conventions:**
  - A non-empty `NO_COLOR` turns colour off.
  - `CLICOLOR_FORCE` and `FORCE_COLOR` (non-empty) force it on.
  - Otherwise colour follows the TTY.
- **Rows written on the free plan:** 100,000 Durable Object rows a day, account-wide, and Hyperdrive
  100,000 queries a day. Rows written count every object, outbox row, delivery and index, and each
  `setAlarm` is billed as one. `CREATE TABLE` writes 2 or 3. Opening a bank account writes about 350,
  and a deposit to it 49 (M16). Past the cap, Durable Object writes answer 503 for the rest of the day.
- **Durable Object analytics** trail by up to an hour, and equivalent queries disagree until they
  settle. They drop a stage's rows, past days' included, within an hour of its destroy, and seem to
  leave alarms out (M16).
- **The object listing trails writes** by up to about 25 minutes (M8); 13 minutes for 397 objects (M16).
- **A deploy keeps hibernated sockets.** It neither closes nor drops them, and the new version's
  instance serves them (M16).
- **An overloaded object** refuses a call with an error whose `overloaded` property is true. In
  workers-rs 0.9 it is on `Error::UnknownJsError`'s `original` (M22).
- **An idle object** started a fresh instance after gaps from 2 s to 815 s, 27 s at the median (M16).
- **workerd drops an alarm that its handler re-arms for its own time.** The host arms at
  `max(at, now + 1 ms)` (M10).
- **Durable Objects refuse `PRAGMA secure_delete`** as they refuse `VACUUM`, so a deleted row's bytes
  stay in unused page space until SQLite reuses it (M18).
- **Hyperdrive** reaches Postgres from a Durable Object through tokio-postgres's `js` feature. Local
  workerd does not apply Cloudflare's 6 connections per invocation (M15). On the account, 7 sockets
  opened at once through one config. A taken name answers 400 `[2017]` and a missing config 404
  `[2006]`, and a config is deleted while a Worker binds it (M16).

## Milestones done

Each links its record.

**Phase 0: scaffold + timeboxed spikes (in `spikes/`, each can invalidate the design)** — ✅ done 2026-12-09.
Exporting a Durable Object from a macro, `transactionSync` rollback, alarm-driven transport, direct
upload, and size. [Record](milestones/phase-0-spikes.md).

**M1: core + host + memory + stories (native)** — ✅ done 2026-12-09.
The domain traits, the object protocol over `SqlConn`, the memory runtime and stories.
[Record](milestones/m1-core-host-memory.md).

**M2: Cloudflare runtime, local** — ✅ done 2026-12-10.
`export_model!`, Durable Object SQLite, the alarm drain, `Client`, `Router` and `--panic-unwind`.
[Record](milestones/m2-cloudflare-runtime.md).

**M3: IaC engine with a fake in-memory provider** — ✅ done 2026-12-10.
Resources, providers, references, plan, write-ahead apply, local state and the CLI.
[Record](milestones/m3-iac-engine.md).

**M4: Cloudflare providers + real deploy** — ✅ done 2026-12-10.
Workers, D1, queues and consumers through the REST API, `DomainWorker`, and the bank deployed.
[Record](milestones/m4-cloudflare-providers.md).

**M5: macros, projections, queues, tokens, retention, `dev`** — ✅ done 2026-12-11.
Derive macros, typed bindings, D1 projections, queues, consistency tokens, receipt retention and `dev`.
[Record](milestones/m5-macros-projections-queues.md).

**M6: History at scale (large journals)** — ✅ done 2026-12-11.
Commit guards, storage watermarks, upcasters, bounded refold, the R2 archive and stamps.
[Record](milestones/m6-history-at-scale.md).

**M7: Colors, secret sources, encrypted state** — ✅ done 2026-12-12.
Colour, secret sources, sealed state, generated secrets and Secrets Store.
[Record](milestones/m7-secrets-and-state.md).

**M8: Interleaving explorer, directory, catch-up and backfill** — ✅ done 2026-12-12.
The explorer, catch-up cursors, the directory, runs, and backfill with an ordered merge.
[Record](milestones/m8-explorer-backfill.md).

**M9: Remote state on a Durable Object, a version log, and stack references** — ✅ done 2026-12-13.
The state Worker, leases and fencing tokens, the version log, moving stages, and stack references.
[Record](milestones/m9-remote-state.md).

**M10: Durable timers, sagas, causal parking, and the async `Domain` client** — ✅ done 2026-12-13.
Timers, sagas, marks and parking, the `Domain` trait, and `gesta-client`.
[Record](milestones/m10-timers-sagas.md).

**M11: Operations: drift, adoption, retain and nuke** — ✅ done 2026-12-13.
Provider reads, drift, refreshed deploys, adoption, retain and nuke.
[Record](milestones/m11-operations.md).

**M12: Crypto-shredding** — ✅ done 2026-12-14.
Sealed values, subjects and their keys, forget and reveal.
[Record](milestones/m12-crypto-shredding.md).

**M13: Multi-aggregate decisions (2PC) with atomic visibility** — ✅ done 2026-12-15.
Decisions over up to 16 instances, groups, and decisions sent by clients, policies and sagas.
[Record](milestones/m13-decisions.md).

**M14: Live views over hibernatable WebSockets** — ✅ done 2026-12-15.
Watches of view keys and aggregates, frames and cursors, the push pass, and `HttpWatcher`.
[Record](milestones/m14-live-views.md).

**M15: External projections** — ✅ done 2026-12-18.
Postgres through Hyperdrive exactly once, handler projections at least once, breakers, stops, the
status object, and projection reads behind a hook and a cap.
[Record](milestones/m15-external-projections.md).

**M16: The real account on the free plan** — ✅ done 2026-12-23.
The row log and `usage`, tables by group, a cheaper directory walk, and six runs that verified M8, M9,
M14, M15, M17 and M18 on the real account. [Record](milestones/m16-real-account.md).

**M17: Durable Object class lifecycle** — ✅ done 2026-12-16.
Renames, deletes and transfers through the `exports` map, recorded references and detail lines.
[Record](milestones/m17-do-class-lifecycle.md).

**M18: Rewriting history** — ✅ done 2026-12-17.
Rewrites and deletes of an instance's history, archives and copies included, and rewrite runs.
[Record](milestones/m18-rewriting-history.md).

**M19: Signed tokens and root-key rotation** — ✅ done 2026-12-19.
Authenticated projection dependencies, signed merges and a fenced pass over vault key holders.
[Record](milestones/m19-signed-tokens-root-rotation.md).

**M20: Runtime loose ends** — ✅ done 2026-12-19.
Sustained projection outages, recovery reports and explicit closure of rewrite runs.
[Record](milestones/m20-runtime-loose-ends.md).

**M22: Hot keys and long histories** — ✅ done 2026-12-23.
Compaction with keepers and recalls, deliveries applied in batches, relays for a key's watchers and
views split over partitions. [Record](milestones/m22-hot-keys-long-histories.md).

**M24: Cloudflare coverage** — ✅ done 2026-12-23.
KV namespaces, routes and custom domains as resources, with drift, adoption and nuke, on the fake
account and the real one. [Record](milestones/m24-cloudflare-coverage.md).

**M24.1: `WorkerScript` on the Workers API** — ✅ done 2026-12-24.
A Worker made once and uploaded as versions, with nothing sent to the deprecated scripts API, on the
fake account and the real one. [Record](milestones/m24-1-workers-api.md).

**M26: Secrets and key wrappers** — ✅ done 2026-12-23.
Sealed state under AWS KMS, Google Cloud KMS and HashiCorp Vault keys, Vault and Secrets Manager
sources, and OIDC sign-in. [Record](milestones/m26-secrets-and-key-wrappers.md).

**M27: Independent infrastructure state** — ✅ done 2026-12-26.
Stacks choose state backends separately from providers. [Record](milestones/m27-independent-state.md).

**M28: Independent application deployment** — ✅ done 2026-12-26.
Plain Workers and models share a provider without sharing a domain dependency. [Record](milestones/m28-independent-application-deployment.md).

**M29: Portable object host contracts** — ✅ done 2026-12-26.
Memory and Cloudflare share drain and recovery steps. [Record](milestones/m29-portable-object-host-contracts.md).

**M30: Single-node native host** — ✅ done 2026-12-26.
The native bank recovers committed work on local SQLite without a request. [Record](milestones/m30-single-node-native-host.md).

## Milestones to come

In this order. Each ends as the finished ones did: offline tests (the memory runtime, fakes, crash
and fault suites, mutation checks), the bank under `wrangler dev`, a real-account run that fits one
day of the free plan wherever Cloudflare is involved, and its record.

**M21: First release** — published, live verification pending.

*Why.* A new project should build, test and deploy with the published crates, without a
Gesta checkout.

- `state init` builds the state Worker from the published crate.
- Versioning, release notes and pull request conventions in AGENTS.md.
- The README and the install page written for a project outside this repository.
- Verification: a new project depending on the published crates builds a model, runs `dev`, and
  deploys to the real account within one day's quota.

**M21.1: CI efficiency** — planned.

*Why.* Testing the same code on a PR, its merge and a changelog-only release delays feedback.
Keep every schedule and crash check. Reuse a passing result only for the tree it covered.

- Separate fast feedback from exhaustive checks. Run the full suite nightly and on demand.
- Verify release metadata against a tested base. Rehearse the actual packages before publishing.
- Measure representative tests and check that missing or stale evidence triggers full CI.

**M23: More projection targets** — planned.

*Why.* External projections reach Postgres and any store a handler can write (M15). MySQL users,
schema changes and per-key read models need more.

- MySQL through Hyperdrive, exactly once, as Postgres is.
- Postgres schema migrations run by gesta, beside `SETUP`.
- Handler projections keyed by something other than their source, through M8's merge path and an
  object per key.
- Pipelines and R2 Data Catalog as built-in targets.
- Verification: MySQL through testcontainers; the conformance suite in memory and over HTTP.

**M25: The IaC engine** — planned.

*Why.* Approval and apply happen in one process (M3). Two resources cannot reference each other's new
values (M17's recorded references read only a prior run). Local state keeps no history (M9).

- **Saved plans.** A sealed plan applied later, refused if state has moved since.
- **Cycles and precreate**, as Alchemy's apply does.
- **A version log for local state**, so `state history` and `state restore` work without a remote
  store.
- Verification: the engine's crash and fault suites over each.

**M32: IaC state management** — planned.

*Why.* Operators need to back up, rename and split stacks without cloning or building either
program. A transfer must preserve the live resources and their data.

- Extend the remote store's index into a registry of projects, stacks and stages with stable
  ids. Track administrative ownership separately from physical identity. Discover local
  state by root. No global service or machine-wide registry.
- Ship a standalone `gesta` CLI. `state export` writes all stages of a stack to a private JSON
  file. `state import` reads a file or stdin. Validate before replacing state. Keep sealed
  data sealed. Neither command changes cloud resources.
- Match declarations by parent, type and name. A queue and bucket can share a name. Give each
  logical resource a stable id distinct from its physical instance. A component groups children
  under an explicit parent. Containment and input dependencies are separate. Persist resolved
  component outputs for CLI inspection and scripting without the component crate. Report
  freshness per field and publish the tree, graph and output metadata at one state revision.
- `stack rename` changes a name across all stages without changing resource identity. Update
  selected source files separately with `refactor stack`. Report ambiguous references.
- `state move` transfers a resource and its descendants between projects, programs and stores.
  Use the persisted deployment graph. Refuse dangling references and unsafe ownership changes.
  Keep stale programs from recreating or deleting transferred resources until each side
  reconciles. Never let `nuke` delete by name alone.
- Fence interrupted operations and resume from a durable decision. Release contracts in
  `gesta-iac` first. Update the state Worker, client, Cloudflare providers and standalone CLI here.
- Review and verify six phases separately with one format upgrade: identity and registry,
  components and policies, standalone CLI and upgrade, snapshots and disaster recovery,
  renames and aliases, then
  transfers and recovery. Preserve unaffected outputs and inherited removal policies.
  Refuse transfers backed only by a name. Allow verified reversal or retirement of an
  abandoned program after a completed move. Quarantine recovered ownership until verified.
  Reserve recovery space before commitment. Replace the provider and deletion contracts.
  Restore only complete published checkpoints.
- Verification: upgrade old stores. From an empty directory, round-trip sealed stacks through
  files and pipes, rename the bank and move a component. Crash at every write and lose replies.
  Test same-name siblings and both stale programs. Verify both plans, drift, cloud ids, data
  and deletion rights after independent deploys.

## Waiting

On a paid plan:
- **Backfill at scale:** about 2,000 accounts, the pass times and rows written at that size. M8's
  attempt wrote 788,392 rows on its first day.
- Anything at volume that one day of the free plan cannot hold.

On an agreed day:
- M22's run on the real account: a compacted account, and a split total watched through relays.

On test keys in each cloud:
- The live tests of `gesta-iac-aws`, `gesta-iac-gcp` and `gesta-iac-infisical` (M26), in their own
  repositories.

On a user who asks:
- Azure Key Vault as a key service. M26's spec has the research.

On others:
- A K2 transport for handler projections, once K2 ships keyed ordering and push consumers (M15).
- Stable `--panic-unwind`, once Rust stabilises it. Until then Worker builds use a floating nightly.
- Cloudflare's Resource Tagging as an ownership marker for D1, queues and R2, once it leaves beta (M11).

Research:
- Symbolic exploration: the explorer searches schedules, never inputs.

## Top risks

1. **What only the real account shows.** M16's runs found four differences that `wrangler dev` and the
   fakes had hidden: TLS set-up per socket, sockets kept across a deploy, Hyperdrive's answers and the
   default backoff's length. M20's outage reports and `rewrite close` have not run there.
2. **Panics.** Worker builds take `--panic-unwind` from a floating nightly, so a nightly regression can
   break them. An abort build still traps the instance.
3. **Legacy vaults.** Cloudflare's listing can omit holders. Without an authoritative inventory,
   keep the old roots (M19).
4. **Hot keys that cannot be split.** An ordered view's key, and an aggregate instance, are still one
   object each for their writes (M22).
5. **The free plan's quota.** Opening 280 bank accounts, or 2,000 deposits, spends a day's 100,000
   rows, and writes are then refused until the next day (M16).
6. **The cost of ordering.** Held deliveries add latency whenever a cause is late. A dead-lettered
   cause dead-letters what waits on it. A chain of reactions past 512 marks loses its guarantee. Stamps
   depend on bounded drift (60 s).
7. **The limits of erasure.** Point-in-time recovery and D1 Time Travel keep old rows for 30 days, and
   SQLite keeps a deleted row's bytes in unused pages (M12, M18).
8. **Betas and new APIs.** Secrets Store is in open beta, and the `exports` map (2026-06-30) and the
   Workers API that `WorkerScript` uploads through (M24.1) are new.
9. **SQLite parity.** rusqlite and Durable Object SQLite differ (no `BEGIN`, limited `PRAGMA`). Shared
   SQL stays plain, and the conformance suite runs on both.

## Alchemy files to consult

A read-only clone sits at `/Users/nickfisher/dev/opensource/alchemy`.

- `packages/domain/src/Platform.ts` (HandleInput/Handled/Delivery/receipt contracts, Kit/Store split)
- `packages/domain/src/DurableObjects.ts` (commitOnce ~1502, persist ~1632, outbox queue/drain ~642-784, view ~2519, policy ~3024)
- `packages/domain/src/Kernel.ts` (commitOf ~1222, fanOut ~984, validation ~339), `Story.ts` (make ~1250, settle ~1419)
- `packages/alchemy/src/Provider.ts`, `Plan.ts`, `Apply.ts`, `State/LocalState.ts`, `Output.ts`
- `packages/cloudflare/src/Workers/WorkerProvider.ts` (putWorkerScript ~961, DO migrations ~3356, ~6297)
- For what remains:
  - `packages/domain/src/KeyWrap.ts`, `RootKeyWrap.ts` and `FanOut.ts` (M19);
  - `packages/domain/src/Projection.ts` and `ExternalSystem.ts`, and `packages/cloudflare/src/Pipelines/`
    (M23);
  - `packages/cloudflare/src/Workers/` (M24.1);
  - `packages/alchemy/src/Plan.ts` and `Apply.ts` (saved plans, cycles and precreate, M25);
  - `packages/alchemy/src/State/StateEncryption.ts` and `packages/infisical/src/` (M26).
