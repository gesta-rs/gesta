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
- **Releases** (M21). The public crates share one version on crates.io. A release-plz PR
  proposes the release. After review and environment approval, CI uses Trusted Publishing.
  It tags the release only after verifying the checksums and testing an external project.
- **The real account is on the free plan** (2026-12-18). It allows 100,000 Durable Object rows written
  a day, account-wide. A real-account run is measured under `wrangler dev` first and fits one day with
  room to spare. Work that needs more waits for a paid plan.

### Runtime

- **A commit is one synchronous transaction** (Phase 0, M1, M2). `decide`, `evolve`, `keys`, `react`
  and `project` are pure and synchronous, and the commit runs in `transactionSync`, called through
  `js_sys` because workers-rs does not bind it. Nothing awaits inside a commit; I/O runs between
  transactions in bounded, idempotent steps.
- **One object protocol, two SQLite engines** (M1). `gesta-host` implements commits, receipts, the
  outbox and delivery once, over a synchronous `SqlConn`: rusqlite in tests, Durable Object SQLite in
  production. Stories and the conformance suite run the SQL production runs. Alchemy keeps separate
  in-memory and Durable Object platforms.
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
- **History is rewritten only by a declared rewrite or a delete** (M18), never to change a shape.
  Shapes change through revisions and upcasters. A rewrite writes a new generation of an archived
  segment, never over the old one.
- **Completion leaves a rewrite run open** (M20). Only an explicit close ends late pokes and
  removes the input from directory nodes. A listing that wins the race can still trigger a rewrite.
- **An outage is independent of a stop or breaker** (M20). A confirmed application clears a
  reported outage. A skip or replay request does not.

### Infrastructure

- **A native engine over the REST API** (M3, M4). Resources, providers, stacks and state are Rust, and
  wrangler runs only `dev`. The infra program links the domain crate and reads its manifest, so a
  missing binding or class fails at plan time.
- **State is written ahead** (M3). Each resource's row is written before every provider call, so an
  interrupted run resumes. The crash suites crash the store at every write.
- **The plan is a ceiling** (M3). The apply diffs again with every value known and may do less than
  planned, never more. `STABLE_ATTRS` let a plan resolve references through updates.
- **Durable Object classes are declared, not migrated** (M4, M17). Every upload sends the `exports`
  map, because a migration tag cannot be read back after a crash. Renames, deletes and transfers
  advance a step per deploy.
- **Observe before writing** (M11). `reconcile` starts with `read`, and `Cx::claim` refuses a resource
  that is not the stage's unless the step adopts it. Markers (a Worker's tags, a store secret's
  comment) and derived names decide ownership.
- **Physical names are derived** (M3) from stack, stage, id and instance id, never from time or
  randomness.
- **State is sealed** (M7) under a per-stage data key wrapped by state keys or passphrases, and **can
  live on a Durable Object** (M9) with leases, fencing tokens and a version log. A stack reference reads
  another stage's sealed outputs record.
- **Secrets come from sources in order** (M7): the environment first, then dotenv, a command or
  Infisical. Cloudflare Secrets Store binds them to Workers.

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
  100,000 queries a day. Rows written count every object, outbox row, delivery and index: the bank
  wrote about 36 a command (M8). Past the cap, Durable Object writes answer 503 for the rest of the day.
- **The object listing trails writes** by up to about 25 minutes (M8).
- **workerd drops an alarm that its handler re-arms for its own time.** The host arms at
  `max(at, now + 1 ms)` (M10).
- **Durable Objects refuse `PRAGMA secure_delete`** as they refuse `VACUUM`, so a deleted row's bytes
  stay in unused page space until SQLite reuses it (M18).
- **Hyperdrive** reaches Postgres from a Durable Object through tokio-postgres's `js` feature. Local
  workerd does not apply Cloudflare's 6 connections per invocation (M15).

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

## Milestones to come

In this order. Each ends as the finished ones did: offline tests (the memory runtime, fakes, crash
and fault suites, mutation checks), the bank under `wrangler dev`, a real-account run that fits one
day of the free plan wherever Cloudflare is involved, and its record.

**M16: The real account on the free plan** — planned.

*Why.* Five finished milestones were verified offline and under `wrangler dev` only: the day's quota
was spent (M9, M14, M17), M15 needed a Neon project, and M18 merged before its run. M8's backfill
never ran there. Each run was planned as one large day.

- **Measure first.** workerd counts the rows each statement writes, and the host already reads that
  count for the push pass. M16 reports it without writing rows of its own, and each run below is
  measured under `wrangler dev`. A run over 50,000 rows is made smaller until it fits.
- **The runs**, each on a day whose quota is unspent, alone or beside others its count allows:
  - class lifecycle (M17): `durable_object_classes_keep_their_data`, a counter that keeps its count
    through an aliased rename and a transfer, six deploys; and the four questions its record leaves
    to the real API;
  - watches (M14): the watch e2e and the other suites, how soon an object is evicted, whether a deploy
    closes sockets with 1001 or drops them with 1006, and the rows watches write (none, by design);
  - Postgres on Neon (M15): the bank with its recorder and Hyperdrive, the projections e2e, SCRAM
    against Neon, what Hyperdrive answers when the origin is down, connections past 6 per invocation,
    and the Hyperdrive API's real error codes. Needs a Neon project's connection string from the user;
  - remote state (M9): the bank on remote state, a concurrent plan refused, `bank-ops` reading the
    bank's outputs, history with a restore and its undo, migrate and back, and `state destroy`;
  - rewriting history (M18): about 25 accounts with notes on the base build, then the `sealed-notes`
    build, the `SealNotes` run and a delete; D1 and R2 scanned for the marker through the REST API;
  - a small backfill (M8): about 50 accounts of history, most of it archived, then the late consumers;
    `directory seed` once the listing has caught up; runs started by traffic and by `backfill start`.
- **What it writes.** The account's analytics give the rows written per command and per backfilled
  event, on the stream path and the merge path.
- Verification:
  - every run's checks pass, and every late consumer equals a replay of the stored history;
  - each run's measured and observed rows are recorded;
  - every stage is destroyed, and nothing with its prefix remains in scripts, D1 databases, queues,
    R2 buckets, Hyperdrive configs or Durable Object namespaces.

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

**M22: Hot keys and long histories** — planned.

*Why.* One object bounds a hot view key: every event it applies writes an inbox row there, and one
object holds 1,000 watchers by default (M6, M14). An aggregate keeps its whole history, in rows or
archived segments. M16's figures size both.

- **Hot view keys.** More writes and watchers than one object can take, by splitting a key across
  objects or relaying its frames through others. The spec chooses.
- **Compaction.** An instance's history replaced by events that rebuild its state, the removed events
  handed to a handler first (Alchemy's `Compaction.ts`). Archiving (M6) moves history; compaction
  shortens it.
- Verification: offline and under `wrangler dev` at volume; the real-account run stays within one
  free day.

**M23: More projection targets** — planned.

*Why.* External projections reach Postgres and any store a handler can write (M15). MySQL users,
schema changes and per-key read models need more.

- MySQL through Hyperdrive, exactly once, as Postgres is.
- Postgres schema migrations run by gesta, beside `SETUP`.
- Handler projections keyed by something other than their source, through M8's merge path and an
  object per key.
- Pipelines and R2 Data Catalog as built-in targets.
- Verification: MySQL through testcontainers; the conformance suite in memory and over HTTP.

**M24: Cloudflare coverage** — planned.

*Why.* A stack declares Workers, D1, queues, R2, Hyperdrive and secrets (M4–M15), but not KV, routes
or custom domains. And `WorkerScript` uses the scripts API, which Cloudflare marks deprecated, with no
end date.

- KV namespaces, routes and custom domains as resources, with drift, adoption and nuke.
- `WorkerScript` on the new Workers API.
- Verification: the fake account enforces each API's rules, with fault and crash sweeps; the live
  provider tests.

**M25: The IaC engine** — planned.

*Why.* Approval and apply happen in one process (M3). Two resources cannot reference each other's new
values (M17's recorded references read only a prior run). Local state keeps no history (M9).

- **Saved plans.** A sealed plan applied later, refused if state has moved since.
- **Cycles and precreate**, as Alchemy's apply does.
- **A version log for local state**, so `state history` and `state restore` work without a remote
  store.
- Verification: the engine's crash and fault suites over each.

**M26: Secrets and key wrappers** — planned.

*Why.* Sealed state's key-encryption keys are state keys or passphrases (M7), and some secret managers
are reached only through the command source.

- KMS key wrappers for sealed state (AWS KMS, GCP KMS, Azure Key Vault, Vault Transit), behind M7's
  `KeyWrapper`.
- Native Vault and AWS Secrets Manager sources.
- OIDC machine identities for Infisical.
- Verification: each against a fake server offline; opt-in live tests.

## Waiting

On a paid plan:
- **Backfill at scale:** about 2,000 accounts, the pass times and rows written at that size. M8's
  attempt wrote 788,392 rows on its first day.
- Anything at volume that one day of the free plan cannot hold.

On others:
- A K2 transport for handler projections, once K2 ships keyed ordering and push consumers (M15).
- Stable `--panic-unwind`, once Rust stabilises it. Until then Worker builds use a floating nightly.
- Cloudflare's Resource Tagging as an ownership marker for D1, queues and R2, once it leaves beta (M11).

Research:
- Symbolic exploration: the explorer searches schedules, never inputs.

## Top risks

1. **Unverified on the real account.** M9, M14, M15, M17, M18 and M20 ran offline and under `wrangler dev`
   only, and workerd has differed from production before (M8's listing, M10's alarms). M16.
2. **Panics.** Worker builds take `--panic-unwind` from a floating nightly, so a nightly regression can
   break them. An abort build still traps the instance.
3. **Legacy vaults.** Cloudflare's listing can omit holders. Without an authoritative inventory,
   keep the old roots (M19).
4. **Hot keys.** One object bounds a hot view key's writes and watchers (M22).
5. **The free plan's quota.** At about 36 rows a command, a busy day spends 100,000 rows, and writes
   are then refused until the next day.
6. **The cost of ordering.** Held deliveries add latency whenever a cause is late. A dead-lettered
   cause dead-letters what waits on it. A chain of reactions past 512 marks loses its guarantee. Stamps
   depend on bounded drift (60 s).
7. **The limits of erasure.** Point-in-time recovery and D1 Time Travel keep old rows for 30 days, and
   SQLite keeps a deleted row's bytes in unused pages (M12, M18).
8. **Betas and new APIs.** Secrets Store is in open beta, the `exports` map is new (2026-06-30), and the
   scripts API is marked deprecated (M24).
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
  - `packages/domain/src/Compaction.ts` (M22);
  - `packages/domain/src/Projection.ts` and `ExternalSystem.ts`, and `packages/cloudflare/src/Pipelines/`
    (M23);
  - `packages/cloudflare/src/KV/` and `Workers/` (M24);
  - `packages/alchemy/src/Plan.ts` and `Apply.ts` (saved plans, cycles and precreate, M25);
  - `packages/alchemy/src/State/StateEncryption.ts` and `packages/infisical/src/` (M26).
