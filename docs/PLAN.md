# Plan: Gesta — a Rust DDD / CQRS / Event-Sourcing framework for Cloudflare (Alchemy-inspired)

## Context
Build a Rust framework, inspired by Alchemy v2 (TS/Effect, cloned read-only at `/Users/nickfisher/dev/opensource/alchemy`),
for domain-driven backends using CQRS + Event Sourcing on Cloudflare: Workers serve APIs, Durable Objects (DOs) act as
aggregates/actors, plus an Alchemy-equivalent Infrastructure-as-Code layer. Working dir
`/Users/nickfisher/dev/opensource/cqrs-es-workers` is empty and not yet a git repo.

### Decisions made with the user
- **Name:** `gesta`, Latin for "deeds, things done" (crate prefix `gesta-`). The framework was called
  `crucible` until 2026-12-15, after M13, and was renamed because an API framework holds that name on
  crates.io. `gesta`, `gesta-core`, `gesta-host` and `gesta-iac` were free that day. The results of
  M1–M13 use the new names; what those runs deployed was named `crucible-*`.
- **Portability:** platform-agnostic core + in-memory runtime for tests + Cloudflare adapter crate.
- **IaC:** native Rust Resource/Provider engine (state, diff, apply) calling the Cloudflare REST API directly; wrangler
  used only for local `dev`. Phased: Worker script (+ DO class), D1, Queue first.
- **API style:** plain traits + enums at the core; derive macros layered on once the traits are stable.
- **Cloudflare account:** user will export `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID` for real-account checks.
- **CI** (decided 2026-12-15, after M13): GitHub Actions runs the offline rung on every push to `main`
  and every pull request, with the tests in three jobs, and publishes the docs site from a green
  `main` to GitHub Pages at `https://nrf110.github.io/gesta/`. The site moved under that base, and
  `plugins/base-links.mjs` adds it to links at build time. The `wrangler dev` and real-account rungs
  stay manual. Crates are not published yet.

## Research verdict: cqrs-es vs ddd_cqrs_es

| | **cqrs-es 0.5.0** (serverlesstechnology) | **ddd_cqrs_es 0.3.0-rc.6** (codeitlikemiley) |
|---|---|---|
| Maturity | Since 2020, ~194k downloads, Apache-2.0, slow but steady (mostly dependabot) | 13 releases over 2 weeks in Jul 2026, 302 downloads, single author, MIT, AI-scaffolded |
| Aggregate API | `async fn handle(&mut self, cmd, &Services, &EventSink)` + `apply`; Send+Sync everywhere | Pure sync decider `handle(&self, cmd) -> Result<Vec<Event>, Error>` + `apply` |
| Runtime model | `CqrsFramework` reloads aggregate per command; queries dispatched in-process after commit, no outbox/retry | Sync `EventStore`, `ExpectedRevision`, idempotency keys, checkpointed projections, ProcessManager |
| wasm / DO fit | Probably compiles, but `Send` bounds collide with workers-rs `!Send` futures; async decide opens the DO input gate mid-commit; reload-per-command wastes the DO's in-memory single writer | `SystemTime::now`/`Instant`/`thread::sleep` → likely panics on `wasm32-unknown-unknown`; targets WASI/Spin |
| Worth borrowing | `EventUpcaster` over `serde_json::Value`, snapshot strategies, repository split, `TestFramework` ergonomics | sync decider, `ExpectedRevision` (→ our version fence), idempotency, checkpoints, **store contract-test helpers** (→ our conformance suite) |

**Decision: neither as a dependency — write our own small core (~2–3k LOC: serde, serde_json, sha2, thiserror) and
borrow ideas.** The value lives in the DO runtime (snapshot-per-commit, receipts, transactional outbox, alarm drain,
ordered per-target delivery), which neither crate has; both crates' bounds fight `wasm32-unknown-unknown`.
Alchemy's pure-kernel + platform "Kit/Store" split is the blueprint.

### workers-rs (`worker` 0.9.0) constraints that shape the design
- `SqlStorage::exec` is **synchronous** → sync decide/evolve + sync SQL = an await-free commit section.
  `transactionSync` is not bound (PR #1153) → call it via `js_sys::Reflect` on the raw storage object (spike S0.2).
- Rust DOs **cannot be JS-RPC targets** (PR #726) → Worker→DO and DO→DO use `stub.fetch` with JSON bodies.
- Futures are `!Send` (PR #861) → async platform traits use RPITIT **without** `Send` bounds.
- No tokio runtime on wasm (only `tokio::sync`); a panic aborts the isolate → keep panics off the write path.

## Architecture

### Workspace layout (edition 2024, resolver 3; `default-members` = native crates)
```
crates/
  gesta-core           [wasm+native] domain traits, Envelope, Model builder + validation, type-erased JSON
                                     Kits, fan-out, canonical-JSON fingerprint, Manifest. No async, no I/O.
  gesta-bindings       [wasm+native] Binding<K> phantom-typed binding names (D1, Queue<M>, Kv, Secret). Zero deps.
  gesta-host           [wasm+native] the object protocol over a sync `SqlConn` trait: schema, commit, receive,
                                     drain planning, jobs, wire types; async Domain client trait (?Send).
  gesta-memory         [native]      rusqlite `:memory:` SqlConn, deterministic single-threaded scheduler, Story DSL.
  gesta-conformance    [native]      scenario suite run against memory AND over HTTP (wrangler dev / deployed).
  gesta-cloudflare     [wasm]        SqlConn over worker::SqlStorage, transactionSync shim, Host (DO),
                                     fetch transport, alarm drain, typed Client, export_model! macro.
  gesta-iac            [native]      Resource/Provider, Input/Output, graph, plan/apply, StateStore, CLI `run()`.
  gesta-iac-cloudflare [native]      reqwest CF client; WorkerScript (+ workers.dev), D1Database, Queue, QueueConsumer;
                                     DomainWorker composite (worker-build + Manifest).
  gesta-macros         [M5]          derive(Event), #[command], #[aggregate] over the stable traits.
examples/bank/
  bank-domain  (lib, wasm+native)  model(), binding consts, stories as #[test]
  bank-worker  (cdylib, wasm)      export_model!, HTTP routes
  bank-infra   (bin, native)       stack program calling gesta_iac::run
  bank-e2e     (native tests)      HTTP conformance against $BANK_URL (#[ignore] by default)
spikes/        (excluded from workspace)
```
Dependency direction: `core ← host ← {memory, cloudflare}`; `bindings ← {core, cloudflare, iac-cloudflare}`;
`iac ← iac-cloudflare → core` (Manifest only). IaC crates never depend on host/cloudflare. `worker` sits under
`[target.'cfg(target_arch = "wasm32")'.dependencies]`.

**Key refinement over Alchemy:** commit/deliver/drain logic is written once in `gesta-host` against a tiny sync
`SqlConn` trait, implemented by rusqlite (tests) and DO SQLite (prod), so stories and conformance tests run the exact
SQL production runs. (Alchemy keeps separate InMemory and DurableObjects implementations of its Platform.)

### Core API sketch (`gesta-core`)
All domain functions are sync associated fns — pure, no services, never cross an `.await`.
```rust
pub trait Event: Serialize + DeserializeOwned + Clone + Debug + 'static {
    fn kind(&self) -> &'static str;           // persisted discriminator, stable forever
    fn rev(&self) -> u32 { 1 }                // stored from day 1, used by upcasters later
}
pub trait Command: Serialize + DeserializeOwned + Debug + 'static {
    const NAME: &'static str;
    type Reply: Serialize + DeserializeOwned + Debug + 'static;
    type Rejection: Serialize + DeserializeOwned + Debug + PartialEq + 'static; // never persisted
}
pub trait Aggregate: Sized + 'static {
    const NAME: &'static str;
    const STATE_REV: u32 = 1;                 // bump ⇒ snapshot discarded, state refolded from local log
    type State: Serialize + DeserializeOwned + Clone + Debug;
    type Event: Event;
    fn initial() -> Self::State;
    fn evolve(state: &mut Self::State, e: &Self::Event);
}
pub trait Handles<C: Command>: Aggregate {   // per-command typed reply + rejection
    fn decide(s: &Self::State, cmd: &C, cx: &Cx<'_>) -> Result<Vec<Self::Event>, C::Rejection>;
    fn reply(after: &Self::State, events: &[Self::Event]) -> C::Reply;
}
pub trait ViewOf<A: Aggregate>: View { fn keys(e: &Envelope<A::Event>) -> Keys; fn evolve(s: &mut Self::State, e: &Envelope<A::Event>); }
pub trait PolicyOf<A: Aggregate>: Policy { fn keys(e: &Envelope<A::Event>) -> Keys; fn react(e: &Envelope<A::Event>, fx: &mut Effects); }
// Effects::send::<Agg, Cmd>(id, cmd) (deterministic command id) | Effects::enqueue(Binding<Queue<M>>, &msg)

Model::builder("Bank")
    .aggregate::<Account>(|a| a.handles::<Open>().handles::<Deposit>().handles::<Withdraw>())
    .view::<AccountSummary>(|v| v.of::<Account>())
    .policy::<WelcomeBonus>(|p| p.of::<Account>().sends::<Account, Deposit>())
    .build()   // Result<Model, Vec<DefinitionError>> — every error at once, like Alchemy's Kernel.make
```
Typed edges, erased middle: the builder monomorphises closures into `Arc<dyn AggregateKit>` / `ConsumerKit` operating
on JSON (`HandleInput → Handled::{Rejected | Accepted{state, version, events, reply, deliveries}}`); fan-out to
consumers is computed at commit (mirrors `alchemy/packages/domain/src/Platform.ts:284-315, 543-633`).
`model.manifest()` → `{model, class_name, do_binding, required_bindings, wire_rev}` for the IaC layer.
Fingerprint = sha256 of an explicitly key-sorted canonical JSON (don't rely on `serde_json::Map` order).

### Cloudflare runtime (`gesta-cloudflare`)
- **Export:** `#[durable_object]` can't wrap a generic, so a `macro_rules!` expands in the user crate:
  `gesta_cloudflare::export_model!(class = BankDomain, model = bank_domain::model);` → a struct holding a
  non-generic `Host` (model cached in a `thread_local!` `OnceCell`) delegating `fetch`/`alarm`. User crate depends on
  `worker` directly (macro paths).
- **One multiplexed DO class per model** (Alchemy's approach). Object names `Bank.agg:Account/a-1`,
  `Bank.view:AccountSummary/a-1`, `Bank.policy:WelcomeBonus/a-1`; identity read from `state.id().name()` (works
  for `get_by_name` ids, S0.1), recorded on first touch and asserted.
- **Per-object SQLite tables:** `gesta_meta` (kind, name, key, version, state, state_rev, schema),
  `gesta_events` (seq PK, kind, rev, payload, meta, command_id, at), `gesta_receipts` (command_id PK,
  fingerprint, first/last seq, reply, token), `gesta_outbox` (id, target, body, attempts, next_at; index on
  target,id), `gesta_checkpoints` (source PK, seq), `gesta_inbox` (views; enables local rebuild),
  `gesta_jobs` (alarm multiplex), `gesta_dead` (dead letters).
- **Atomic commit (one sync section, no `.await`):** receipt check (same fingerprint → stored receipt; different →
  `CommandIdReused`) → load meta (refold if `state_rev` changed) → `kit.handle` (rejection ⇒ return, nothing
  written) → insert events → `UPDATE meta … WHERE version = ?old` (fence) → receipt + outbox rows → upsert drain
  job + raw (non-awaited) `setAlarm(now)`, all inside `transactionSync` called via `js_sys` (validated in S0.2:
  commit, rollback on `Err`, rollback on panic, alarm rolled back with the tx). Implicit write coalescing is **not**
  a fallback: it persists partial writes on `Err`/panic.
- **Panics (S0.2):** a panic is a wasm trap that kills wasm-bindgen-futures' queue, so the request never responds
  (>150 s in prod); the shim re-initialises the instance on the next call. So: the Worker front races every DO call
  against a timeout (→ 503); gesta crates deny `unwrap`/`expect`/`panic`/indexing via clippy; a logging panic
  hook; documented "decide/evolve must not panic"; `worker-build --panic-unwind` (nightly), adopted in M2.
- **Delivery:** alarm drains ≤6 lanes (one per target) × ≤128 rows in order via `stub.fetch(POST /deliver)` (or
  `queue.send_batch` for Queue targets); delete-after-2xx; backoff via `next_at`; dead-letter after N attempts;
  never drain inline (call-depth limits); never throw from `alarm()`.
- **Consumers:** `/deliver` skips `seq <= checkpoint[source]`; views evolve + append inbox; policies `react` and
  write effects to their own outbox with command ids `sha256(policy‖key‖source‖seq‖i)` (effectively-once).
- **Consistency:** receipts carry a token listing the view targets this commit actually reached `(source, seq)`;
  `GET /view/{view}/{key}?token=` waits server-side (oneshot waiters) up to a timeout, else 202 + current state.
  This fixes the case where an `atLeast {stream, version}` read could wait forever on a key the event never routed to.
- **Worker front:** typed `Client::from_env(&env, "DOMAIN")` → `send::<Account, Withdraw>(id, cmd, opts)` /
  `read::<AccountSummary>(key).at_least(&token)`, plus an optional generic router
  (`POST /cmd/{agg}/{id}/{command}` + `Idempotency-Key`; 200 receipt / 422 rejection / 409 reused).

### Runtime ↔ infra bridge (Rust's answer to Alchemy's "run the program twice")
- The native infra binary links `bank-domain` (platform-neutral) and reads `model().manifest()` for class name,
  DO binding and required bindings — no plan-time execution of worker code needed.
- Typed bindings are shared consts: `pub const LEDGER_DB: Binding<D1> = Binding::new("LEDGER_DB");` used as
  `env.d1_of(LEDGER_DB)` in wasm and `worker.bind(LEDGER_DB, &db)` in infra (`Bindable<K>` ⇒ a Queue can't be bound
  to a `Binding<D1>`; a missing required binding fails at plan time).
- `DomainWorker` runs a pinned `worker-build --release`, collects `build/` modules (JS shim, `*_bg.wasm`) with
  content types, hashes them into props, and declares the DO classes in every upload's `exports` map (M4: migration
  tags cannot be read back, so tag-based migrations cannot recover from a crash; see below). Removing a class is refused.

### IaC engine (`gesta-iac`, native, tokio)
```rust
pub trait Resource: Serialize + DeserializeOwned + Clone + Send + Sync + 'static {   // = Props
    const TYPE: &'static str;  type Attrs: Serialize + DeserializeOwned + Clone + Send + Sync + 'static;
}
#[async_trait] pub trait Provider<R: Resource>: Send + Sync + 'static {
    fn diff(&self, news: &R, olds: &R, attrs: &R::Attrs) -> Diff;          // Noop | Update | Replace{delete_first}
    async fn reconcile(&self, cx: &ApplyCx, news: &R, prior: Option<(&R, &R::Attrs)>) -> Result<R::Attrs>; // observe→ensure→sync
    async fn delete(&self, cx: &ApplyCx, props: &R, attrs: &R::Attrs) -> Result<()>;          // 404 ⇒ Ok
    async fn read(&self, cx: &ApplyCx, props: &R, attrs: &R::Attrs) -> Result<Option<R::Attrs>>; // drift (later)
}
```
- `Input<T> = Value(T) | Ref(Expr)`; refs serialise as `{"$gesta:ref":{fqn,path}}` sentinels; a JSON walk
  yields DAG edges; `Handle<R>` exposes typed outputs (e.g. `db.id() -> Output<String>`).
- Plan: run stack closure → lock + load state → diff (values from a changing upstream reach the diff as unknown
  refs; the apply re-diffs and may do less than planned, never more) → orphan rows become Deletes. Provider registry keyed by `TYPE`, so `destroy` works from state alone.
- Apply: one task per node waiting on upstream; write-ahead statuses `Creating/Updating/Replacing/Deleting` with
  `old` snapshot → provider call → `Created`; replace = create-before-delete with a GC node after downstream updates.
- State: `trait StateStore { lock, list, put, delete }`; `LocalFileStore` at
  `.gesta/state/{stack}/{stage}/{fqn}.json` (tmp+rename) with an O_EXCL lock file (Alchemy has no local lock).
  `Secret<String>` stores only a hash in state; value read from env and uploaded as `secret_text`.
- Physical names `{stack}-{stage}-{id}-{base32(instance_id)[..8]}` (≤63 chars); Workers tagged
  `gesta:stack/stage/fqn`. CLI is a library: `gesta_iac::run(|stack| …)` →
  `bank-infra plan|deploy|destroy|dev|outputs --stage S [--yes]`.
- Hand-written reqwest (rustls) Cloudflare client unwrapping `{success, errors, result}` with 429/5xx retry.
  Endpoints: multipart `PUT /accounts/{a}/workers/scripts/{name}`, `/scripts/{name}/subdomain`,
  `/workers/subdomain`, `/d1/database`, `/queues`, `/queues/{id}/consumers`.
- Deferred: cycles/precreate, drift, adopt, remote state (R2 conditional put or a DO), nuke, KV/R2/routes/domains.

## Milestones (Bank app as the running reference)
Bank: `Account` aggregate (`Open`, `Deposit`, `Withdraw`; rejections `NotOpen`, `InsufficientFunds{balance,
requested}`), `AccountSummary` view (balance, tx count), `WelcomeBonus` policy (on `Opened` → `Deposit{10}`).

**Phase 0: scaffold + timeboxed spikes (in `spikes/`, each can invalidate the design)** — ✅ done 2026-12-09, all
spikes passed locally and in production; see `spikes/FINDINGS.md`.
- Scaffold: `git init`, workspace `Cargo.toml`, `rust-toolchain.toml`, dual MIT/Apache-2.0 license,
  `rustup target add wasm32-unknown-unknown`, `cargo install worker-build --locked`, wrangler via `npx wrangler@4`.
- S0.1 export: a dependency crate's `macro_rules!` emits a `#[durable_object]` wrapping a non-generic Host →
  `worker-build --release && npx wrangler@4 dev`, `curl :8787/obj/x` → 200.
- S0.2 atomicity (riskiest): `transactionSync` via `js_sys` — (a) `Err` from the closure rolls back,
  (b) a panic rolls back and the next request succeeds, (c) a non-awaited `setAlarm` inside commits and fires,
  (d) implicit coalescing as a control. Run locally and on the real account.
- S0.3 transport: alarm drains 6 lanes × 128 rows via `stub.fetch`; chain A→B→C via alarms; no depth errors.
- S0.4 direct upload: reqwest multipart PUT of `worker-build` output with `new_sqlite_classes` to the real
  account; re-upload; record the `build/` file list and content types.
- S0.5 size/cold start: core + serde_json + Bank with `opt-level="z"` + LTO; record wasm size and cold-start p50.

**M1: core + host + memory + stories (native)** — ✅ done 2026-12-09. `gesta-core`, `gesta-host`,
`gesta-memory`, `gesta-conformance`, `examples/bank/bank-domain`; 35 tests, clippy `-D warnings` clean, core/host/
bank/conformance build for wasm32 with no tokio/mio/getrandom. Covered: resend (same receipt), `CommandIdReused`,
`STATE_REV` refold (and the loud failure without a bump), view `REV` refold from the inbox, panic in `decide` rolls back
and the object recovers, poison delivery dead-lettered without blocking, per-source order and exactly-once effects
under seeded faults (failed deliveries + lost acks), unasserted events/rejections/dead letters fail stories.
Mutation-checked: an off-by-one in consumer dedupe and a disabled receipt check are both caught.
Decisions and deviations from the sketch above:
- `given` (`Memory::record` / `AggregateKit::record`) fans out to views only, never policies (Alchemy parity: history
  must not re-trigger side effects).
- `Command::Rejection` does not require `PartialEq`; stories compare JSON.
- Views keep an inbox (`UNIQUE(source, seq)`), which doubles as a second dedupe layer: a redelivery that slips past
  the checkpoint fails and is retried into the dead-letter table rather than double-applied. Conformance therefore
  checks dead letters (`Driver::dead_letters`).
- Policy command rejections are delivered (they are domain outcomes) and journaled; stories assert them with
  `then_rejected_by`.
- The async `Domain` client trait moves to M2, where the Worker front needs it; conformance has its own `Driver`.
- To validate on DO SQLite in M2: reading `sqlite_master` (used so reads never create storage), `RETURNING` (version
  fence) and upserts; whether two alarm invocations can overlap on one object (if so, add a drain lease).
  All confirmed or handled in M2.

**M2: Cloudflare runtime, local** — ✅ done 2026-12-10. `gesta-cloudflare`
(`export_model!`, DO SQLite `SqlConn`, `transactionSync` shim arming alarms in the same transaction, object host with
an alarm-driven drain, typed `Client`, generic HTTP `Router`, `Config` from Worker vars), the conformance fixture as a
Worker (`crates/gesta-conformance/worker`) with an HTTP `Driver`, `bank-worker` and `bank-e2e`.
Results under `wrangler dev`: conformance 9/9 over HTTP (~1.4 s); bank e2e 4/4; chaos (30% failed deliveries + 30%
lost acks) conformance 5/5 runs and bank 3/3 runs, no dead letters or drain failures logged; the M1 dedupe mutation
(checkpoint off-by-one) is caught over HTTP under chaos. DO SQLite confirmed: `sqlite_master` reads, the `RETURNING`
version fence, `ON CONFLICT` upserts, `?N` placeholders.
Decisions and deviations:
- Before M2, a security review's two findings were fixed: policy command ids live in a reserved `~` namespace that
  callers may not use (`check_command_id` at `Object::handle`/`record` and in the client), and the request `Context`
  is part of the idempotency fingerprint (another actor reusing an id gets `CommandIdReused`, not the first receipt).
- Alarm overlap was not observed; the host guards anyway with an in-memory per-object drain lease (a second alarm
  during a drain makes the running drain take another lap). Every object-to-object call has a timeout (retryable).
- `export_model!` expands inside `const _: () = { … }` so user crates need no `wasm_bindgen` import or glob.
- Hosts load a `fn() -> Result<Model, Vec<DefinitionError>>` (cached per isolate); `bank_domain::definition()` is
  that form, `model()` stays for stories.
- `Router`: `POST /cmd/{aggregate}/{id}/{command}` requires `Idempotency-Key` and answers 200/422/409 with the
  outcome; `GET /view/{view}/{key}`; `/_gesta/*` admin routes are opt-in (tests, operators).
- Durable Objects cannot be listed, so the HTTP driver finds dead letters via `fixture::senders(id)`.
- The async `Domain` trait is deferred again (to M5, alongside macros): `Client` is concrete and conformance has
  its own `Driver`.
- **Panics: Workers build with `worker-build --release --panic-unwind`.** With the default `panic = "abort"`, a
  panic in `decide` traps the wasm instance: rollback held and the object recovered, but the request hung for the
  client's full 30 s. Under `wrangler dev` the front shares the instance with the object, so the trap killed the
  front's call and its timeout too, and every other in-flight request and drain in that instance. With
  `--panic-unwind` (nightly + `rust-src`) the host's `catch_unwind` turns the panic into a rollback and a 500 in ~20 ms,
  with no trap. `a_panicking_decide_costs_one_request_and_nothing_else` passes. Conformance (calm, and 5 chaos runs)
  and bank e2e (calm, and 3 chaos runs) pass on the unwind build. It needed: `AssertUnwindSafe` around the
  `transactionSync` callback, `UnwindSafe`/`RefUnwindSafe` impls for `Host` (its cells are safe across a panic), and
  a drop guard for the drain lease (an escaped panic would otherwise leave it held, skipping every later alarm).
  Costs: wasm grows 1.02 → 1.48 MB; worker-build uses the floating `nightly` toolchain (not pinnable through it), so
  a nightly regression can break Worker builds; the workspace stays on stable. Abort builds still work as before.

**M3: IaC engine with a fake in-memory provider** — ✅ done 2026-12-10. `gesta-iac`: `Resource`/`Provider`,
`Input<T>` references (JSON sentinels; walking props yields the graph), `Stack`/`Handle`, plan, two-phase write-ahead
apply, destroy from state alone, `MemoryStore` and `LocalFileStore` (locked), and the shared CLI (`run()`, `Cli`).
33 tests against a fake cloud that enforces real orderings (a function or trigger needs its bucket; a bucket in use
cannot be deleted; a trigger cannot move to another bucket). The script v1 → v2 → v3 → destroy covers create, update, create-first replace, delete-first replace, orphan
delete, cleanup and destroy. Crashing the store at each of its 24 writes, then restarting, always converges to the
uncrashed result with nothing duplicated or leaked; so does failing each of its 13 provider calls before and after it
takes effect (26 runs). That test found one bug: settling a replaced row took two writes, and a crash between them left
it `replaced` forever; now the last old copy's removal settles it in the same write. Mutation checks (no write-ahead
before create, a fresh instance id on resume, deletes before dependents, deletes despite failures) are all caught.
Follows Alchemy (`Plan.ts`, `Apply.ts`, `State/ResourceState.ts`):
- Seven statuses (`creating`, `created`, `updating`, `updated`, `replacing`, `replaced`, `deleting`), each `-ing` one
  written before its provider call, with the new copy's instance id. Recovery: `creating` resumes with the same id (the
  provider finds the half-made resource by its derived name); `updating` resumes from the baseline captured when it
  began; `replacing` resumes, or restarts if the props now need another replace; `deleting` but declared again is
  recreated with the same id.
- Replace is create-before-delete unless the provider's diff says `delete_first`. Deletes (resources no longer
  declared, and old copies) run in a second phase, only if every create/update/replace succeeded, each after whatever
  referenced it. A failed step blocks its dependents; independent steps carry on.
- Default diff: update if the props differ, else noop. Destroy plans an empty stack, finding providers by stored type.
Decisions and deviations:
- Providers use `async fn` (RPITIT, no `Send`); the engine runs them concurrently in one task (`FuturesUnordered`), so it
  needs no runtime. `run()` is async: M4's HTTP providers run on the caller's tokio. Concurrency is capped (default 8,
  for API rate limits; Alchemy is unbounded).
- **The plan is a ceiling.** A value from an upstream changing in the same run reaches the provider's diff as an
  `Input::Ref` (shown as "known after apply"), and the plan shows what the diff decides from that. The apply diffs
  again with every value known and may do less than planned (a replace that turns out to be an update, an update that
  turns out unchanged), never more: a step that now needs something more destructive (severity: noop < create/update
  < create-first replace < delete-first replace) is refused with `StepResult::ExceedsPlan` before anything is written,
  its dependents are blocked, nothing is deleted in that run (so the old copy of a replaced upstream survives), and
  the next plan shows the replace for approval. Alchemy instead fixes the action at plan time and never re-diffs, so
  a provider that bails out on unknown values (`if (!isResolved(news)) return undefined`) gets an update that runs
  with a changed immutable field; careful providers check identity fields first and plan the replace (its
  `Queues/Consumer.ts`, issue #3960). Both styles work here, and a careless provider is caught instead of trusted.
  `Provider::STABLE_ATTRS` (Alchemy's `stables`) lets the plan resolve references to attributes an update never
  changes, so a code-only Worker update plans as exactly one change. No plan files: approval and apply happen in one
  process; a saved plan (for "plan in a PR, apply later") is easy to add on top, but would hold prop values, so it
  waits until secrets exist (M4).
- References only point backwards (a `Handle` exists only once its resource is added), so the graph cannot have
  cycles; Alchemy's cycle support (precreate) is deferred.
- Old copies are a flat `old: Vec<Generation>` rather than nested state. Rows carry `format`; newer ones are refused.
- `LocalFileStore` adds what Alchemy's local store lacks: an exclusive `.lock` file naming its holder, `unlock` for a
  run that died, `/` in fqns encoded as `.` (unambiguous: ids cannot contain `.`), 0600 files, tmp + fsync + rename.
- Plans report every problem at once (bad or duplicate ids, unregistered types, references to undeclared resources, a
  type change under an existing id, no provider for a row that must be deleted); apply refuses a plan whose rows have
  changed, or that is for another stage.
- Deferred: provider `read`/drift, adoption, retain and protect policies, cycles, secrets (M4, with `Secret<String>`),
  remote state.

**M4: Cloudflare providers + real deploy** — ✅ done 2026-12-10. `gesta-iac-cloudflare`: an `Api` over a `Transport`
seam (envelope unwrapping, pagination, retries of 429/5xx/no answer with jittered backoff and `Retry-After`; paths are
account-relative so the account id never reaches an error), providers for `WorkerScript`, `D1Database`, `Queue` and
`QueueConsumer`, `Bundle` (reads worker-build 0.9 output) and `DomainWorker` (a model's Worker from its manifest).
`gesta-iac` gained `Secret` and `Stack::error`. `bank-infra` deploys the bank.
Results on the real account:
- Providers' live test (`tests/live.rs`, a throwaway stack: D1, a queue, a JS Worker with a Durable Object class, D1
  and queue bindings, a var, two secrets and workers.dev, and a queue consumer): 4 creates in 3.1 s; an unchanged
  redeploy sends nothing; v2 (new code, a second DO class, one secret dropped, smaller batches) is exactly 2 updates in
  1.6 s, the DO counter keeps its count and the dropped secret is gone; destroy in 1.3 s; nothing left with the prefix.
- Bank: `plan` builds `bank-worker` (~10 s, 1.48 MB wasm) and shows 1 create; `deploy` prints the workers.dev url;
  `bank-e2e` passes 4/4 against it (~10 s) with the access key, and requests without it get 401; the state file holds
  no key. A redeploy plans "No changes" (identical build output, no requests). A code change plans and applies exactly
  one Worker update, live within ~4 s, and an account opened before it keeps its state. `destroy --yes` leaves no
  `bank-` scripts.
Offline (`tests/providers.rs`) against a fake account that enforces the rules the providers rely on (unique names, one
consumer per queue, bindings must exist, existing DO classes must be declared, omitted secrets are kept, nothing in
use can be deleted), with a v1 → v2 → v3 → destroy script: a D1 create-first replace the Worker follows, a Worker
update adding a class and dropping a secret, a queue replace whose consumer plans a delete-first replace (the new
queue's id is unknown) and runs create-first, the old consumer deleted before the old queue. Each of the script's 32
requests failing before and after it takes effect (64 runs) converges on the next run; 6 of them (lost answers to
creates) recover within the run by finding the resource by name. Crashing the state store at each of its 31 writes
converges too. Mutation checks (keeping dropped secrets, no `exports`, a consumer planning an update over an unknown
queue, a 404 on secret delete treated as an error) are all caught; the third by the plan ceiling.
Decisions and deviations:
- **Durable Object classes are declared, not migrated.** The plan was tag-based migrations with `migration_tag` kept
  in attrs. The live run showed no read endpoint returns a script's migration tag (script list, `settings`,
  `script-settings`), so after a crash the provider cannot observe which migration applied; the second upload failed
  with 412/10079. Every upload now sends `exports: {Class: {type: "durable-object", storage: "sqlite"}}` for all
  classes, which is idempotent and is what the script list reports back (Alchemy's main path does the same). Removing
  a recorded class is refused before any request (it deletes the class's data); renames and transfers are deferred.
- `WorkersDev` is a `workers_dev` prop of `WorkerScript`, not a resource: it is one per-script toggle with no identity.
- Typed binding consts (`Binding<K>`, `gesta-bindings`) are deferred to M5; bindings are strings for now.
- `Secret` serialises as `{name, sha256}` (domain-separated hash), so state and plans never hold the value but a new
  value is an update. Values live in a process-local registry; `Secret::env` reads one. Cloudflare keeps secret
  bindings an upload leaves out, so the provider deletes dropped ones itself.
- Eventual consistency is retried where seen or documented: an upload binding a just-created D1 database or queue, a
  consumer whose script's queue handler is not visible yet (11001), a script delete while its consumer detaches (10064),
  a queue delete while in use, and a consumer delete is polled until gone. A failed create re-finds by name.
- `DomainWorker` builds on every plan (worker-build, `--release --panic-unwind`); module hashes are props, so an
  identical build is no change, and a module that changes between plan and apply is refused. A Worker that does not
  export the manifest's class is a plan error.
- The bank Worker requires `Authorization: Bearer {BANK_ACCESS_KEY}` (constant-time compare) when that secret is bound,
  so the deployment (admin routes on) is not open; `wrangler dev` stays open. `bank-e2e` sends the key when set.
- Known limits: a first deploy's workers.dev url can answer 404 for a few seconds before the route propagates (the
  deploy does not wait for it); the deploy uses the floating nightly via worker-build; no `nuke` by tag yet (Workers
  are tagged `gesta:stack:{s}` and `gesta:stage:{st}` for it).

**M5: macros, projections, queues, tokens, retention, `dev`** — ✅ done 2026-12-11.
- `gesta-macros`: `#[derive(Event)]` (`#[event(rev = N)]`, per-variant `#[event(kind = "…")]`), `#[derive(Command)]`
  (`#[command(reply = T, rejection = R, name = "…")]`, both defaulting to `()`), and `#[aggregate(state = S, event = E)]`
  on an inherent impl: `evolve` is required, `initial` optional (`Default`), and each `#[handles]` /
  `#[handles(reply = f)]` fn becomes a `Handles<C>` impl; `Account::handles_all` registers them all. The bank uses them.
- Typed bindings: `Binding<D1>`, `Binding<Queue<M>>` consts shared by the domain, the Worker (`env.d1_of(LEDGER)`,
  `env.queue_of(ALERTS)`) and the infra (`.d1(LEDGER, &db)` takes only a database, `.queue(ALERTS, &q)` only a queue).
  The model declares what it uses (`PolicyBuilder::enqueues`, `ModelBuilder::projection`) and rejects a name bound
  to two kinds.
- Queues: a policy calls `effects.enqueue(ALERTS, &alert)`; the message id derives from (policy, key, source, seq,
  index), so a redelivered event enqueues the same id. Outbox lane `queue:ALERTS` drains with `send_batch` (≤100
  messages and ≤240 KB per batch; a message over 120 KB fails without retry). Consumers receive
  `Queued<M>{id, body, correlation_id}`; `gesta_cloudflare::consume` acks each message on `Ok`, retries it on
  `Err`, and logs and acks one that does not decode. Queues deliver at least once, so consumers dedupe by `id`.
- D1 projections: `ProjectionOf<A>::project(&Envelope, &mut Sql)` computes statements at commit (pure, like
  `decide`); they travel through the outbox to lane `d1:LEDGER`. `gesta_host::projections::apply_lane` sends one D1
  batch: create `gesta_projections` if needed, then per event a fence and its statements. The fence upserts
  `(projection, stream) → seq = CASE WHEN excluded.seq > seq THEN excluded.seq END` into a `NOT NULL` column, so an
  event already applied makes the whole batch fail and roll back; the lane then reads the checkpoints, drops the
  duplicates and applies the rest one at a time. Projection SQL need not be idempotent. The same code runs on rusqlite
  in stories and on D1.
- Migrations: `Migration{name, sql}`, embedded with `gesta_core::migrations!(dir, files…)`.
  `D1Database::migrations` applies the new ones in order through the query API, each in one request with its
  `INSERT INTO d1_migrations`, which is wrangler's table, so `wrangler d1 migrations apply` agrees about what ran.
- Consistency tokens: a receipt carries a `ct1.` token listing the view marks `(view, key, source, seq)` its commit
  reached. `GET /view/V/k?after=TOKEN` waits up to `GESTA_READ_WAIT_MS` and answers 200 once the view has caught
  up, 202 with the current state if not, and 400 for a malformed token; `Client` reads take the token too.
- Receipt retention: `Limits.receipt_retention` (default 30 days, `GESTA_RECEIPT_RETENTION_MS`). A `prune` job in
  `gesta_jobs` deletes up to 5,000 expired receipts per drain and reschedules itself for when the oldest expires.
- `dev`: `gesta_iac_cloudflare::run` adds a `dev` command to `gesta_iac::run`. It runs the stack program on a
  stack that says `is_dev()` and renders `.gesta/dev/{stage}/wrangler.jsonc` from what it declares: main module,
  DO class, D1 databases with their migrations written to a `migrations_dir`, queue producers, the Worker's consumers,
  vars, and secrets that have a value into `.dev.vars` (0600). It then runs `wrangler d1 migrations apply --local` and
  `wrangler dev` (extra args after `--`). It needs no credentials. `bank-worker/wrangler.toml` is gone.

Results:
- Offline: the workspace's 116 tests pass (18 HTTP and live tests ignored); clippy `-D warnings` is clean, native and
  wasm. The 22 bank stories cover:
  - alerts enqueued once under faults;
  - an unasserted queue message failing its story;
  - the projection exactly once under faults (a generic deposit helper drives it);
  - the consumer recording each alert once.

  Retention tests show receipts pruned after the window and kept through every redelivery.
  - Mutation: replacing the fence with a plain upsert double-applies deposits under faults (balance 42, not 25), and
    the exactly-once story catches it.
  - Providers: v3 adds a migration (one D1 update). Failing each of the script's 42 requests, before and after it
    takes effect (84 runs), converges, and so does crashing the store at each of its 33 writes. Changing an applied
    migration is refused.
- Under `wrangler dev`, started with `bank-infra dev` and no credentials:
  - bank e2e passes 6/6 in ~2.4 s; with 30% failed deliveries and 30% lost acks, 3/3 runs pass with no dead letters;
  - the HTTP conformance suite passes, including a read after a token (200 in ~0.4 s, and 202 after the wait for a
    mark the view never reaches);
  - on local D1, a stale fence fails with `NOT NULL constraint failed: gesta_projections.seq`, the error
    `apply_lane` looks for.
- Real account:
  - `deploy` makes 4 creates (D1 with both migrations, queue, Worker, consumer) in ~11 s, build included.
  - Bank e2e passes 6/6 in ~5 s. It covers the ledger listing accounts, a large withdrawal's alert recorded once
    through the real queue and consumer, and a read after the receipt's token. A request without the key gets 401.
  - Queried directly, the remote D1 shows `d1_migrations` holding both files, `gesta_projections` covering all 14
    account streams (35 events), and one alert row.
  - A redeploy plans "No changes (4 unchanged)".
  - `destroy` makes 4 deletes in ~9 s, leaving no scripts, databases or queues with the stack's prefix.

Decisions and deviations:
- **Bindings live in `gesta-core`**, not a `gesta-bindings` crate: the model names them (its manifest lists the
  bindings it needs), so core needs them anyway.
- Object schema v2 adds the receipt's token column. Objects at v1 upgrade in place on first touch; a newer schema is
  refused.
- View reads report `Versioned.caught_up`. The read wait defaults to 5 s (`GESTA_READ_WAIT_MS`) and is capped at
  30 s; callers cannot choose it. A waiting read holds one waker, removed when the wait ends however it ends, and
  tokens are refused over 16 KiB or 512 marks (a commit's security review found that timed-out waits left their
  wakers behind until the next delivery, and that a forged token's size was bounded only by the URL).
- **Retention is floored at the outbox's retry window + 1 h** (`Limits::retention()`), so a command its sender is
  still retrying always finds its receipt. Pruning runs in `complete_drain`, so it needs no alarm of its own. Memory
  time jumps only for objects with pending deliveries; housekeeping runs after `advance`.
- Outbox rows name a `Target` (object, or a declared binding); lanes `queue:NAME` and `d1:NAME` are accepted only
  for bindings the model declares.
- **Projection SQL is computed at commit, not at delivery,** and exactly-once comes from the fence rather than from
  the "idempotent upsert by `stream:seq`" planned. Projections stay pure and testable, and delivery runs no user code.
  Projections have no read API: the app queries its database (`gesta_cloudflare::query`).
- Migrations are props of `D1Database`, so plans and state show them and a new one is an update. The table is
  wrangler's, so the two tools interoperate.
- Macros are re-exported from core under its default `macros` feature (`extern crate self as gesta_core` lets the
  expansions work inside core too).
- `dev` renders one Worker per run (`--worker` picks among several). Local resource names are
  `{stack}-{stage}-{fqn}`; local state lives in `.gesta/dev/{stage}/state`. `Stack::for_dev` / `is_dev()` lets a
  program drop deploy-only requirements (the bank's access key) and use fast retries.
- `Manifest.projections` was added (`serde(default)`). The async `Domain` client trait is deferred again (now M10).
- Known limits:
  - A projection added after history exists sees only new events (backfill is M8, as for views; policies never
    backfill).
  - A migration dropped from the list stays applied; nothing is reverted.
  - Queue consumers must dedupe by `id` themselves.
  - Projection batches are capped by the lane's 128 rows, not by D1's statement or size limits.

## Roadmap after M5 (planned 2026-12-11)
Scope: the old M6 backlog plus five additions. The backlog was:
- upcasters
- durable timers
- sagas
- backfill
- multi-aggregate decisions (2PC)
- WebSocket live views
- crypto-shredding
- drift/adopt
- remote state on a DO
- an interleaving explorer

The five additions are large event journals, encrypted state, stack references, colored CLI output and external
secret sources.

Choices made with the user:
- "Encrypted state" means the **IaC state**. Cloudflare already encrypts Durable Object storage at rest, and
  crypto-shredding covers application-level encryption of domain data.
- Old history leaves an object as an **R2 archive that is read back**, so a rebuilt consumer sees full detail.
  Alchemy's compaction rollups are deferred.
- The first secret sources are **env, dotenv, a command runner, Infisical and Cloudflare Secrets Store**.
- Runtime and IaC milestones **interleave**. Large journals come first, because backfill replays history.
- **Ordering across sources** (decided 2026-12-11, after reading why Alchemy sorts its backfill). There are three
  guarantees, each built on the one before:
  - per-source order (today);
  - causal order: a cause is applied before its effect. Hybrid logical clocks arrive in M6, the ordered backfill
    merge in M8, and causal holds for live views in M10;
  - atomic visibility: a view never shows part of a multi-aggregate decision (M13).

  Live delivery still promises no order between unrelated sources. Alchemy promises per-source order live, and
  only approximately causal order (by wall clock) when rebuilding.
- **External projections** (decided 2026-12-12) write to stores outside gesta, in two tiers: exactly once for
  transactional SQL (Postgres through Hyperdrive, with the D1 fence), and at least once, in order per stream, for
  any other store through an async handler. They are M15, after crypto-shredding.

| Milestone | Track | Needs |
|---|---|---|
| M6 History at scale: guards, watermarks, upcasters, bounded refold, R2 archive, HLC stamps ✅ | runtime | — |
| M7 Colors, secret sources, encrypted state ✅ | IaC | — |
| M8 Interleaving explorer, directory, catch-up, backfill with an ordered merge ✅ | runtime | M6 (history reader, upcasters, HLC) |
| M9 Remote state on a Durable Object, a version log, stack references ✅ | IaC | M7 (encryption, secret sources) |
| M10 Durable timers, sagas, causal parking, the async `Domain` client ✅ | runtime | M6 (HLC), M8 (explorer) |
| M11 Drift, adoption, retain and nuke ✅ | IaC | M9 |
| M12 Crypto-shredding ✅ | runtime | M7 (Secrets Store binding for the root key), M10 (outbox effects) |
| M13 Multi-aggregate decisions (2PC) with atomic visibility ✅ | runtime | M8 (explorer, merge), M10 (marks, holds) |
| M14 Live views over hibernatable WebSockets ✅ | runtime | — |
| M15 External projections: Postgres exactly once, any store at least once ✅ | runtime + IaC | M7 (secret sources), M8 (stream path, explorer), M12 (sealed values) |
| M16 Backfill on the real account | runtime | M8, and some of M9–M15; a plan that allows the writes, or a smaller run |
| M17 Durable Object class lifecycle: renames, deletes, transfers ✅ | IaC | M11 (read, attrs) |
| M18 Rewriting history: seal or drop fields in stored events, archives included ✅ | runtime | M6 (archive), M12 (sealed values) |

Crypto-shredding comes before 2PC and live views: the more plaintext history and archives exist, the harder
encryption is to retrofit. External projections could start once M8 is done, but come after M12 for the same
reason: a copy in another system's store is out of `forget`'s reach unless it left sealed. Every milestone ends as
the earlier ones did:
- offline tests (memory runtime, fakes, crash and fault suites, mutation checks);
- the bank under `wrangler dev`;
- the real account wherever Cloudflare is involved;
- a "done" section here.

**Platform facts behind the roadmap** (checked 2026-12-11; sources in the M6–M14 notes):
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

**M6: History at scale (large journals)** — ✅ done 2026-12-11.

*Why.* An object failed long before 10 GB. A `STATE_REV` bump refolded the whole log in one transaction, a view's
`REV` bump read its whole inbox, and nothing stopped a write at the platform's limit.

What shipped:
- **Commit guards.** Over a cap, a commit fails with `HostError::TooLarge` → 413, and nothing is written. The caps
  (`Limits`):
  - each stored value (state, event, reply): `max_value_bytes`, 4 MB;
  - each outbox message: `max_message_bytes`, 7 MB;
  - the storage one commit adds: `max_commit_bytes`, 500 MB (`GESTA_MAX_COMMIT_BYTES`). It is measured with
    `databaseSize` before and after, inside the transaction, so it counts what the platform counts, indexes
    included;
  - D1 projection statements: D1's 100 KB per statement and 2 MB per value (`D1_MAX_SQL_BYTES`,
    `D1_MAX_VALUE_BYTES`).

  Lanes are cut by bytes as well as rows (`lane_bytes`, 8 MB).
- **Storage watermarks.** The budget is `storage_budget`: 9 × 10⁹ bytes, `GESTA_STORAGE_BUDGET`.
  - It is checked before each command and delivery. At or above it, `StorageFull` → 507 + `Retry-After: 30`, and
    senders retry without counting an attempt. Reads, drains and archiving carry on.
  - The soft mark is 70% of the budget. Above it, archiving runs at once, and the kept tail goes too.
  - A commit admitted below the budget can cross it by at most `max_commit_bytes`. Budget plus cap must stay under
    10 GB (the defaults make 9.5 GB), so `SQLITE_FULL` is never reached inside a commit.
  - The admin route `storage` and `Client::storage` report an object's size.
- **Upcasters** live on the event type: `#[event(rev = 3, upcast = [v1_to_v2, v2_to_v3])]`, or
  `Event::upcasters`.
  - They chain from the stored revision in `decode_stored`. That is the one place stored events are decoded, so the
    fold, consumers and refold (archived segments included) all see the current shape.
  - The model refuses to build when a revision has no path to the current one.
  - Storage is never rewritten. History reads return events exactly as stored, with their `rev`.
  - Stories gain `given_stored(kind, rev, json)`.
- **Bounded refold.** A `STATE_REV` or view `REV` bump refolds inline only when the log fits in one page and
  nothing of it is archived, as before. Otherwise:
  - a staged row (`gesta_refold`: rev, through, state) is advanced by the alarm, up to `refold_pages` (16) pages
    per alarm;
  - a page is up to `segment_rows` local rows or one archived segment. The segment is fetched outside the
    transaction (`RefoldStep::{Idle, More, Fetch, Done}`);
  - then the staged state is swapped in.

  Until the swap, commands, deliveries and reads answer `Refolding{through, of}` → 503 + `Retry-After: 5`, with
  the progress in the message. A deploy of a newer revision during a refold restarts it.
- **R2 archive**, opt-in per model with `ModelBuilder::archive(Binding<R2>)`. It covers aggregate events and view
  inboxes.
  - Segment format: JSON Lines, a `segment-v1` header (object, log, range), then rows exactly as stored.
  - Key: `{model}/{sha256(object)[..32]}/{log}-{first:020}-{last:020}.jsonl`.
  - Three steps, each a transaction or one call:
    1. `plan_archive` writes a pending `gesta_segments` row (range, key, sha256, bytes, count);
    2. the platform PUTs the bytes with their sha256, which R2 checks;
    3. `seal_segment` marks the row sealed and deletes the rows.

    A crash anywhere converges. A pending segment's bytes are rebuilt from its rows and must hash the same.
  - When it runs: after a commit, once `archive_keep` (1,000) + `segment_rows` (10,000) rows are local, or at once
    above the soft mark. Segments are also capped at `segment_bytes` (16 MB).
- **History reader.** An async `Archive` trait (put, get) has two implementations:
  - memory: `MemoryArchive`, with `ArchiveFaults` (lost put acks, failed puts, failed or corrupt gets);
  - Cloudflare: `R2Archive`.

  It reads segments, then the local tail, a page at a time. Each segment's checksum, header and range are
  verified. A missing or corrupt segment is an error that is retried, never skipped. Refold uses it, and so does
  the admin `events` route (`GET /_gesta/events/{aggregate}/{id}?after=SEQ`, paged). Nothing async enters the
  commit section.
- **Hybrid logical clocks.**
  - Encoding: `ms << 10 | counter`. 1,024 stamps per millisecond; the counter carries into the milliseconds part.
  - Each object keeps its clock in `gesta_meta`. A commit stamps its events consecutively, from
    `hlc::next(now, own, incoming)`.
  - Stamps travel with what is sent:
    - deliveries carry their event's stamp, and consumers advance their clocks on every delivery;
    - policy commands carry their trigger's stamp;
    - receipts and consistency tokens (now `ct2.`) carry the commit's.
  - A client sends a token back (`SendMeta::hlc`, or the router's `gesta-after: TOKEN` header) to be stamped
    after it. A stamp more than `max_drift` (60 s) ahead of the object's clock is refused.
  - Exposed as `Envelope::hlc`. Object schema v3 adds the column. Events stored earlier read as
    `hlc::from_millis(at)`.
- **IaC.**
  - `R2Bucket` provider (`named`, `location_hint`, `force_destroy`). A name or location change is a replace.
  - Deleting a non-empty bucket is refused unless `force_destroy` is set. It then empties the bucket through the
    REST list and bulk-delete endpoints (1,000 keys a request). If a late writer lands an object (10008), it
    empties again, up to 5 rounds, 2 s apart.
  - `Binding<R2>`, and `.r2(BINDING, &bucket)` on `WorkerScript` and `DomainWorker`. `dev` renders `r2_buckets`
    (local R2).
  - `Stack::protect(&handle)` is persisted in state (`ResourceState.protected`). Plans refuse to replace, delete or
    destroy a protected resource. A deploy without `protect` lifts it, and so does `unprotect ID`.
  - `BuildOptions.features` passes cargo features to worker-build.

Results:
- **Offline.** The workspace's tests pass, native and wasm clippy is clean, and the 200k run is opt-in.
  - Long streams under tiny budgets: 10k events by default (~2 s), and 200k opt-in (6.6 s in release, 3 MB
    budget). Storage stays under the budget, and each log seals 40 segments. A rev bump refolds the aggregate and
    its hot view key (`Sum`) in bounded alarm turns, and history reads return exactly what was committed.
  - Upcasters apply over archived rev-1 and rev-2 history.
  - Crashes: each of the 42 steps of an archive-then-refold script was crashed before and after it took effect (84
    runs). Every run converges to the same state and the same archive keys.
  - Archive faults (lost acks, failed puts, failed or corrupt gets) converge or wait, and never yield wrong history.
  - Effects are stamped after their causes across clocks skewed both ways. A client that passes its receipt gets
    a later stamp.
  - Pressure archives the kept tail. An oversized commit is refused whole.
  - Mutation checks, all caught:

    | Mutation | Caught by |
    |---|---|
    | rows deleted before the PUT | 2 tests |
    | the checksum skipped | 1 test |
    | a refold skipping a segment | 6 tests |
    | `incoming` dropped from the stamp | 2 tests |
    | `force_destroy` not emptying | 4 provider tests |
- **Under `wrangler dev`** (the conformance Worker, `X_LOCAL_OBSERVABILITY=false`):
  - **1M events** (1 KB memos, 1,000 a command) into one ledger key and the two view keys it feeds, under a 200 MB
    budget. Sending took 409 s and the views had applied everything by 429 s, with no 507s. Each object stayed at
    ~14 MB throughout; the rest went to local R2.
  - **Redeploy with `rev2`** (`STATE_REV` and view `REV` bumped): the ledger refolded 1M events in 9 s, and the
    activity view by 20 s. Reads answered 503 with progress meanwhile.
  - **Tight budgets**: 100k events under 8 MB peaked at 5.6 MB. Under 3 MB, with 8 senders of 2,000-event commands,
    28 commands got 507 and the peak was 11.3 MB: one commit over the budget. That commit measured 11.2 MB, which
    led to `max_commit_bytes`. With a 1 MB cap the same command got 413 on Durable Object SQLite, and nothing was
    written.
  - HTTP conformance passes 3/3. Bank e2e passes 7/7 under `bank-infra dev`, including the new long-history test.
- **Real account** (stage `m6`, archive knobs `keep = 5`, `segment = 10`):
  - Deploy: 5 creates, including the R2 bucket and its binding.
  - Long history: 62 events were read back across 5 event segments, and the bucket listing showed 5 inbox
    segments too.
  - A `rev2` redeploy was 1 Worker update. Reads answered 503 "0 of 62 folded", then 200 with the refolded
    summary, and the 62 events were read back again.
  - `destroy` was refused because the archive is protected. After `unprotect archive`, it made 5 deletes, the
    bucket emptied by `force_destroy`. The REST API lists no `bank-m6` scripts, databases, queues or buckets.

Decisions and deviations:
- **The HLC counter is 10 bits, not 16.** Durable Object SQLite hands integers to JavaScript as doubles, which are
  exact only below 2^53. Ten bits keep stamps exact until 2248.
- **Upcasters live on the event type**, not in a builder registry. History reads return stored events: they are
  for replay and audit, and decoding upcasts anyway.
- **Tokens changed.** They carry a stamp, so tokens became `ct2.`. Commands take one through the `gesta-after`
  header.
- **No compression yet.** Segments are plain JSONL. Bank wasm grew from 1.48 MB to 2.04 MB (sha2, archive, HLC,
  upcasting).
- **Refold reuses the archive's knobs.** Pages are bounded by `segment_rows` and `segment_bytes`, plus
  `refold_pages` per alarm.
- **`archive_keep` is a preference, not a promise.** Above the soft mark the whole log can be archived. A memory
  test showed that a kept tail larger than the budget fills the object for good.
- **`max_commit_bytes` came from measurement.** A 1 KB event costs ~5.6 KB of storage: the event row, a delivery
  message to each view, the receipt and the indexes.
- **Protect is persisted, with `unprotect`.** This pulls part of M11 forward; retain stays there.
- **New tooling:**
  - the admin `storage` route;
  - memory `crash_at(step, Crash::{Before, After})` and `steps()`;
  - the `state_rev` macro argument accepts const expressions, for feature-switched revisions.
- **Bank:**
  - an `ARCHIVE` bucket;
  - a `rev2` feature;
  - knobs `BANK_FEATURES`, `BANK_ARCHIVE_KEEP`, `BANK_SEGMENT_ROWS`;
  - a protected bucket that is force-destroyable outside `prod`.
- **Conformance fixture:** a `Bulk` command, an archive, a `rev2` feature, and `tests/scale.rs` (`fill` with
  `SCALE_*` knobs and concurrent senders, and `refold`).
- **SQLite performance.** A lone `MIN(x)` or `MAX(x)` is one index seek, but `SELECT MIN(x), MAX(x)` scans the
  table. Splitting it made the 200k run 7× faster.
- **Local tracing.** wrangler's local trace store (`X_LOCAL_OBSERVABILITY`, on by default) wrote 303 MB in a small
  run and slowed it ~3×. Turn it off for scale runs.
- Known limits:
  - `force_destroy` does not abort in-progress multipart uploads.
  - While the archive is unreachable, refolds wait and retry. Commands only wait once storage is full.
  - A hot view key still takes one inbox row per event. Archiving bounds its storage, not its throughput.

**M7: Colors, secret sources, encrypted state** — ✅ done 2026-12-12.
Design: `docs/superpowers/specs/2026-12-12-m7-secrets-and-state-design.md` (approved 2026-12-12).

*Why.* Secrets came only from the environment, and state files held every prop in plain text, so nothing secret
could live in state. Output had no colour.

What shipped:
- **Colour.** `gesta_iac::style` decides each stream separately:
  1. `--color auto|always|never`;
  2. a non-empty `NO_COLOR` means never;
  3. a non-empty `CLICOLOR_FORCE` or `FORCE_COLOR` other than `0` means always;
  4. otherwise, colour when the stream is a terminal whose `TERM` is not `dumb`.

  Plans and reports render through `Styles`. `Display` is the plain render, so golden tests are unchanged.
  worker-build and wrangler are given the same choice (`CARGO_TERM_COLOR`, `FORCE_COLOR`, `NO_COLOR`), and `dev`
  takes `--color`.
- **Secret sources.** `SecretSource` (`describe`, `prepare`, `get`) and `Secrets`, an ordered list in which the
  first source that holds a key wins. Env comes first unless `without_env`.
  - A `Runner` builds the list per stage before state is read, so the state key can come from any source.
    `stack.secret(key)` looks up through it, and `dev` asks the same sources.
  - `Env`.
  - `DotEnv`: quotes, escapes, `export` and comments. Errors name the line, never the value.
  - `Command`: `{key}` in the command line, run once per key, with a 30 s timeout. Its stderr and its command line
    are redacted. `Command::keys` limits which keys it is asked for.
  - `Infisical`, in a new crate `gesta-infisical`:
    - `INFISICAL_TOKEN`, or universal auth, which logs in again once on a 401;
    - the project by id or slug, an environment, a path (optionally recursive), and imports under direct secrets;
    - `INFISICAL_API_URL` for self-hosted instances;
    - one fetch per run, from `/api/v4/secrets`.
- **Sealed state.**
  - Each stage has a random data key, wrapped by each key-encryption key in `.keyring.json`. A key-encryption key
    is a state key (`GESTA_STATE_KEY`, made by `state keygen`) or a passphrase (Argon2id, m = 64 MiB, t = 3,
    p = 1).
  - Rows are sealed whole with XChaCha20-Poly1305 under AAD `gesta-state-v1\0{stack}\0{stage}\0{fqn}`.
    `StateStore` became a byte store, so every store (local now, remote in M9) holds only ciphertext.
  - The CLI gains `state keygen [--write FILE]`, `state seal`, `state rekey` (`--add`, `--remove ID`,
    `--rotate-data-key`) and `state show`. At a terminal, a sealed stage asks for its passphrase.
- **Generated secrets and secret outputs.**
  - `stack.generated_secret(id, GeneratedSecret::bytes(n))` declares a `Gesta.GeneratedSecret`: n random bytes
    (16 to 1,024; 32 by default), made once and kept in sealed state. A new size or `.rotation(n)` replaces it,
    and whatever uses it updates.
  - `stack.output_secret(name, &secret)` publishes a secret output, printed as `(secret)` except by
    `outputs --reveal`.
  - Both are stack errors on an unsealed stage.
- **Cloudflare Secrets Store.**
  - `SecretsStore` adopts the account's one store, or creates one. An adopted store is never deleted; one gesta
    made is deleted only when it is empty.
  - `StoreSecret` keeps a `Secret` in it. Values cannot be read back, so `value_sha256` records the last one sent.
    A new value is an update, and since `name` and `store_id` are stable attrs, the Worker that binds it is left
    alone. A new secret is waited on until it is no longer `pending`.
  - `Binding<StoreSecret>` is bound with `.store_secret(..)`. The Worker reads it with
    `gesta_cloudflare::secret`, which never panics and also reads a text binding of the same name.
  - `dev` puts each value in wrangler's local store.
- **The bank** takes `BANK_ACCESS_KEY` from any source (the environment, or `.env`). On a sealed stage without
  one, it generates a key and publishes it as the `access_key` secret output. `BANK_SECRETS_STORE=1` binds the key
  from Secrets Store. A key that is bound but cannot be read answers 500; it used to leave the bank open.

Results:
- **Offline.** `cargo test --workspace` passes 375 tests (28 ignored), clippy is clean native and wasm, and the
  site builds.
  - Colour: a real `bank-infra plan` under a pseudo-terminal coloured 6 of its 7 plan lines. With `NO_COLOR`,
    `--color never` or a pipe it coloured none, and a pipe with `--color always` coloured 6.
  - Sources: dotenv tables; the command source against scripts (timeout, failure, redaction); Infisical against a
    fake server on localhost (8 tests); env first, then the sources in order.
  - Sealed state:
    - Rows on disk hold no known plaintext.
    - These are refused: a wrong key, a tampered row, rows moved between fqns or stages, a plaintext row after
      sealing, an edited keyring.
    - Crashing at every write converges: sealing 3 rows (5 writes), rotating the data key (5), and adding,
      removing or replacing a key (1 each).
    - The engine's crash suite (25 points) and fault suite (26 runs) pass on a sealed store, and so do the
      providers'.
  - Generated secrets are kept across runs and replaced on rotation or a new size. Crashing at every write while
    creating and while rotating converges, and the resource using one is only ever given a stored value.
  - Secrets Store runs against a fake account that allows one store, unique names and 100 secrets, never returns a
    value, keeps a new secret `pending` until its first read, and refuses an upload that binds a pending one.
    - The providers' fault suite grew to 146 runs (73 requests, failed before and after each takes effect).
    - Lost answers to both creates recover within the run.
    - The crash suite grew to 54 write points (55 sealed).
  - Mutation checks, all caught:

    | Mutation | Caught by |
    |---|---|
    | the AAD without the fqn | 2 tests |
    | plaintext rows accepted after sealing | 2 tests |
    | the old data key dropped before the rows are sealed again | 2 crash tests |
    | the keyring's MAC not checked | 1 test |
    | env not first | 1 test |
    | a stage with rows sealed when opened with a key | 4 tests |
    | Infisical credentials shown in an error | 1 test |
    | a later run not given the stored generated value | 4 tests |
    | a generated secret allowed unsealed | 1 test |
    | a secret output shown without `--reveal` | 1 test |
    | a changed store secret value never sent | 3 tests |
    | a store secret found by name trusted without a record | 1 test |
    | no wait for a new store secret to become active | 9 tests |
    | an adopted store deleted | 1 test |
    | no stable attrs on `StoreSecret` | 1 test (the Worker plans an update) |
    | the Worker's `get` called with `call` again | bank e2e under `dev`, 7 of 7 |
- **Under `wrangler dev`.**
  - HTTP conformance passes 4/4, both calm and with 30% failed deliveries and 30% lost acks.
  - Bank e2e passes 7/7 open, with the key as a Worker secret, and with it in the local Secrets Store.
  - With the key only in `.env` and faults on, 3/3 runs pass, with no dead letters.
- **Real account** (stage `m7`, sealed):
  - v1, a generated key bound as a Worker secret: 6 creates in 12 s, build included. No state row holds the key, a
    physical name, the url or a resource type. A request without the key gets 401, and bank e2e passes 7/7 in
    5.7 s. A redeploy plans "No changes".
  - v2 moves the same key into the account's adopted store: 2 creates and 1 Worker update. The Worker's only
    `BANK_ACCESS_KEY` binding is then a `secrets_store_secret`. The fixed reader works on the production
    binding: a request without the key still gets 401, and e2e passes 7/7.
  - `destroy` was refused while the archive was protected. After `unprotect archive`, it made 8 deletes in 10 s.
  - Both live provider tests pass. In the Secrets Store test a new value is 1 update, of the secret alone, and the
    Worker accepts it with no new upload.
  - Nothing with the `bank-m7-` or `smoke-` prefix remains, and the account's store keeps its own secrets.
  - The Infisical live test is written and opt-in, and was not run: there is no account.
- **Transport.** reqwest 0.13.5 with rustls 0.23.48 (aws-lc-rs) negotiates `X25519MLKEM768`, a post-quantum
  hybrid, over TLS 1.3 with `api.cloudflare.com`. Sealed state uses only symmetric primitives with 256-bit keys.

Decisions and deviations:
- **The keyring carries a MAC**, an AEAD tag over its fields under the active data key. Without one, editing the
  plaintext keyring could turn plaintext rows back on.
- **The keyring is `.keyring.json`, not `_keyring.json`**, because `_keyring` is a valid resource id.
- **A stage with rows is sealed only by `state seal`.** A run with a key seals an empty stage. The commit's
  security review found that sealing on open would also seal forged plaintext rows, put in place of sealed ones
  after the keyring was deleted.
- **`Command::keys`.** Every run asks the sources for `GESTA_STATE_KEY` and `GESTA_STATE_PASSPHRASE`, and a
  command such as `op read` fails on a name it does not hold.
- **`generated_secret` takes a `GeneratedSecret`**, so `.rotation(n)` has a home. Its type is
  `Gesta.GeneratedSecret`, matching `Cloudflare.X`.
- **The Worker reads Secrets Store through `js_sys`.** workers-rs's `SecretStore` checks the wrong JavaScript type.
  Under workerd the binding is an RPC stub, so `get` is invoked with `Reflect.apply`: `Function.prototype.call`
  would ask the stub for a remote method named `call`. Nothing offline ever called `get`; `wrangler dev` found it.
- **`dev` binds Secrets Store secrets for real**, not through `.dev.vars` as the spec allowed: wrangler serves a
  local store. `dev` seeds it with `wrangler secrets-store secret create`, the value on stdin, and a repeat create
  replaces the secret by name. The `.dev.vars` fallback had hidden the bug above.
- **`dev` cannot check a generated key.** It keeps no IaC state, so its stack is never sealed. The real account
  covers it.
- **Secrets Store's error codes are undocumented**, so the providers decide by HTTP status and by listing again.
- **Moving a key from a Worker secret to a store secret of the same name** replaces the binding on the real API,
  and deleting the dropped Worker secret leaves the new binding alone. This was observed, and is not modelled by
  the fake.
- Known limits:
  - A deleted row file, or a stage directory restored from an older copy, is not detected.
  - Every stage in an account shares its one Secrets Store. The stage that created it cannot delete it while
    another stage's secrets are in it.
  - A passphrase prompt needs a terminal. CI uses a state key.

**M8: Interleaving explorer, directory, catch-up and backfill** — ✅ done 2026-12-12.
Spec: `docs/superpowers/specs/2026-12-12-m8-explorer-backfill-design.md` (approved 2026-12-12).

*Why.* A view or projection added after aggregates had history started empty and saw only new events. Rebuilding
one from history in order needs a source for every instance, a cursor that switches to live without a gap, and an
order across sources. Proving that needs every interleaving, not a few hand-written ones.

What shipped:
- **The explorer.** `gesta_memory::explore::Explorer` runs a scenario under every schedule within `Bounds`
  (deviations from the default order, faults, crashes, depth), and `.walks(n, bounds)` adds seeded random walks.
  - A step is one lane delivery, one background transaction or fetch, one pull, one scripted client action, or
    one object moving to another build. A rollout and a rollback gap are therefore schedules.
  - Checks run on every schedule: convergence to the default schedule's state (objects, inboxes, D1 rows),
    `.check(..)` after the run and `.invariant(..)` after every step. A failure prints a trace such as `14:2`, and
    `Explorer::replay` re-runs it exactly. Walks shrink a failing trace.
  - Sleep sets skip reorderings of steps on unrelated objects. Each object's due work is cached on SQLite's
    `total_changes()`.
- **Catch-up cursors.** `gesta_routed` keeps one row per (instance, target): lagging, holding or live. A target
  new to an instance with history is lagging. Its live deliveries are dropped, and token marks are computed before
  the drop, so a read after a token waits for backfill.
- **Discovery.** A background job per lagging target reads history in steps of `discover_rows` (1,000) through
  the M6 reader, archived segments included, upcasts it and routes it for that target only. The step that reaches
  the version switches the cursor in the same transaction. A step stages only while the target has less than a
  page waiting, and pauses at the storage watermark. Schema v4 marks existing targets live.
- **Two paths.** Projections and views declared `keyed_by_source()` stream history down the source's lane.
  Other views merge.
- **The directory.** `{Model}.dir:{Aggregate}/{path}` objects, fan-out 16, instances at depth 2, a leaf splits past
  256: a walk visits 273 nodes per aggregate type. An instance lists itself at its first commit or on the v4
  upgrade.
- **Runs.** `{Model}.run:{kind}/{Name}`, one per consumer, started by traffic or by
  `POST /_gesta/backfill/{view|projection}/{name}` (`202` with the status). `Begin` inserts the run only if
  absent; a different plan under the same name is refused with `409` (`PlanChanged`). A run moves in passes,
  `discover` then `go` for a merge view. Nodes relay passes down and reports up, and a listing that arrives after
  its pass gets a late poke. `GET` on the same route reads the status: state (`idle`, `discovering`, `merging`,
  `complete`), passes with counts and times, late and joined sources, and up to 20 hot keys.
- **The merge.** Discovery pushes each key the first `feed_page` (100) events of each feed; the key pulls the
  rest through `/pull`, a read-only call. After the barrier (`go`), a key applies the smallest
  `(hlc, stream, seq)` among its feeds' heads, `merge_rows` (200) per transaction, and never passes a feed that
  has history left and nothing buffered. A new instance holds its live events at the source (`gesta_held`)
  until its leaf says the barrier passed. A key fed by more than `hot_feeds` (1,000) feeds is reported hot.
- **Objects reached by id.** `POST /_gesta/touch` wakes up to 100 objects by Durable Object id. Such an object
  reads its name from `gesta_meta`; an id with no stored name counts as missing and writes nothing (`400` for
  an id that does not parse).
- **The CLI** (`gesta-iac-cloudflare`, beside `dev`): `directory seed` lists the Worker's Durable Objects
  through the Cloudflare API and touches every one that stored data, 100 per request, 8 requests at once.
  `backfill start|status view/NAME|projection/NAME [--wait]` wraps the two routes. The Worker comes from the
  stage's state, or `--url`; `Runner::admin_key` names the secret sent as the bearer key. Nothing prints the
  Worker's URL, and errors have its host replaced.
- **Config.** `GESTA_DISCOVER_ROWS` (1,000), `GESTA_FEED_PAGE` (100) and `GESTA_MERGE_ROWS` (200).
  `hot_feeds` (1,000) is a `Limits` field only.
- **The bank** gains transfers (`Transfer`, `ReceiveTransfer`, the `Transfers` policy) in its base model, and
  three late consumers in `definition_with_late_consumers`, behind bank-worker's `late-consumers` feature:
  `OwnerActivity` (a merge view, a timeline per owner), `AccountTotals` (`keyed_by_source()`) and `Movements` (a
  projection, migration 0003). `GET /movements?account=` and `GET /accounts?id=` read the ledger.
- **Docs.** New pages: concepts/backfill, how-it-works/backfill, guides/exploring-schedules. Updated: views,
  projections, policies, ordering, causal stamps, upgrading state, testing with stories, the tutorial (transfers),
  limits, status codes, and the generated configuration, HTTP and CLI references.

Results:
- **Offline.** `cargo test --workspace` passes 422 tests (30 ignored) on the branch with `main` merged. Clippy is
  clean native and wasm (bank-worker with and without `late-consumers`), and the site builds.
- **The explorer on M6** (release unless noted):
  - An order-dependent view is found at one deviation in 4 schedules; the walk shrinks it to `1:1`.
  - Relay, two chains of policy-relayed commands with faults: 1,946 schedules (998 pruned) in 14.3 s; at wider
    bounds 29,290 in 210 s. A rollout refolding archived history while commands race it: 906 in 8.6 s.
    Archiving under faults and crashes: 4,210 in 18.8 s.
  - Two reintroduced M6 bugs are found: the pending segment not reused after a crash (`36:1`, a duplicate segment)
    and a view's duplicate check off by one (`14:2`, an event applied twice).
- **M8's scenarios**, all passing:

  | Search | Schedules | Time |
  |---|---|---|
  | commands racing the switch to live (release, wide) | 2,212 | 13.2 s |
  | discovery of archived history with crashes (release, wide) | 4,658 (1,363 pruned) | 35.5 s |
  | a walk racing listings and a split (release, 1 deviation) | 296 | 7.0 s |
  | a delayed listing | 66 (32 pruned, 30 walks) | 1.5 s |
  | racing the merge | 59 (36 pruned, 30 walks) | 5.3 s |
  | settled after the barrier, a fault and a crash | 36 | 2.4 s |
  | relay, archive, rollout over the explorer (debug, one-node directory) | 1,084, 623, 315 | 55, 30, 22 s |
  | a transfer between bank accounts (debug) | 417 (29 pruned) | 12.6 s |

  The first draft of the transfer scenario failed after 10,682 schedules: the welcome bonus and the transfer can
  reach the second account in either order, so its history depends on the schedule. That is correct behaviour;
  the scenario now settles its setup first, and the guide shows both versions.
- **Mutation checks.** Every file restored (checked with `cmp`).

  | Mutation | Caught by |
  |---|---|
  | the switch to live one page early | 4 tests, 2 of them explorer searches |
  | token marks computed after the drop | 4 tests |
  | a lagging target's live deliveries kept | 6 tests |
  | a source reports settled before its history is delivered | the walk racing listings (invariant) |
  | a split node stops relaying passes to its children | 2 tests |
  | a run completes while a late listing is outstanding | 1 test |
  | a lagging target never joins its run | 4 tests |
  | a holding route's deliveries sent at once | 2 tests, one the merge explorer's invariant |
  | the go pass before discovery (`Go` before feeds are delivered) | 3 tests |
  | a waiting key applies a delivery instead of buffering it | the merge explorer |
  | a pull answer accepted at the wrong cursor | 1 test |
  | a new instance starts live, not holding | 2 tests |
  | a redelivered listing answers nothing | 1 search (21 schedules), added after the mutation first survived |
  | a pull answers two pages | the merge buffer bound (peak 27 > 15) |
  | a feed's next page pulled before its page is applied | the merge buffer bound (peak 109 > 15) |
  | `directory seed` stops after the first page of the listing | 1 test |

  Two mutations survive by design: a split node keeping its rows (a node relays passes to its own rows too, so
  moving them is a size bound, not a safety one), and no poke for a late listing (a lagging route's own alarm
  joins the run).
- **Merge buffer.** `Memory::merge_peak` records each view key's high-water mark after every commit. With
  `feed_page` 3, `merge_rows` 1 and owners of up to 5 accounts, the peak is 15: the bound, five feeds times a page.
- **Conformance.** 15 scenarios, 3 new: a merge view backfills by itself, a repeated backfill changes nothing,
  objects touched by id. Under `wrangler dev` they pass with 3 HTTP tests in 5.5 s, and in 10.8 s with 30% failed
  deliveries and 30% lost acks.
- **The bank under `wrangler dev`** (archive_keep 4, segment_rows 5: most history archived):
  - 1,993 accounts written in 165 s (2.9 GB of local state), then the late build. Traffic started all three runs:
    2,063 sources and 24,761 events, pass 1 41.9 s (the three targets together), `OwnerActivity`'s go pass
    22.4 s, complete at 64.9 s. Every late consumer equals a replay of the stored history at the first check.
  - Under chaos (30% failed deliveries, 30% lost acks), fresh state, started by the admin route: 1,993 sources,
    23,916 events, pass 1 54 s, go pass 28.0 s, complete at 82.5 s, equal to the replay at the first check.
  - Base e2e 7/7.
  - The CLI's `backfill start --wait` and `backfill status` follow a run that traffic started, and refuse an
    unknown consumer with the Worker's own message.
- **Real account** (stage `m8`), stopped at the seed by the free plan's cap on Durable Object writes:
  - `main`'s bank wrote 1,993 accounts in 64.2 s. M8's base build then took the stage over: migration 0003 and
    the Worker updated in place. It wrote 210 accounts with transfers in 11.4 s.
  - A rerun on a fresh stage: 140 accounts through `main`'s build in 6.4 s, then M8's base build, base e2e 7/7 in
    17.9 s, and 70 accounts with transfers in 4.8 s.
  - Cloudflare's listing of a namespace's objects trails writes. A seed right after the writes touched 97
    objects. Sampled each minute, the listing grew for about 25 minutes (1,591, 2,535, 3,859, 5,974, 7,733,
    8,764, 9,102, 9,219, 9,252) and settled at 9,253 objects, all with stored data. The rerun's settled at 1,058
    after 9 minutes. One page at `limit=10000` held them all.
  - The next seeds got `503`: "Exceeded allowed rows written in Durable Objects free tier". The account's
    analytics show 788,392 rows written on the first day, about 360 per account or 36 per command, counting
    every object, outbox row, delivery and index. The free plan allows 100,000 a day, account-wide. The rerun hit
    the cap again on the next day.
  - The backfill did not run there: M16 runs it. Both stages were destroyed, and nothing with the `bank-m8-`
    prefix remains in scripts, D1 databases, queues, R2 buckets or Durable Object namespaces.

Decisions and deviations:
- **Hold at the source, not at the key** (chosen with the user). A key-side hold cost every new instance four
  messages per merge key forever, and the explorer's delivery search went from seconds to over a minute.
- **The explorer is a separate `Explorer`**, not `Story::explore`: a story asserts one outcome, an exploration
  properties of every outcome.
- **The real account deployed `main`'s bank first**, so the v4 upgrade and the seed met objects written before M8.
- **About 2,000 accounts under `wrangler dev`, not 10,000.** Local workerd keeps about 0.5 MB per object and the
  bank has about 6 objects per account: 10,000 accounts needed about 30 GB, and the disk had 29 GB free.
- **No `gesta-backfill: merging` read header.** A read of a merging key answers its state so far; the run's
  status says when it is complete.
- **A discovery step cannot be timed in a Worker.** Workers advance `Date.now()` only across I/O, and a step is
  synchronous SQL. Pass times stand in for it.
- **`OwnerActivity` is keyed by the account id's owner prefix** (`{owner}.{n}`), not by the owner in the event:
  only `Opened` carries the owner.
- **Migration 0003 (`movements`) is always applied**, so `bank-infra` needs no feature of its own.
- **`RunState::Merging`** was added: a merge target's go pass is its own state.
- **A new instance's listing carries its holding plans** (about 200 bytes), so the runtime test of oversized
  messages needed a first command.
- **Memory keeps orphaned objects** (dormant) and revives them when a later build hosts them again, so a run
  survives a rollback.
- **Rollout gaps stay memory-only** in conformance: a Worker build cannot change its model mid-suite. The explorer
  and the bank's two builds cover them.
- **A merge view's first run walks the whole default directory** (273 nodes a pass). Pruning empty subtrees needs a
  registration protocol, left out of M8.
- **`/accounts?id=`.** On a stage with thousands of accounts the ledger test's account fell outside `/accounts`'
  last 100, so the test reads its own row.
- **No backfill on the real account** (decided with the user). The free plan's 100,000 Durable Object rows a day
  hold about 250 of the bank's accounts, and both attempts blocked the account's Durable Object writes for the
  rest of the day. Backfill is verified in memory and under `wrangler dev` at 2,000 accounts, calm and under
  chaos. M16 repeats the real-account run.
- **A seed waits for the listing.** Cloudflare's listing trails new objects by up to about 25 minutes, so
  `directory seed` says to run again once it has caught up. Touching an object twice changes nothing.

**M9: Remote state on a Durable Object, a version log, and stack references** — ✅ done 2026-12-13.
Spec: `docs/superpowers/specs/2026-12-13-m9-remote-state-design.md` (approved 2026-12-13).

*Why.* State lived in files on the machine that deployed. A laptop and CI could not share a stage, and nothing
stopped two machines from deploying it at once. One stage could not use another's outputs without copying them by
hand.

What shipped:
- **Async `StateStore`.** The trait is async (`async fn`, no `Send`), and the engine's `open`, `read` and session
  calls with it. `Session::close` releases the lock, and reports a failure to release it. The trait gained the
  outputs record, the moved marker, `migrated`, history and `reseal_entry`; `force_unlock` returns the holder it
  removed.
- **The protocol, `gesta-state`.** Written once over a sync `Sql` trait: `front::route` (the protocol header, the
  bearer token compared as digests, which object answers), `stage::handle` (one stage) and `index::handle` (every
  stage that took a lease). Each call is one transaction, rolled back when it returns `Err`. `server::Server`
  runs it on rusqlite (feature `rusqlite`). It builds for wasm32 with no tokio, mio, getrandom or rusqlite.
  - **Leases with fencing tokens.** `POST …/lease {holder, nonce, ttl_ms}` returns `{token, expires_at}`. The
    token is a per-stage counter that grows with every lease taken or broken. A write carries it in
    `gesta-lease`, and the stage refuses any other with `409 lease_lost`. A write after expiry is accepted
    while no one else took the lease. `DELETE …/lease` breaks it (`unlock`) and advances the token.
  - **Idempotent requests.** A take repeated with its nonce returns the same lease. A write carries an id in
    `gesta-request`, and a repeat is answered without being applied or logged again; ids are kept until the
    next lease. A break carries an id too, so a repeated break still names the holder it broke.
  - **The version log.** Every write appends `(seq, at, holder, token, request, op, fqn, bytes)` in its own
    transaction. Entries older than `history_days` (30, 1 to 3,650) are pruned, at most 100 per write, except each
    fqn's newest entry before the window (its baseline). `GET …/history` pages the log newest first and reports
    the oldest seq it can restore; a `migrated` entry is a floor below which nothing restores. A `keyring` entry
    holds only the active data key's id and its wrappers' ids.
  - Caps: values 4 MiB (`413`), names 64 bytes, fqns 512, holders 256, ids 128, leases 1 s to 10 min; pages of
    256 rows or 4 MiB, 256 log entries, 1,000 stages (`GET /v1/stages?after=&limit=`).
- **The state Worker, `gesta-state-worker`.** A fetch front plus two SQLite Durable Object classes,
  `StateStage` (one per `{stack}/{stage}`) and `StateIndex`, running each request in `transactionSync`. It
  registers a stage in the index before forwarding its first take. 632,578 bytes of wasm, built on stable without
  `--panic-unwind` (the protocol does not panic).
- **`DurableStateStore`**, the client, over its own `StateTransport` (bytes, headers, another host). Requests with
  no answer, `429` or `5xx` are retried 6 times, 100 ms doubling to 2 s. A heartbeat thread with its own runtime and
  connection renews the lease every third of its 60 s TTL, so a program that blocks its runtime keeps it. A lost
  lease stops the heartbeat, and the run's next write fails.
- **History in the CLI.** `state history [ID] [--limit N]` and `state restore --to SEQ [--yes]`: the rows and the
  outputs record rebuilt at SEQ, shown, then written through the normal path under the lease, so the restore is
  logged and undone by restoring to the seq it prints. The keyring is never restored. Sealing and data-key
  rotation re-seal the log's `put` and `outputs` entries before dropping the old key. `MemoryStore` keeps a log;
  `LocalFileStore` refuses history (`NoHistory`).
- **Stack references.** A deploy whose every step succeeded writes the stage's **outputs record** (`.outputs`),
  sealed like a row; a destroy deletes it before its first step. `stack.reference(stack, stage).output::<T>(path)`
  is an `Input<T>` resolved at plan time, a secret output as an `Input<Secret>`. The plan prints
  `Reads bank/m9 (deployed …): access_key (secret), url`. A missing record, output or path, a secret read as plain
  (or the reverse), a record the run's keys cannot open, and a moved stage are plan errors, reported together.
- **Moving a stage.** `state migrate --to STORE` locks both stores, marks the target "moved to SOURCE", marks the
  source "moved to TARGET", copies what differs, logs `migrated` in the target, reads the bytes back, clears the
  target's marker and deletes the source's rows and outputs record. A run against the source is refused after it
  locks: `bank/m9 moved to cloudflare; set GESTA_STATE=cloudflare`. Migrating back clears the marker.
- **Choosing a store.** `--state`, then `GESTA_STATE` from the environment or any secret source, then
  `Runner::state`, then `local`. Values: `local`, `cloudflare`, `cloudflare:NAME` (1 to 48 of `[a-z0-9-]`), an
  `https://` URL, or `http://` to a loopback address. `cloudflare[:NAME]` is `gesta-state[-NAME]` on the
  account's workers.dev subdomain. Opening probes `/v1/version`: a missing Worker says to run `state init`. No
  message prints a store's URL. `dev`, `directory seed` and `backfill` read state through the chosen store too.
- **The state Worker's commands** (the Cloudflare `Runner`). `state init [--write FILE] [--history-days N]` builds
  the Worker and deploys it with gesta's `WorkerScript` provider against an empty `MemoryStore`, under its fixed
  name, so any machine can init or upgrade. `--write` makes a 32-byte token and saves it before the deploy.
  `state list` prints each stage's rows, holder and marker; `state destroy` is refused while a stage holds rows.
- **`bank-ops`**, a stack with one JavaScript Worker whose `BANK_URL` and `BANK_ACCESS_KEY` are references to the
  bank's outputs. `GET /check` answers `{"with_key": 200, "without_key": 401}` when the reference delivered the
  bank's own key. `bank-e2e --test ops` checks it.
- **Docs.** New pages: infrastructure/remote-state, infrastructure/stack-references, how-it-works/state-store and
  reference/state-store-api (generated from `front::route`'s docs and the header constants). Updated: state,
  deploying, stacks and resources, the IaC engine, limits (Remote state), the CLI reference (regenerated, with
  a state Worker region), the API page (ten crates), and AGENTS.md (terms, crates, commands, the HTTP rung).

Results:
- **Offline.** `cargo test --workspace` passes 516 tests (36 ignored). Clippy is clean native and wasm (with
  `gesta-state` and `gesta-state-worker`), and the site builds: 69 pages, every link and anchor valid.
  - The store suite runs on `MemoryStore`, `LocalFileStore` and the durable store in process: rows, paging, the
    keyring, the outputs record, the moved marker, a stale token, expiry and takeover, renewal after expiry,
    `unlock` on a live holder, an idempotent take, a repeated write applied and logged once.
  - The engine's crash suite on the durable store: 27 crash points (28 sealed). Its provider fault suite: 26 runs.
    The providers' crash suite grew to 57 points (58 sealed) with the outputs record's writes.
  - A transport fault suite fails each of a deploy's 47 store requests before and after it takes effect (94 runs,
    recovered by retry) and as a partition from that request on (94 runs, converged on the next run).
  - A blocked program keeps its lease: 9 renewals in 3 s while its runtime is blocked.
  - The log: 4 seeds × 1,500 random writes over simulated weeks with a one-day window; after every write the stage
    rebuilds at every restorable seq. Sealing 3 rows and rotating the data key are 13 crash points each, all
    converging, with every log entry opening without the old key.
  - Migrate: 13 crash points (7 + 2 per row) for each of memory→memory, memory→local, local→memory,
    local→durable, durable→local and durable→durable. After every crash the state is whole in one store and a run
    opens at most one store, a whole one; the rerun converges and v2 then deploys on the target.
  - Mutation checks, every file restored (checked with `cmp`):

    | Mutation | Caught by |
    |---|---|
    | a stale token accepted | 2 tests |
    | request-id dedupe dropped | `a_repeated_write_is_applied_once` |
    | a take ignoring a live lease | 2 tests |
    | request ids kept across leases | `request_ids_last_only_as_long_as_the_lease`, once extended: it first survived |
    | the heartbeat never renewing | `a_blocked_run_keeps_its_lease` |
    | no retries | 2 tests |
    | a dropped lock not released | 6 tests |
    | the baseline pruned | 2 tests |
    | `restorable_from` ignoring the window | the model check |
    | the keyring logged whole | 1 test |
    | a delete not logged | 3 tests |
    | rotation not re-sealing the log | 2 crash tests |
    | a rebuild ignoring deletes | 1 test |
    | the outputs record written after a failed step | `a_failed_deploy_keeps_the_previous_record` |
    | destroy deleting the record after its steps | `destroy_deletes_the_record_before_its_first_step` |
    | sealing or rotation skipping the outputs record | 2 crash tests |
    | a break's recorded id ignored | `a_lost_answer_to_an_unlock_still_names_the_holder` |
    | migrate writing no target marker | the migrate crash test (a partial target opens) |
    | migrate deleting the source before its marker | the migrate crash test (a partial source opens) |
    | the `migrated` floor ignored in `MemoryStore` | `a_migrate_moves_the_stage_and_the_source_refuses_runs` |
    | the protocol not setting the floor | `a_migrated_entry_is_the_floor_of_what_can_be_restored` |
    | `GESTA_STATE` read before `--state` | `the_store_is_the_flag_then_gesta_state_then_the_programs_then_local` |
    | `unlock` always reading the secret sources | `a_source_that_fails_to_load_stops_the_run_before_the_program` |
    | `state destroy`'s guard loosened | `list_reads_every_stage_and_destroy_is_refused_while_one_holds_rows` |
- **Under `wrangler dev`** (the state Worker on port 8797, 1 s leases):
  - The store suite, the broken and blocked leases, a silent lease lapsing so the next run takes over, a wrong
    token (`401`), the engine's crash suite (27, 28 sealed), restore, rotation re-sealing the log, and a log equal
    to the in-process store's: 4/4 in about 15 s. `state list`'s calls (probe, paged index, summaries, `401`):
    1/1.
  - With `GESTA_STATE_FAULT_ROLLBACK` and `_LOST` at 0.05 each: 3/3 runs pass, 1,660 injected `500`s in
    16,260 requests, about 77 s a run.
  - Rollback on Durable Object SQLite: a write forced to fail left no row and no log entry, and the lease
    survived. With the `transactionSync` shim never throwing, the same write persisted its row and its log entry.
  - Every route answers as documented to curl: `/v1/version` without a token, `426` without the protocol header
    or with protocol 2, `401` without a token, `404` for a bad stage name.
- **Real account: not run.** `state init --state cloudflare:m9 --write` built and deployed `gesta-state-m9` in
  6 s, and `/v1/version` answered. The first Durable Object call got `500` "Exceeded allowed rows written in
  Durable Objects free tier": the account's 100,000 rows for the day were spent. The script was deleted through
  the REST API; its two Durable Object namespaces went with it, and nothing with the `gesta-state-m9`,
  `bank-m9-` or `bank-ops-m9-` prefixes remains. Still to run on the real account, on a day with Durable Object
  quota to spare (about 1,500 rows): the bank with remote state and its e2e; a concurrent plan refused; `bank-ops`
  and its e2e (including `global_fetch_strictly_public` between two workers.dev Workers); history, a restore and
  its undo; migrate and back; destroy both; `state destroy`.

Decisions and deviations:
- **`DurableStateStore` has its own `StateTransport`**, not the Cloudflare API's `Transport`: the store sends raw
  bytes and its own headers to another host. Its fault suites inject at that seam instead.
- **Sessions refuse a moved stage after taking its lock**, not in `lock`: migrate must still lock it to finish or
  resume.
- **The log does not move with a stage.** The target's log starts at its `migrated` entry, a floor for restores;
  the source keeps its log for its window.
- **The source keeps its keyring after a migrate** (the trait has no keyring delete). It holds only wrapped keys.
- **A migrate between two URL stores is refused**: both describe as "a remote store", so one must be named
  `cloudflare:NAME`.
- **`unlock` reads the secret sources only to find the store**, so `unlock --state local` works while a source is
  broken. It does not ask before breaking a live lease, as the spec had it: it never asked for local state either.
- **`GET /v1/stages` lists names only**, in pages; `state list` asks each stage's `/summary`. The front fans out
  nowhere.
- **No `GESTA_STATE_PROTOCOL` var**: the protocol is compiled into the Worker and answered by `/v1/version`.
- **`unlock` carries a request id.** Designing the chaos run showed a lost answer to a break, retried, reported
  "not locked". The stage records the last break's id and holder.
- **The log's order of concurrent steps follows network timing**, so the HTTP comparison with the in-process log
  sorts entries between the points the engine sequences (the keyring and the outputs record).
- **`bank-ops` sets `global_fetch_strictly_public`.** Cloudflare's docs say a Worker's `fetch` to another Worker
  on the same zone fails with 1042 otherwise. Unverified until the real-account run.
- **The keygen dotenv writer** is shared with `state init --write` (`secrets::append_to_dotenv`).
- Deferred: a version log for `LocalFileStore`; finding the state Worker's crate when gesta is used from
  crates.io; the real-account run above.

**M10: Durable timers, sagas, causal parking, and the async `Domain` client** — ✅ done 2026-12-13.
Spec: `docs/superpowers/specs/2026-12-13-m10-timers-sagas-design.md` (approved 2026-12-13).

*Why.* A policy reacts to one event and never hears what became of the commands it sent, so a process of
several steps (pay, wait, retry, refund) had nowhere to live. Nothing could wake an object at a time. And each
(source, target) pair is its own lane, so a view fed by two aggregates could show an effect before its cause.

What shipped:
- **Lanes and local steps.** Schema v5 adds `gesta_outbox.lane`. A delivery's lane is its target. A timer's
  is `~timer:{key}`, one lane per timer, and a saga's outcome step's is `~local`. The drain never plans a local
  lane; the alarm runs them, one transaction each, after the drain and before background jobs, retried and
  dead-lettered like a delivery.
- **Timers.** `Steps::schedule(key, when)` and `Steps::cancel(key)` in sagas, `Effects::schedule::<A, C>(key,
  when, id, command)` and `Effects::cancel(key)` in policies, and `Cx::schedule_self(when, command)` in
  `decide` (`When::After(ms)` or `When::At(ms)`). A timer is a local row on
  the object that set it, so cancelling is exact; its id is derived, so a redelivery never schedules twice. A
  policy's timer moves its command into the target's lane when it fires. Settling never jumps to a timer:
  `Memory::advance`, `Story::wait` and `Then::wait` move the clock.
- **Sagas.** `{Model}.saga:{Name}/{key}`, declared with `#[saga(state = S)]` (`#[keys(A)]`, `#[start(A)]`,
  `#[on(A)]`, `#[reply(A)]`, `#[rejected(A)]`, `#[timeout]`) and registered with `.saga::<S>(S::wire)`.
  - Typed state in a `SagaRecord` envelope in `gesta_meta.state`, with checkpoints as a view keeps them.
  - The drain keeps each command's outcome (`Note::Accepted { receipt }`, `Note::Rejected`) and stages it as a
    `~local` row in the same transaction that deletes the delivered row, so each outcome is heard once.
  - Command ids are numbered from the saga's key, never from the clock.
  - `steps.finish()` cancels the timers and schedules `forget`, which drops every table after
    `Saga::retention` (7 days).
- **Marks and causal parking.** A `Mark { target, source, seq, hlc }` names a cause: view key `view:V/k` or
  projection `projection:P` must have applied `(source, seq)` first.
  - A commit's routes to ordered view keys and projections are marks. Deliveries to policies and sagas carry
    the command's inherited marks and the commit's routes; their commands carry them on. Deliveries to a view
    key or projection carry only the marks addressed to it. Deliveries to `unordered()` targets carry none.
  - A view key **parks** an event whose causes it has not applied (`gesta_parked`) and acks it, so the
    source's lane moves on. It releases parked events in `(hlc, source, seq)` order, `merge_rows` per
    transaction (the `release` job).
  - A projection's batch starts with two guards per mark (`gesta_guard`): an uncovered cause fails the batch
    with "waiting", retried every 1 s without counting an attempt.
  - Stuck causes: a dead-lettered delivery is replaced in its lane by `Skipped`. The key dead-letters what is
    parked on it; D1 records the skip in `gesta_skipped`, which fails the waiting guard for good. Skips are
    exact `(source, seq)`.
  - Client marks are untrusted: more than 512 is `TooManyMarks` (400), and an event parked past
    `Limits::park_timeout` (15 min) is applied and warned of (`ParkedTooLong`). A caller's marks that name a
    projection are dropped: a batch has no timeout.
  - Receipt tokens (`ct2.`) also list the projections a command reached (`p`), so a saga that hears the
    command was accepted passes them on. A read never waits for them.
- **`Domain`.** `gesta_host::{Domain, DomainExt}`: `command`, `read`, `read_after`, and the typed `send`
  (a builder: `.correlation()`, `.context()`, `.after(&token)`), `view`, `view_after`, `state` and `saga`.
  Implemented by `Memory`, the Worker's `Client` (its typed methods moved to the trait) and the new native crate
  `gesta-client` (`Http`, on reqwest, with the admin routes). `gesta-after` sets a command's stamp and
  causes.
- **Conformance.** `Driver` became `Harness: Domain`, which adds only test hooks. The fixture gains a `Causal`
  view, a `Move` saga and a poison command; 5 new scenarios, 20 in all. `GESTA_FAULT_TARGETS` (and
  `Memory::set_fault_targets`) aims the chaos faults at lanes whose target starts with a prefix.
- **The explorer** fires timers early (`Step::Fire`), runs local steps, and checks every schedule against a
  happens-before oracle (`Memory::causes`, `inbox_violations`): each ordered view key applies an event after its
  causes, and nothing is left parked.
- **The bank** gains payments: `Pay` (reply `Paying`), `Debit`, `Credit`, `Refund`; the `Payment` saga (retry
  every 6 s, deadline 20 s); and the `Payments` view, a payment's events from both accounts in causal order.
  Stories (7), explorer searches (4), and an e2e suite through `gesta-client` (5).
- **Docs.** New pages: concepts/sagas, concepts/timers, how-it-works/causal-parking, guides/clients,
  tutorial/sagas. Updated: policies, views, projections, ordering, consistency tokens (concept and how it
  works), causal stamps, outbox and delivery, crash safety, conformance, chaos runs, exploring schedules,
  testing with stories, limits, status codes, the API page (`gesta_client` joins the rustdoc build), and the
  generated configuration and HTTP references.

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for `gesta-cloudflare`, `bank-worker`, with and
  without `late-consumers`, and the conformance Worker) are clean. `cargo test --workspace`: 492 passed, 37 ignored (the HTTP suites), in 8 min 37 s. The site
  builds (70 pages, every link valid; rustdoc for 10 crates).
  New suites in `gesta-memory`: timers (14 tests), sagas (11), parking (18). The timer and saga suites crash
  around every background step, `Crash::Before` and `Crash::After`, and converge to the uncrashed result.
- **Explorer.** The bank's searches, in a debug build, five at a time (default bounds: one deviation, one
  delivery fault, no crash):

  | Search | Schedules | Pruned | Steps | Time |
  |---|---|---|---|---|
  | a transfer | 417 | 29 | 14 | 19.1 s |
  | a payment the payer cannot afford | 330 | 0 | 11 | 15.4 s |
  | a payment | 2,226 | 298 | 26 | 126.4 s |
  | a payee never opened | 2,825 | 358 | 39 | 133.2 s |
  | a payee opened late (alone) | 2,811 | 232 | 25 | 136.1 s |

  With `EXPLORE_CRASHES=1` (one crash per schedule), in release:

  | Search | Schedules | Pruned | Steps | Time |
  |---|---|---|---|---|
  | a payment the payer cannot afford (five at a time) | 3,937 | 0 | 12 | 80.7 s |
  | a payment (five at a time) | 55,170 | 5,924 | 27 | 1,466.6 s |
  | a payee opened late (two at a time) | 72,728 | 6,188 | 26 | 2,085.2 s |
  | a payee never opened (two at a time) | 114,491 | 11,690 | 40 | 2,562.3 s |
- **Mutations.** Each broken on purpose, a named test failing, then restored:

  | Mutation | Caught by |
  |---|---|
  | inherited marks dropped at a commit | `a_chain_through_a_policy_…` and `…_saga_…` ("applied Cell/c:1 before its cause Cell/b:1", 4 schedules) |
  | `Skipped` not sent for a dead-lettered delivery | `a_dead_lettered_cause_is_skipped_in_its_lane_and_its_effect_dead_lettered` |
  | an event not parked behind an earlier parked event of its source | `a_parked_event_holds_back_the_later_events_of_its_source` |
  | `cancel` not deleting the timer | `a_cancelled_timer_never_fires` |
  | a saga outcome tied to a fresh receipt | `every_outcome_is_heard_once_under_failed_deliveries_and_lost_acks` |
  | a local step not deleting its row | the saga suite never settles (a hang, not a clean failure) |
  | saga command ids from the clock | `commands_are_numbered_from_the_saga_key` |
  | the D1 guard removed | `a_chain_reaches_a_projection_…` (the database applied a, c, b) |
  | a merging key dropping buffered marks | `a_merging_key_keeps_the_marks_of_what_it_buffers` (the search racing a merge does not reach it) |
  | the park deadline never due | `a_cause_that_never_comes_is_given_up_after_the_park_timeout` |
  | an overdue event never released | the same test (`NotSettling`) |
  | no idempotency guard on a key's dead letters | `a_waiter_dead_lettered_at_the_key_is_dead_lettered_once_however_often_it_comes` (3 dead letters, not 1) |
  | skips as the highest seq per source | `a_skipped_cause_stays_dead_after_a_later_event_of_its_source_applies` |
  | a dead-lettered waiter not recorded as skipped | `what_waits_on_a_dead_lettered_waiter_is_dead_lettered_too` |
  | tokens without projections | `a_chain_through_a_saga_reaches_a_projection_in_causal_order_under_every_schedule` |
  | marks on deliveries to unordered targets | `unordered_targets_apply_as_deliveries_arrive_even_along_a_chain` |
  | a caller's projection marks kept | `a_caller_cannot_make_a_projection_wait` |
  | the alarm armed at the due time, not 1 ms ahead | `many_payments_to_payees_never_opened_are_all_refunded` under `wrangler dev` (a saga stuck at `Refunding`) |

- **Conformance** (20 scenarios), in memory in 9.2 s. Under `wrangler dev` with 4 HTTP tests: 22.0 s, and 35.0 s
  with 30% failed deliveries and 30% lost acks.
- **The bank under `wrangler dev`.**
  - Calm: base e2e 7/7 in 2.3 s; payments 6/6 in 22.0 s. 12 payments in a ring are paid and listed in causal
    order in 1.2 s; 40 payments to payees that never open are all refunded in 20.8 s.
  - Chaos (30% failed deliveries, 30% lost acks): base 7/7 in 2.4 s; payments 6/6 in 25.4 s.
  - Faults aimed at the timelines (`GESTA_FAULT_TARGETS=Bank.view:Payments/`, 50% and 50%): 40 payments
    paid and listed in causal order in 6.6 s; payments 6/6.
  - M8's backfill (210 accounts, archive_keep 4, segment_rows 5): complete at 6.5 s, and at 12.9 s under chaos;
    every late consumer equals a replay of the stored history.
- **Real account** (stage `m10`), stopped by the free plan's daily cap on Durable Object writes. The deploy
  created all five resources, and the Worker answered at once. But the account had spent the day's 100,000 rows
  before the run began: the first command was refused with `503` ("Exceeded allowed rows written in Durable
  Objects free tier"), passed on as retryable. The stage was destroyed, and nothing with the `bank-m10-` prefix
  remains in scripts, D1 databases, queues, R2 buckets or Durable Object namespaces. The payment e2e on the real
  account is still to run, on a day with quota to spare; M9 hit the same cap that day.

Decisions and deviations:
- **A `Payment` saga, not a `Transfer` saga** (chosen with the user). `Transfer` stays the policy example. A
  payment exercises what a policy cannot: hearing a rejection, retrying on a timer (6 s, not a divisor of the
  20 s deadline, so a retry never falls due at the deadline's instant), and refunding at a deadline.
- **Park at the key, not hold at the source** (chosen with the user). The plan's "holds" became parking: a view
  key stores and acks an early event, so the source's lane moves on.
- **The trait in `gesta-host`, the HTTP client in a new crate** (chosen with the user). `Driver` became
  `Harness: Domain`.
- **Timers and outcomes are local steps** (chosen with the user): lanes of the object's own outbox, not a new
  table or a second alarm.
- **Order along chains, not across separate commits.** A mark follows a message chain (command → commit →
  reaction → command). An aggregate keeps no marks between commits, so two commands sent separately to it carry
  no order between their effects. The oracle checks the same; the spec's wording was wider.
- **Tokens list projections** (`p` in `ct2.` tokens; older decoders ignore it). The spec left tokens unchanged.
  Without them, a saga that hears its command was accepted lost the projection marks, and a projection could
  apply an effect before its cause. A read never waits for a projection.
- **Unordered targets carry no marks.** `unordered()` views, projections and `keyed_by_source()` views apply as
  deliveries arrive; marks there would only park.
- **A caller's projection marks are dropped.** Client tokens are not authenticated. A view key gives up on a
  cause that never comes after `Limits::park_timeout` (15 min); a projection's batch has no timeout, so a forged
  mark could stall it forever. Signing tokens would let both trust them: a follow-up.
- **Skips are exact `(source, seq)`**, on both sides. The first version kept the highest skipped seq per source;
  a skipped cause then counted as covered once a later event of its source applied.
- **`SagaRecord` lives in `gesta_meta.state`**, and a merge buffer's marks in `gesta_merge_marks`: no new
  saga table, and no `ALTER` of `gesta_merge`.
- **Handlers name the aggregate** (`#[reply(Wallet)]`), and a command sent without its reply and rejection
  handlers does not compile. `schedule_self` of a command `decide` does not handle answers 500
  (`KitError::UnhandledSelfCommand`).
- **`Faults` stays `Copy`**: `Memory::set_fault_targets` aims faults. The conformance scale suite and the bank's
  existing e2e suites keep `ureq`, as they test the raw HTTP surface; the payment suite uses `gesta-client`.
- **No saga field in the IaC `Manifest`.** A saga is an object of the model's one Durable Object class, so
  nothing new is deployed, and the field would break M9's struct literal in `providers.rs`.
- **`schedule_self` is not a conformance scenario.** The memory suites cover it; on Cloudflare it runs the same
  host code as a policy's timer.
- **The bank's searches use one directory node.** `Payments` is keyed across accounts, so each schedule's first
  backfill run walked the 17-node `Account` directory. The transfer search fell from 36 s to 7.9 s (release).
- **No crashes in the bank's searches by default.** One crash multiplies a payment search's schedules 12 to 40
  times. `EXPLORE_CRASHES=1` adds it; the saga suite crashes around every step either way.
- **The opened-late search starts from a payment waiting to retry.** The default order runs the client first, so
  an `Open` sent with the `Pay` reached the payee before the credit in every schedule within one deviation, and
  no schedule ended refunded. The search's closing check on both outcomes caught it.
- **D1's statement limit per batch is not measured.** Each projection mark adds two guard statements; a token
  carries 512 marks at most.

Findings:
- **workerd drops an alarm that its handler re-arms for its own time.** When the handler runs within the
  millisecond it was scheduled for and sets the alarm to that same time, the object keeps the alarm, the
  scheduler marks it done, and it never fires. A saga's timer staging a command due at once does exactly that.
  200 payments to payees that never open, under chaos: 48 sagas (24%) stuck with an alarm the scheduler had
  dropped. The host now arms at `max(at, now + 1 ms)`: 0 of 760 objects stuck, all 200 refunded. A spike that
  re-armed with the clock already past never lost one.
- **Payment searches prune little.** Firing a timer early depends on every step, so sleep sets rarely apply.
- **SQLite's allocation statistics serialized parallel searches** on a global mutex: the transfer search took
  138.6 s beside four others, against 9.3 s after `gesta-memory` turned `SQLITE_CONFIG_MEMSTATUS` off.

**M11: Operations: drift, adoption, retain and nuke** — ✅ done 2026-12-13.
Design: `docs/superpowers/specs/2026-12-13-m11-operations-design.md` (approved 2026-12-13).

*Why.* The engine trusted state. A change made outside gesta stayed invisible until something failed. A
deploy uploaded a Worker over whatever held its name. A stage could not let go of a resource without deleting
it. And a stage whose program or state was gone could only be cleaned up by hand, in an account that holds
unrelated resources.

What shipped:
- **`Provider::read`.** It returns `Observed::Gone` or `Found { attrs, owner }`, with `Owner::{Ours, Unmarked,
  Other(who)}`. A read right after a deploy equals the stored attrs, for every provider. `UNOBSERVED` lists the
  paths a provider copies forward instead of reading. `reconcile` starts with `read` and passes the owner to
  `Cx::claim`, which refuses what is not the stage's unless the step adopts it (`ProviderError::not_ours`).
- **Attrs became a record of what the cloud reported.**
  - Worker: etag, compatibility date and flags, bindings (name, type, target), tags, observability, workers.dev.
  - D1: jurisdiction and applied migrations. Queue: settings. Consumer: settings and dead-letter queue.
  - R2: location, jurisdiction and storage class. Store secret: scopes.
  - New fields are `#[serde(default)]`, so rows written before them decode. Drift reports their paths as
    unchecked until a deploy writes the row again.
- **Markers.** Every Worker upload sends five tags: `gesta`, `gesta:stack:`, `gesta:stage:`,
  `gesta:fqn:` and `gesta:instance:`. Every store secret create and update sends the comment
  `gesta {stack}/{stage} {fqn}`. D1, queues, consumers and R2 are the stage's by recorded id or derived name.
- **`drift`.** Reads every settled row without the program and without the lock, `concurrency` (8) at a time.
  Verdicts: in sync, drifted (path, stored → observed), missing, not ours, unsettled and failed, with unchecked
  paths listed. Exit codes: 0 in sync, 1 a read failed, 2 drifted, missing or not ours, 3 unsettled.
- **`plan --refresh` and `deploy --refresh`.** Every declared, settled row is read before diffing. Missing plans
  `+ create (missing)` under the row's instance id. Drifted plans `~ update (drifted: path)`, even with unchanged
  props. Not ours is a plan error unless `--adopt`. The plan opens with `Refreshed N resources: …`.
- **Adoption.** A declared resource with no row, or with a row left `creating`, is probed at plan time. A name
  derived from a new instance id is answered without a request, so only fixed names cost one. `Ours` plans
  `~ adopt (it is this stage's)` without a flag. `Unmarked` and `Other` are plan errors, all reported together,
  unless `--adopt`. An adopt step writes its row first, then reconciles with no prior. A create that meets
  someone else's resource at apply fails: "it appeared after the plan".
- **Retain.** `Stack::retain`. Rows carry `removal: destroy | protect | retain` in row format 2, and format-1
  `protected` still reads. A retained row no longer declared, or destroyed, plans `- forget`: the row is removed
  and no provider is called. A create-first replace forgets the old copy; a delete-first replace is refused. A
  policy change alone shows as `retain` or `unretain`. `state forget ID [--yes]` forgets one row, and refuses a
  protected one.
- **Nuke.** `nuke [--yes] [--empty-buckets]`, a command of `gesta-iac`'s CLI.
  - Providers gain `NUKE_RANK` (`None` never deletes), `list` (nothing by default) and `nuking` (the props to
    delete with, a note, or a reason to keep).
  - Cloudflare's listings: Workers by their stack and stage tags (rank 1, with a note naming their Durable
    Object namespaces); store secrets by comment, in every store (2); D1, queues and R2 by the derived name's
    shape (3); consumers from the queue list, when their script is tagged or their queue derived (0). The
    Secrets Store is never deleted.
  - When the stage's state opens, nuke adds every copy it records and keeps what is protected, retained,
    someone else's or unmarked (found by name, not by a recorded id). R2 keeps a non-empty bucket unless `force_destroy` or `--empty-buckets`.
  - Deletes run one at a time, by rank, then by name. The outputs record goes first. Each row goes once every
    resource it records is deleted. A dry run exits 0; `--yes` exits 1 on any failed delete.
- **Docs.** New pages: infrastructure/drift, infrastructure/adopting and infrastructure/nuke. Updated: protecting
  resources (retain, `state forget`, row format 2), plan and apply, stacks and resources, state, the IaC engine,
  every provider page (attributes, read and ownership, nuke, API calls), the CLI reference (regenerated) and
  AGENTS.md (terms, the claim rule, nuke's dry run).

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates) are clean.
  `cargo test --workspace`: 659 passed, 44 ignored. The site builds: 77 pages, every internal link valid.
  - New suites in `gesta-iac`: adopt (8), drift (11), nuke (9) and retain (10); the CLI suite grew to 38.
    In `gesta-iac-cloudflare`: drift (8) and nuke (5).
  - Fault suites, each request failed before and after it takes effect, every run converging:

    | Suite | Requests | Runs |
    |---|---|---|
    | the providers' v1 → v2 → v3 → destroy script (13 runs recover within the run) | 71 | 142 |
    | a refreshed deploy repairing every out-of-band change | 29 | 58 |
    | `nuke --yes --empty-buckets` | 40 | 80 |
    | the engine's refreshed deploy (3 reads, 3 reconciles) | 6 | 12 |
    | the engine's adoption (a probe, 2 reconciles) | 3 | 6 |

  - Crash suites: the providers' 57 points (58 sealed); every state write of a nuke (4); every write while
    forgetting.
  - Mutation checks, every file restored (checked with `cmp`):

    | Mutation | Caught by |
    |---|---|
    | forgotten rows deleted | 3 retain tests |
    | a replaced retained copy not marked retained | `a_create_first_replace_of_a_retained_resource_forgets_its_old_copy` |
    | rows written in the format they were read in | 2 tests |
    | drift comparing props, not attrs | 3 drift tests |
    | `--refresh` minting a new instance id for a missing resource | `deploy_refresh_repairs_drift_and_recreates_what_is_missing_under_its_instance_id` |
    | unsettled rows read | `unsettled_rows_are_listed_and_not_read` |
    | `UNOBSERVED` paths compared | `unobserved_paths_are_unchecked_whatever_they_hold` |
    | a drifted `Noop` not forced to `Update` | 2 drift tests |
    | anything found adopted without `--adopt` | 2 adopt tests |
    | no probe | 5 adopt tests |
    | every apply step allowed to adopt | `something_that_appears_between_plan_and_apply_fails_its_step_until_adopted` |
    | a resumed create taking someone else's resource | the same test |
    | `Unmarked` always claimable | the claim's unit test |
    | the Worker's reconcile skipping its claim | `a_worker_that_appears_between_plan_and_apply_is_not_overwritten` |
    | the store secret's PATCH without the comment | `what_an_account_holds_under_fixed_names_is_refused_then_adopted_with_adopt` |
    | `ApiError.unanswered` ignored | `a_create_whose_answer_was_lost_and_retried_takes_what_it_made` |
    | a store secret's scopes taken from the record, not the cloud | `every_change_made_outside_gesta_is_found_and_repaired_by_a_refreshed_deploy` |
    | probes requiring resolved props | 3 drift tests; a first attempt mutated a shadowed binding and survived as a no-op |
    | a Worker without an fqn tag counted as someone else's | `init_takes_over_a_state_worker_deployed_before_fqn_tags…` |
    | a queue setting the props leave out not restored | the repair test |
    | the Worker's `UNOBSERVED` dropped | `a_read_after_each_deploy_equals_the_stored_attributes` |
    | Workers listed by the stack tag alone | 4 nuke tests |
    | D1 listed whatever its name's shape | 4 nuke tests |
    | consumers listed only through their queues | 2 nuke tests |
    | R2's listing cursor not followed | `a_stage_whose_names_extend_the_prefix…`, once it held two pages: it first survived |
    | the store secret's comment matched without its trailing space | 4 nuke tests |
    | R2's emptiness not checked | 5 nuke tests |
    | the Secrets Store given a rank | 3 nuke tests |
    | consumers ranked with Workers | 4 nuke tests (the fake refuses deleting a consumed script) |
    | nuke deleting a protected resource | `protected_and_retained_resources_are_kept_with_their_rows` |
- **Under `wrangler dev`.** M11 changes no runtime code. HTTP conformance passes 4/4 in 24.4 s. Under
  `bank-infra dev`, base e2e passes 7/7 in 2.8 s and payments 6/6 in 24.6 s.
- **Real account** (stage `m11`, sealed under a new state key; the bank generated its access key):
  1. `deploy`: 6 creates in 15.9 s, build included. `drift`: 6 in sync, the Worker's Durable Object classes
     unchecked.
  2. Through the REST API: the queue's `delivery_delay` set from 0 to 30, the Worker's workers.dev route turned
     off, and the ledger's D1 database deleted. `drift` exits 2: the queue drifted (`settings.delivery_delay:
     0 → 30`), the Worker drifted (`url` → null, `workers_dev: true → false`), and the ledger is missing.
  3. `deploy --refresh --yes`: "Refreshed 6 resources: 2 drifted, 1 missing." It planned a create of the
     ledger (missing), an update of the queue, and an update of the Worker, whose binding took the new
     database's id (known after apply). 3 done in 15.4 s, build included. The ledger came back under its name,
     with its instance id and 3 migrations. `drift`: 6 in sync.
  4. The providers' live tests, 3/3 in 49.7 s. In the new operations test, a bucket made outside gesta was
     refused and then adopted with `--adopt`. `destroy` forgot the retained queue and left it in the account.
     The program was deployed again, and with no state nuke listed exactly 6: the consumer and the Worker by
     tags; the database and three queues by name (`jobs`, the new `kept`, and the `kept` the destroy had
     forgotten). It deleted all 6.
  5. `unprotect archive`, then `destroy`: 6 deletes in 15.3 s. Nothing with the `bank-m11-` or `smoke-` prefix
     remains in scripts, D1 databases, queues or R2 buckets.

Decisions and deviations:
- **Chosen with the user:** Durable Object class lifecycle moved to M17; repair is `deploy --refresh`, with no
  `drift --repair` (state holds a Worker's module hashes, not its code); markers are a Worker's tags and a store
  secret's comment, and D1, queues and R2 are owned by recorded id or derived name; nuke uses state when it
  opens; `read` returns attrs, as Alchemy's does.
- **Probes cover rows left `creating`.** Without them, a resource that appeared between plan and apply could
  never be adopted: its row exists, so no probe ran. `Other` there is a plan error; `Ours` or `Unmarked` is
  taken by the resumed create.
- **Probes cover unresolved creates.** A fixed-name Worker binding a bucket made in the same run was never
  probed, and failed at apply with "appeared after the plan". A provider that needs an unresolved value to find
  the resource answers `Gone`.
- **Instance ids are minted at plan time** (`Plan.minted`), so a probe and its apply agree on the name.
- **`ApiError.unanswered`.** A retried create whose earlier attempt got no answer may have made the resource.
  A create that then finds its fixed name taken counts what it finds as the stage's own.
- **The plan error names the resource, not its physical name**: `Observed` carries no name.
- **Labels and types.** A retain-to-destroy change shows `unretain`, matching `unprotect`. `Generation.retained`
  fixes an old copy's fate when it is replaced. `Cleanup { delete, forget }` replaces `Cleanup { copies }`.
  Drift's change type is `Difference`: `history` already exports `Change`.
- **Provider attrs.**
  - A Worker's `durable_object_classes` is unobserved: Cloudflare does not report classes.
  - `StoreSecret` has no `status` (transient). A Worker's `secrets` come from its settings' `secret_text`
    bindings.
  - R2 reads the bucket after creating it, since the create's answer may lack the location.
  - D1's jurisdiction defaults to `default`; migrations are read from `d1_migrations` (no table, none applied).
  - A `StoreSecret` whose store is unresolved is looked for in the account's one store.
  - A queue setting the props leave out is restored to the recorded value on repair; otherwise drift in
    `delivery_delay` could never be repaired.
- **`state init` refuses a script it did not deploy** with its own advice (`--state cloudflare:NAME`), not
  `--adopt`, which `init` lacks.
- **`Provider::nuking`** was added. R2's emptiness check in `list` would miss fixed-name buckets known only to
  state, and state's props (`force_destroy` false) would override `--empty-buckets`. `Listed` carries no note.
- **R2 is listed in the default jurisdiction only.** `R2Bucket` has no jurisdiction prop, and a delete
  elsewhere needs the `cf-r2-jurisdiction` header gesta never sends.
- **Nuke deletes the outputs record first**, as destroy does (M9). **Rows of resources nuke never deletes**
  (the Secrets Store) are forgotten, so a nuked stage holds only the rows of what it keeps. **A state entry
  with no `name` attr** is shown by its row id, not its cloud id.
- **The real account's Worker drift turned workers.dev off**, not a var as the spec had it. Setting a var
  through the REST API sends every binding, the access key's included.

Findings:
- **Rows written before an attr existed failed to decode** ("missing field `region`"). Every new attr field is
  `#[serde(default)]`, documented on `Resource::Attrs`.
- **The refreshed deploy's fault suite first failed out of bounds**: it counted the reference's `drift` reads
  as the deploy's requests. Counted before the check, the deploy makes 29.
- **The real account showed a misleading reason.** The Secrets Store test planned `~ adopt store (its markers
  name this stage)`, and the store has no markers: it is the stage's because every stage shares it. `Ours` now
  reads "it is this stage's", which is true for markers, recorded ids, derived names and the shared store.
- **The commit's security review found nuke deleting an unmarked resource.** State recorded a bucket under a
  fixed name; once that bucket was deleted outside gesta and another took its name, the read found the
  new one by name, and nuke deleted it with `state` as its only evidence. Nuke now keeps an `Unmarked` copy
  as it keeps `Other`, since a claim would refuse it. `an_unmarked_resource_under_a_name_state_records_is_kept`
  fails without the fix.

Known limits:
- Without state, nuke finds D1, queues and R2 only under derived names. A stage whose name extends another's
  (`test-b` beside `test`) matches the shorter one's name shape; Workers and secrets do not, since their
  markers name the stage. The dry run shows what would go.
- A Worker's Durable Object classes and a store secret's value are unobserved, so drift cannot see them change.
- Cloudflare's Resource Tagging (beta) could mark D1, queues and R2; it is deferred.

**M12: Crypto-shredding** — ✅ done 2026-12-14.
Spec: `docs/superpowers/specs/2026-12-14-m12-crypto-shredding-design.md` (approved 2026-12-14).

*Why.* An event is stored forever and copied into inboxes, outboxes, archive segments, D1 rows and
queue bodies. Erasing a person's data meant finding and rewriting every copy. Sealed under a key of
its owner's, the data is erased by deleting one key.

What shipped:
- **`Sealed<T>`** (`gesta_core::sealed`). A client sends `Sealed::to(subject, value)` or
  `Sealed::own(value)`, on the wire a `$gesta:sealed` sentinel with `to` and `plain`. The
  aggregate's object seals it at ingress:
  1. Before the transaction, `ingress::plan` reads the payload's sentinels into a `SealPlan`. It
     refuses with 400 a malformed sentinel, a bad subject, a form only the object writes (`box`,
     `o:`, `forgotten`), more than `Limits::max_subjects` (16) named subjects, and any sealed value
     in a model without a vault.
  2. Each named subject's key is fetched, from the cache or its key object.
  3. Inside the transaction, each plain value becomes a box, once, before `decide`.

  `decide`, `evolve`, views, policies, sagas and projections see only boxes. `Debug` and decode
  errors never show a value.
- **The backstop.** `ingress::check_stored` refuses a plain value in anything a commit stores or
  sends, JSON inside strings included (projection parameters): `Unsealed`, 500, nothing written.
- **Crypto** (`gesta_host::vault`).
  - Boxes are `v1.{nonce}.{ciphertext}`, XChaCha20-Poly1305 under associated data
    `gesta-sealed-v1\0{model}\0{to}`.
  - A data key is 32 bytes. HMAC-SHA-256 derives its sealing and fingerprint subkeys.
  - A root is 32 bytes as base64url. Its id is 8 bytes of SHA-256. A wrap binds the model, the
    subject and the root's id, and older roots still unwrap.
  - Random bytes come from `Entropy::fill(label, out)`: `crypto.getRandomValues` in a Worker, and
    derived from the label in memory, so every explorer schedule seals the same bytes.
- **Keys.** Schema v6 adds `gesta_keys (subject, root, wrapped, forgotten_at)`.
  - A named subject's key lives in its key object, `{Model}.key:s/{subject}`, answering `/key` (the
    wrapped key, made on first use), `/forget` and `/reveal`.
  - An own subject's key lives in the aggregate's SQLite. It is made in the commit that first seals
    under it.
  - `KeyCache` keeps fetched keys for sealing only: `GESTA_KEY_CACHE_MS` (60 s), at most 1,000,
    dropping the key fetched longest ago.
- **Keyed fingerprints.** `ingress::fingerprint_view` replaces each plain value with an HMAC under
  its subject's fingerprint key before the command is hashed. A resend still finds its receipt, and
  a forgotten subject's receipts cannot confirm a guess.
- **Forget.** Each way leaves a tombstone, and sealing under the subject again is refused with
  `Forgotten`, 410:
  - `Domain::forget(subject)`;
  - `Effects::forget` in policies and `Steps::forget` in sagas, through the outbox, in the key
    object's lane;
  - `Cx::forget_self()` in `decide`, in the same commit.
- **Reveal.**
  - `Domain::reveal(&[Json])` answers, for each sealed value, `Revealed::{Value, Forgotten}` or
    `RevealError::{Tampered, UnknownRoot(id), Unavailable}`. `DomainExt::reveal_one` opens one typed
    value.
  - It works in memory, in the Worker's `Client`, and in `Http` (`POST /_gesta/reveal`,
    `POST /_gesta/forget`). It always asks the key's holder, never the cache.
  - `Router::reveal_views(hook)` serves `GET /view/V/k?reveal=1`: 400 with no hook, 403 when the
    hook refuses, 502 when a value fails to reveal. `Memory::read_revealed` and
    `Http::read_revealed` read it.
- **Stories.** An expected `Sealed::to` matches a stored box that opens to it.
  `Sealed::forgotten(s)` and `Sealed::forgotten_own()` match boxes that no longer open.
  `Story::forget` and `Then::then_forgotten`. Memory derives a root from each binding's name.
- **The Worker host** reads its roots once per isolate, before its first transaction (a Secrets
  Store read is async), and retries on the next request after a failure. Until then, sealing
  commands and reveals answer 503. Key fetches run before `transactionSync`. The alarm loads the
  vault too, because a scheduled command can call `forget_self`.
- **Infrastructure.**
  - `Vault::root(B).older([..])` declares the vault. The manifest lists its roots as `StoreSecret`
    bindings, and `DomainWorker` accepts a Worker secret or a store secret for each.
  - `WorkerScript.vault` records the names. `Provider::refuse` lets a plan refuse a new root value
    unless an older root holds the old one.
  - `dev` makes a local root at `.gesta/dev/{stage}/vault-root` (0600) when none is bound.
- **Conformance.** A `Profile` fixture: a name under the profile's own subject, notes under named
  subjects, `Erase` with `forget_self`, a `Shredder` policy, a `Profiles` view. It adds 6 scenarios,
  26 in all.
- **The bank.**
  - `Open.holder` is sealed under `owner:{owner}`. A holder sealed under any other subject is
    refused with `HolderNotTheOwners`.
  - `Pay.memo` is sealed under the payer, and the saga carries the box to the payee's `Credit`.
  - `Erase` records `Erased` and calls `forget_self`.
  - Ledger migration 0004 adds a `holder` column, which holds the box's JSON.
  - `GET /accounts/{id}/holder` reveals a holder, and `?reveal=1` is allowed on `Payments`.
  - `BANK_VAULT_ROOT` comes from the secret sources. A sealed stage without one generates it.
- **Docs.**
  - New pages: concepts/sealed-values, how-it-works/crypto-shredding,
    guides/erasing-personal-data and tutorial/personal-data.
  - Updated:
    - the model, sagas, projections, views and policies, run-locally and deploy tutorials;
    - the clients, conformance and deploying guides;
    - concepts for aggregates, sagas, views and projections;
    - commits and receipts;
    - local development;
    - the DomainWorker and WorkerScript providers;
    - limits and status codes;
    - the generated configuration and HTTP references;
    - AGENTS.md (terms, the crate map).

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates,
  bank-worker with and without `late-consumers`) are clean. `cargo test --workspace`: 732 passed,
  48 ignored, in 16 min 3 s. The site builds: 81 pages, every internal link valid.
  - New suites: `gesta-memory`'s sealing (25 tests) and shredding (11); the bank's sealing
    stories (5) and e2e suite (4, over HTTP); unit tests in `sealed`, `vault`, `ingress` and
    `reveal`; the vault's plan checks and `dev`'s local root in the IaC suites.
  - The plaintext scan: `Memory::find` searches every table of every object, the archive, D1 and
    every queue message. No sealed test value is found in any of them. A receipt's fingerprint is
    never the command's unkeyed hash.
  - The explorer:

    | Search | Schedules | Time |
    |---|---|---|
    | a command racing a policy's forget, the key fetch a step of its own | 683 (311 pruned), up to 11 steps | 21.6 s |
    | a client's forget between a command's fetch and its commit, inside the cache's window | 54, up to 10 steps | 0.9 s |

    After every step: once a subject is forgotten, nothing under it opens. The first search reaches
    both sides of the race (9 runs refused at the fetch, 985 sealing a value that never opens).
  - Crashing before and after each of the 21 steps of a key object's life (the fetch that makes the
    key, the forget, a refused fetch) converges: 42 runs.
  - Mutation checks, every file restored (checked with `cmp`):

    | Mutation | Caught by |
    |---|---|
    | the fingerprint over the payload, not the keyed view | `a_receipts_fingerprint_is_keyed_so_it_cannot_confirm_a_guessed_value` |
    | no backstop | `a_decide_that_builds_a_plain_value_is_refused_and_writes_nothing` |
    | sealing skipped, the backstop alone standing | 10 tests |
    | the key cache ignoring its window | 2 tests |
    | a tombstone keeping the wrapped key | `a_forgotten_subject_refuses_sealing_with_410_once_no_cache_holds_its_key` |
    | a forgotten key object handing out a fresh key | 2 sealing tests; again, 2 shredding tests (the crash test and the policy race) |
    | the host ignoring `forget_self` | 3 tests |
    | a rejected decision forgetting | 2 tests |
    | the tombstone written before a key made in the same commit | 2 tests |
    | a policy's forgets dropped | 2 tests |
    | a saga's forgets dropped | `a_saga_forgets_a_named_subject_and_finishes` |
    | a malformed subject not refused by `Effects::forget` | `a_policy_that_forgets_a_malformed_subject_dead_letters_its_delivery` |
    | no staging check for a forget without a vault | 2 tests |
    | no upgrade renaming the `forget` job to `retire` | `a_saga_finished_under_schema_5_is_still_pruned_after_the_upgrade` |
    | a cached reveal | `a_reveal_after_a_forget_answers_forgotten_at_once_while_the_key_is_still_cached` |
    | a reveal ignoring the tombstone | the same test |
    | the wrap's associated data without the subject | `a_data_key_is_wrapped_by_the_active_root_and_older_roots_still_unwrap` |
    | a box's associated data without the subject, when sealing | 5 tests |
    | the same, when sealing and opening | `a_box_moved_to_another_subject_or_model_or_changed_is_tampered` |
    | an unchecked root id | 2 tests |
    | a reveal creating storage at the holder | `a_box_that_was_altered_or_moved_to_another_subject_is_tampered` |
    | sealing at serialization instead of at ingress | `decide_sees_only_a_box_under_either_kind_of_subject` |
    | an own subject's tombstone ignored | `forget_self_tombstones_the_aggregates_own_key_in_the_commit_that_records_it` |
    | a forget that tombstones nothing | 5 shredding tests |
    | the Cloudflare host answering a forgotten key as unavailable | `worker_conforms`, under `wrangler dev` |
    | the Cloudflare host building objects without the vault | `worker_conforms`, under `wrangler dev` |
    | the bank's `Open` accepting a holder under any subject | `a_holder_sealed_under_anyone_but_the_owner_is_refused` |
    | the saga dropping the memo | the memo and erase stories |
    | `Erase` without `forget_self` | the erase story |
    | the ledger storing no holder | the holder story |
    | an erased account staying open | the erase story |
    | an older root holding the old value no longer allowing the change | `a_new_vault_root_is_refused_unless_the_old_one_stays_bound_as_an_older_root` |
    | the root change never asking `refuse` | the same test |
- **Under `wrangler dev`.**
  - Conformance (26 scenarios): 4 HTTP tests in 28.2 s, and 38.7 s with 30% failed deliveries and
    30% lost acks. In memory, calm and under faults, 6.3 s.
  - The bank under `bank-infra dev`. `dev` made the local root (43 characters, mode 0600) and bound
    it through `.dev.vars`.
    - The sealing e2e, run first against the Worker without its new routes, failed 4/4 for the
      expected reasons.
    - After the rebuild: sealing 4/4 in 1.5 s, base 7/7 in 2.4 s, payments 6/6 in 28.8 s. The root
      was kept across the restart: an account opened before it still revealed its holder.
    - With 30% failed deliveries and 30% lost acks: base 7/7, payments 6/6, sealing 4/4, no dead
      letters.
  - Plaintext scan of the stage's local state (224 MB in 1,626 files: every Durable Object's
    SQLite, D1, R2 and the queues): the marker is in 0 files and boxes in 56. The control, an
    account id, is in 13.
- **Real account** (stage `m12`, sealed under a new state key; the bank generated its access key
  and its vault root):
  1. `deploy`: 7 creates in 33.2 s, build included. The root is in sealed state only, and no output
     names it. A request without the key gets 401.
  2. The bank's e2e: sealing 4/4 in 15.0 s, base 7/7 in 83.7 s, and payments 6/6 in 37.2 s with 4
     payments in the ring and 5 stranded. This was the first real-account run of M10's payments.
  3. `?reveal=1` with the key: `AccountSummary` answers 403 (`cannot reveal AccountSummary/…`),
     `Payments` 200.
  4. An account was opened with a marked holder and paid 10 marked memos, past the archive
     threshold (`BANK_ARCHIVE_KEEP` 5, `BANK_SEGMENT_ROWS` 10). A scan through the REST API found:
     - in D1: 7 tables, 156 rows, 8 holder boxes and no marker. Its control, 20 account ids, was
       found;
     - in R2: 22 objects (57,355 bytes), 10 memo boxes and no marker. Its control, 30 command ids,
       was found.
  5. `unprotect archive`, then `destroy`: 7 deletes in 17.5 s. Nothing with the `bank-m12-` prefix
     remains in scripts, D1 databases, queues, R2 buckets or Durable Object namespaces.


Decisions and deviations:
- **Chosen with the user:**
  - both kinds of subject;
  - rewriting history split out as M18;
  - forget available to clients and to domain code;
  - reveal in view reads behind a hook;
  - root ids now, rotation later;
  - sealing in the object, at ingress.
- **Clients may not send boxes.** The spec let a box pass ingress untouched. The commit's security
  review found that a member could copy another member's box from a view, under its own subject,
  into their own aggregate, where the reveal hook would then show it to them. `plan` now refuses the
  `box` form, as it refuses `forgotten` and `o:`, and `a_client_cannot_send_a_box` checks it in
  memory and over HTTP. `Memory::record` (stories' `given`) still accepts boxes: it is history,
  not a client.
- **Entropy takes a label** (`Entropy::fill(label, out)`, not `fill(out)`). Memory derives the bytes
  from it, so every schedule of an exploration seals byte for byte the same, and the explorer can
  compare outcomes. A Worker ignores the label.
- **The holder opens the boxes.** The spec had a reveal `peek` the key and open the boxes itself.
  Instead, a reveal sends each subject's boxes to its holder (its key object, or the aggregate, on
  a `/reveal` route), which opens them and answers what each holds. No key leaves its holder, and
  a reveal never creates storage.
- **A policy's forget travels in the key object's lane** (`Bank.key:s/{subject}`), not
  `key:{subject}`: lanes are named by their target.
- **`SealPlan`**, not `Plan`, for what `ingress::plan` returns: `Plan` is the IaC engine's.
- **The key cache is 60 s and 1,000 keys** (`KEY_CACHE_CAPACITY`), dropping the key fetched longest
  ago. Window 0 turns it off.
- **Key calls are crash steps.** The fetch and the forget are memory steps the explorer can reorder
  and `crash_at` can crash. A crashed fetch answers 503 (`VaultUnavailable`), and the client sends
  again.
- **Stories.** `then_forgotten`, not `then_forgets`: it states what is true afterwards.
  `Sealed::forgotten_own()` matches an own subject's forgotten box, and an `o:` subject reads as
  `own`, so stories need not spell object names.
- **`forget_self` needs no crash test of its own.** It runs inside the command's transaction, so
  a crash there is a rollback. The crash test covers the key object's calls: creation, the forget
  and the refused fetch.
- **The bank's root is a Worker secret.** The spec allowed Secrets Store as well, and `DomainWorker`
  accepts either; the bank binds the root as a Worker secret, as it does its access key by default.
- **`holder` and `memo` are `Option`s** (the spec had `holder: Sealed<String>`), so accounts opened
  and payments asked for before M12 still decode.
- **`Sealed<T>` implements `Eq`** when `T` does, for the bank's state.
- **`gesta-cloudflare` re-exports `Revealed` and `RevealError`**, so a Worker can match a reveal
  without depending on `gesta-host`.
- **A root change is refused at plan time** by a new `Provider::refuse`, which sees the stored row
  and the new props. Under `dev`, an older root left unbound stays a plan error: `dev` makes up
  only the active root.
- **A Secrets Store root's value change is invisible.** `StoreSecret` attrs record no value, so
  `DomainWorker` compares a store root by its store and secret ids. Changing a root kept there
  means binding a new store secret and keeping the old one as an older root.
- **The 403 of `?reveal=1` on another view was checked on the real account only.** The bank's
  hook allows `Payments` only.

Findings:
- **The mutation runner restored files with their old modification time** (`shutil.copy2`), so
  cargo kept the mutated build of a crate the next mutation did not touch. Step 4's seventh
  mutation ran against a stale core. The runner now sets a fresh time after restoring; the
  mutation was rerun and caught.
- **A faithful mutation is caught by fewer tests than a one-sided one.** Dropping the subject from
  a box's associated data when sealing only made sealing and opening disagree, and 5 tests caught
  it. Dropping it on both sides keeps every round trip working, and only
  `a_box_moved_to_another_subject_or_model_or_changed_is_tampered` catches it.

- **This machine's IPv6 path to workers.dev was slow during the run**: 1.0 to 4.4 s a request,
  against 0.1 to 0.3 s over IPv4, with TLS handshakes of up to 1.9 s for a 401 that does no work.
  The e2e clients connect over IPv6 first, and one base e2e read passed the client's 30 s timeout.
  The rerun passed. The edge also answers Python's default user agent with 403, before the Worker.

Known limits:
- Ids, keys and subjects are plain text. Nothing can route on a sealed value.
- A box can move between fields of one subject, or between objects through domain code that copies
  it (the bank's saga copies a memo on purpose).
- Durable Object point-in-time recovery can restore a deleted key for 30 days. Root rotation, which
  would retire the root that wrapped it, is deferred.
- History stored before a field was sealed stays plain until M18 rewrites it.

**M13: Multi-aggregate decisions (2PC) with atomic visibility** — ✅ done 2026-12-15.
Spec: `docs/superpowers/specs/2026-12-14-m13-decisions-design.md` (approved 2026-12-14).

*Why.* A rule over several instances' state ("both accounts are open, and the payer can pay") had
nowhere to live. An aggregate decides alone, and a policy or a saga commits each step on its own, so
a view fed by both sides showed the money in flight between them.

What shipped:
- **`Decision`** (`gesta_core::decision`): `NAME`, `type Command`, `involves(&command, &mut
  Involves)`, `decide(&Reads, &command, &DecisionCx) -> Result<Records, Rejection>` and
  `reply(&Reads, &command)`.
  - `involves` names instances of any hosted aggregate type; naming one twice names it once.
  - `Reads::state::<A>(id)` is `None` only for an instance not involved. One never written reads
    as `initial()` at version 0, so a decision can create it.
  - Registered with `.decision::<D>(|d| d.reads::<A>())`. The builder refuses a decision that
    reads nothing, one that reads a type the model does not host, and two decisions with one name.
  - A decision records events and nothing else: no state, timers or forgets.
- **The protocol** (`gesta_host::decision`), primary-driven. Schema v7 adds
  `gesta_decisions` (the primary's attempts), `gesta_intents` (a participant's prepared
  part) and `gesta_grouped`, plus an attempt counter, a receipt's `parts` and each event's
  `decision`.
  - The primary is the involved instance whose name sorts first. An attempt `tx` is its name and
    a counter, never reused.
  - Steps: read each participant, decide, hold (one transaction at the primary), prepare each
    participant (its version unchanged, under its storage budget), commit at the primary (the
    commit point), deliver each outcome in lane `decide:{participant}`, forget once all are
    acknowledged.
  - A held instance refuses commands and other attempts at once: `Held`, 503, `Retry-After: 1`.
    An attempt that meets one lets go of everything, pauses (10 ms doubling to 250 ms) and tries
    again, up to `decide_attempts` (8), then answers `Contended`. A request that ends after the
    hold answers `Pending`.
  - No clock decides. The primary's `decide` job finishes an attempt `finish_after` (1 s) after
    its hold. A participant whose intent is older than `hold_timeout` (10 s,
    `GESTA_HOLD_TIMEOUT_MS`) asks the primary from its `ask` job. Outcome lanes are never
    dead-lettered.
  - Every event is stamped at the hold, after every clock the reads returned, and carries the
    hold's `at`. `EventMeta::stamp` gives each event of a decision the decision's last stamp, so
    policies, timers, parking and the merge place the decision at one point.
- **Groups.** At the hold, the primary routes every part as each participant will. Each ordered
  view key that two or more of the decision's events reach gets a group, carried beside the
  marks. The key parks the members until all are there and their causes applied, then applies
  them in one transaction, in `(stamp, stream, seq)` order. Groups have no park timeout. A member
  dead-lettered on its way dead-letters the rest at the key. The receipt's token marks every
  member at every key.
- **The merge.** A decision's events at a merging key count as one entry at its last stamp,
  applied once every part's feed has its member buffered or is past it.
- **Senders.**
  - Clients: `Domain::decision(&DecideRequest)` and the typed `DomainExt::decide::<D>(&command,
    command_id)`, a builder (`SendDecision`) awaited for `Sent<C>`.
  - Policies: `Effects::decide::<D>`, declared with `.decides::<D>()`.
  - Sagas: `Steps::decide::<D>`, heard by `#[reply(decision = D)]` and `#[rejected(decision = D)]`.
  - The model's own decisions carry reserved ids and skip client ingress. One waiting on `Held`
    or `Pending` is deferred in its lane without counting an attempt.
- **Platforms.**
  - Memory: `Memory::decide`; `World::decide` and `World::decide_once` in the explorer, whose
    `decide` and `ask` job calls are background steps; `Story::decide` and `Story::decide_as`,
    which journal every part (`Origin::Decision`).
  - Cloudflare: the object routes `/decide`, `/decision/read`, `/prepare` and `/outcome`; the
    alarm runs the `decide` and `ask` jobs; the router serves `POST /decide/{decision}`.
    `gesta-client`'s `Http` and the Worker's `Client` send decisions.
- **Conformance.** `fixture::settle`: a `Settle` decision, a `Settler` policy and an `Escrow` saga.
  4 new scenarios, 30 in all.
- **The bank.** `MoveMoney`, decided by `Move` (reply `Moved`, rejection `SameAccount`), beside
  M8's `Transfers` policy and M10's `Payment` saga. `TransferredOut.moved` marks a move's half, and
  `Transfers` skips it. `OwnerBalance` sums an owner's accounts. Stories (8), a search, and an e2e
  suite through `gesta-client` (4).
- **Docs.** New pages: concepts/decisions, how-it-works/two-phase-commit,
  guides/choosing-a-process and tutorial/decisions. Updated: views, policies, sagas and ordering;
  causal parking, crash safety, consistency tokens and the object protocol (now schema v7); the
  clients, conformance, stories and exploring guides; limits and status codes; the generated
  configuration and HTTP references; the model and personal-data tutorials; AGENTS.md (Decision,
  primary, participant, intent, group).

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates,
  bank-worker with and without `late-consumers`) are clean. `cargo test --workspace`: 796 passed,
  53 ignored, in 25 min 29 s. The site builds: 85 pages, every internal link valid, rustdoc for 11
  crates.
  - New suites: `gesta-memory`'s decisions (24 tests), groups (10) and senders (5); the bank's
    move stories (8); 14 unit tests in `gesta_core::decision`.
  - Crashing before and after every step of a decision over two instances, and over three,
    converges to the uncrashed result.
  - The explorer (debug):

    | Search | Schedules | Time |
    |---|---|---|
    | two decisions sharing an instance, one fault and one crash | 2,439 (49 pruned), up to 29 steps | 44.8 s |
    | three instances racing a command, one fault and one crash | 7,465 (301 pruned), up to 36 steps | 133.4 s |
    | a backfill over decisions | 148 (363 pruned, 30 walks), up to 179 steps | 33.5 s |
    | groups read after every step, one fault | 2,491 (231 pruned), up to 39 steps | 139.5 s |
    | a policy's decision racing a client's | 55 (3 pruned), up to 37 steps | 2.6 s |
    | the bank: two moves among Ann's three accounts | 128 (47 pruned), up to 37 steps | 11.6 s |
    | the same, with one fault (`EXPLORE_FAULTS=1`) | 4,730 (240 pruned), up to 44 steps | 337.3 s |

    Invariants after every step: each intent names an attempt that is held or whose outcome is on
    its way; no read of a key shows part of a decision; Ann's balance equals what she holds.
  - Mutation checks, every file restored with a fresh modification time:

    | Mutation | Caught by |
    |---|---|
    | a prepare not checking the version | `a_participant_whose_version_moved_since_the_read_aborts_the_attempt_and_a_resend_retries` |
    | an outcome lane that dead-letters | `an_outcome_lane_is_retried_for_as_long_as_it_takes_and_never_dead_lettered` |
    | a held instance accepting a command | `a_held_instance_refuses_commands_reads_and_prepares_with_a_retryable_503` |
    | a participant applying its intent without the primary's commit (on an abort) | `crashes_before_and_after_every_step_converge_to_the_uncrashed_result` |
    | a view key applying a member as it arrives | 2 group stories; in the bank, `an_owners_balance_never_shows_part_of_a_move`, and the bank's search in its first schedule (0.09 s) |
    | the merge treating a decision's events as ordinary rows | `a_view_backfilled_over_decisions_applies_each_as_one_entry_under_every_schedule` (its default schedule) |
    | the merge taking an entry before every part's feed is past it | the same search, once the source's part held two events: it first survived, since one event per part never splits a page |
    | an abort after the commit point telling participants "aborted" | `an_abort_after_the_commit_point_changes_nothing` |
    | `/outcome` answering a forgotten attempt as committed | `an_intent_whose_primary_does_not_keep_its_attempt_is_let_go_when_it_asks` |
    | the attempt forgotten at the commit, before every acknowledgement | 6 tests, both decision searches among them |
    | a pending decision's delivery not deferred | the senders search's invariant, once it checked the policy's and the saga's own dead letters: it first survived, checking only the pots |
    | the model's decisions admitted as a client's (`~` ids refused) | all 5 senders tests |
    | a decision's outcome staged under the decision's name, not its command's | both saga outcome tests |
    | a policy's decision id without the event's seq | `a_policys_decision_is_sent_to_the_instance_whose_name_sorts_first` |
    | a token without the participants' marks | `a_read_after_a_decisions_token_waits_at_a_key_only_a_participants_part_reaches`, added after it first survived: the older test read the group's key first, and memory's read settles while it waits |
    | a participant refusing its decided part past `max_commit_bytes` | `a_participants_part_is_recorded_past_the_commit_cap_with_a_warning` |
    | the bank's `Transfers` answering a move's `TransferredOut` | 5 move stories (a second `TransferredIn`) |
    | a story not journaling a decision's parts | all 3 story tests in `decisions.rs` |
- **Under `wrangler dev`.**
  - Conformance (30 scenarios), 4 HTTP tests: 31.9 s at step 6 and 32.4 s after step 7's host
    changes. With 30% failed deliveries and 30% lost acks, 3/3 runs at each (33 to 39 s). The only
    dead letters were the fixture's deliberate stuck causes, one per run.
  - The bank under `bank-infra dev`, calm: base 7/7 in 2.9 s, payments 6/6 in 24.0 s, sealing 4/4 in
    7.2 s and moves 4/4 in 9.2 s. 24 moves among one owner's 4 accounts ran in 295 ms, while 51
    reads of the owner's balance each read the whole sum.
  - Under chaos, three runs of the four suites at the default 20 s patience: two passed whole, the
    third failed twice. A sealing timeline wait took 21.3 s; that test passed 4/4 alone. The move
    test summed the accounts' own states right after the receipts, which a participant that has not
    yet heard its outcome reads short. The test now waits for each account's final balance, and
    concepts/decisions says why.
  - Under chaos with `BANK_PATIENCE_SECS=60` after the fix: 3/3 runs of all four suites. Moves alone,
    3/3: 186 to 947 reads while 24 moves ran (0.4 to 1.7 s), each whole. The Worker's log showed no
    dead letters, panics, overdue parks or oversized parts.
- **Real account** (stage `m13`, sealed under a new state key; the bank generated its access key and
  its vault root):
  1. `deploy`: 7 creates in 24 s, build included. A request without the key gets 401.
  2. The bank's e2e: base 7/7 in 7.1 s, sealing 4/4 in 3.2 s, payments 6/6 in 22.3 s (4 payments in
     the ring, 5 stranded) and moves 4/4 in 7.8 s.
  3. Moves twice more, 3 runs in all: 116, 122 and 91 reads of the owner's balance while 24 moves
     ran (3.0 to 4.6 s), each whole.
  4. `unprotect archive`, then `destroy`: 7 deletes in 24 s. Nothing with the `bank-m13-` prefix
     remains in scripts, D1 databases, queues, R2 buckets or Durable Object namespaces.

Decisions and deviations:
- **Chosen with the user:** a third way to move money beside the transfer and the payment; clients,
  policies and sagas all send decisions; a held instance refuses at once, retryably; a
  primary-driven protocol; a view key waits for the group.
- **The outcome is `Message::Decided { tx, committed }`** in lane `decide:{participant}`, not
  `~decide:`: `~` lanes are local, and the drain never plans them.
- **`gesta_decisions.waiting` counts** the unacknowledged outcomes, instead of listing them:
  outcomes are never dead-lettered, so each is delivered once.
- **Groups live in `gesta_grouped`**, not in a column of `gesta_parked`: the v4 upgrade
  creates `gesta_parked`, so an `ALTER` of it at v7 would fail on objects older than v4.
- **`Group` carries no stamp.** `EventMeta::stamp` gives every event of a decision its last stamp.
  Without it, a policy reacting to a member was stamped before the decision's last part, and a
  participant's next event could sort before its own member in a merge.
- **The hold takes the reads as optional.** A participant held by this very decision, awaiting its
  outcome, no longer hides a stored receipt from a resend; the resend spun to `Contended` before.
- **A participant keeps a receipt only if its command id is free there**, and records a decided
  part past `max_commit_bytes`: it must not refuse what was decided. The Worker logs a warning, and
  memory journals `OversizedParts`.
- **Saga handlers name a decision with `decision = D`**: the macro cannot tell an aggregate's path
  from a decision's. A decision's outcome is keyed by its command's name.
- **`Pending` defers** (`HELD_RETRY`), for clients too.
- **`Domain::decision` is the untyped call** and `DomainExt::decide` the typed one: `decide` in both
  traits was ambiguous, and `Memory` has an inherent `decide`.
- **`HostError::Answered`** passes a participant's own error on with its status (a refold's 503, a
  full object's 507).
- **The reply is `Moved { from: u64, to: u64 }`**: balances are `u64`. The spec had `i64`.
- **`TransferredOut.moved`.** A move records a transfer's events, so the `Transfers` policy would
  credit the payee twice. The flag is left out when `false`, so stored transfers read the same.
- **Searches stay small by default.** The bank's search runs without a fault (11.6 s);
  `EXPLORE_FAULTS=1` adds one (337.3 s). The decision searches in `gesta-memory` fault the same
  steps. The live-groups and senders searches use a one-node directory and no crash.

Findings:
- **Two bugs in `release_parked`** (`gesta-host/src/object/park.rs`), found by the racing
  conformance scenario in memory:
  1. A pass read the parked heads once. Releasing a group unparked its other members, which stayed
     in the pass's list, and one reached later was applied again. The inbox's `UNIQUE(source, seq)`
     rolled the delivery back until it was dead-lettered, and the key waited on its group forever.
     A head no longer parked is now skipped.
     `a_group_completed_out_of_order_behind_another_is_applied_once` applied 7, not 3, before.
  2. The release job's deadline counted rows parked behind a group member, which time never
     releases. Past the park timeout it re-armed in the past and spun: `NotSettling` in memory, an
     alarm loop in a Worker. Only heads that are not members set the deadline now.
     `an_event_parked_behind_a_waiting_group_waits_with_it_past_the_park_timeout` covers it.
- **A member applied by a merge** counts as present at release. Otherwise a live member arriving
  after the merge applied its siblings parked forever.
- **Segment rows leave out a trailing NULL `decision`**, so a pending segment planned before the
  upgrade rebuilds to the same bytes.
- **The oversized-part warning was counted and then dropped**, on both platforms. Checking how the
  Worker logs dead letters, before the chaos run, showed the count taken and never reported. A
  test now records a part past the cap, and the Worker logs it.
- **A participant's own state lags its receipt.** The receipt answers at the primary's commit, and
  a participant records its part when the outcome reaches it, usually one delivery later. The
  bank's e2e read the accounts right after the receipts and, under chaos, once found a sum short.
  An ordered view key never shows part of a decision, and a read after the token waits for every
  part.

Known limits:
- Policies, sagas, `unordered()` views, D1 projections and queues see each part on its own.
- A decision committed while discovery passes its instances, one part found in history and another
  delivered live, can show in parts at a merging key.
- Two keys can be at different points between reads: a view shows a decision whole at each key,
  not across keys.
- A busy instance makes decisions contend: each attempt holds every instance it involves.
- A participant's own state, read right after the receipt, can show it before the decision.

**M14: Live views over hibernatable WebSockets** — ✅ done 2026-12-15.
Spec: `docs/superpowers/specs/2026-12-15-m14-live-views-design.md` (approved 2026-12-15).

*Why.* A client learned of a change only by reading again. A screen that shows a balance polled,
and between polls it was stale.

What shipped:
- **Routes.** `GET /watch/view/{view}/{key}` and `GET /watch/aggregate/{aggregate}/{id}`, each with
  `mode=state|events` (state by default), `cursor=` and, for a view's state watch, `after=TOKEN`.
  Both need `Upgrade: websocket` (426 without). Aggregate watches are off until the Router sets
  `watch_aggregates(hook)`, and events watches of view keys until it sets
  `watch_view_events(hook)`: 404 without the hook, 403 when it refuses. A view key's state watch
  needs none. The Worker front checks the request and its hook, then passes the upgrade to the
  object with the mode, cursor and token it parsed.
- **Frames**, JSON text tagged by `type`: `state {rev, version, state, merging, caught_up?}`, `events
  {entries}` (at most 100 entries or 1 MiB past the first) and `live {position}`.
- **Cursors.** `{rev}.{version}` in state mode, a position in events mode. A watch opened from a
  cursor sends only what came after it. Frames are at least once; `gesta_host::watch::Reader` drops
  what a watcher's cursor covers, for every client.
- **The push pass** (`gesta_host::watch`, shared by both platforms). After every committed
  transaction that wrote, the platform reads the object's point and each socket's attachment, plans
  at most one push per socket, sends it, then writes the attachment. It never runs inside the
  transaction. It also wakes read waiters, which only `/deliver` woke before, so a read after a token
  now returns when a release from parking or a merge step applies the event it waits for.
- **Events watches** replay an aggregate's events or a view key's inbox, archived segments included
  (fetched between transactions), then send `live`, then follow.
- **Hibernation.** A socket's cursor, mode, deadline and `caught_up` live in its attachment, so a watch
  writes no rows. The object answers `ping` with `pong` through the runtime's auto-response, without
  waking. `export_model!` implements all three socket handlers; anything but `ping` closes with 1003.
  Every socket call goes through bindings that return `Result`.
- **The alarm** re-arms at the earliest of the object's due work, now (a socket behind) and the
  earliest socket deadline, and calls `setAlarm` only when that time changes. At a deadline it closes
  with 4001 every socket due within a tenth of the maximum age. `DoSql` counts `rowsWritten`, and
  `Host::tx` runs the pass only after a transaction that wrote.
- **Limits.** `GESTA_WATCH_MAX_SOCKETS` (1,000 per object; past it 503 `TooManyWatchers`,
  `Retry-After: 1`) and `GESTA_WATCH_MAX_AGE_MS` (1 h, 1,000 to 86,400,000). Refusals: 400
  `BadWatch`, 404 `NotWatchable`, 503 `Refolding`.
- **Clients.** `Watch`, `Watcher`, `WatchExt` and `WatcherExt` in `gesta_host::watch`, beside `Domain`.
  `Memory` implements them, and so does `gesta-client`'s `Http` with `HttpWatcher` on
  tokio-tungstenite: it pings every 30 s, resumes from its cursor on 4001, 1001, 1006 and 1011 (100 ms
  doubling to 5 s, a 503's `Retry-After` honoured), and ends on any other close or refusal. The
  Worker's `Client::watch` forwards an upgrade to the object.
- **Stories and the explorer.** `Story::watch_view::<V>(key)` and `Then::then_watched::<V>(key,
  states)`. The explorer's `World::watch`, `disconnect` and `reconnect` actions, with checks after
  every step: frames in cursor order, each state equal to the key's at its point, never part of a
  decision, and no gap.
- **Conformance.** 5 scenarios, 35 in all, and an HTTP test of the router's refusals.
  `Harness: Domain + Watch` adds `send_on_watch`.
- **The bank** allows `Account` watches and passes `BANK_WATCH_MAX_AGE_MS` and
  `BANK_WATCH_MAX_SOCKETS` on. A story and an e2e suite (6 tests).
- **Docs.** New pages: concepts/live-views, how-it-works/watching, guides/watching and
  tutorial/watching. Updated: views, aggregates and consistency tokens; the clients and stories
  guides; local development; limits and status codes (with close codes); the generated configuration
  and HTTP references; AGENTS.md (watch, frame, cursor, push pass, point).

Results:
- **The spike** (`spikes/ws-hibernate`, under `wrangler dev`): a socket outlived its object's eviction
  (twice in 75 s), and the next instance found it with its attachment and pushed to it; the
  auto-response answered pings without building the object; an alarm 75 s out pushed; 20 MB frames
  arrived whole; every raw socket call returned `Ok`. See `spikes/FINDINGS.md`.
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates,
  bank-worker with and without `late-consumers`) are clean. `cargo test --workspace`: 832 passed,
  60 ignored, in 28 min 23 s, beside another session's build. The site builds: 89 pages, every
  internal link valid, rustdoc for 11 crates.
  - New suites: `gesta-memory`'s watch suite (20 tests), `gesta-client`'s (5, against a scripted
    WebSocket server), 5 unit tests of the `Reader`, 2 of the config, the bank's watch story, and 4
    snippet tests behind concepts/live-views.
  - Crashing before and after every watch step (sends and attachment writes, segment fetches)
    converges: no entry lost, none repeated.
  - The explorer (debug):

    | Search | Schedules | Time |
    |---|---|---|
    | watchers of a decision's keys disconnecting and reconnecting | 677 (46 pruned), up to 30 steps | 27.9 s |
    | events watches replaying archived history while commands race them | 510 (193 pruned), up to 23 steps | 26.0 s |

  - Mutation checks, every file restored with a fresh modification time:

    | Mutation | Caught by |
    |---|---|
    | the alarm closing only the earliest deadline, not its batch | `sockets_close_at_their_maximum_age_in_batches_and_a_watcher_resumes_from_its_cursor` |
    | no socket cap | `an_object_refuses_a_watcher_past_its_most_with_503` |
    | a watcher keeping repeated entries | `crashes_around_every_watch_step_lose_no_entry_and_repeat_none`, once memory sent and attached in separate steps: it first survived, since memory did both in one |
    | sockets never closed at their deadline | `sockets_close_at_their_maximum_age_in_batches_…` |
    | a cursor covering a frame of another revision | `a_deploy_drops_sockets_and_a_watcher_back_on_a_new_revision_hears_it_whatever_its_version` |
    | a group's members applied as they arrive | `watchers_see_whole_decisions_and_resume_without_a_gap_under_every_schedule` |
    | a page losing its first entry | the same search |
    | a state socket sent one frame and no more | the same search |
    | `then_watched` accepting anything | `a_story_fails_when_a_watch_showed_other_states` |
    | `HttpWatcher` reconnecting without its cursor | `a_watch_resumes_from_its_cursor_after_4001_and_a_dropped_socket_and_drops_repeats` |
    | 4001 ending the watch | the same test, and the 503 test |
    | a 503's `Retry-After` ignored | `a_503_on_reconnect_waits_its_retry_after_and_a_refusal_ends_the_watch` |
    | a dropped socket ending the watch | the resume test |
    | repeated frames kept | the resume test |
    | no push pass after a transaction (Cloudflare) | `worker_conforms`, under `wrangler dev` (2 scenarios starved) |
    | `after` claimed caught up without waiting (Cloudflare) | `worker_conforms`, once its token scenario forged a mark the key never reaches: it first survived |
    | anything answered `pong` (Cloudflare) | `worker_conforms` |
    | the aggregate hook ignored | `the_router_refuses_watches_it_cannot_serve` |
    | the view events hook ignored | the same test |
    | every request counted as an upgrade | the same test (workerd refuses the 101: 503, not 426) |
    | `export_model!` without `websocket_message` | `worker_conforms` (no answer to a frame other than `ping`) |
- **Under `wrangler dev`.**
  - Conformance (35 scenarios), 5 HTTP tests: 37.5 s calm, and 31.2 s after the view events gate.
    With 30% failed deliveries and 30% lost acks, 3/3 runs (40.9, 46.9 and 44.5 s). The only dead
    letters were the fixture's deliberate stuck causes, one per run, and the only panics its
    deliberate ones.
  - The bank under `bank-infra dev`, archive knobs 4 and 5 (most history archived), with
    `BANK_WATCH_MAX_SOCKETS=200`. Calm: base 7/7 in 4.2 s, payments 6/6 in 54.7 s, sealing 4/4 in
    2.3 s, moves 4/4 in 8.6 s and watch 6/6 in 8.2 s. With 30% failed deliveries and 30% lost acks:
    7/7, 6/6, 4/4, 4/4 and 6/6, in 4.6, 54.6, 2.2, 6.5 and 6.1 s.
    - A summary watched while 20 deposits flowed: 23 frames for 22 versions, each balance at least
      the last, the last equal to a read.
    - 152 events of one account replayed across archived segments, then followed: 31 frames in 45
      to 76 ms.
    - An owner's balance watched while 24 moves ran: 10 to 22 frames, every one whole.
    - 200 watchers of one key opened in 171 to 264 ms, and a deposit reached all of them in 12 to
      39 ms; the 201st was refused with 503, retryable, `Retry-After: 1`.
  - With `BANK_WATCH_MAX_AGE_MS=3000`: the watch suite 6/6 calm and under chaos. A watch held
    across 25 deposits closed with 4001 and resumed without a gap (26 frames calm, 24 under chaos).
  - No Worker log showed a dead letter, a panic, a failed push pass or a closed socket. Each run
    logged workerd's own `NOSENTRY` alarm warnings, two a run.
- **Real account: not run.** The account's 100,000 Durable Object rows for 2026-12-15 were spent by
  M13. Still to run, on a day with quota (stage `m14`): deploy, the bank's watch e2e and the other
  suites, the rows the watches wrote (from the account's analytics), how soon an object is evicted,
  whether a deploy closes sockets with 1001 or drops them with 1006, then destroy and check that
  nothing with the prefix remains.

Decisions and deviations:
- **Chosen with the user:** snapshots and event streams both; no reveal in M14; a maximum age with
  reconnect instead of re-authorizing on the socket; views and aggregates both; a design that writes
  no rows per push or connect.
- **The pass runs only after a transaction that wrote.** `DoSql` counts `rowsWritten`, and a read-only
  transaction (a pull, a status read) pushes nothing.
- **Two hints, no rows.** The Cloudflare host keeps `floor` (the earliest socket deadline) and `armed`
  (the alarm it set last) in the instance, rebuilt when unknown, so an alarm is set only when its
  time changes, and the pass skips an object known to hold no sockets.
- **Only open sockets are planned.** `getWebSockets()` returns closing ones too; the host keeps those
  whose `readyState` is open.
- **`ping`, `pong`, the close codes and the reconnect set live in `gesta_host::watch`**, shared by
  memory, the Cloudflare host and `gesta-client`. `RECONNECT` is 4001, 1001, 1006 and 1011: the
  spike saw a `wrangler dev` reload drop a socket with 1006, without a close frame.
- **`HttpWatcher` sends `after` only on its first socket**: a resume already has a cursor past it.
  `closed()` keeps the last close across resumes. Errors name the `/watch/…` path without its host or
  cursor.
- **tokio-tungstenite 0.30 with `rustls-tls-native-roots`** adds tungstenite, sha1 and data-encoding.
  It shares reqwest's rustls (0.23, aws-lc-rs), so no second crypto provider is installed.
- **`gesta_core::decode_stored` is public**, so a client decodes an events frame's entries with the
  event type's upcasters (`WatcherExt::next_events`).
- **The HTTP conformance harness times each frame out after 30 s**; real watchers wait as long as it
  takes.

Findings:
- **The commit's security review found an events watch of a view key ungated.** A key's inbox holds
  its sources' events as stored, so `GET /watch/view/AccountSummary/{id}?mode=events` streamed an
  account's whole history past `watch_aggregates`. Events watches of view keys now need
  `Router::watch_view_events`; the router test failed without it (`unwrap_err` on an open watch) and
  passes with it. The router checks every hook after parsing the mode, refuses a kind it has no hook
  for, and sends the object the parsed mode, so a repeated `mode=` cannot reach the object past the
  check.
- **A refused upgrade's body can arrive after its head.** workerd sent the 503 `TooManyWatchers`
  body in a second chunk, and tungstenite keeps only the bytes read with the head, so the client
  saw a 503 without its `retryable` flag: the bank's cap test failed 4 of 4 runs with 200 watchers.
  `HttpWatcher` now counts every 503, and any refusal with `Retry-After`, as retryable;
  `a_503_whose_body_comes_after_its_head_is_still_retryable` sends the body 50 ms late.
- **The sealing suite paid before the payer had money.** Its payer's only money is the welcome
  bonus, which a policy deposits after `Open`. Under chaos the saga's debit once reached the payer
  first: refused, the payment failed, and its timeline never grew past `PaymentRequested`
  (the payer's log: `Opened`, `PaymentRequested`, `Deposited 10`). The suite now pays once the
  payer's summary shows the bonus. Repeated under chaos, the suite failed 1 of 2 runs before
  the fix and passed 13 of 13 after it (2.4 to 8.1 s).

Known limits:
- A browser cannot set `Authorization` on a WebSocket: a Worker that watches from browsers checks a
  cookie or a token in the query before the router.
- Every pass reads each socket's attachment, so one object holds 1,000 watchers by default. Fan-out
  for hot keys stays deferred.
- A state frame shows the key when the pass ran: changes applied in one alarm's transactions can
  arrive as one frame.
- Policies, sagas, D1 projections and queues cannot be watched.

**M15: External projections** — ✅ done 2026-12-18.
Added 2026-12-12. Spec: `docs/superpowers/specs/2026-12-18-m15-external-projections-design.md` (approved
2026-12-18).

*Why.* Gesta's projections wrote SQL to D1 only. An app that keeps its read side in Postgres, a
search index or another team's API had to copy events out by hand, with no order, no fence and no
backfill. Alchemy's projections write to any store through a handler (`Projection.ts`).

What shipped:
- **Two tiers, each a lane of the source's outbox.** Both run on M8's stream path, drained by the
  alarm between transactions, in `seq` order per stream.
  - **Postgres, exactly once.** `type Database = Postgres` and `const DATABASE: Binding<Postgres>`
    on a `Projection`; `SETUP` runs when a batch finds a table missing (42P01), under
    `pg_advisory_xact_lock`. SQL is computed at commit with `$N` placeholders, as for D1, and lane
    `pg:{binding}` applies a batch in one Postgres transaction behind the same fence
    (`gesta_projections`), M10's guards (`gesta_guard`, `gesta_skipped`) and M18's rewrite fence
    (`gesta_rewritten`). Parameters go as untyped text (OID 0) through `query_typed`, so Postgres
    infers each type. Checked at commit (`postgres_problem`): more than 65,535 parameters, a
    non-finite real, text holding NUL.
  - **Handler projections, at least once.** The model declares one (`.handler::<H>(|h| h.of::<A>()
    .rewrites::<A>().batch(n))`, `batch` 1 to 128, 100 by default); the Worker writes it, through
    an async `HandlerOf<A>` (`write(&[Entry<E>])`, `rewrite(&[RewriteEntry<E>])`) handed to
    `export_model!(handlers = …)` or `Memory::with_handlers`. Lane `sink:{name}`, one stream per
    call, each entry keyed `{projection}/{stream}/{seq}`. `SinkError::{Unavailable, Refused}`.
    `HttpHandler::<F, H>::new(fetch, url).bearer(key)` posts batches as JSON over `Fetch`: a 2xx is
    written, 408, 429, a 5xx or no answer is unavailable, anything else refused.
- **Failures.** A delivery is classified before it counts. Unreachable (no connection, a timeout,
  SQLSTATE class 08, 57P01–57P03, 53300, an unavailable handler): no attempt is counted, and the
  lane backs off `GESTA_BASE_BACKOFF_MS` doubling to `GESTA_MAX_BACKOFF_MS` for as long as the store
  is away. Refused: an attempt.
  - **The breaker** (`d1:` and `pg:` lanes): three dead letters in a row with nothing applied
    between them (`Limits::breaker_dead`) open it; nothing more is dead-lettered, and the head is
    retried every `max_backoff` until a batch applies.
  - **Stops** (`sink:` lanes): a refusal narrows the lane to one entry per call; after
    `max_attempts` the entry is dead-lettered and the lane stops behind it, so the store never sees
    a gap. A replay gives the entry fresh attempts and drops its dead letter; a skip moves past it,
    its dead letter kept. A handler that panics counts a refused attempt.
  - State per lane in `gesta_lanes` (schema v9).
- **The status object**, `{Model}.proj:{Name}/status`: each stopped lane and open breaker, reported
  by its source through the outbox; the first 1,000 rows, with counts. `GET /_gesta/projection/{name}`
  and `POST /_gesta/projection/{name}/stopped?stream=&action=replay|skip` (409 `NotStopped`); the CLI's
  `projection status NAME` and `projection replay|skip NAME --stream A/ID|--all`;
  `Domain::projection_status`, `replay` and `skip`. The Worker logs every stop and breaker change.
- **Read your write.** Tokens carry handler marks beside projection marks. `Domain::projected(name,
  &token)` answers `CaughtUp { caught_up, skipped, stopped }`; `DomainExt::caught_up::<P>` and
  `handled::<H>`; `GET /projection/{name}?after=TOKEN` answers 200 or, once the wait runs out, 202
  naming the stopped streams (400 for a bad token, 404 for an unknown projection). The router serves
  it only with `Router::projection_reads(hook)`, given the projection and every stream the token
  names (404 without it, 403 when it refuses). A read asks at most 32 streams
  (`MAX_PROJECTED_STREAMS`; 400 `TooManyStreams`, checked by `Token::projection_read` on every
  platform); a stream never written is caught up; an overflowed token answers at once, not caught
  up.
- **History.** Backfill fills both tiers through the stream path, archived segments included; a
  rewrite reaches a handler as `RewriteEntry`s (`new: None` for a dropped event) and Postgres through
  `RewriteOf`, fenced. The drain holds a source's sink entries while it rewrites.
- **Platforms.**
  - Memory: Postgres through testcontainers (`postgres:17-alpine`, feature `postgres`,
    `GESTA_TEST_POSTGRES` to use another), `Memory::query` on it; `FakeEndpoint` (fails, loses
    answers, applies part of a batch, refuses keys, goes down); without `with_handlers` memory keeps
    what each handler is sent (`Memory::sink`); `take_down`; faults and the explorer reach `pg:` and
    `sink:` lanes.
  - Cloudflare: `pg:` lanes over Hyperdrive with tokio-postgres (`gesta-cloudflare`'s `postgres`
    feature, off by default: 438 KB of wasm), `postgres_query` for a Worker's reads; `WorkerFetch`;
    `export_model!(handlers = …)`; the router's projection routes. `gesta-client`'s `Http` has them
    all.
- **Infrastructure.** A `Hyperdrive` provider (origin, database, user, the password a `Secret` that
  never reaches state, caching off by default, `local` for `dev`); `.hyperdrive(BINDING, &config)` on
  `WorkerScript` and `DomainWorker`; `compatibility_flag`; `Runner::worker(fqn)`, the Worker `dev`
  runs by default. `dev` passes a local connection string to wrangler as
  `CLOUDFLARE_HYPERDRIVE_LOCAL_CONNECTION_STRING_{BINDING}`, never to a file, and renders any Worker
  but the default into `.gesta/dev/{stage}/workers/{fqn}/`.
- **Conformance.** A `Recorded` handler projection posting to a recorder (a Durable Object in the
  Worker, `FakeEndpoint` in memory), 3 scenarios; with the `postgres` feature a `Balances`
  projection and `postgres_applies_each_event_once` (`wrangler.postgres.toml` for the Worker). 44
  scenarios, 45 with Postgres. An HTTP test of the router's projection hook.
- **The bank.** `Feed` posts every account event to a recorder Worker in the stack
  (`bank-infra/recorder`); `PgAccounts` (bank-domain's `postgres` feature, `BANK_POSTGRES_URL` or
  `BANK_POSTGRES_LOCAL`) keeps accounts in Postgres; the `late-consumers` build adds `Audit`, a late
  handler projection. `/pg/accounts?id=`. Stories, a search, and an e2e suite (`tests/projections.rs`).
- **Docs.** New pages: concepts/external-projections, how-it-works/external-projections,
  guides/writing-a-handler, guides/postgres-projections, reference/providers/hyperdrive. Updated:
  projections, consistency tokens, models, bindings, backfill, sealed values (concepts); outbox and
  delivery, consistency tokens, rewriting, backfill, crash safety (how it works); the conformance,
  stories and deploying guides; local development, nuke and adopting; the DomainWorker and
  WorkerScript provider pages; install (Docker); limits and status codes; the generated HTTP and CLI
  references; AGENTS.md (handler projection, sink lane, breaker, status object; the ladder's Postgres
  steps).

Results:
- **The spike** (`spikes/hyperdrive-pg`, under `wrangler dev`, Postgres 17 in Docker): tokio-postgres
  builds for wasm with its `js` feature and signs in with SCRAM through `hyperdrive.connect()`, from
  `fetch` and from an alarm; untyped text parameters land in integer, jsonb, timestamptz, bigint and
  double columns; errors carry SQLSTATE, table and column; an origin that is down fails within 1 ms
  with no database error. See `spikes/FINDINGS.md`.
- **Offline.** `cargo fmt --check` and clippy (native; wasm for the five wasm crates; bank-worker with
  `late-consumers,sealed-notes,postgres`; the conformance Worker with `postgres`; gesta-memory and
  bank-domain with `postgres`) are clean. `cargo test --workspace`: 1,072 passed, 69 ignored, in 36 min 14 s, the
  providers suite run again after a fix to its test helper (Findings); after the projection read's
  fix (Findings), 1,073 passed, 70 ignored, in 37 min 28 s. The Postgres
  suites (Docker): gesta-memory's 12 tests in 39.9 s, the bank's 2 stories in 3.7 s, and
  conformance with `--features postgres`, calm and under four fault seeds, in 17.2 s. The site
  builds: 98 pages, every internal link valid, rustdoc for 11 crates.
  - New suites: gesta-memory's sinks (17), breaker (6), handler_history (10), postgres (12) and
    sink_searches (3); gesta-iac-cloudflare's hyperdrive (6), with a fault
    sweep over its 15 requests (30 runs; 2 lost create answers recover within the run) and a crash
    sweep over 20 state writes; fetch, classification and status units in gesta-host; the bank's
    feed (5) and postgres (2) stories; the client's wire tests.
  - The explorer (debug):

    | Search | Schedules | Time |
    |---|---|---|
    | sink deliveries racing commands, two ledgers, one fault | 685 (57 pruned), up to 22 steps | 18.8 s |
    | a rewrite racing sink deliveries | 2,579 (373 pruned), up to 18 steps | 65.5 s |
    | a sink backfill racing commands, a rollout and one crash | 4,314 (364 pruned), up to 25 steps | 138.1 s |
    | a chain reaching Postgres in causal order (memory's Postgres) | 214 (20 pruned), up to 15 steps | 37.8 s |
    | the bank: the feed holds each account's events in order | — | 209 s |

    After every step: what a store holds of a stream is a prefix of it, in order; at the end, all of
    it, rewritten where a rewrite changed it.
  - Mutation checks, every file restored with a fresh modification time. 60 mutations, all caught:

    | Area | Mutations | Caught by |
    |---|---|---|
    | The breaker (6) | an outage counting an attempt; the outage backoff never doubling; the breaker never opening; never closing; a skip counted as applied; no setup on a missing table | 1 to 5 tests each |
    | Sink lanes (8) | no narrowing; moving past a dead letter; stopped lanes planned; a replay keeping its attempts; a lane advanced before its handler returns; a panic not caught; an unavailable store counting an attempt; batches ignoring the projection's size | 1 to 6 tests each |
    | The status object (4) | no reports; a resume or a close leaving its row; no close report; no resume report | the sinks and breaker status tests |
    | Read your write (6) | waiting rows ignored; no skips reported; tokens without handler marks; a replay keeping its dead letter; an unbounded wait in memory; stops never reported | 1 to 3 tests each |
    | History (8) | sink rows not held during a rewrite; not rewritten in place; handlers never told of rewrites; told of events never sent; told of dead-lettered entries; dead letters read on `d1:` lanes only; a dropped event sent as a new version; a lagging route read as caught up | 1 to 3 tests each |
    | Postgres (10) | the fence a plain upsert; its refusal, or the rewrite fence's, read as the app's; the waiting or dead-cause guard read as a refusal; no waiting guard; no dead-cause guard; no setup lock; a missing table read as a refusal; parameters sent typed as text | 1 to 11 tests each |
    | The HTTP handler and memory's store (3) | a 4xx read as unavailable; memory's store ignoring a rewrite, or a removal | 1 test each |
    | Hyperdrive and the Worker (9) | in sync ignoring the password; a refused origin read as a lost answer; the password hash observed; caching on by default; no stable attrs; a lost create answer not found by name; a local string changing the deploy; the local string written into the config; a Hyperdrive binding not counted | 1 test each |
    | `dev` (2) | every Worker rendered into the stage's directory; `Runner::worker`'s default ignored | `each_worker_but_the_default_renders_and_keeps_its_state_in_a_directory_of_its_own` |
    | Projection reads (4) | the 32-stream cap removed; a stream never written not caught up; an overflowed token read as naming no stream; the router's hook ignored | `a_projection_read_asks_at_most_32_streams` for the first three (and `Token::projection_read`'s unit test for the cap and the overflow); `the_router_asks_its_hook_before_a_projection_read` under `wrangler dev` for the hook |

    Four first survived and were caught once a test was strengthened or added: sink rows not held
    during a rewrite (the test now steps the alarms by hand: the lane had backed off while the
    rewrite ran); Postgres's rewrite fence read as the app's (no seed lost a rewrite batch's answer;
    `a_rewrite_postgres_applied_already_and_sent_again_is_a_duplicate_not_a_refusal` added); a lost
    create answer not found by name (the sweep converged on the next run; a test of the lost answer
    added); a lagging route read as caught up (left for step 7, where backfill reached the new tiers).
    Postgres's fence refusal read as the app's survives the memory suite by design (the checkpoints
    find a duplicate before its batch runs; one object's alarm never races two deliveries of a
    stream) and is caught by the classification unit test.
- **Under `wrangler dev`** (wrangler 4.176.0, Postgres 17 in Docker).
  - Conformance, 6 HTTP tests: 92.1 s calm; 3/3 runs with 30% failed deliveries and 30% lost acks
    (97.9 to 101.2 s). The Postgres build: calm, then 3/3 under chaos (100.5 to 103.4 s), Postgres
    holding 511 ledgers and 1,127 entries, one fence row each, nothing skipped. The only dead letter
    was the stop scenario's deliberate one.
  - After the projection read's fix (Findings), 7 HTTP tests: 94.5 s calm, 103.4 s with 30% failed
    deliveries and 30% lost acks. The bank's build without Postgres: projections 2/2 in 52.2 s and
    base 7/7, through `projection_reads`.
  - An outage: Postgres stopped, 15 credits sent; 20 s later the status showed nothing stopped or
    open and a read after a token answered 202; Postgres back at 25.4 s, and every credit landed
    once.
  - The bank (Postgres build, the recorder in a second `dev` process): projections 3/3 in 52.2 s,
    base 7/7, payments 6/6, sealing 4/4, moves 4/4 and watch 6/6; the same under chaos. The stop is
    logged ("dead-lettered a message to sink:Feed after 50 attempts", "lane sink:Feed stopped behind
    a dead-lettered entry: replay or skip it"). The CLI's `projection status` showed the stopped
    lane, `projection replay` resumed it, and a second replay answered 409.
  - Backfill, archive knobs 4 and 5, 210 accounts written by the base build without Postgres, then
    the `late-consumers` Postgres build: four runs complete (pass 1 8.7 s, 2,524 events from 210
    sources); every late consumer, `Audit` included, equal to a replay of the stored history at the
    first check; `PgAccounts`, late too, equal to D1 for every account. On a fresh stage with 30%
    failed deliveries and 30% lost acks, and Postgres stopped for 25 s during the backfill: the same,
    at the first check (18.9 s in all). Nothing logged at error or warning level.
- **Real account: not run.** It needs a Neon project and its connection string (`BANK_POSTGRES_URL`)
  from the user, and a day with Durable Object quota. Still to run (stage `m15`): deploy with the
  recorder and Hyperdrive; the projections e2e and the base suites; what Hyperdrive answers when the
  origin is down; SCRAM against Neon; connections past Cloudflare's 6 per invocation; destroy, the
  run's tables dropped in Neon, nothing with the prefix left.

Decisions and deviations:
- **Chosen with the user:** handlers take events, not rows; a dead-lettered Postgres batch moves on,
  guarded by a breaker that opens after a few in a row (on D1 too), probing before it counts;
  Postgres in tests through testcontainers; Neon for the real account; approach A, with K2 deferred
  until it ships keyed ordering and push consumers.
- **Names.** `Handler`, not `Handled`; `RewriteEntry`, not `Rewritten`; `caught_up::<P>` for SQL
  projections and `handled::<H>` for handler projections over one untyped `Domain::projected`.
  `Handlers::with::<A, _>(writer)`, one writer per (projection, aggregate).
- **An entry's key uses the stream id** (`Feed/Account/a-1/7`), as `gesta_projections.stream` does,
  not the object name the spec's example showed.
- **The status object is `{Model}.proj:{Name}/status`** (an address needs a key), and keeps every
  row, listing the first 1,000 with counts.
- **A replay drops the entry's dead letter**, so it is not reported skipped; a skip keeps it.
- **`gesta_lanes.unavailable`** counts an outage's failures in a row for its backoff.
- **The manifest lists handler projections among `projections`**, and their names must be unique
  among projections.
- **`postgres` is a `gesta-cloudflare` feature, off by default**: tokio-postgres adds 438 KB of wasm.
  `gesta_cloudflare::postgres_query` reads Postgres from a Worker.
- **A Worker missing a model's handler** answers its deliveries unavailable and logs, so nothing is
  lost or dead-lettered while it is fixed.
- **A rewrite of an entry still in the outbox patches it and tells the handler** (`RewriteEntry`),
  since it may be in flight: a store can hear the new version twice.
- **Hyperdrive: no retry on origin errors** (none seen or documented as transient). The fake answers
  2017 for a taken name, 2007 and 404 for one not found, and refuses deleting a bound config; the
  real API's answers are unverified. Drift reports `caching.disabled` for caching turned on outside
  gesta.
- **The recorder is in the bank's stack**, behind the bank's access key, and the conformance
  Worker's is a Durable Object its handler reaches by `Fetch` over a stub. Deployed stages set
  `global_fetch_strictly_public` for the bank's posts to another workers.dev Worker.
- **Memory keeps what a handler is sent** when no writer is given, so stories need no fake.
- **`bank_domain::PG` is unconditional**; `PgAccounts` and the `PG` binding come with the
  `postgres` feature (`--features postgres,gesta-memory/postgres` for the bank's Postgres stories).
- **`dev` gives each Worker but the default a directory of its own.** Two `dev` processes of one
  stage shared `.gesta/dev/{stage}/`: the second wrote over the first's config and removed its
  `.dev.vars`. The default Worker keeps the stage's directory, so earlier local state stays where it
  was.
- **The late handler projection is `Audit`**, posting to the same recorder, which files entries by
  projection.
- **`gesta-client` re-exports `Token` and `LaneChange`.**
- **Projection reads over HTTP need a hook and ask at most 32 streams** (chosen with the user after
  the security review). The hook decides who may learn what of the streams a token names; the cap
  bounds what one request costs. A merge of more receipts is read in parts. Signing tokens, which
  would let a front trust the streams a token names, is deferred: merging, keys, the format and the
  move from unsigned tokens need their own design.

Findings:
- **The racing search first failed convergence.** The fixture's `Notes` view merges both ledgers
  in arrival order, which the schedule decides; the search now compares what the store holds
  (`Explorer::fingerprint`). Crashes add nothing to sink deliveries (no crash step; faults cover
  before and after), so it runs without.
- **An M14 router test raced the credit it watched.** `the_router_refuses_watches_it_cannot_serve`
  read the first frame as the credit; under chaos it failed 2 of 3 runs once each ledger drained two
  more lanes. It now reads frames until the credit's.
- **The backfill suite had been stale since M18.** The ledger's rows gained `note`, and the replay
  did not; M17 and M18 never ran the suite.
- **The e2e suite raced the welcome bonus.** It can land after a test's deposits, outside the last
  token; the suite now waits for it, as the sealing suite does.
- **An outage is silent.** A database or store that does not answer is in no status and no log:
  reads after a token answer 202, and events wait in outboxes. The docs say so.
- **Two provider tests shared a build directory.** `BuildDir` named its directory by the process
  id and the exports, and the new Hyperdrive test exports what the Domain Worker test does; tests
  run on threads of one process, so one removed the directory under the other, once in the
  workspace runs. Each `BuildDir` now numbers its own.
- **The site's build found five broken doc links**, which no test reads: `batch`'s limits, not
  exported (`gesta_core` now re-exports `MAX_HANDLER_BATCH` and `DEFAULT_HANDLER_BATCH`), a private
  method, a constant memory does not export, and the conformance fixture's `Balances`, which exists
  only with `postgres`. The stories guide's snippet still counted six outbox rows after a commit;
  `Feed` makes seven.
- **The commit's security review found `GET /projection/{name}?after=TOKEN` open to forged
  tokens.** A token is the client's to write, and could name 512 streams: one request asked as many
  objects, and the answers told which streams were written and whose lanes were stopped or had
  dead-lettered, past any check the app could make, since the streams are inside the token. The
  route now needs `Router::projection_reads`, a read asks at most 32 streams, and a stream never
  written answers caught up, as one with nothing waiting does. `a_projection_read_asks_at_most_32_streams`
  failed first (33 streams answered, not 400), and `the_router_asks_its_hook_before_a_projection_read`
  fails with the hook ignored.
- **An overflowed token read as caught up.** It names no stream, so a projection read asked nothing,
  and an empty answer is caught up, on both platforms. It now answers at once, not caught up, as a
  view read after an overflowed token does.
- **`CLOUDFLARE_HYPERDRIVE_LOCAL_CONNECTION_STRING_{BINDING}`** reaches local Hyperdrive in wrangler
  4.176.0, and `json_extract` (the `projected` read) works on Durable Object SQLite.

Known limits:
- Each stream arrives in order; unrelated streams in any order. M10's parking and M13's groups do
  not reach external stores: a store can show part of a decision.
- A handler's store sees each entry at least once; it dedupes by key, or takes `seq` as a version.
- `forget` reaches an external copy only through sealed values, which leave as boxes.
- A new handler projection name fills from history; clearing the old store is the app's job.
- While a store is away its events wait in the sources' outboxes, counting toward the storage
  budget, and nothing reports the outage.
- Local workerd does not apply Cloudflare's 6 connections per invocation.

**M16: Backfill on the real account** — planned.

*Why.* M8 verified backfill in memory and under `wrangler dev`, but its real-account run stopped at the seed. The
account was on the free plan, which allows 100,000 Durable Object rows written a day, and the bank wrote about 360
per account (about 36 per command). This milestone repeats the test after some of the other milestones, so it
covers what they change on the write path too (M10's marks and holds, M12's sealed values, M13's decisions).
- **The run M8 planned**, on an account whose plan allows the writes (Workers Paid), or at a size that fits the
  free plan's daily cap:
  1. `main`'s build of the bank writes history on a fresh stage, most of it archived.
  2. The build with backfill takes the stage over without the late consumers.
  3. `directory seed`, once Cloudflare's listing has caught up (it trailed writes by up to 25 minutes in M8).
  4. The late consumers deploy, and their runs start: one by traffic, the others by `backfill start`.
- **What it writes.** The account's analytics give the rows written per command and per backfilled event, on each
  path (stream and merge).
- Verification:
  - Every late consumer equals a replay of the stored history, and `backfill status` reports each run complete.
  - The same with 30% failed deliveries and 30% lost acks.
  - Rows written per command and per backfilled event, recorded in the done section.
  - Nothing with the stage's prefix remains.

**M17: Durable Object class lifecycle** — ✅ done 2026-12-16.
Split out of M11 (decided 2026-12-13). Design: `docs/superpowers/specs/2026-12-15-m17-do-class-lifecycle-design.md`
(approved 2026-12-15).

*Why.* A Durable Object class owns its objects' data, and Cloudflare ties it to the script and the class name.
Gesta could add a class and refuse to drop one, nothing else: renaming a class or moving it to another Worker
started it empty, and there was no way to delete one on purpose. Cloudflare's `exports` map (since 2026-06-30)
can rename, delete and transfer classes, in steps across several uploads.

What shipped:
- **Declared once, a step per deploy.** `WorkerScript` gained `rename_class`, `rename_class_aliased`,
  `delete_class`, `transfer_class(class, &target)`, `receive_class(binding, class, &source)` and
  `durable_object_in(binding, class, &host)` (a `DurableObjectNamespace` binding with `script_name`). Each deploy
  of the same program takes the next step:
  - an aliased rename takes three uploads: the code also exports the new class under the old name (gesta writes
    the wrapper module `gesta-main.js`), then the `renamed` tombstone, then the alias goes; a plain rename takes
    one;
  - a transfer takes three deploys once the source exists: the target expects the class (`expecting-transfer`,
    no binding), the source commits (`transferred`, and its own bindings follow the class), the target binds it;
  - a delete is one upload, shown as deleting data.
- **`DomainWorker::renamed_from(old)` and `received_from(&source)`.** A model's Worker can rename its class (always
  aliased) or receive it; it never gives one away.
- **The record.** `WorkerScriptAttrs` gained `class_records` (tombstones and expected transfers) and `aliases`,
  both unobserved. A tombstone is sent on every upload until the answer's `exports_reconciliation` lists it in
  `removable_entries`, and is dropped at the first upload after its change is no longer declared. A transfer's
  commit is observed: after an upload that sends an uncommitted `transferred` entry, the provider lists the
  account's namespaces.
- **One pure function** (`classes::plan`) computes the exports map, the bindings, the record, the plan's lines,
  whether a step is due, and the refusals, from the props and the recorded attrs. `diff`, `refuse`, `details` and
  `reconcile` all call it.
- **Refused at plan time, before anything is sent:** dropping a recorded live class (the apply-time
  `check_classes` is gone), declaring a class over its tombstone, delete plus declare, a rename onto a live class
  or from a declared one, two changes for a class. Cloudflare's own refusal (code 100402) now shows each class's
  scenario, reason and suggestion.
- **Engine (`gesta-iac`):**
  - **Recorded references.** `Handle::recorded(path)` reads an attribute as state held it before the run, adds no
    edge, and resolves at plan and apply from the plan's rows (`null` when missing). `Stack::handle::<R>(fqn)`
    names a resource declared later; the plan checks its fqn and type. Outputs refuse recorded references.
  - **Detail lines.** `Provider::details(news, olds, attrs) -> Vec<Detail>`, printed under a step; a no-op step
    with details is listed. A `Detail::destroying` line on a protected resource is a plan error, and the apply
    refuses one the plan did not show (`StepResult::ExceedsPlan { destroys }`).
  - `Provider::refuse` takes the attrs too.
- **The fake account** keeps namespaces apart from scripts (rename keeps the id, transfer moves it, delete removes
  it), reads the classes the code exports (`export class`, `export {a as B}`, `export *`), enforces the exports
  rules with Cloudflare's scenarios (field table, tombstones, pending transfers, bindings by `script_name`), and
  answers `exports_reconciliation`.
- **`dev`** passes `script_name` into the wrangler config. Class changes are not replayed locally.
- **Docs.** New page: infrastructure/durable-object-classes. Updated: the WorkerScript and DomainWorker provider
  pages, plan and apply (detail lines, the ceiling for data), protecting resources, stacks and resources
  (recorded references), local dev, the IaC engine, and AGENTS.md (Detail, Recorded reference, Tombstone).

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates) are clean.
  `cargo test --workspace`, rebased on M14: 873 passed, 61 ignored. The site builds: 90 pages, every internal
  link valid.
  - New suites: `gesta-iac` recorded (8); `gesta-iac-cloudflare` classes (8) and exports (6), and 12 unit tests
    of the upload computation, the 100402 message and `dev`.
  - Fault suites, each request failed before and after it takes effect, every run converging:

    | Suite | Requests | Runs |
    |---|---|---|
    | the providers' script, now v1 → v2 → v3 → v4 ×3 (an aliased rename) → v5 (a delete) → destroy | 87 | 174 |
    | a two-Worker transfer, its program run three times, then destroy | 16 | 32 |

  - Crash suites: the providers' script at 65 points (66 sealed; M11's had 57); the transfer at 16.
  - Mutation checks, every file restored with a fresh modification time:

    | Mutation | Caught by |
    |---|---|
    | no plan-time refusal of a dropped class | `dropping_a_durable_object_class_is_refused_before_anything_is_sent` |
    | protect ignoring destroying details | `a_class_delete_is_shown_as_deleting_data_and_a_protected_worker_refuses_it` |
    | a tombstone dropped before it is removable | `a_tombstone_is_sent_while_another_worker_binds_its_class_and_dropped_once_removable`, once it dropped the declaration: it first survived |
    | empty plan details | `an_aliased_rename_keeps_the_namespace_through_three_deploys_of_one_program` |
    | no destroying-detail ceiling at apply | `a_destroying_detail_the_plan_did_not_show_exceeds_it` |
    | recorded references resolved from the run's live attrs | `a_transfer_runs_a_step_a_deploy_and_a_repeated_commit_is_stale` |
    | a transfer committing without the target's `expecting-transfer` | `a_transfer_waits_for_a_deployed_target_to_expect_it`, added when it first survived (every target was undeployed) |
    | the fake ignoring pending transfers | 2 exports tests |
    | `dev` dropping `script_name` | `another_workers_class_and_a_received_class_render_locally` |
- **Under `wrangler dev`.** M17 changes no runtime code; `dev`'s wrangler config only gains `script_name`.
  Under `bank-infra dev` (port 8800): base e2e 7/7 in 2.9 s, moves 4/4 in 1.3 s, payments 6/6 in 22.4 s,
  sealing 4/4 in 0.7 s. `ops` needs a deployed `bank-ops`, and `backfill` its own two-phase run: neither ran.
- **Real account: pending.** The account's Durable Object write quota (free plan) was spent on 2026-12-15, and the
  run needs the user's go-ahead. `durable_object_classes_keep_their_data` in `tests/live.rs` is written and
  compiles: a counter object is written, its class renamed with an alias (three deploys) and transferred to a
  second Worker (three more), and the count must grow after every deploy. It settles what the fake cannot:
  - whether a repeated `transferred` tombstone after its commit is stale or `transferred_pending_not_found`;
  - whether a source may send `transferred` while its code still exports the class (the fake allows it, with
    an info);
  - whether a binding with `script_name` to the target is accepted in the upload that commits;
  - when Cloudflare lists a tombstone in `removable_entries` while its class is still in code.

Decisions and deviations:
- **Chosen with the user:** gesta advances one declaration a step per deploy, recording the steps in attrs (not
  the user editing the program per step); gesta writes the alias; transfer peers name each other through
  recorded references; a `DomainWorker` only receives (no `transfer_to`).
- **A transfer is three deploys, not four.** The roadmap counted the source declaring the class; it already
  does.
- **The transfer's fault suite checks paced convergence.** A failed run keeps the steps that succeeded (the
  target expects while the source's upload fails), so the next run can take the following step early. Each step
  ends at an unfaulted shape of that step or a later one, and the script at the unfaulted end: across the 32
  faulted runs, 12 steps ended a step ahead. The providers' script is still checked exactly.
- **`receive_class` from a Worker never deployed fails at apply, not at plan.** The engine calls `refuse` only
  for updates, and a create has no prior attrs to refuse against. The step's error says to deploy the source
  first.
- **A received class's binding is held back until it arrives.** Until the third deploy the target cannot reach
  its objects; the source's binding follows the class at the commit, so the source keeps serving.
- **`durable_object_exports` and `check_classes` were removed.** The exports map is computed with the record, and
  the dropped-class refusal moved to the plan with a new message.

**M18: Rewriting history** — ✅ done 2026-12-17.
Split out of M12 (decided 2026-12-14). Spec: `docs/superpowers/specs/2026-12-16-m18-rewriting-history-design.md`
(approved 2026-12-16).

*Why.* An event is stored forever and copied into inboxes, outboxes, archive segments and D1 rows.
M12 sealed what is stored from then on; what was stored before it, or stored plain by mistake, stayed
plain in every copy. And an aggregate instance could not be deleted.

What shipped:
- **The definition** (`gesta_core::rewrite`). `Rewrite` (`NAME`, `Of`, `Input`, `rewrite(&Stored,
  &input) -> Rewritten`), pure like `decide`. `Stored` gives the stored row (`kind`, `rev`, meta,
  `payload()` as stored) and the event through the upcasters (`event()`). `Rewritten::{Keep,
  Replace(event), Drop}`. A replacement is stored at its kind's current revision; one equal to the
  row leaves it untouched, so a second run changes nothing.
  - A **dropped event** keeps its `seq` and meta: kind `$gesta:dropped` (`DROPPED_KIND`), revision 0,
    payload `null`. Folds, consumers and `WatcherExt::next_events` skip it.
  - A replacement must reach the view keys its event reached, or the rewrite fails at it with
    `RewriteMovesEvent`.
  - `.deletable()` allows the built-in `$delete` (`DELETE_REWRITE`).
  - `ModelBuilder::rewrite::<R>()`. The model refuses two rewrites of one name, one of an aggregate it
    does not host, and a projection of a rewritable or deletable aggregate without a `RewriteOf`
    handler (`.of::<A>().rewrites::<A>()`).
- **The instance.** Schema v8: `gesta_meta.floor` and `.rewrites`, and twelve tables
  (`gesta_rewrites`, `gesta_rewrite_changes`, `gesta_rewrite_reached`, `gesta_garbage`,
  `gesta_segment_sources`, `gesta_rewrite_pending`, `gesta_rewrite_heard`, `gesta_feed_rewrites`,
  `gesta_rewrite_pass`, `gesta_rewritten_at`, and the runs' `gesta_run_input` and
  `gesta_run_failed`).
  - Accepting: `404` for a rewrite the model lacks for the aggregate, or `$delete` of one not
    `.deletable()` (`Model::can_rewrite`, checked by every front before the instance); `400` for bad
    input or a `~` id; `409 RewriteIdReused`; `503 Held`, `Refolding` or `Rewriting`. An instance
    never written is done at once, with no storage created.
  - The hold, `waiting` → `running` → `copies` → `refold` → `done` or `failed`: commands, records,
    prepares and decisions' holds and reads answer `503 Rewriting` (`Retry-After: 5`, deferred
    without counting an attempt); the drain holds back the instance's `Event` and `Project`
    deliveries, and other lanes move; `/pull` answers `503`; reads answer the old state until the
    swap. Archiving plans only rows at or below the cursor.
  - Steps on the alarm: an archived segment (fetch, keys, the next generation's put, then one
    transaction swapping it into `gesta_segments`, queueing the old key as garbage, staging notices);
    a page of up to `segment_rows` local rows; copies (held rows, outbox, dead letters; `Project`
    messages projected again); the refold, keeping `state_rev`; done. A history and copies of one
    page each run inside the request.
  - Generations: `{log}-{first:020}-{last:020}.g{n}.jsonl`, unchanged lines copied byte for byte.
    `Archive::delete`; the `garbage` job removes a row only once the archive confirms.
  - Delete: pages read, not rewritten; the last transaction removes every row and segment (keys
    queued as garbage), receipts and `~timer:` lanes, tombstones `o:{name}`, resets the state, sets
    the floor. The reader answers positions at or below the floor as dropped events.
  - Failure: `422 RewriteFailed { error, changed }`; a handler that panics in a background step ends
    the rewrite failed; copies and the refold still run if anything changed.
  - Rows are pruned with receipts, after the retention window.
- **The copies.** `Message::Rewritten { source, rewrite, ordinal, entries, dropped_through, done }`
  in each view key's lane, to the keys the old versions reached, only for events the route was sent
  (a live or holding route up to its `seq`, a lagging one up to its `through`); split to fit
  `max_message_bytes`.
  - The key patches its inbox, parked, merge and dead-letter rows in one transaction; archived
    entries become pending against the segments the index names (a pre-v8 segment is indexed when
    first read). Its pass rewrites those segments by generation, refolds into `gesta_rewrite_pass`
    while reads keep the old state, swaps, and records `gesta_rewritten_at`. A pass that panics
    gives up and keeps the state it had.
  - A merging key keeps each feed's last ordinal and drops a pull answer from before it.
  - Projections: `RewriteOf<A>::rewrite(old, new, sql)`, staged as `Message::RewriteProject`, fenced
    in D1 by `gesta_rewritten (projection, stream, seq, rewrite)`. A `Project` projected again
    carries the rewrite's id and writes its fence row, so exactly one of the two applies.
  - Tokens gain rewrite marks (`w`), counted in the 512. The point and state cursors gain
    `rewrites` (`{rev}.{version}.{rewrites}`; two parts read as 0).
- **Senders.** `Domain::rewrite_history`; `DomainExt::rewrite::<R>` and `delete::<A>`
  (`SendRewrite`, `.no_wait()`); `Effects::rewrite`/`delete` (`.rewrites::<R>()`, `.deletes::<A>()`,
  in the target's lane, `Running` deferred 5 s without an attempt); `Steps::rewrite`/`delete` with
  `#[reply(rewrite = R)]`, `#[rejected(rewrite = R)]`, `#[reply(delete = A)]`. `Router::rewrites(hook)`
  serves `POST /rewrite/…` and `POST /delete/…`; admin routes take no hook. `Http` sends them.
  Stories: `Story::rewrite`, `Story::delete`, `Then::then_history`. The explorer: `World::rewrite`,
  `delete`, `run_rewrite`; every rewrite step, archive write, read and delete is a background step.
- **Runs.** `{Model}.run:rewrite/{Rewrite}.{run}`, one pass down M8's directory; nodes keep the input
  for late listings, with when they served the pass; the run object keeps only the input's
  fingerprint (`Plan::kept`), and its status shows neither. Each instance rewrites under
  `~run:{Rewrite}.{run}` and reports when it ends. A late poke carries that time (`Control::Pass.served`),
  and an instance with no archived history whose first event came more than `max_drift` (60 s) after
  it reports done without being held: it was written after the run began.
  Status: instances reached, events changed, instances failed, the first 20 failures. `POST` and
  `GET /_gesta/rewrite/{rewrite}?run=`; `Memory::rewrite_run`, `Http::rewrite_run`. CLI: `rewrite
  start|status NAME [--run ID] [--input JSON|@FILE] [--wait]`; a complete run with failures exits 1.
- **Conformance.** 6 scenarios, 41 in all: a field cleared and resent, events dropped and refolded,
  a delete forgetting the own subject, a policy's delete, a saga's rewrite then delete, and a rewrite
  the aggregate lacks answering 404. An HTTP test of the router's rewrite routes.
- **The bank.** Deposits carry a `note`, stored plain in the base build. The `sealed-notes` build
  makes it `Sealed<String>` at revision 2 (upcaster `plain_note_v1`), and `SealNotes` seals the
  stored notes under each account's own subject. Migration 0005 adds `movements.note`; `Movements`
  and `Accounts` declare `RewriteOf<Account>` handlers. `Account` is `.deletable()`, and the Worker's
  hook allows deletes of accounts. `OwnerActivity`'s `REV` is 2 under `sealed-notes`. Stories, two
  searches, and an e2e suite in two phases (`tests/rewrites.rs`).
- **Docs.** New pages: concepts/rewriting-history, how-it-works/rewriting and
  guides/retrofitting-sealing. Updated: aggregates, views, projections, policies, sagas, live views,
  consistency tokens (concept and how it works), history and storage, revisions and upcasters, sealed
  values; the archive, crypto-shredding, object protocol (schema v8) and watching pages; the clients,
  stories, exploring, erasing and upgrading guides; the tutorial's model and revisions; limits and
  status codes; the generated HTTP and CLI references; AGENTS.md (Rewrite, dropped event, delete,
  floor, rewrite run, generation; the doctrine).


Results:
- **Offline.** `cargo fmt --check` and clippy (native; wasm for the five wasm crates; bank-worker with
  `late-consumers` and with `late-consumers,sealed-notes`; `bank-domain` and `bank-e2e` with
  `sealed-notes`) are clean. `cargo test --workspace`: 996 passed, 65 ignored, in 53 min 30 s; the
  bank's `sealed-notes` rewrite stories, 6 passed. The site builds: 93 pages, every internal link
  valid, rustdoc for 11 crates.
  - New suites: `gesta-memory`'s rewrites (94 tests); the bank's rewrite stories (6, and 6 more with
    `sealed-notes`); unit tests in `gesta_core::rewrite`, the archive's generations and the token's
    rewrite marks; client wire tests (4) and CLI tests (3).
  - Crash suites, every step crashed before and after: a rewrite over archived history with copies
    waiting, its view key's segment rewrite and refold included, 51 steps (102 runs); a delete, 51
    steps (102 runs). Each converges to the uncrashed result, with the same archive keys, no
    pending entries and nothing plain in any row.
  - Archive faults, 30% each of failed and lost puts, failed and corrupt gets, failed and lost
    deletes, 8 seeds: every run converges or waits.
  - The explorer:

    | Search | Schedules | Time |
    |---|---|---|
    | commands racing a rewrite of an archived ledger, a view and a projection | 1,397 (9 pruned, 30 walks), up to 95 steps | 57 s release, 158 s debug |
    | a decision racing a rewrite of its participant (both orders reached) | 2,230 (39 pruned), up to 61 steps | 65 s release, 171 s debug |
    | a backfill racing a rewrite | 89 (100 pruned, 60 walks), up to 66 steps | 5.7 s |
    | projection deliveries racing a rewrite, one fault | 281 (46 pruned, 40 walks), up to 20 steps | 6.4 s |
    | a projection backfilling while its source rewrites | 86 (83 pruned, 60 walks), up to 56 steps | 4.7 s |
    | a delete racing a client | 506 (238 pruned), up to 37 steps | 16.6 s debug |
    | a run racing new instances' listings, the new instance's clock 30 s ahead | 341 (400 pruned), up to 36 steps | 19.7 s debug |
    | the bank: a delete racing deposits to the owner's other account | 77 (422 pruned), up to 102 steps | 44.1 s debug |
    | the bank: a `SealNotes` run racing deposits | 151 (563 pruned), up to 150 steps | 70.1 s debug |

  - Mutation checks, every file restored with a fresh modification time. 131 mutations: 127 are
    caught, three survive by design, and one showed dead code.

    | Area | Mutations | Caught by |
    |---|---|---|
    | Accepting and ending (8) | a replacement reaching other view keys; the input kept once done; a resend ignoring its input; no state swap; changes not stored; never inline; a refold with nothing changed; changes kept after the end | 1 to 3 tests each |
    | Sealing replacements (6) | a forgotten own subject given a stored key; replacements not sealed; no keys fetched before an inline rewrite; a forgotten named subject refusing the rewrite; a discarded key's label; stored boxes refused | 1 test each (2 unit tests) |
    | The hold (9) | commands (twice), records, prepares or a primary's hold not refused; the drain holding back nothing, or every lane; the hold never re-arming the drain; the drain re-armed for held lanes | 1 to 8 tests each |
    | Archived segments (10) | archiving past the cursor; the old generation never queued; changed rows not replaced; the swap not recorded; no waiting; advancing without archiving; unchanged segments rewritten; a retried put under a fresh key; a failed put swapped in; the swap before the put | the crash and fault suites, 1 to 3 tests each |
    | Copies at the source (4) | held rows, outbox or dead letters skipped; a full page moving on | 1 to 2 tests each |
    | Failure (5) | a stop without copies or refold; a background panic propagated; a panic not recorded; an oversized replacement not stopping; a handler's error not stopping | 1 test each |
    | Delete (9) | receipts kept; timers kept; the own subject not forgotten (twice: host and conformance); segments not queued; the state not reset; no dropped entries below the floor; copies left; archiving during a delete | 1 to 3 tests each |
    | Pruning (3) | rewrite rows never pruned; rescheduled from receipts alone; an end scheduling no prune | `a_finished_rewrite_is_kept_for_the_retention_window_then_pruned` |
    | Notices and view keys (19) | inbox, parked, merge or dead rows not patched; no done notices; notices never staged; folded at the swap; covered without done; a notice not scheduling the pass; pages into live state; no replan of a pending segment; unindexed segments never pending; the swap settling changed rows; no pending stage; no lazy index; an old inbox generation never garbage; archived entries never pending; a notice never split; a notice to a lagging route that discovered the event | 1 to 4 tests each |
    | Deletes at keys (4) | local copies not dropped; the range never pended; dead letters not dropped; a drop never scheduling the pass | 1 to 2 tests each |
    | Tokens and watchers (6) | reads ignoring rewrite marks; no token at the end; covered marks never pruned; a pass scheduling no prune; the point without `rewrites`; cursors ignoring `rewrites` | 1 to 2 tests each |
    | Projections (8) | a handler batch without its fence row; a batch projected again without fence rows; a fence refusal not read as a duplicate; a handler batch for a dead-lettered `Project`; a handler batch whatever the cursor; a waiting batch not projected again; projected again without the rewrite's mark, or from the old version | 1 to 4 tests each, the backfilling search among them |
    | Senders (7) | `Running` counting an attempt, or delivered at once; a delete of an aggregate not deletable; an unregistered sent rewrite; an undeclared one sent; a saga's outcome keyed by the rewrite alone; `then_history` accepting anything | 1 to 3 tests each |
    | Runs (12) | a delivered rewrite run inline; run ids outside `~`; a late poke without the input; a node keeping no input; failures not reported up; an end settling no poke; a complete run begun again; a run's poke inline; a busy instance's pass counted as an attempt; the late-poke skip never taken, without the drift allowance, or ignoring archived history | 1 to 3 tests each, the racing search among them |
    | A run's input (5) | the run object keeping the input; the status showing its fingerprint; `kept()` keeping the input; a fingerprint ignoring the input; a begin compared with the plan unkept | `a_run_keeps_its_input_only_at_the_directory_nodes`, and the begin-again test for three |
    | The bank (12) | the ledger keeping no note, in either build; a handler not deleting the old row, or not projecting the new one; accounts not deletable; a deposit dropping its note; `SealNotes` keeping every event, or not registered; the upcaster keeping a plain note; a delta's sign flipped, or without its count | 1 to 2 stories each |

    Nine first survived and were caught once a test was strengthened or added: prepares not refused
    (a test now reads before the rewrite); the hold never re-arming the drain (the test checks
    `gesta_jobs`, since memory finds lanes without it); archiving past the cursor; archiving during
    a delete (the test watches the ledger's alarms alone); a fence refusal not read as a duplicate,
    and a handler batch for a dead-lettered `Project` (the tests check dead letters); a busy
    instance's pass counted as an attempt (the test drives the alarms by hand); the notice to a
    lagging route (`a_lagging_projection_hears_of_the_events_discovery_already_applied`); the
    late-poke skip ignoring archived history
    (`an_instance_listed_late_with_archived_history_is_rewritten_however_new_its_local_rows`). One
    showed a `HostError::Kit` arm in `stops()` was dead, and it is gone. Three survive by design: copies of
    another stream (an aggregate's outbox carries only its own events), the swap's generation check
    (a guard that matters only beside another bug) and `dropped_through` on every split notice
    (drops are idempotent).
- **Under `wrangler dev`.**
  - Conformance (41 scenarios), 6 HTTP tests: 6/6 in 54.2 s, and with 30% failed deliveries and 30%
    lost acks 3/3 runs (60.0, 45.9 and 46.6 s). The only dead letters were the fixture's deliberate
    stuck causes, one per run, and the only panics its deliberate ones. These ran before the
    late-poke fix; the bank's runs after it cover the fix over HTTP.
  - The bank under `bank-infra dev`, archive knobs 4 and 5, in two phases over one stage:
    1. The base build: 200 accounts with 8 notes each in 16.6 s, each past the archive threshold.
       The marker was in 1,000 Durable Object files, the D1 file and 1,000 R2 segments.
    2. The `sealed-notes` build over the same state: `SealNotes` run `n1` complete in 7.8 s (201
       instances reached, 1,600 events changed, none failed), then `seal_notes` and the delete, 2/2
       in 23.5 s. Every note reads back as a box that opens to its text: in history, archived
       segments, the view keys and D1.
    3. The other suites: base 7/7 in 2.7 s, payments 6/6 in 30.6 s, sealing 4/4 in 11.9 s, moves 4/4
       in 12.9 s and watch 6/6 in 15.6 s (after the late-poke fix; three failed before it).
  - The scan. A dump of every database's rows (1,893) finds the marker in none and the control, an
    account id, in 11; on the state before the run, the same scan finds the marker in 1,001. No R2
    object holds it. A raw search of the files still finds its bytes, in the 1,000 Durable Object
    files and the D1 file (Findings).
  - With 30% failed deliveries and 30% lost acks, a fresh stage: phase one, 200 accounts in 17.7 s,
    base 7/7, payments 6/6, sealing 4/4, moves 4/4 and watch 6/6. Phase two: `SealNotes` complete in
    11.6 s (300 reached, 1,600 changed, none failed), the delete, base 7/7, sealing 4/4, moves 4/4
    and watch 6/6. Payments failed 1 of 6 at first: an account opened 27 s after the pass took the
    rewrite and refused `Pay` with 503 `Rewriting` (Known limits); run again past the window, 6/6.
    No dead letters, panics or errors. The row scan (4,420 databases): marker 0, control 11; R2 0.
  - Local D1 refuses a duplicate fence row with "UNIQUE constraint failed:
    gesta_rewritten.projection, …", the text `is_rewritten_refusal` matches (the chaos stage holds
    1,606 fence rows). R2's `delete` succeeds for a missing key, as `Archive::delete` assumes.
- **Real account: not run.** M18 was merged before it. Still to run, on a day with Durable Object
  quota to spare (stage `m18`): deploy the base build with archive knobs 4 and 5, 50 accounts with
  notes, then the `sealed-notes` build, the `SealNotes` run and the delete; the other suites past
  the run's window; D1 and R2 scanned through the REST API for the marker; destroy, and nothing with
  the prefix left.

Decisions and deviations:
- **Chosen with the user:** one instance per rewrite, plus a run over a type; a delete per instance,
  never in a run; copies fixed in place at every consumer (not rebuilt, not overlaid).
- **The untyped call is `Domain::rewrite_history`**, since `DomainExt::rewrite` shares the name (as
  M13's `decision` and `decide`).
- **A run's instance id is `~run:{Rewrite}.{run}`**, not `~run:{run}`: runs of two rewrites under one
  name must not collide at an instance.
- **A new instance is not always rewritten.** The spec had an instance created after the run started
  rewritten too. Every leaf pokes every instance listed after it served a pass, for every pass it
  ever served, so each new account took the completed run's rewrite and refused its first commands.
  Now an instance written only after the pass, by more than `max_drift`, reports done without it.
- **Delivered rewrites never run inline** (policies, sagas, runs). Inline, a panicking handler
  answered 500 and the delivery retried until dead-lettered; in the background it fails the rewrite.
  A small delivered rewrite answers `Running` once (a 5 s deferral).
- **A background step that panics ends the rewrite failed**, in its own transaction after the
  rollback: a pure handler panics at every retry, and retrying would hold the instance for good.
- **No conformance scenario for a projection's handler**: the fixture has no D1. The memory suites
  and the bank cover it.
- **`OwnerActivity`'s `REV` bumps under `sealed-notes`**: its lines hold whole events, and the
  base build's state no longer decodes.
- **`gesta-client` re-exports** `RewriteResponse`, `RewriteReceipt`, `RunState`, `RunStatus`,
  `Revealed` and `RevealError`.
- **The bank's searches run without a fault by default.** `EXPLORE_FAULTS=1` adds one (the delete
  search: 236 s in release).
- **The plaintext check reads rows, not files.** The spec's scan searched the files for anything a
  rewrite sealed or dropped. SQLite keeps old bytes in unused page space (Findings), so the guide
  copies the stage and dumps each database's rows.

Findings:
- **SQLite keeps the bytes of deleted and replaced rows.** After the run, a raw search found the
  marker in every account's Durable Object file and in D1, while no row held it. SQLite leaves a row's
  old bytes in the page's unused space (`secure_delete` is off), including outbox rows delivered and
  deleted before the run began. A spike showed Durable Objects refuse `PRAGMA secure_delete`
  (reading it, `ON` and `FAST`) with `SQLITE_AUTH`, as they refuse `VACUUM`, and that a deleted row
  stays in the `-wal`. The docs say so, and that a value sealed at ingress never reaches a file.
- **A completed run held every new instance.** On the `sealed-notes` build, base, payments and
  watch each failed one test: a new account's second command, or its welcome bonus, met 503
  `Rewriting`. `an_instance_first_written_after_the_run_reached_its_leaf_is_not_rewritten` failed
  first, and passes with the `served` skip.
- **Memory and the Worker disagreed on a rewrite the aggregate lacks**: 400 from memory's
  `rewrite_history`, 404 over HTTP. Both fronts now ask `Model::can_rewrite`, and
  `a_rewrite_the_aggregate_lacks_is_not_found` checks it on both. Over HTTP the scenario first got
  403: the conformance Worker's hook, which runs before the model, allowed deletes of profiles only.
- **The commit's security review found a run's input kept for good** at the run object and at
  every directory node its pass reached, and returned by the run's status, while an instance blanks
  its own input when its rewrite ends. The run object now keeps a fingerprint in its place
  (`Plan::kept`), enough to refuse other input with 409, and its status shows neither;
  `a_run_keeps_its_input_only_at_the_directory_nodes` failed on the status first. The nodes still
  keep the input, for late listings (Known limits).
- **Two notes never reached the archive.** With 2 notes an account held 4 events, under
  `BANK_ARCHIVE_KEEP` 4 plus `BANK_SEGMENT_ROWS` 5, so no R2 object held a note to rewrite. The
  suite writes 8.

Known limits:
- Policies and sagas are not told, and a saga's state is not rewritten.
- Queue messages already sent, and receipts' replies until their retention ends, are out of reach.
- Durable Object point-in-time recovery and D1 Time Travel can restore old rows for 30 days, and
  the bytes of deleted and replaced rows stay in unused page space until SQLite reuses it.
- A rewrite cannot move an event between view keys, so personal data in a key stays there.
- An instance first written within `max_drift` (60 s) of a run's pass at its leaf is rewritten too,
  and refuses its first commands with a retryable 503 `Rewriting` while it is.
- A run's input stays at every directory node its pass reached, for as long as the node lives, so
  an instance listed late is rewritten with it. A run's input names no person.

**Still deferred after M18:**
- a K2 transport for handler projections, once K2 ships keyed ordering and push consumers (M15's spec);
- an outage in a projection's status: a store that does not answer is reported nowhere (M15);
- signing consistency tokens, so a front can trust the streams a token names and a projection's
  batch a caller's marks (M10, M15);
- closing a rewrite run: deleting its input at the directory's nodes and ending its late pokes;
- root-key rotation: rewrapping every data key so an old root can be retired (M12);
- compaction rollups;
- symbolic (input) exploration;
- saved plans (sealed by M7);
- KV, routes and custom domains;
- cycles and precreate;
- the new Workers API for `WorkerScript` (the scripts API it uses is marked deprecated, with no end date);
- Cloudflare's Resource Tagging (beta) as an ownership marker for D1, queues and R2;
- OIDC machine identities for Infisical;
- native Vault and AWS Secrets Manager clients (the command runner covers them);
- KMS key wrappers for sealed state (AWS KMS, GCP KMS, Azure Key Vault, Vault Transit), behind M7's `KeyWrapper`;
- fan-out for hot view keys;
- stable `--panic-unwind`;
- handler projections keyed by something other than their source (they need M8's merge path and an object per
  key);
- more built-in targets: MySQL through Hyperdrive, search indexes, warehouses, Pipelines and R2 Data Catalog;
- Postgres schema migrations run by gesta.

## Verification
- Phase 0: the curl/assert scripts per spike, run under `npx wrangler@4 dev` and (S0.2, S0.4) on the real account;
  findings recorded in `spikes/FINDINGS.md`, plan adjusted before M1.
- M1: `cargo test -p gesta-core -p gesta-host -p gesta-memory -p gesta-conformance -p bank-domain`;
  `cargo build -p bank-domain --target wasm32-unknown-unknown`;
  `cargo tree -p gesta-core -e normal --target wasm32-unknown-unknown | grep -E 'tokio|mio|getrandom'` is empty.
- M2: `npx wrangler@4 dev` then `BANK_URL=http://localhost:8787 cargo test -p bank-e2e -- --ignored`.
- M3: `cargo test -p gesta-iac`.
- M4: `cargo run -p bank-infra -- deploy --stage $USER` prints URL →
  `BANK_URL=<url> cargo test -p bank-e2e -- --ignored` → redeploy shows `0 to change` → a code change shows exactly
  one Worker update → `destroy --yes` → API lists no scripts/D1/queues with the stack prefix.

## Top risks
1. ~~`transactionSync` rollback semantics on wasm trap~~ — retired by S0.2 (rolls back; instance recovers).
2. Panics: handled by building Workers with `--panic-unwind` (500 + rollback). Residual risks: a floating nightly
   (worker-build hardcodes `nightly`), and abort builds still trap (documented in `gesta-cloudflare`).
3. ~~`#[durable_object]` path hygiene~~ retired by S0.1; `worker-build` output drift remains (pin 0.9.x).
4. Semantic gaps in v1:
   - consumers added after history see nothing until backfill (M8);
   - an effect can reach a view before its cause until causal holds land (M10);
   - hot view keys fan in (partition them; the M8 merge warns);
   - the 8 MB DO SQLite row limit and an object's 10 GB: guarded since M6 (`TooLarge`, the storage budget, the
     archive), but each object's throughput still bounds a hot key;
   - names are forever (rename = orphaned objects; class renames in M17).
5. rusqlite vs DO SQLite parity (no `BEGIN`, limited `PRAGMA`) — vanilla SQL, conformance on both.
6. Ordering machinery (M6, M8, M10, M13):
   - Held deliveries add latency whenever a cause is late.
   - A dead-lettered cause dead-letters whatever waits on it.
   - A long chain of reactions can exceed the 512-mark cap and lose its guarantee.
   - HLC stamps depend on bounded drift: a far-future stamp is refused from clients and logged internally.

   The explorer checks the guarantees; metrics report hold times.

## Alchemy files to consult while implementing
- `packages/domain/src/Platform.ts` (HandleInput/Handled/Delivery/receipt contracts, Kit/Store split)
- `packages/domain/src/DurableObjects.ts` (commitOnce ~1502, persist ~1632, outbox queue/drain ~642-784, view ~2519, policy ~3024)
- `packages/domain/src/Kernel.ts` (commitOf ~1222, fanOut ~984, validation ~339), `Story.ts` (make ~1250, settle ~1419)
- `packages/alchemy/src/Provider.ts`, `Plan.ts`, `Apply.ts`, `State/LocalState.ts`, `Output.ts`
- `packages/cloudflare/src/Workers/WorkerProvider.ts` (putWorkerScript ~961, DO migrations ~3356, ~6297)
- Roadmap:
  - domain (`packages/domain/src/`):
    - `Backfill.ts` and `CatchUp.ts` (directory, runs, scanners, cursors);
    - `Compaction.ts`;
    - `Decision.ts` and `TwoPhase.ts`;
    - `Saga.ts`;
    - `Vault.ts`, `KeyWrap.ts`, `RootKeyWrap.ts` and `Rewrite.ts`;
    - `Watch.ts`;
    - `Projection.ts` and `ExternalSystem.ts` (M15).
  - IaC:
    - `packages/alchemy/src/State/StateEncryption.ts` and `PassphraseEncryption.ts`;
    - `State/BucketState.ts` (leases);
    - `Ref.ts` and `Output.ts` (~604–874, stack refs);
    - `Apply.ts` (~394–428, persisted outputs);
    - `Drift.ts` and `AdoptPolicy.ts`;
    - `packages/cloudflare/src/StateStore/` and `SecretsStore/`;
    - `R2/Bucket.ts`;
    - `packages/infisical/src/SecretsProvider.ts`.
