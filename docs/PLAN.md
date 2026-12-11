# Plan: Crucible — a Rust DDD / CQRS / Event-Sourcing framework for Cloudflare (Alchemy-inspired)

## Context
Build a Rust framework, inspired by Alchemy v2 (TS/Effect, cloned read-only at `/Users/nickfisher/dev/opensource/alchemy`),
for domain-driven backends using CQRS + Event Sourcing on Cloudflare: Workers serve APIs, Durable Objects (DOs) act as
aggregates/actors, plus an Alchemy-equivalent Infrastructure-as-Code layer. Working dir
`/Users/nickfisher/dev/opensource/cqrs-es-workers` is empty and not yet a git repo.

### Decisions made with the user
- **Name:** `crucible` (crate prefix `crucible-`; check crates.io availability before publishing).
- **Portability:** platform-agnostic core + in-memory runtime for tests + Cloudflare adapter crate.
- **IaC:** native Rust Resource/Provider engine (state, diff, apply) calling the Cloudflare REST API directly; wrangler
  used only for local `dev`. Phased: Worker script (+ DO class), D1, Queue first.
- **API style:** plain traits + enums at the core; derive macros layered on once the traits are stable.
- **Cloudflare account:** user will export `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID` for real-account checks.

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
  crucible-core          [wasm+native] domain traits, Envelope, Model builder + validation, type-erased JSON
                                       Kits, fan-out, canonical-JSON fingerprint, Manifest. No async, no I/O.
  crucible-bindings      [wasm+native] Binding<K> phantom-typed binding names (D1, Queue<M>, Kv, Secret). Zero deps.
  crucible-host          [wasm+native] the object protocol over a sync `SqlConn` trait: schema, commit, receive,
                                       drain planning, jobs, wire types; async Domain client trait (?Send).
  crucible-memory        [native]      rusqlite `:memory:` SqlConn, deterministic single-threaded scheduler, Story DSL.
  crucible-conformance   [native]      scenario suite run against memory AND over HTTP (wrangler dev / deployed).
  crucible-cloudflare    [wasm]        SqlConn over worker::SqlStorage, transactionSync shim, Host (DO),
                                       fetch transport, alarm drain, typed Client, export_model! macro.
  crucible-iac           [native]      Resource/Provider, Input/Output, graph, plan/apply, StateStore, CLI `run()`.
  crucible-iac-cloudflare[native]      reqwest CF client; WorkerScript (+ workers.dev), D1Database, Queue, QueueConsumer;
                                       DomainWorker composite (worker-build + Manifest).
  crucible-macros        [M5]          derive(Event), #[command], #[aggregate] over the stable traits.
examples/bank/
  bank-domain  (lib, wasm+native)  model(), binding consts, stories as #[test]
  bank-worker  (cdylib, wasm)      export_model!, HTTP routes
  bank-infra   (bin, native)       stack program calling crucible_iac::run
  bank-e2e     (native tests)      HTTP conformance against $BANK_URL (#[ignore] by default)
spikes/        (excluded from workspace)
```
Dependency direction: `core ← host ← {memory, cloudflare}`; `bindings ← {core, cloudflare, iac-cloudflare}`;
`iac ← iac-cloudflare → core` (Manifest only). IaC crates never depend on host/cloudflare. `worker` sits under
`[target.'cfg(target_arch = "wasm32")'.dependencies]`.

**Key refinement over Alchemy:** commit/deliver/drain logic is written once in `crucible-host` against a tiny sync
`SqlConn` trait, implemented by rusqlite (tests) and DO SQLite (prod), so stories and conformance tests run the exact
SQL production runs. (Alchemy keeps separate InMemory and DurableObjects implementations of its Platform.)

### Core API sketch (`crucible-core`)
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

### Cloudflare runtime (`crucible-cloudflare`)
- **Export:** `#[durable_object]` can't wrap a generic, so a `macro_rules!` expands in the user crate:
  `crucible_cloudflare::export_model!(class = BankDomain, model = bank_domain::model);` → a struct holding a
  non-generic `Host` (model cached in a `thread_local!` `OnceCell`) delegating `fetch`/`alarm`. User crate depends on
  `worker` directly (macro paths).
- **One multiplexed DO class per model** (Alchemy's approach). Object names `Bank.agg:Account/a-1`,
  `Bank.view:AccountSummary/a-1`, `Bank.policy:WelcomeBonus/a-1`; identity read from `state.id().name()` (works
  for `get_by_name` ids, S0.1), recorded on first touch and asserted.
- **Per-object SQLite tables:** `crucible_meta` (kind, name, key, version, state, state_rev, schema),
  `crucible_events` (seq PK, kind, rev, payload, meta, command_id, at), `crucible_receipts` (command_id PK,
  fingerprint, first/last seq, reply, token), `crucible_outbox` (id, target, body, attempts, next_at; index on
  target,id), `crucible_checkpoints` (source PK, seq), `crucible_inbox` (views; enables local rebuild),
  `crucible_jobs` (alarm multiplex), `crucible_dead` (dead letters).
- **Atomic commit (one sync section, no `.await`):** receipt check (same fingerprint → stored receipt; different →
  `CommandIdReused`) → load meta (refold if `state_rev` changed) → `kit.handle` (rejection ⇒ return, nothing
  written) → insert events → `UPDATE meta … WHERE version = ?old` (fence) → receipt + outbox rows → upsert drain
  job + raw (non-awaited) `setAlarm(now)`, all inside `transactionSync` called via `js_sys` (validated in S0.2:
  commit, rollback on `Err`, rollback on panic, alarm rolled back with the tx). Implicit write coalescing is **not**
  a fallback: it persists partial writes on `Err`/panic.
- **Panics (S0.2):** a panic is a wasm trap that kills wasm-bindgen-futures' queue, so the request never responds
  (>150 s in prod); the shim re-initialises the instance on the next call. So: the Worker front races every DO call
  against a timeout (→ 503); crucible crates deny `unwrap`/`expect`/`panic`/indexing via clippy; a logging panic
  hook; documented "decide/evolve must not panic"; `worker-build --panic-unwind` (nightly) evaluated in M6.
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

### IaC engine (`crucible-iac`, native, tokio)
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
- `Input<T> = Value(T) | Ref(Expr)`; refs serialise as `{"$crucible":{"ref":{fqn,path}}}` sentinels; a JSON walk
  yields DAG edges; `Handle<R>` exposes typed outputs (e.g. `db.id() -> Output<String>`).
- Plan: run stack closure → lock + load state → diff (values from a changing upstream reach the diff as unknown
  refs; the apply re-diffs and may do less than planned, never more) → orphan rows become Deletes. Provider registry keyed by `TYPE`, so `destroy` works from state alone.
- Apply: one task per node waiting on upstream; write-ahead statuses `Creating/Updating/Replacing/Deleting` with
  `old` snapshot → provider call → `Created`; replace = create-before-delete with a GC node after downstream updates.
- State: `trait StateStore { lock, list, put, delete }`; `LocalFileStore` at
  `.crucible/state/{stack}/{stage}/{fqn}.json` (tmp+rename) with an O_EXCL lock file (Alchemy has no local lock).
  `Secret<String>` stores only a hash in state; value read from env and uploaded as `secret_text`.
- Physical names `{stack}-{stage}-{id}-{base32(instance_id)[..8]}` (≤63 chars); Workers tagged
  `crucible:stack/stage/fqn`. CLI is a library: `crucible_iac::run(|stack| …)` →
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

**M1: core + host + memory + stories (native)** — ✅ done 2026-12-09. `crucible-core`, `crucible-host`,
`crucible-memory`, `crucible-conformance`, `examples/bank/bank-domain`; 35 tests, clippy `-D warnings` clean, core/host/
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

**M2: Cloudflare runtime, local** — ✅ done 2026-12-10. `crucible-cloudflare`
(`export_model!`, DO SQLite `SqlConn`, `transactionSync` shim arming alarms in the same transaction, object host with
an alarm-driven drain, typed `Client`, generic HTTP `Router`, `Config` from Worker vars), the conformance fixture as a
Worker (`crates/crucible-conformance/worker`) with an HTTP `Driver`, `bank-worker` and `bank-e2e`.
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
  outcome; `GET /view/{view}/{key}`; `/_crucible/*` admin routes are opt-in (tests, operators).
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

**M3: IaC engine with a fake in-memory provider** — ✅ done 2026-12-10. `crucible-iac`: `Resource`/`Provider`,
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

**M4: Cloudflare providers + real deploy** — ✅ done 2026-12-10. `crucible-iac-cloudflare`: an `Api` over a `Transport`
seam (envelope unwrapping, pagination, retries of 429/5xx/no answer with jittered backoff and `Retry-After`; paths are
account-relative so the account id never reaches an error), providers for `WorkerScript`, `D1Database`, `Queue` and
`QueueConsumer`, `Bundle` (reads worker-build 0.9 output) and `DomainWorker` (a model's Worker from its manifest).
`crucible-iac` gained `Secret` and `Stack::error`. `bank-infra` deploys the bank.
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
- Typed binding consts (`Binding<K>`, `crucible-bindings`) are deferred to M5; bindings are strings for now.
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
  are tagged `crucible:stack:{s}` and `crucible:stage:{st}` for it).

**M5: macros, projections, queues, tokens, retention, `dev`** — ✅ done 2026-12-11.
- `crucible-macros`: `#[derive(Event)]` (`#[event(rev = N)]`, per-variant `#[event(kind = "…")]`), `#[derive(Command)]`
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
  `Queued<M>{id, body, correlation_id}`; `crucible_cloudflare::consume` acks each message on `Ok`, retries it on
  `Err`, and logs and acks one that does not decode. Queues deliver at least once, so consumers dedupe by `id`.
- D1 projections: `ProjectionOf<A>::project(&Envelope, &mut Sql)` computes statements at commit (pure, like
  `decide`); they travel through the outbox to lane `d1:LEDGER`. `crucible_host::projections::apply_lane` sends one D1
  batch: create `crucible_projections` if needed, then per event a fence and its statements. The fence upserts
  `(projection, stream) → seq = CASE WHEN excluded.seq > seq THEN excluded.seq END` into a `NOT NULL` column, so an
  event already applied makes the whole batch fail and roll back; the lane then reads the checkpoints, drops the
  duplicates and applies the rest one at a time. Projection SQL need not be idempotent. The same code runs on rusqlite
  in stories and on D1.
- Migrations: `Migration{name, sql}`, embedded with `crucible_core::migrations!(dir, files…)`.
  `D1Database::migrations` applies the new ones in order through the query API, each in one request with its
  `INSERT INTO d1_migrations`, which is wrangler's table, so `wrangler d1 migrations apply` agrees about what ran.
- Consistency tokens: a receipt carries a `ct1.` token listing the view marks `(view, key, source, seq)` its commit
  reached. `GET /view/V/k?after=TOKEN` waits up to `CRUCIBLE_READ_WAIT_MS` and answers 200 once the view has caught
  up, 202 with the current state if not, and 400 for a malformed token; `Client` reads take the token too.
- Receipt retention: `Limits.receipt_retention` (default 30 days, `CRUCIBLE_RECEIPT_RETENTION_MS`). A `prune` job in
  `crucible_jobs` deletes up to 5,000 expired receipts per drain and reschedules itself for when the oldest expires.
- `dev`: `crucible_iac_cloudflare::run` adds a `dev` command to `crucible_iac::run`. It runs the stack program on a
  stack that says `is_dev()` and renders `.crucible/dev/{stage}/wrangler.jsonc` from what it declares: main module,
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
  - on local D1, a stale fence fails with `NOT NULL constraint failed: crucible_projections.seq`, the error
    `apply_lane` looks for.
- Real account:
  - `deploy` makes 4 creates (D1 with both migrations, queue, Worker, consumer) in ~11 s, build included.
  - Bank e2e passes 6/6 in ~5 s. It covers the ledger listing accounts, a large withdrawal's alert recorded once
    through the real queue and consumer, and a read after the receipt's token. A request without the key gets 401.
  - Queried directly, the remote D1 shows `d1_migrations` holding both files, `crucible_projections` covering all 14
    account streams (35 events), and one alert row.
  - A redeploy plans "No changes (4 unchanged)".
  - `destroy` makes 4 deletes in ~9 s, leaving no scripts, databases or queues with the stack's prefix.

Decisions and deviations:
- **Bindings live in `crucible-core`**, not a `crucible-bindings` crate: the model names them (its manifest lists the
  bindings it needs), so core needs them anyway.
- Object schema v2 adds the receipt's token column. Objects at v1 upgrade in place on first touch; a newer schema is
  refused.
- View reads report `Versioned.caught_up`. The read wait defaults to 5 s (`CRUCIBLE_READ_WAIT_MS`) and is capped at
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
  Projections have no read API: the app queries its database (`crucible_cloudflare::query`).
- Migrations are props of `D1Database`, so plans and state show them and a new one is an update. The table is
  wrangler's, so the two tools interoperate.
- Macros are re-exported from core under its default `macros` feature (`extern crate self as crucible_core` lets the
  expansions work inside core too).
- `dev` renders one Worker per run (`--worker` picks among several). Local resource names are
  `{stack}-{stage}-{fqn}`; local state lives in `.crucible/dev/{stage}/state`. `Stack::for_dev` / `is_dev()` lets a
  program drop deploy-only requirements (the bank's access key) and use fast retries.
- `Manifest.projections` was added (`serde(default)`). The async `Domain` client trait is deferred again, to M6.
- Known limits:
  - A projection added after history exists sees only new events (backfill is M6, as for views and policies).
  - A migration dropped from the list stays applied; nothing is reverted.
  - Queue consumers must dedupe by `id` themselves.
  - Projection batches are capped by the lane's 128 rows, not by D1's statement or size limits.

**M6 (backlog):** upcaster registry, durable timers/scheduled commands via `crucible_jobs`, sagas/process managers,
backfill for consumers added after history exists, multi-aggregate Decisions (2PC), WebSocket live views
(hibernation), crypto-shredding, drift/adopt, remote state store on a DO, interleaving explorer for stories.

## Verification
- Phase 0: the curl/assert scripts per spike, run under `npx wrangler@4 dev` and (S0.2, S0.4) on the real account;
  findings recorded in `spikes/FINDINGS.md`, plan adjusted before M1.
- M1: `cargo test -p crucible-core -p crucible-host -p crucible-memory -p crucible-conformance -p bank-domain`;
  `cargo build -p bank-domain --target wasm32-unknown-unknown`;
  `cargo tree -p crucible-core -e normal --target wasm32-unknown-unknown | grep -E 'tokio|mio|getrandom'` is empty.
- M2: `npx wrangler@4 dev` then `BANK_URL=http://localhost:8787 cargo test -p bank-e2e -- --ignored`.
- M3: `cargo test -p crucible-iac`.
- M4: `cargo run -p bank-infra -- deploy --stage $USER` prints URL →
  `BANK_URL=<url> cargo test -p bank-e2e -- --ignored` → redeploy shows `0 to change` → a code change shows exactly
  one Worker update → `destroy --yes` → API lists no scripts/D1/queues with the stack prefix.

## Top risks
1. ~~`transactionSync` rollback semantics on wasm trap~~ — retired by S0.2 (rolls back; instance recovers).
2. Panics: handled by building Workers with `--panic-unwind` (500 + rollback). Residual risks: a floating nightly
   (worker-build hardcodes `nightly`), and abort builds still trap (documented in `crucible-cloudflare`).
3. ~~`#[durable_object]` path hygiene~~ retired by S0.1; `worker-build` output drift remains (pin 0.9.x).
4. Semantic gaps in v1: consumers added after history see nothing until backfill (M6); hot view keys fan-in;
   ~2 MB DO SQLite row cap on state blobs (enforce at commit); names are forever (rename = orphaned objects).
5. rusqlite vs DO SQLite parity (no `BEGIN`, limited `PRAGMA`) — vanilla SQL, conformance on both.

## Alchemy files to consult while implementing
- `packages/domain/src/Platform.ts` (HandleInput/Handled/Delivery/receipt contracts, Kit/Store split)
- `packages/domain/src/DurableObjects.ts` (commitOnce ~1502, persist ~1632, outbox queue/drain ~642-784, view ~2519, policy ~3024)
- `packages/domain/src/Kernel.ts` (commitOf ~1222, fanOut ~984, validation ~339), `Story.ts` (make ~1250, settle ~1419)
- `packages/alchemy/src/Provider.ts`, `Plan.ts`, `Apply.ts`, `State/LocalState.ts`, `Output.ts`
- `packages/cloudflare/src/Workers/WorkerProvider.ts` (putWorkerScript ~961, DO migrations ~3356, ~6297)
