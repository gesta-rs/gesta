# gesta

Gesta is a Rust framework for domain-driven backends built with CQRS and event sourcing, running on
Cloudflare. A model's aggregates, views and policies live in Durable Objects, one SQLite database each;
Workers serve the HTTP API; and a native Rust infrastructure-as-code engine deploys it all through the
Cloudflare REST API. It is inspired by [Alchemy](https://alchemy.run) (TypeScript and Effect), whose
design we borrow from where it fits and depart from where Rust or our guarantees call for it.

The same object protocol runs on Durable Object SQLite in production and on rusqlite in tests, so
stories and conformance tests exercise the exact SQL production runs.

Decisions and roadmap: [`docs/PLAN.md`](docs/PLAN.md). Each finished milestone's record:
[`docs/milestones/`](docs/milestones/). User docs: the site in [`website/`](website/).

# Concepts

**Domain** (`gesta-core`, `gesta-host`):

- **Model**: the domain's aggregates, views, policies and projections, and the bindings they use.
  Built with `Model::builder`, which reports every definition error at once.
- **Object**: one instance of an aggregate, view or policy, hosted by one Durable Object with its own
  SQLite database. Named `{Model}.{agg|view|policy}:{Name}/{key}`.
- **Aggregate**: the consistency boundary. `decide` turns a command into events (or a rejection);
  `evolve` folds an event into state. Both are pure and synchronous.
- **Event**: a fact, stored forever with its `kind` and `rev`. **Command**: a request, with a typed
  reply and rejection. A rejection is never stored.
- **View**: state built from events, keyed by `keys`. It keeps an **inbox** of what it applied, so it
  can be rebuilt. **Policy**: reacts to events by sending commands or enqueuing messages.
- **Projection**: SQL computed at commit (pure, like `decide`) and applied exactly once to D1, or to
  Postgres through Hyperdrive (`type Database = Postgres`, `SETUP` run when a table is missing).
- **Handler projection**: a projection the model declares (`.handler::<H>()`, its sources and
  `batch`) and the platform writes, through an async `HandlerOf<A>` (`write`, `rewrite`) handed to
  `export_model!` or `Memory::with_handlers`. At least once, in order per stream, each entry keyed
  `{projection}/{stream}/{seq}`. `HttpHandler` posts batches over `Fetch`.
- **Sink lane**: a handler projection's lane, `sink:{name}`, beside `d1:` and `pg:` lanes. A
  refusal narrows it to one entry per call; after `max_attempts` the entry is dead-lettered and
  the lane **stops** until a replay (fresh attempts, dead letter dropped) or a skip (dead letter
  kept). An unavailable store or database counts no attempt.
- **Breaker**: a `d1:` or `pg:` lane's guard: three dead letters in a row open it, and it
  dead-letters nothing more until a batch applies. `gesta_lanes` keeps it and a lane's stop. A
  rewrite's batch is never dead-lettered: out of attempts, it opens the breaker and waits, made
  again by the deployed handler at each try.
- **Status object**: `{Model}.proj:{Name}/status`, the stopped lanes and open breakers of one
  projection, reported by sources through their outboxes; `projection status|replay|skip`.
- **Binding**: a typed name (`Binding<Sqlite>`, `Binding<Postgres>`, `Binding<Queue<M>>`,
  `Binding<BlobStore>`, `Binding<Secret>`) shared by the domain, the Worker and the deployment.
  The target supplies resources. Manifest spellings and lane names stay compatible with 0.5.
- **Receipt**: what an accepted command returns; resending a command id returns the same receipt.
  **Consistency token**: carried by a receipt; a read after it waits until the views it reached
  caught up.
- **Outbox** and **lanes**: each commit writes what it must deliver; the alarm drains it, one lane
  per target, in order, retried with backoff and dead-lettered after `max_attempts`.
- **Stamp** (HLC): a causal timestamp on every event; a cause always has a smaller stamp than its
  effect.
- **Revision**: `STATE_REV` (an aggregate's state shape) or a view's `REV`. A bump **refolds** state
  from history. **Upcaster**: turns a stored event of an older `rev` into the current shape on read.
- **Archive**: old history sealed into **segments** in R2 and read back for refolds and history reads.
- **Storage budget**: the bytes an object may use; at it, writes are refused with 507 until
  archiving makes room.
- **Backfill**: filling a view or projection added after history exists. Each aggregate instance
  keeps a **catch-up cursor** per consumer: lagging (its history is being discovered), holding
  (live events wait for a merge) or live. Projections and `keyed_by_source()` views stream
  history; other views **merge** it, in `(stamp, stream, seq)` order.
- **Directory**: a tree of objects per aggregate type that every instance lists itself in. A
  consumer's **run** walks it in passes until every instance has delivered its history. A walk
  skips a child that answered `empty` until it announces itself (`Occupied`), and the parent then
  replays the passes it skipped.
- **Explorer**: runs a scenario in memory under every schedule within bounds, and checks each.
- **Saga**: a process at a key that an event starts. It keeps state, sends commands, hears each
  one's reply or rejection once, sets timers, and finishes. **Timer**: a named, durable wake-up an
  aggregate, policy or saga sets; it fires once. Timers and a saga's outcomes run as **local
  steps**, each a lane of the object's own outbox (`~timer:{key}`, `~local`).
- **Mark**: a cause a message carries: a view key or projection that must have applied
  `(source, seq)` first. A view key **parks** an event until its causes are applied (15 minutes at
  most); a projection's batch waits for them.
- **Decision**: one command decided against several aggregate instances (`involves`, at most 16),
  recording events on each; every event commits or none does. Clients (`DomainExt::decide`),
  policies (`Effects::decide`) and sagas (`Steps::decide`) send one. The **primary** is the
  involved instance whose name sorts first: it reads the others, decides, holds the attempt in
  `gesta_decisions` and commits; its local commit is the commit point. Each other instance is a
  **participant**: its prepare keeps an **intent** (`gesta_intents`) until the outcome reaches it
  in lane `decide:{participant}`. A held instance refuses commands and other decisions with 503
  `Held`.
- **Group**: a decision's events that reach one ordered view key. The key parks the members
  (`gesta_grouped`) until all have arrived, then applies them in one transaction, so a read never
  shows part of a decision.
- **Client**: code outside the objects reaches them through `Domain` (`Memory`, the Worker's
  `Client`, `gesta-client`'s `Http`) and its typed calls, `DomainExt`.
- **Watch**: a WebSocket to a view key or an aggregate instance, held by its object. It sends
  **frames**: `state` (the target's state after a change), `events` (a page of its log, archived
  segments included) and `live` (the replay reached the end). Its **cursor** is what the watcher has
  received (`{rev}.{version}.{rewrites}`, or a position); a watch opened from it resumes without a
  gap. Frames are at least once, and every watcher drops the ones its cursor covers. The **push
  pass** runs after every committed transaction that wrote: it plans each socket's frames from the
  object's **point** (`rev`, `version`, `rewrites`) and its attachment, which holds the cursor, so
  a watch writes no rows and survives hibernation. A socket closes with `4001` at
  `GESTA_WATCH_MAX_AGE_MS`, and the client resumes. `Watch` and `Watcher` sit beside `Domain`, implemented by `Memory` and `Http`. Over
  HTTP, an aggregate's watch needs the router's `watch_aggregates` hook and a view key's events
  watch its `watch_view_events` hook; a view key's state watch needs none.
- **Sealed value**: personal data in a `Sealed<T>` field. A client sends it `plain`; the aggregate's
  object seals it at **ingress**, before `decide`, into a **box**, and every copy afterwards is that
  box. Domain code sees only boxes, and a commit that would store a plain value fails (the
  **backstop**). A client may never send a box.
- **Subject**: whose key seals a value. A **named subject** (`s:{id}`, a person or tenant) keeps its
  **data key** in a **key object**, `{Model}.key:s/{subject}`; an aggregate's **own subject**
  (`o:{object}`) keeps its key in the aggregate's SQLite. The **vault**'s **root key** wraps every
  data key; older roots still unwrap.
- **Forget**: delete a subject's data key and keep a **tombstone**, for good (`Domain::forget`,
  `Effects::forget`, `Cx::forget_self`). Every box stays where it is and no longer opens; sealing
  under the subject again is refused with 410. **Reveal**: open boxes outside domain code, always
  asking the key's holder.
- **Rewrite**: a declared, pure handler (`Rewrite`) that keeps, replaces or drops each stored event
  of one aggregate instance, to erase data, never to change a shape. The instance rewrites its rows
  and archived segments, then every copy its events reached: outbox and held rows, dead letters,
  view keys' inboxes, parked and merge rows, and D1 rows through each projection's `RewriteOf`
  handler. Until it ends, the instance refuses commands and decisions with 503 `Rewriting` and
  answers reads with its old state. Policies and sagas are not told. A replacement must reach the
  same view keys as its event (`RewriteMovesEvent`). While a consumer that may hold copies is **out
  of reach** (the build does not declare it, and has not retired it), a rewrite is refused with 503
  `Undeclared` before anything changes, and one that is running stops, failed. What tells a consumer
  of a rewrite is never dead-lettered for want of a build that declares it.
- **Compaction**: a declared, pure handler (`Compaction`) that replaces an aggregate instance's
  history with a **roll-up**, events that rebuild its state, refused if they do not (422). The state
  is the fold of the events after the **base**. The `compact` job hands each older page to the
  **keeper** (async, the platform's, like a handler), then removes it and raises the **floor**, never
  past what a route has been sent. Consumers that heard the events never hear the roll-up; one added
  later starts from it.
- **Holder** and **recall**: a consumer with copies of events an instance removed (`gesta_holders`),
  and what a rewrite or delete sends each: the rewrite itself, to run over its own copies. SQL
  projections answer with `RecallOf`, handlers with `RecallHandlerOf`, the keeper with `recall`. A
  recall to a view key or the keeper is never dead-lettered.
- **Relay**: an object that holds watchers' sockets for one view key (`relays(n)`), sent the key's
  state after each change (a **push**). It has no tables.
- **Split view**: a view whose key's events are spread by source over `p` **partitions**
  (`split(p)`, fixed by the first deploy), each a view key in every respect. Each **reports** its
  state to the **root**, the key's own object, which combines them (`Combine`). Reads, tokens and
  watches name the key.
- **Standing** and **followers** (`gesta_host::follow`): what a push or report carries, and who is
  sent one. One send at a time each, the latest standing, retried until taken.
- **Dropped event**: what a rewrite's `Drop` leaves: the row keeps its `seq` and meta, with kind
  `$gesta:dropped`, revision 0 and a `null` payload. Folds and consumers skip it, so versions,
  marks, groups and segment ranges hold.
- **Delete**: the built-in rewrite `$delete` of a `.deletable()` aggregate. It drops every event at
  or below a **floor** (no rows, no segments), resets the state to `initial()`, removes timers,
  **blanks** receipts (the command id stays for the retention window, so a resend applies nothing:
  410 `ReceiptDeleted`) and forgets the own subject; the version stays. One that stops keeps all of
  it. Every delete's batches to a SQL projection share one fence (`~delete`), so an event drops there once.
- **Rewrite run**: one rewrite of every instance of a type, a pass down the directory
  (`{Model}.run:rewrite/{Rewrite}.{run}`), started by `POST /_gesta/rewrite/{rewrite}?run=` or
  `rewrite start`. Each instance rewrites under the reserved id `~run:{Rewrite}.{run}`.
- **Table group**: tables an object creates together. A kind's eager groups come at its first write,
  each lazy group before the first write to it (`Object::ensure`), and a read of an absent group
  finds nothing. A new table joins a group in `schema.rs`.
- **Generation**: an archived segment is never changed in place. A rewrite writes the next
  generation's key (`….g{n}.jsonl`), swaps it into `gesta_segments`, and queues the old key in
  `gesta_garbage`, deleted once R2 confirms.

**Infrastructure** (`gesta-iac`, `gesta-iac-*`):

- **Resource**: a type of thing deployed, with **props** (desired state) and **attrs** (what the cloud
  reports). **Provider**: implements `diff`, `reconcile` and `delete` for one resource type.
- **Stack**: the resources a program declares; references between them (`Input::Ref`) are the
  dependency graph. **Stage**: one deployed copy of a stack (`dev`, `prod`, `$USER`).
- **Instance id**: stable across updates, new on a replace; part of the **physical name**
  `{stack}-{stage}-{id}-{instance}`.
- **Stable attrs**: attrs an update never changes, so plans can resolve references to them.
- **Plan ceiling**: a deploy may do less than its plan showed, never more.
- **Detail**: a line a provider prints under a plan step (`Provider::details`). One that
  `destroys` deletes data for good: protect refuses it, and the apply refuses one the plan did not
  show.
- **Recorded reference**: `Handle::recorded(path)`, an attribute as state held it before the run.
  It adds no dependency, so two resources can name each other; `Stack::handle` names one declared
  later.
- **Tombstone**: an `exports` entry for a Durable Object class that is not live (renamed, deleted,
  transferred). A Worker records it in `class_records` and sends it on every upload until
  Cloudflare reports it removable.
- **Secret source**: where `stack.secret(key)` looks (env, dotenv, a command, Infisical,
  HashiCorp Vault, AWS Secrets Manager); a run asks its sources in order, and the first that holds
  the key wins.
- **Write-ahead state**: each resource's row is written before every provider call, so an
  interrupted run resumes.
- **Removal policy**: each row's `destroy`, `protect` or `retain`. A protected resource is never
  deleted or replaced; a retained one is **forgotten** (its row removed, the resource left in the
  cloud) where it would be deleted.
- **Read**: a provider's look at a resource without changing it: its attrs as the cloud reports
  them, or `Gone`, and an **owner** (`Ours`, `Unmarked`, `Other`) from its **markers** (a Worker's
  `gesta:*` tags, a store secret's comment; for a route or a custom domain, the Worker it points at). A read right after a deploy equals the stored attrs.
- **Drift**: what a read reports that differs from the stored attrs. `drift` reports it; `deploy
  --refresh` repairs it through an ordinary plan.
- **Adopt**: take over a resource found under a declared resource's name. Markers that name the
  stage adopt without a flag; anything else needs `--adopt`.
- **Zone**: a domain the account holds on Cloudflare. A `Route` or a `CustomDomain` lives in one,
  found by its name and never created. Messages name a zone, never its id.
- **Nuke**: delete what one stage made without the program, found by markers, by names of its
  derived shape and by state (the line's **evidence**); a dry run unless `--yes`.
- **Sealed state**: a stage's rows encrypted under its **data key**, each opening only as itself.
  The **keyring** (`.keyring.json`) holds the data key wrapped by each **key-encryption key**: a
  state key, a passphrase or a key service's key.
- **Key service**: AWS KMS, Google Cloud KMS or HashiCorp Vault Transit, as a `KeyService`
  (`Runner::key_wrappers`). `Kms` makes a `KeyWrapper` of it and holds every rule of trust. A run
  asks only the key its program names, never the one a keyring names.
- **Store**: where a stage's state lives, chosen by `--state`, `GESTA_STATE` or
  `Runner::state`: `local` (files), `cloudflare[:NAME]` (the account's **state Worker**,
  `gesta-state[-NAME]`, one Durable Object per stage) or a state Worker's URL. `state migrate`
  moves a stage and leaves a **moved marker** that refuses runs against the old store.
- **Lease**: a remote stage's lock, 60 s, renewed by a heartbeat thread. Its **fencing token** is a
  per-stage counter; the store refuses a write carrying any other.
- **Version log**: an entry per remote write, in the write's transaction, kept `history_days`
  (30) plus each row's **baseline**. `state history`; `state restore --to SEQ`.
- **Outputs record**: a stage's outputs as its last fully successful deploy resolved them, sealed.
  A **stack reference** (`stack.reference(stack, stage).output::<T>(path)`) reads it at plan time.

# Repository map

| Path | Target | Job |
|---|---|---|
| `crates/gesta-core` | wasm + native | Domain traits, `Model` builder, bindings, upcasters, stamps. No I/O, no async. |
| `crates/gesta-macros` | native (proc macro) | `#[derive(Event)]`, `#[derive(Command)]`, `#[aggregate]`, re-exported by core. |
| `crates/gesta-host` | wasm + native | The object protocol over a sync `SqlConn`: commits, receipts, outbox, delivery, archive, refold, tokens, sealing and keys, rewrites and deletes. |
| `crates/gesta-memory` | native | rusqlite `SqlConn`, a deterministic scheduler with faults and crashes, the Story DSL, the explorer, `FakeEndpoint`, and Postgres through testcontainers (feature `postgres`). |
| `crates/gesta-client` | native | `Http`: the `Domain` calls and admin routes over HTTP to a Worker, and watches over WebSockets (`HttpWatcher`, on tokio-tungstenite). |
| `crates/gesta-conformance` | native (+ `worker/` for wasm) | The scenarios every platform must pass, run in memory and over HTTP. |
| `crates/gesta-cloudflare` | wasm | Durable Object host, `transactionSync` shim, alarm drain, `Client`, `Router`, `export_model!`. |
| `crates/gesta-iac-cloudflare` | native | Generic Cloudflare providers, Worker builds, `dev` and `usage`. |
| `crates/gesta-deploy` | native | Logical capability checks and application admin commands over HTTP. |
| `crates/gesta-deploy-cloudflare` | native | `DomainWorker`, guarded deployment, model `dev`, endpoint discovery and inventory. |
| `crates/gesta-sqlite-migrations` | wasm + native | Migration files, name checks and SQLite tracking SQL. |
| `crates/gesta-state` | wasm + native | The state store's protocol over a sync `Sql`: leases, fencing tokens, rows, the version log, the index. `server` runs it on rusqlite for tests. |
|`crates/gesta-state-client`|native|The remote `StateStore` client, URL backend, leases and `state list`.|
|`crates/gesta-state-cloudflare`|native|Named store discovery and state Worker deployment and removal.|
| `crates/gesta-state-worker` | wasm | The state Worker: `gesta-state` on Durable Object SQLite. `state init` deploys it. |
| `crates/fake-http` | native | Private: the localhost server the fakes run on. It can lose an answer. Each provider repository has a copy. |
| `examples/bank` | both | The reference app: domain, Worker, infra, ops (stack references), end-to-end tests. Every milestone proves itself on it. |
| `website` | Node + native | The docs site (Starlight); `website/snippets` is the `gesta-docs` crate. |
| `spikes` | — | Experiments outside the workspace: Phase 0's, and M14's hibernatable WebSockets. Findings in `spikes/FINDINGS.md`. |
| `.github/workflows` | — | CI: the offline rung, and the docs site published to GitHub Pages. `provider.yml` is the checks every provider repository calls. |

Dependencies point one way: `core ← host ← {memory, cloudflare, client}`, `core ← deploy ← deploy-cloudflare`,
`iac ← iac-cloudflare ← {deploy-cloudflare, state-cloudflare}` and `state ← {state-worker, state-client}`.
The generic provider and the state backends never depend on the domain or deployment crates.
`core`, `host`, `state`, `sqlite-migrations` and the bank's domain must build for
`wasm32-unknown-unknown` with no tokio, mio or getrandom.

The engine lives in `gesta-rs/gesta-iac`. It owns resources, stacks, plans, write-ahead apply,
state stores and the CLI. Cloudflare and the external providers (`gesta-iac-aws`, `gesta-iac-gcp`,
`gesta-iac-hashicorp-vault` and `gesta-iac-infisical`) use the published engine.

Tests live beside what they test: unit tests in modules, `crates/*/tests/` for suites, the bank's
stories in `bank-domain`, HTTP suites marked `#[ignore]` because they need a running Worker.

# Engineering doctrine

## Domain and runtime

- **Domain functions are pure and synchronous**: `decide`, `evolve`, `keys`, `react`, `project`. No
  clock (use `Cx::now`), no randomness, no I/O. They run inside the commit's transaction.
- **Nothing async enters the commit section.** Durable Object SQL is synchronous and the commit runs in
  `transactionSync`. Work that needs I/O (fetching an archive segment) happens between transactions,
  in bounded, idempotent steps.
- **No panics on the write path.** Library crates deny `unwrap`, `expect`, `panic!` and indexing
  outside tests. Workers build with `worker-build --panic-unwind`, so a panicking `decide` rolls back
  and answers 500 instead of trapping the instance. Document that domain code must not panic.
- **SQL runs on rusqlite and Durable Object SQLite alike**: plain SQLite with `?N` placeholders. No
  `BEGIN`, `PRAGMA`, `ATTACH` or `VACUUM` in shared SQL (Durable Objects refuse them); a platform's
  `SqlConn` supplies what they would (transactions, `database_size`). Prefer one `MIN` or `MAX` per
  subquery: `SELECT MIN(x), MAX(x)` scans the table, a lone `MIN(x)` is one index seek.
- **Integers stored in Durable Object SQLite stay below 2^53**: they reach JavaScript as doubles.
- **Everything a client sends is untrusted**: command ids (the `~` prefix is reserved for policies),
  tokens (capped at 16 KiB and 512 marks), stamps (refused beyond `max_drift`), sizes and counts.
  Validate in shared code (`gesta-host`), never in one platform.
- **Stored history is rewritten only by a declared rewrite or a delete, never to change a shape**,
  and removed only by a delete or a declared compaction. Whatever removes events records who holds
  copies of them, so a later rewrite reaches each.
  Shape changes go through revisions and upcasters; object schema changes bump `SCHEMA_VERSION` and
  upgrade in place on first touch, refusing newer schemas. A rewrite writes a new generation of an
  archived segment, never over the old one.
- **Behaviour that could differ by platform belongs in the conformance suite**, which runs in memory
  and over HTTP against the conformance Worker.
- **Caps fail cleanly before the platform does**: values, messages, commits and storage are checked
  before writing (`TooLarge` → 413, `StorageFull` → 507), never left to fail mid-transaction.

## Crash safety

- Every multi-step operation is **write-ahead and idempotent**: record the intent, take each step so
  that repeating it is harmless, and converge on retry. Examples: archiving (plan, put, seal), refold
  (staged row), IaC apply (status rows before provider calls).
- **Prove it by crashing at every step.** `Memory::crash_at(step, Crash::Before | Crash::After)`
  crashes an object around each background step (every archive and refold transaction, every archive
  write and read); commands and deliveries are covered by rollback and by `Faults` (failed
  deliveries, lost acks). The IaC suites crash the state store at every write and fail every
  provider call before and after it takes effect. Each run must converge to the uncrashed result,
  with nothing duplicated or leaked. A new multi-step operation adds its steps to this machinery.
- **Mutation-check new safety mechanisms**: break the mechanism on purpose, confirm a named test
  fails, restore it, and write the result into the milestone's record.

## Infrastructure providers

Follow Alchemy's reconciler doctrine:

- `reconcile` is **one observe → ensure → sync flow** for create, update and resume alike. Never
  branch the body into "create" and "update". The observe step is `read`, so the two never disagree.
  Observed cloud state is authoritative; stored attrs record what the cloud last reported.
- **Claim before any write**: `reconcile` passes what its read found to `Cx::claim`, which refuses a
  resource that is not the stage's unless the step adopts it. Never upload or write over something
  unclaimed.
- `read` returns attrs in exactly the shape `reconcile` stores. Paths it cannot observe go in
  `UNOBSERVED`. New attr fields are `#[serde(default)]`, so rows written before them still decode.
- `delete` is **idempotent**: a resource that is already gone is success.
- **Eventual consistency is retried with bounded backoff**, and a lost answer to a create is recovered
  by finding the resource by its physical name.
- `diff` returns `Noop`, `Update` or `Replace { delete_first }`. Declare `STABLE_ATTRS`. The apply
  re-diffs with every value known and refuses a step more destructive than planned.
- **Changes that destroy data are refused or explicit**: removing a Durable Object class is refused;
  deleting a non-empty bucket needs `force_destroy`; `Stack::protect` blocks deletes and replaces;
  `nuke` keeps protected and retained resources and non-empty buckets.
- **Physical names are derived** from stack, stage, id and instance id. Never from time or randomness.
- Every provider runs against the fake account in `crates/gesta-iac-cloudflare/tests/providers.rs`
  (which enforces the real API's rules, with fault and crash suites) and in the live test.
- A new public struct or enum of `gesta-iac` that a provider builds or matches is `#[non_exhaustive]`,
  with a constructor, and a new trait method has a default. A break there costs every provider a release.

# Verification ladder

Every milestone climbs all three rungs, and so does any change to runtime or provider behaviour.

**1. Offline**

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p gesta-cloudflare -p bank-worker -p gesta-conformance-worker \
  -p gesta-state -p gesta-state-worker \
  --target wasm32-unknown-unknown --all-targets -- -D warnings
cargo test --workspace
```

Postgres projections' suites need Docker (testcontainers starts `postgres:17-alpine`):

```bash
cargo test -p gesta-memory --features postgres --test postgres
cargo test -p bank-domain --features postgres,gesta-memory/postgres --test postgres
cargo test -p gesta-conformance --features postgres --test memory
```

CI (`.github/workflows/ci.yml`) runs this rung on implementation PRs. It
also clippies `bank-worker` with `late-consumers`, the bank with `sealed-notes` and with `totals`,
whose stories it runs (`cargo test -p bank-domain --features sealed-notes --test rewrites --test
compaction` and `--features totals --test totals`), and the Postgres features, whose suites it runs;
checks that
`core`, `host`, `state` and the bank's domain bring no tokio, mio or getrandom into wasm; and builds
the site. The memory, docs and bank domain suites use `cargo test --profile ci` in separate jobs.
The other workspace tests run independently on the normal test profile.

Require the `verified` check on `main`. A release-only PR may reuse a green base for lint, tests
and the site build. A merge may reuse PR checks only if the tested merge has the same tree and
parents. Missing evidence runs the full suite. Every PR and push to `main` rehearses the packages.
Only a verified push to `main` publishes the freshly built site at https://gesta-rs.github.io/gesta/.
Run CI manually for a full check without deployment. Set the repository variable `CI_NIGHTLY=true`
for a full check at 04:23 UTC each day. The other two rungs stay manual.

**2. Under `wrangler dev`** (local workerd, no credentials)

```bash
(cd crates/gesta-conformance/worker && npx wrangler@4 dev --port 8787)
cargo test -p gesta-conformance --test http -- --ignored

cargo run -p bank-infra -- dev --port 8788
cargo run -p bank-infra -- dev --worker recorder --port 8789   # the Feed's recorder
BANK_URL=http://127.0.0.1:8788 cargo test -p bank-e2e -- --ignored

(cd crates/gesta-state-worker && npx wrangler@4 dev --port 8797 \
  --var GESTA_STATE_TOKEN:$GESTA_STATE_TOKEN)
GESTA_STATE_URL=http://127.0.0.1:8797 cargo test -p gesta-state-client -p gesta-state-cloudflare \
  --test store --test remote \
  -- --ignored --test-threads 1
```

Postgres: start one in Docker and set `BANK_POSTGRES_LOCAL` to its connection string before
`bank-infra dev`, which then builds the bank with its `postgres` feature and binds `PG` through
Hyperdrive; run `bank-e2e` with `--features postgres` to include its Postgres test. The
conformance Worker's Postgres build runs from `wrangler.postgres.toml` (its comments give the
commands), and its suite with `--features postgres`.

Rollbacks: the conformance suite has a scenario that rolls the Worker back past a view, a phase at a
time. `wrangler.rolled-back.toml`'s comments give the commands.

Chaos: add `--var GESTA_FAULT_DELIVER:0.3 --var GESTA_FAULT_ACK:0.3` to `wrangler dev` (after
`--` for `bank-infra dev`); every check must still pass. Scale runs: `crates/gesta-conformance/tests/scale.rs`
(its docs list the `SCALE_*` knobs).

**3. The real account** (needs `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`, and for an unsealed
bank stage `BANK_ACCESS_KEY`, `BANK_VAULT_ROOT` and `BANK_TOKEN_KEY`; read `usage` before and after)

```bash
cargo run -p bank-infra -- deploy --stage <stage> --yes
BANK_URL=<url> cargo test -p bank-e2e -- --ignored
cargo run -p bank-infra -- destroy --stage <stage> --yes
cargo test -p gesta-iac-cloudflare --test live -- --ignored
```

Footguns:

- Set `X_LOCAL_OBSERVABILITY=false` for long or large `wrangler dev` runs: wrangler's local trace store
  grows by hundreds of MB and slows the run several times over.
- Pass the port to `dev` (`bank-infra dev --port 8788`), not after `--`: `dev` already sets one.
- Use `--persist-to <dir>` to keep (or isolate) local state between `wrangler dev` runs.
- `bank-infra dev --worker recorder` builds the bank's Worker too, into the same `build/`: give
  both `dev`s the same `BANK_FEATURES` and `BANK_POSTGRES_LOCAL`, or the last build runs.
- A first deploy's workers.dev URL can answer 404 for a few seconds while the route propagates.

# Cloudflare account safety

- **Touch only what gesta created**: resources whose names start with the stack's
  `{stack}-{stage}-` prefix, routes and custom domains that point at such a Worker, and the state
  Worker `gesta-state[-NAME]` a run deployed. The account holds unrelated Workers, buckets and databases: never modify
  them, and never print their names. `nuke` is scoped to one stage, but without state a colliding
  prefix can list another stage's resources: read its dry run before `--yes`.
- **Never print secrets or identifiers**: not `CLOUDFLARE_API_TOKEN`, not `CLOUDFLARE_ACCOUNT_ID`, not
  the account's workers.dev subdomain (write `<subdomain>`), not a zone's id or name (write
  `<zone>`), not access keys, not `GESTA_STATE_TOKEN`, not a state Worker's URL. Pass a token to `curl`
  on stdin (`curl -K -`), never on the command line.
- **Leave nothing behind**: destroy every stage a run deployed, then list scripts, D1 databases,
  queues, R2 buckets, KV namespaces and custom domains through the REST API, and a zone's routes,
  and confirm none with the prefix remains.
- Run against the real account only as part of an agreed milestone step.
- **The account is on the free plan**: 100,000 Durable Object rows written a day, account-wide, and
  writes are refused for the rest of the day past it. Measure a run under `wrangler dev` first; it
  must fit one day with room to spare (under 50,000 rows). Work that needs more waits for a paid plan.
  `usage` trails by up to an hour and leaves out destroyed stages: read a stage's rows before its
  destroy, and count them against the day yourself.
- Never commit `.env`, `.dev.vars`, access keys or `.gesta/` state.

# Keeping docs current

## Sources of truth

| What | Where | Notes |
|---|---|---|
| API (types, functions, their contracts) | rustdoc in the crates | Published on the site under `/api/` |
| Using gesta: tutorial, concepts, guides, reference, how it works | `website/src/content/docs/` | Starlight pages, `.mdx` |
| Configuration vars, HTTP routes and headers, CLI usage | the code's own docs (`Config`, `Router`, `USAGE`) | Rendered into the reference pages by `gesta-docs` |
| Decisions, platform facts, the milestones to come | `docs/PLAN.md` | Rendered into the site at build time |
| A finished milestone: what shipped, results, decisions, findings, known limits | its record, `docs/milestones/m<N>-<slug>.md` | Rendered into the site at build time |
| Phase 0 findings | `spikes/FINDINGS.md` | Rendered into the site at build time |
| The front door: pitch, status, quick commands | `README.md` | Links into the site; holds no depth of its own |

Never keep a second copy of anything in this table. Link to it, include it, or generate from it.

## Update docs in the same commit as the change

| A change to… | Also update |
|---|---|
| A public type, function or behaviour | its rustdoc; the concept or guide page that explains it |
| A guarantee (ordering, exactly-once, crash safety, limits) | the "How it works" page that states it, and the concept page |
| A `GESTA_*` var | `Config`'s table in `config.rs`, then `UPDATE_DOCS=1 cargo test -p gesta-docs` |
| An HTTP route, header or status | `Router`'s docs (or the header constant's), regenerate, and `reference/status-codes.mdx` |
| A CLI command or flag | the `USAGE` text, regenerate, and the infrastructure page it belongs to |
| A Cloudflare provider (new, or new props) | its page under `reference/providers/`, and the infrastructure pages it affects |
| A provider in its own repository | its README. The site only lists the crate, on the page of what it provides |
| A limit or default | `reference/limits.mdx` and wherever the number is explained |
| Code a page includes by anchor | keep the anchor; if the code's meaning changed, reread the page around it |
| The toolchain or setup | `start/install.mdx` and the README |
| A command of the offline rung | `.github/workflows/ci.yml`, which runs it |
| A finished milestone | its record (results with numbers, decisions and deviations, findings, known limits); its PLAN.md entry, moved to "Milestones done" as two lines that link the record; PLAN.md's decisions, if it made a lasting one; the README's status line |

The roadmap page is generated from PLAN.md's milestone lines (`**M7: Title** — planned.`), and links
a finished one to the record its entry links as `[Record](milestones/m7-slug.md)`; keep both formats.

## Rules for pages

- **Rust comes from compiled code.** Include it with an empty fenced block,
  ```` ```rust snippet="path/from/repo/root.rs#anchor" ```` and mark the region in the file with
  `// ANCHOR: anchor` and `// ANCHOR_END: anchor`. Code the bank does not show goes in
  `website/snippets/tests/<section>.rs`, as tests. Inline Rust is only for fragments that cannot
  compile alone, such as a `diff` of one change.
- **Never edit a generated region** (`{/* generated:begin NAME */}` … `{/* generated:end NAME */}`) or a
  rendered page (`project/plan.md`, `project/roadmap.md`, `project/findings.md`, `project/milestones/`).
  Change the source.
- **Link with absolute paths**: `/concepts/views/`, `/reference/limits/#storage`. The build fails on a
  broken link or anchor. The published site lives under `/gesta/`, and `plugins/base-links.mjs` adds
  that base at build time, so pages still link from the root.
- **Every page has** `title`, `description` and `sidebar.order` in its frontmatter.
- In `.mdx`, `{`, `}` and `<` outside code are syntax: put them in code spans or escape them.

## Checks

```bash
cargo test --workspace                # includes the generated-reference test and the pages' code
(cd website && npm run check)         # fast: every page compiles, every snippet resolves
(cd website && npm run build)         # full: rustdoc, the site, link and anchor validation
```

A change is done when all three pass. `npm run dev` previews the site at http://localhost:4321.
CI builds the site with `SITE_URL=https://gesta-rs.github.io/gesta/`, which serves it under `/gesta/`
and checks the links there; set the same variable to build it that way locally.

# Writing standard

For the docs site, rustdoc, PLAN.md, the milestone records and commit messages alike:

- **Short, declarative sentences.** One idea per paragraph. Say what is true now; history belongs in
  the milestone records.
- **Concrete over abstract**: names, numbers, defaults, status codes. "Refused with 507 until
  archiving makes room", not "handles storage pressure gracefully".
- **No marketing**: no "powerful", "seamless", "blazing". Cut any sentence that restates the code
  above it.
- **Code first**: show the snippet, then explain what it does in prose.
- **Use the glossary's terms** consistently (object, not actor; stamp, not timestamp).
- **Tutorials teach one concept per step**: one `##` heading, one snippet (or `diff`), one short
  explanation. If you write "two things just happened" or a numbered list explaining one snippet,
  split the step. Lists are for recaps and genuinely list-shaped content.

# Milestones and commits

- A milestone is planned in PLAN.md first (why, scope and verification), designed in a spec under
  `docs/superpowers/specs/`, built on a branch named `m<N>-<slug>`, verified up the ladder, and closed
  before merging with its record, `docs/milestones/m<N>-<slug>.md`. PLAN.md keeps the decisions and
  what comes next, never a milestone's results.
- `main` moves only through pull requests on `origin`, the public repository
  `github.com/gesta-rs/gesta`: the crates are released from it. Never commit, merge or push to it
  directly, and never force-push it. Other branches stay local unless asked.
- Commit and push only when asked. A milestone's subject is `M<N>: <summary>`; other subjects are
  short and imperative. The body says what changed and how it was verified.
- The repository is public: commits use a GitHub noreply address as `user.email`, never a personal
  one, and history is scanned for secrets before it is first pushed.

## Pull requests and releases

- A PR names affected crates, changes users will see, API and stored-data compatibility, migration
  steps, and checks run. Call out changes to the minimum Rust version or the Worker toolchain.
- The workspace's public crates share one version and pin each other to it. Require `gesta-iac`
  from crates.io by caret in the workspace and first project. Release engine changes there first.
  Before 1.0, bump the minor for incompatible API, wire or storage changes. Reserve patches for
  compatible fixes. Update internal pins, the external example, the lockfile and install guide
  together. Keep examples and test Workers private.
- `gesta-iac-cloudflare` shows `gesta-iac`'s traits, so a breaking `gesta-iac` needs a breaking shared
  version. release-plz proposes a patch, and `release.py` refuses it: set the shared version in a pull
  request. The same holds for each provider's own version.
- Rehearse with `python3 -B -m unittest discover -s scripts`, then
  `python3 -B scripts/release.py target/release-crates` into a new directory. Use `--allow-dirty`
  only locally. Install Rust 1.91.0 with `wasm32-unknown-unknown`. Run
  `python3 -B scripts/rehearse.py --staged target/release-crates --dev` for the external project,
  local Worker and state protocol. Omit `--dev` for CI. No registry credentials are needed.
- The `gesta-releases` GitHub App opens a `release-plz-` PR after checks pass on `main`.
  It needs Contents and Pull requests read/write, the Actions variable `RELEASE_PLZ_APP_ID`
  and the secret `RELEASE_PLZ_APP_PRIVATE_KEY` (PEM). Both belong to the organization, so every
  repository under `gesta-rs` has them. Review the version, exact pins,
  changelog and semver report across all public crates. Merge only after `verified` passes.
- Keep the `release` environment restricted to `main` with a required reviewer. Each crate's
  crates.io Trusted Publisher must name owner `gesta-rs`, repository `gesta`, workflow `ci.yml`
  and environment `release`. Never put a crates.io token in GitHub.
- A new public crate's first version is published by hand, below the shared version: Trusted
  Publishing cannot create a crate. Then add its Trusted Publisher, and list it in
  `release-plz.toml` and `website/scripts/build-api.mjs`.
- A provider repository starts at 0.1.0, asks for one minor of the engine (`gesta-iac = "0.4"`, never a
  wider range), and calls `provider.yml` at a pinned commit. Its `release.yml` runs release-plz alone,
  in a `release` environment with a required reviewer. Its Trusted Publisher names that repository,
  `release.yml` and `release`. A ruleset on `main` requires a pull request and the check
  `checks / fmt, clippy, tests, docs and package`. Tag the hand-published 0.1.0 as `v0.1.0`.
- With `RELEASE_PUBLISH_ENABLED=true`, a merged release PR requests environment approval
  after CI verifies the merge. Check the commit before approving. release-plz uses short-lived
  OIDC credentials. CI creates one workspace tag and GitHub Release after all checksums and
  the published consumer pass. Never move a tag. Unset the variable to disable publishing.
- If interrupted, retry the failed jobs of the same run. To verify without publishing, use a
  clean checkout of the reviewed merge and its CI archives:
  `python3 -B scripts/distribute.py target/release-crates --commit <full-sha>`, then
  `python3 -B scripts/rehearse.py --published`. Stop on ownership changes, yanks or checksum
  conflicts. A broken published crate needs a new version.
- After the clean crates.io consumer passes, write release notes with the tag, versions,
  user-visible changes, compatibility, rollout order, migration commands, minimum toolchain,
  verification results and remaining limits. Do not announce a partial release. Cloudflare
  verification needs separate approval and the usual row budget.
