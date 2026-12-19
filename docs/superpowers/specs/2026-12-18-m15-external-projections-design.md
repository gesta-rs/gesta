# M15 design: external projections

Status: approved 2026-12-18. Roadmap entry: `docs/PLAN.md`, **M15**. This spec refines
that entry; where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| Scope | Both tiers in M15: Postgres through Hyperdrive, exactly once; any other store through an async handler, at least once. |
| Where they run | Lanes of the source object's outbox (approach A): `pg:NAME` per Postgres database, `sink:NAME` per handler projection. Not a Cloudflare Queue or a K2 stream per projection. |
| What a handler gets | Events: up to `batch` entries of one stream, in order, upcast and typed, each with an idempotency key. The handler holds the domain logic for its store. |
| SQL dialect | The database's own: `?N` on D1, `$N` on Postgres. Gesta never rewrites a projection's SQL. |
| Postgres schema | The app's. A projection may list idempotent setup statements, run when a table is missing. Migrations stay deferred. |
| A refused SQL item | Dead-lettered and skipped after its attempts, as D1 does today, on D1 and Postgres alike. |
| An unreachable database | Not the item's fault: no attempt counted, no dead letter. The lane waits, up to 5 min between tries. |
| Refusals in a row | Three dead letters in a row in one lane open its circuit breaker: nothing more is dead-lettered until a batch applies. |
| A refused handler item | Narrowed to one entry, then dead-lettered after its attempts. The lane stops behind it until an operator replays or skips it. |
| Read-your-write | A wait on a projection after a token, answered by the token's sources. |
| Postgres in tests | A real Postgres through testcontainers: one container per test process, a database per `Memory`. `GESTA_TEST_POSTGRES` points at another server. |
| Real account | Neon's free tier, through Hyperdrive. |
| K2 | Deferred. Revisit once K2 ships keyed ordering and push consumers. |

Facts that shaped these (2026-12-18):

- `projections::apply_lane` applies a `d1:` lane through `Database::batch(statements)`, all or
  nothing. It recognises refusals by text: the fence's `NOT NULL` on `gesta_projections.seq`,
  `UNIQUE` on `gesta_rewritten`, and the guards' `gesta_guard.waiting` and `gesta_guard.dead`.
  After a failed batch it reads the checkpoints, then applies one item at a time. A failed
  checkpoint read fails the whole lane, retryably.
- `Object::fail_row` backs a failed item off from 1 s, doubling to 5 min. After 10 attempts
  (about 8.5 min) it is dead-lettered and replaced in its lane by `Skipped`. A `defer` waits
  without counting an attempt. `decide:` lanes are never dead-lettered.
- The drain runs up to 6 lanes of up to 128 rows per pass, in parallel, one target per lane.
  `Target::Binding` has kinds D1, Queue, R2 and StoreSecret, and `parse_target` accepts only
  bindings the model declares.
- Routes to projections are `projection:{name}` targets. M8 discovers history for a lagging
  projection route and stages it down the source's lane.
- Tokens (`ct2.`) list projection marks (`p`), `(projection, source) → seq`. No read waits on
  them.
- `Projection::DATABASE` is a `Binding<D1>`, and `Sql::exec` checks D1's limits (integers within
  2^53, 100 KB of SQL, 100 parameters, 2 MB values). Object schema is 8.
- workers-rs 0.9 has `Env::hyperdrive(name)` and `Hyperdrive::connect() -> Socket`, which
  implements tokio's `AsyncRead` and `AsyncWrite`. Its `tokio-postgres` feature enables
  tokio-postgres's `js` feature (randomness for SCRAM on wasm) and a `PassthroughTls`.
- tokio-postgres's `query_typed` runs a statement without preparing it; its docs name Hyperdrive.
- Hyperdrive on Workers Free: 100,000 queries a day (every statement counts, cached or not),
  about 20 origin connections per config, 60 s per statement.
- K2 (public beta since 2026-10-01) is a partitioned log with no message keys yet, pull-only
  consumers with 5-minute leases, no deduplication of retried produces, and Workers Paid only.
- The spike (`spikes/FINDINGS.md`, "M15") confirmed, under `wrangler dev` from a Durable Object's
  fetch and alarm: SCRAM sign-in through `hyperdrive.connect()`; `BEGIN`/`COMMIT` and rollback
  through `query_typed`; untyped text parameters (OID 0) into `integer`, `jsonb`, `timestamptz`,
  `bigint`, `double precision` and `text`; SQLSTATE with table and column on errors. An origin
  that is down fails `connect_raw` at once with an error that is not a database error. The client
  adds about 440 KB to the wasm (181 KB gzipped).

## Part 1: declaring

### SQL projections

```rust
pub enum Postgres {}   // a Hyperdrive config; BindingKind::Hyperdrive

pub trait SqlDatabase: Kind {
    const DIALECT: Dialect;   // Dialect::Sqlite (D1) | Dialect::Postgres
}

pub trait Projection: 'static {
    const NAME: &'static str;
    type Database: SqlDatabase;
    const DATABASE: Binding<Self::Database>;
    /// Idempotent statements that create what the projection writes to, in its dialect.
    const SETUP: &'static [&'static str] = &[];
}
```

`ProjectionOf::project` and `RewriteOf::rewrite` are unchanged. Every existing projection adds
`type Database = D1;`.

`Sql` is built for the projection's dialect, and checks that dialect's limits:

| | D1 | Postgres |
|---|---|---|
| Placeholders | `?N` | `$N` |
| Parameters per statement | 100 | 65,535 |
| Integers | within ±(2^53 − 1) | any `i64` |
| SQL per statement | 100 KB | the outbox's `max_message_bytes` (7 MB) |
| One value | 2 MB | the outbox's `max_message_bytes` (7 MB) |

The checks run at commit, as today, so a statement out of bounds fails its command rather than
jamming its lane.

`SETUP` runs only when a batch fails because a table is missing (D1: `no such table`; Postgres:
SQLSTATE 42P01). It runs with gesta's own tables, in one transaction. On Postgres that
transaction first takes `pg_advisory_xact_lock` on a constant, so two first deliveries never race
each other's `CREATE TABLE`. Then the batch runs again.

### Handler projections

```rust
// gesta-core: the declaration. Pure, no I/O.
pub trait Handled: 'static {
    const NAME: &'static str;
}

Model::builder("Bank")
    .handler::<Feed>(|h| h.of::<Account>().rewrites::<Account>().batch(100))
```

```rust
// gesta-host: the implementation. Async, no `Send` bound.
pub trait HandlerOf<A: Aggregate>: 'static {
    type For: Handled;
    async fn write(&self, batch: &[Entry<A::Event>]) -> Result<(), SinkError>;
    async fn rewrite(&self, batch: &[Rewritten<A::Event>]) -> Result<(), SinkError>;
}

pub struct Entry<E> {
    /// "{projection}/{stream}/{seq}": the same for every delivery of this event.
    pub key: String,
    pub envelope: Envelope<E>,
}

pub struct Rewritten<E> {
    pub key: String,
    pub rewrite: String,
    pub old: Envelope<E>,
    /// `None`: dropped, or deleted.
    pub new: Option<Envelope<E>>,
}

pub enum SinkError {
    /// The store did not answer, or asked to wait (408, 429, 5xx). No attempt is counted.
    Unavailable(String),
    /// The store refused the batch. Counts an attempt.
    Refused(String),
}
```

- Entries are decoded through the event's upcasters at delivery, as views' events are.
- `batch` is 1 to 128 (the lane's rows); 100 by default.
- The model refuses: a handler projection with no sources; a name shared with a view, policy,
  saga or projection; a source that is rewritable or deletable without `.rewrites::<A>()`.
- A `HandlerOf` implementation is built by each platform and handed to the host as a
  `Handlers` set (`Handlers::new().add::<Account>(FeedWriter::new(..))`):
  - a Worker: `export_model!(class = BankDomain, model = bank_domain::definition, handlers =
    bank_worker::handlers)`, where `handlers: fn(&Env) -> Result<Handlers, String>`, called
    once per isolate;
  - memory: `Memory::with_handlers(Handlers)`.

  Both refuse a declared `(projection, aggregate)` pair the set does not cover: the Worker at
  its first delivery to that lane (500, logged), memory when built.
- In memory, a handler must finish without waiting on anything memory does not drive. Handlers
  written against memory's fakes do; one that waits fails its delivery with an error saying so.

### `Fetch` and the HTTP handler

`gesta-host` defines a small async `Fetch` trait (`HttpRequest` → `HttpResponse`), implemented by
`gesta-cloudflare` (the Worker's `fetch`) and by `gesta-memory` (`FakeEndpoint`).

`HttpHandler<F: Fetch>` is built in. It POSTs each batch as JSON to its URL:

```json
{"projection": "Feed", "entries": [{"key": "Feed/Bank.agg:Account/a-1/7",
  "stream": "Bank.agg:Account/a-1", "seq": 7, "kind": "Deposited", "rev": 2,
  "event": {...}, "meta": {...}}]}
```

and `rewrite` batches with `"rewrites": [{key, rewrite, old, new}]`. It sends
`Authorization: Bearer {key}` when given a key. A 2xx is written; 408, 429, 5xx or no answer is
`Unavailable`; any other status is `Refused`. The endpoint dedupes by `key`.

A handler written against `Fetch` runs the same in stories and in the Worker, so it can live in a
domain crate: it needs no tokio.

## Part 2: lanes

### `pg:` lanes

One lane per source object and Postgres binding. A delivery:

1. Connects: `env.hyperdrive(NAME)?.connect()`, then `tokio-postgres`'s `connect_raw` with
   `PassthroughTls` (Hyperdrive holds the TLS to the origin). The connection's future runs on
   `spawn_local` and ends with the delivery.
2. Runs `BEGIN`, gesta's fence and guards, each item's statements, `COMMIT`, through
   `query_typed`: no prepared statements.
3. Passes parameters untyped (type OID 0), in text format, so Postgres infers each one's type
   from its context: an integer into an `integer` column, text into `jsonb` or `timestamptz`.

Gesta's tables on Postgres:

```sql
CREATE TABLE IF NOT EXISTS gesta_projections (projection TEXT NOT NULL, stream TEXT NOT NULL,
  seq BIGINT NOT NULL, PRIMARY KEY (projection, stream));
-- gesta_guard, gesta_skipped and gesta_rewritten likewise, with BIGINT positions.
```

The fence, the guards, skips and the rewrite fence are the same statements as on D1, in `$N`
form. M10's causal guards work on Postgres unchanged.

`apply_lane` becomes dialect-neutral. `Database::batch` returns a classified error:

| Class | D1 (by text) | Postgres (by SQLSTATE and table or column) |
|---|---|---|
| `Unreachable` | no binding, a timeout | any failure before the connection is established; a lost connection (not a database error, or `is_closed()`); a timeout; class 08; 57P01–57P03 |
| `Fence` | `gesta_projections.seq` | 23502 on `gesta_projections.seq` |
| `RewriteFence` | `gesta_rewritten.` | 23505 on `gesta_rewritten` |
| `Waiting` / `DeadCause` | `gesta_guard.waiting` / `.dead` | 23502 on `gesta_guard.waiting` / `.dead` |
| `MissingTable` | `no such table` | 42P01 (it names no table) |
| `Refused` | anything else | anything else |

### The breaker (D1 and Postgres)

Each failed delivery is classified first:

- **Unreachable**: the connection failed, the call timed out, or the checkpoint read
  `apply_lane` already runs after a failed batch also failed. No attempt is counted. The lane
  backs off (1 s, doubling to `max_backoff`, 5 min) for as long as the database is away. Nothing
  is dead-lettered during an outage.
- **Refused**: the database answered and refused an item. The item counts an attempt; after
  `max_attempts` (10) it is dead-lettered and replaced by `Skipped`, as today.

Three dead letters in a row in one lane, with nothing applied between them, open the lane's
breaker (`Limits::breaker_dead`, 3). While it is open, nothing more is dead-lettered: the head is
retried every `max_backoff` without counting attempts. The first batch that applies closes it. The
Worker logs each change.

State lives in the source's SQLite, in a table per lane (schema v9):

```sql
CREATE TABLE IF NOT EXISTS gesta_lanes (lane TEXT PRIMARY KEY,
  dead_in_row INTEGER NOT NULL DEFAULT 0, open_since INTEGER,
  stopped_id INTEGER, stopped_at INTEGER, stopped_error TEXT);
```

### `sink:` lanes

One lane per source object and handler projection. Messages: `Message::Sink { projection,
source, event }` carrying the stored event, and `Message::RewriteSink { projection, source, seq,
rewrite, old, new }`.

A delivery cuts the lane's items (up to 128) into calls of at most `batch` entries, in order, and
calls `write` (or `rewrite`, for a run of `RewriteSink` items):

- `Ok`: those entries are delivered.
- `Unavailable`: no attempt is counted; the lane backs off as an unreachable database's does.
- `Refused`, or a panic (caught by `--panic-unwind`; in memory, by `catch_unwind`): the call's
  entries count an attempt, and the lane's next delivery sends them one entry at a time. Entries
  before the bad one are sent again, which at least once allows. So a stop names one event.
- After `max_attempts` (10), that entry is dead-lettered and the lane **stops**: `gesta_lanes`
  records `stopped_id`, the row stays in the outbox, and the drain plans nothing from a stopped
  lane. The store never sees a gap.

### Stops and breakers: the status object

A source reports each change (a lane stopped or resumed, a breaker opened or closed) to the
projection's status object, `{Model}.proj:{Name}`, through its outbox. These messages are rare.
The status object keeps one row per affected stream (lane state, event, error, since), up to
1,000, with counts beyond.

| Route | Does |
|---|---|
| `GET /_gesta/projection/{name}` | The status: stopped streams and open breakers. |
| `POST /_gesta/projection/{name}/stopped?stream=S&action=replay` | Fresh attempts for the stopped entry. |
| `POST /_gesta/projection/{name}/stopped?stream=S&action=skip` | Dead letter stays; the lane drops the entry and carries on. |

`404` for a projection the model lacks, `409 NotStopped` for a stream whose lane is not stopped.
The CLI gains `projection status NAME` and `projection replay|skip NAME (--stream S | --all)`.
`--all` walks the status object's rows.

## Part 3: backfill, rewrites, read-your-write, sealed data

### Backfill

Handler projections route as projections do (`projection:{name}` targets), so M8's stream path
fills both new tiers: a lagging route discovers history, archived segments included, and stages
`Project` messages in a `pg:` lane or `Sink` messages in a `sink:` lane.
`POST /_gesta/backfill/projection/{name}` and `backfill start` serve all three tiers. A new name
fills a projection again; for a handler, clearing the store first is the app's job.

### Rewrites (M18)

- `pg:` lanes behave as `d1:` lanes: `RewriteProject` batches fenced by `gesta_rewritten`, and a
  waiting `Project` projected again from the new version.
- `sink:` lanes: the rewrite's copies step patches a waiting `Sink` row in place (the new version,
  or the row removed when dropped). For each event already sent, it stages a `RewriteSink`, so
  `rewrite` hears `(old, new)` once at least, in order with that stream's writes. A delete
  stages one per event sent, each with `new: None`.

### Read-your-write

`Sink` messages add projection marks to tokens, as `Project` messages do.

```rust
let projected = domain.caught_up::<Feed>(&receipt.token).await?;   // DomainExt
```

`GET /projection/{name}?after=TOKEN` waits up to `GESTA_READ_WAIT_MS`. It answers 200 with
`{caught_up: true, skipped: [...]}` once every mark of that projection in the token has been
delivered (applied, or skipped by a SQL tier), and 202 with `{caught_up: false, stopped}` when the
wait ends first. `400` for a malformed token, `404` for an unknown projection. Like a view read
after a token, it needs no router hook.

The Worker front groups the token's marks for the projection by source and asks each source
(`/projected`, a read) in parallel. The source answers once no row of that projection at or below
the mark's `seq` waits in its outbox, or when its own wait ends. The source is the authority for
all three tiers: gesta cannot read a handler's store, and breakers and stops are known only there.

### Sealed data

Postgres parameters and handler entries carry boxes exactly as stored. `check_stored`, which
already refuses a plain value in `Project` statements, covers `Sink` and `RewriteSink` messages.
`forget` leaves every copy in an external store unreadable. Handlers see only boxes; revealing
for a handler is out of scope.

### Order and visibility

Each stream arrives in order; unrelated streams arrive in any order. On Postgres, M10's guards
hold an effect until its causes are applied, as on D1. Handlers have none. A decision's parts
reach every external store one by one, so a store can show part of a decision. Events waiting
behind a stopped lane count toward the source's storage budget: a stop left long enough ends in
507 at a busy aggregate, and the status object shows it first.

## Part 4: infrastructure

### `Hyperdrive` provider (`Cloudflare.Hyperdrive`)

Props:

```rust
pub struct Hyperdrive {
    pub origin: Origin,          // host, port, database, user, scheme, password: Secret
    pub caching: Caching,        // disabled (default true), max_age, stale_while_revalidate
    pub local: Option<Secret>,   // dev only: a local connection string
}
// Origin::from_url(secret): split a connection string; the password stays a Secret.
```

Attrs: `id`, `name`, `origin` without the password, `caching`. The password is in `UNOBSERVED`;
its hash in the props makes a new one an update.

- `reconcile`: read, claim, then `POST` or `PUT …/hyperdrive/configs`. Cloudflare connects to the
  origin when it creates or updates a config, so a wrong password fails the step and nothing is
  made.
- Ownership by recorded id or derived name, as D1. Idempotent delete. Drift over origin fields
  and caching.
- Nuke lists configs by the derived name's shape, ranked after the Workers that bind them.
- **Caching is off by default.** Hyperdrive caches reads for 60 s by default, so an app that
  reads its projection through the same config could read stale rows right after `caught_up`
  said yes. Turning it on is a prop.

### Bindings and the manifest

`.hyperdrive(PG, &config)` on `WorkerScript` and `DomainWorker` binds `{type: "hyperdrive", name,
id}`. The manifest lists each `Binding<Postgres>` a projection uses, so a deployment without it
fails at plan time. Handlers' needs (an endpoint URL, a bearer key) are ordinary vars and secrets.

### `dev`

`dev` passes each config's `local` secret to wrangler as
`CLOUDFLARE_HYPERDRIVE_LOCAL_CONNECTION_STRING_{BINDING}`, in the child process's environment, so
the string never touches disk. The rendered `wrangler.jsonc` lists the binding with a placeholder
id. A config without `local` is a `dev` error naming the secret to set.

## Part 5: the bank and conformance

### The bank

- **`Feed`**, a handler projection of `Account` in the base build: the built-in `HttpHandler`
  posts account events to a recorder. The handler lives in `bank-domain`, against `Fetch`.
- **The recorder**, a small JavaScript Worker in the bank's stack with a Durable Object: it keeps
  each entry by key and answers `GET /entries?stream=`. The bank's Worker reaches it through
  `BANK_RECORDER_URL` with a generated bearer key, and sets `global_fetch_strictly_public`.
  Under `dev`, `bank-infra dev --worker recorder --port 8789` serves it.
- **`PgAccounts`**, behind a `postgres` feature of `bank-domain` and `bank-worker`: accounts
  projected to Postgres, with `SETUP` creating its table. `GET /pg/accounts?id=` reads it back
  through Hyperdrive.
- `BANK_POSTGRES_URL` (any secret source) adds the `pg` Hyperdrive config and builds with
  `postgres`; `BANK_POSTGRES_LOCAL` serves `dev`.
- Stories (base, and `postgres` with Docker), an explorer search, and an e2e suite
  `tests/projections.rs`.

### Conformance

- A `Recorder` handler projection in the fixture. The conformance Worker's handler writes to a
  second Durable Object class, `Recorder`; memory's writes to an in-memory recorder.
- A Postgres projection in the fixture, on `PG`; over HTTP the conformance Worker's `PG` points at
  a local Postgres.
- Scenarios: order per stream under faults; a refusing store stops a lane, then replay and skip;
  `caught_up` (and 202 while stopped); Postgres exactly once under faults. In memory and over
  HTTP. The breaker during an outage is a memory scenario; over HTTP, the bank's `docker stop`
  run covers it.

## Verification

### Step 0: the spike

`spikes/hyperdrive-pg`, under `wrangler dev` against a Docker Postgres: a Durable Object's alarm
connects through Hyperdrive's local mode with `tokio-postgres` and checks SCRAM sign-in,
`BEGIN`/`COMMIT` and rollback through `query_typed`, untyped text parameters into `integer`,
`jsonb` and `timestamptz` columns, SQLSTATE with table and column on errors, and the bytes the
client adds to the wasm. Findings go to `spikes/FINDINGS.md`; this spec changes before the
build if one fails.

### Offline

- **Postgres in tests.** `gesta-memory`'s `postgres` feature starts one Postgres 17 container per
  test process with testcontainers' blocking runner. Each `Memory` gets its own database; an
  explorer search clears its tables between schedules. `GESTA_TEST_POSTGRES=postgres://…` uses
  another server instead. With neither Docker nor the variable, those tests fail and say so. CI's
  Ubuntu runners have Docker, and CI gains the bank's `postgres` stories.
- **Suites** in `gesta-memory`:
  - `pg:` lanes: exactly once under failed deliveries and lost acks; guards; skips; rewrites;
    `SETUP` on a missing table, two first deliveries racing;
  - the breaker on D1 and Postgres (`Memory::take_down(binding)` / `bring_up`): no dead letters
    during an outage and the lane catches up; three refusals open it; a batch that applies
    closes it;
  - `sink:` lanes against `FakeEndpoint` (fails, loses answers, applies part of a batch): order
    per stream; at least once; narrowing to one entry; the stop; replay and skip; a panicking
    handler; rewrites (patched rows, `RewriteSink`); backfill over archived history; the status
    object;
  - `caught_up`: waits, skipped, stopped.
- **Crashes** before and after every new step (a sink call and its completion, breaker changes,
  status reports, replay, skip) converge to the uncrashed result.
- **The explorer**, invariant after every step: what each store holds of a stream is a prefix of
  it, duplicates allowed:
  1. sink deliveries racing commands, one fault and one crash;
  2. a Postgres projection under faults: each event applied once;
  3. a sink backfill racing commands;
  4. a rewrite racing sink deliveries.
- **Mutation checks**, each caught by a named test: a lane advanced before its handler returns;
  a sink lane moving past a dead letter; the Postgres fence dropped; the breaker counting
  unreachable attempts, never opening, never closing; no narrowing to one entry; `caught_up`
  ignoring a stop; the HTTP handler reading a 4xx as unavailable; untyped parameters sent typed;
  the provider keeping the password; caching on by default; `dev` writing the connection string
  to disk.
- **IaC.** The fake account gains Hyperdrive: it checks the origin is reachable, never returns the
  password, keeps names unique, and refuses to delete a config a Worker binds. The providers'
  fault, crash, drift and nuke suites grow to cover it.

### Under `wrangler dev`

With `BANK_POSTGRES_LOCAL` pointing at a Docker Postgres:

- The bank's `projections` e2e: Postgres holds each event once (`/pg/accounts`), and the recorder
  holds every stream in order. Then the other suites.
- The same with 30% failed deliveries and 30% lost acks.
- `docker stop` mid-run, then `docker start`: no dead letters, and the lanes catch up.
- The recorder refusing: a lane stops; `projection status` shows it; `projection replay` resumes
  it.
- A late handler projection (`late-consumers`) filled over archived history.
- Conformance, calm and under chaos.

### Real account (stage `m15`, Neon)

Deploy with `BANK_POSTGRES_URL` from a Neon project; the `projections` e2e and the base suites;
`destroy`; nothing with the prefix left; the run's tables dropped in Neon. Sized within the free
plan's 100,000 Durable Object rows and 100,000 Hyperdrive queries a day (about 50 accounts).
Recorded as not run if the day's quota is spent.

## Docs

- New pages: concepts/external-projections, how-it-works/external-projections,
  guides/writing-a-handler, guides/postgres-projections, reference/providers/hyperdrive.
- Updated: projections (concept and how it works), backfill, rewriting, consistency tokens,
  outbox and delivery, crash safety, sealed values, local development, deploying, the
  DomainWorker and WorkerScript provider pages, limits, status codes, the HTTP and CLI references
  (regenerated), the conformance and stories guides, `start/install.mdx` (Docker for the Postgres
  tests), the README, and AGENTS.md: handler projection, sink lane, breaker, stop, status object;
  the verification ladder's Postgres steps.

## Build order

1. The spike.
2. Core: `Postgres`, `SqlDatabase`, `Dialect`, `Projection::Database` and `SETUP`, `Sql` limits
   per dialect, `Handled`, the handler builder, model checks, manifest.
3. Host: schema v9 (`gesta_lanes`); classified `Database` errors; the breaker; `Sink` and
   `RewriteSink`; sink lanes, narrowing and stops; the status object; `Fetch`, `HttpHandler`,
   `Handlers`; `/projected` and `caught_up`.
4. Memory: testcontainers Postgres, `FakeEndpoint`, `take_down`, handlers in the scheduler and
   the explorer.
5. Cloudflare: `pg:` lanes over Hyperdrive, sink lanes, `export_model!`'s handlers, the router's
   projection routes; `gesta-client`.
6. Backfill and rewrites for the new tiers.
7. IaC: the Hyperdrive provider, bindings, `dev`, the CLI's `projection` commands.
8. Conformance, the bank and its recorder, explorer searches, crash suites, mutation checks.
9. Docs, then the three rungs.

## To verify while building

- Whether D1 reports a missing table as `no such table` through workers-rs.
- Whether `wrangler dev` serves the recorder from a second `dev --worker recorder` process.
- On the real account: what Hyperdrive answers when the origin is down (it may be a database
  error, which `Unreachable` covers); whether connections past Cloudflare's 6 per invocation wait
  or fail (local workerd held 12); SCRAM against Neon through Hyperdrive.
