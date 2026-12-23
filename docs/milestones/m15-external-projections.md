# M15: External projections

✅ Done 2026-12-18.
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
  run's tables dropped in Neon, nothing with the prefix left. It ran on 2026-12-21 and passed:
  [M16's record](m16-real-account.md).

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
