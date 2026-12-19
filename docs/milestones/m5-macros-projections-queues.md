# M5: macros, projections, queues, tokens, retention, `dev`

✅ Done 2026-12-11.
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
