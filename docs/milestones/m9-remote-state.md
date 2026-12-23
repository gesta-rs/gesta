# M9: Remote state on a Durable Object, a version log, and stack references

✅ Done 2026-12-13.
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
  its undo; migrate and back; destroy both; `state destroy`. All of it ran on 2026-12-21 and passed:
  [M16's record](m16-real-account.md).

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
