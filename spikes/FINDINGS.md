# Phase 0 findings

Run on 2026-12-09 with `worker` / `worker-build` 0.9.0, rustc 1.93.1, wrangler 4.172.1 (`wrangler dev`, local workerd)
and on a real Cloudflare account (deployed by `spikes/upload`, reached via workers.dev), compatibility date 2026-11-01.
Local and production results were identical unless noted.

Reproduce (from `spikes/`):

```bash
cd do-worker && worker-build --release && npx wrangler@4 dev --port 8787        # local
scripts/s02_atomicity.sh            # S0.1 + S0.2, default target http://127.0.0.1:8787
scripts/s03_transport.sh            # S0.3
cargo run -p spike-upload -- upload v1 && cargo run -p spike-upload -- enable-subdomain   # S0.4 (prod)
scripts/s02_atomicity.sh https://gesta-spike.<subdomain>.workers.dev
```

## S0.1: exporting a Durable Object class from a dependency's `macro_rules!` ✅

- `spike_host::export_host!(class = SpikeObject)` expands `#[::worker::durable_object]` in the user crate around a
  non-generic `Host`. `worker-build` lists the class in the bundle's exports and it serves requests locally and in
  production.
- The user crate must depend on `worker` directly: the attribute emits `::worker::...` paths.
- `state.id().name()` **is** available inside the object for `get_by_name` ids (local and prod), so the object can
  learn its own name without a header. Keep the "assert identity on first touch" check, sourced from `id().name()`.

## S0.2: atomic commit via `transactionSync` called through `js_sys` ✅ (with one sharp edge)

| Case | Result |
|---|---|
| (a) callback returns `Ok` | both SQL writes committed |
| (a) callback returns `Err` (thrown JS `Error`) | both writes rolled back; Rust gets `Err` back |
| (b) callback panics | writes rolled back; **the request never responds** (see below); the next request succeeds after worker-build's shim re-initialises wasm; the object keeps committing |
| (c) raw `setAlarm` inside the callback, not awaited | committed atomically with the SQL and fires |
| (c) raw `setAlarm`, then callback returns `Err` | the alarm is rolled back too (never fires) |
| (d) no transaction, `Err` after the writes | **writes persist** (counter/log = 1/1) |
| (d) no transaction, panic after the writes | **writes persist**; request hangs; next request recovers |
| (d) raw `setAlarm` without a transaction | fires |

Mechanics that matter:

- `worker::Storage::set_alarm` is an `async fn`, so its body doesn't run until polled. Inside a sync section, call the
  raw `worker_sys::DurableObjectStorage::set_alarm(js_sys::Date, js_sys::Object)` and drop the promise.
- The `worker_sys` storage type is not `Clone`; get owned handles with `state.as_raw().storage()` to move them into
  the `'static` callback (`Closure::once_into_js` returning `Result<JsValue, JsValue>`; `Err` throws).
- **A panic is a wasm trap.** It unwinds through `transactionSync` (which rolls back) and on through the whole Rust
  stack, including wasm-bindgen-futures' task queue, so the handler's promise never settles. `Function::call1`'s
  `catch` never returns to Rust. worker-build 0.9's shim logs "Critical RuntimeError", flags the instance, and
  re-creates the wasm instance and the object on the next call.
- In production a panicked request got **no response for >150 s** (curl gave up). Implicit-mode panics behave the
  same.

## S0.3: alarm-driven outbox drain over `stub.fetch` ✅

1,536 rows staged across 12 target lanes in one `transactionSync` (rows + alarm), drained by one alarm invocation:

| | local (wrangler dev) | production |
|---|---|---|
| laps (6 lanes × 128 rows each) | 2 laps, ~30 ms each | 2 laps, ~266–271 ms each (fresh target objects) |
| rows received exactly once | 1,536 / 1,536 | 1,536 / 1,536 |
| redelivered old seqs | dropped as duplicates via per-source checkpoint | same |
| A→B→C→D chain via alarms | ~54 ms | ~404 ms (incl. ~200 ms poll granularity) |
| call-depth / subrequest errors | none | none |

## S0.4: direct upload to the REST API (no wrangler) ✅

- One multipart `PUT /accounts/{a}/workers/scripts/{name}` with parts `metadata` (`application/json`), `index.js`
  (`application/javascript+module`) and `index_bg.wasm` (`application/wasm`). Part names must match the import
  specifier in the main module (`./index_bg.wasm`); the bundle also imports `cloudflare:workers` (built in).
- `worker-build` 0.9 output: `build/index.js` (esbuild bundle, the main module), `build/index_bg.wasm`, and
  `build/worker/shim.mjs` (a backwards-compat re-export; not needed for upload). DO classes are found by scanning the
  bundle's exports.
- Metadata used: `main_module`, `compatibility_date`, `bindings: [{type: "durable_object_namespace", name,
  class_name}]`, `tags`, `observability`, `migrations: {new_tag, new_sqlite_classes}`.
- Response `result` includes `id`, `etag`, `startup_time_ms`, `migration_tag`, `has_modules`, `handlers`
  (`["fetch"]`: DO alarm handlers aren't listed), `usage_model`.
- Re-upload **without** `migrations`: accepted, `migration_tag` stays `v1`.
- Re-upload **repeating** the applied migration: `412`, code `10079` "Actor migration tag precondition failed, got
  tag '' when expected tag is 'v1'".
- `GET /workers/subdomain` + `POST /workers/scripts/{name}/subdomain {"enabled": true}` exposes it on workers.dev;
  reachable on the first probe.

## S0.5: size and startup ✅

- Spike (worker + serde_json + futures-util, `opt-level = "z"`, LTO): `index_bg.wasm` 517 KB (201 KB gzip),
  `index.js` 29 KB (7.5 KB gzip). Far below the 64 MiB limit.
- `startup_time_ms` reported by the upload API: **2 ms**.

## Design consequences (folded into the plan)

1. **`transactionSync` via `js_sys` is the commit mechanism. Drop the "implicit coalescing" fallback**: it persists
   partial writes on `Err` or panic. Plan B (JS shim) is not needed.
2. **Panics must not reach users as hangs.** In M2:
   - the Worker front races every `stub.fetch` against a timeout (e.g. 10 s) and returns 503;
   - the framework's own crates deny `unwrap`/`expect`/`panic`/indexing via clippy lints;
   - install a panic hook that logs, and document that `decide`/`evolve` must not panic;
   - track `worker-build --panic-unwind` (nightly) as an M6 option that would let `catch_unwind` turn a panicking
     `decide` into a 500.
3. Alarm scheduling inside a commit uses the raw binding (`setAlarm` not awaited). It is atomic with the SQL, so the
   outbox drain job and the alarm can't drift apart.
4. The WorkerScript provider stores `migration_tag` in its attributes and only sends a migration when the class set
   changes (with `old_tag`). Re-sending an applied migration fails with 412.
5. The object can read its own name from `state.id().name()`; the name header is unnecessary.
6. Lanes of 6 × 128 drain ~768 rows per ~270 ms lap in production with cold targets: fine for v1. Revisit batch
   sizes after M2's chaos tests.

## M14: hibernatable WebSockets from a Rust Durable Object ✅ (local)

Run on 2026-12-15 with `worker` 0.9.0, wrangler 4.173.1 (`wrangler dev`, local workerd), compatibility date
2026-11-01, and Node 24.22.3's `WebSocket` as the client. The Worker is `spikes/ws-hibernate`; every socket call
goes through the raw bindings (`State::as_raw`, `WebSocketExt`), which return `Result`. Each frame names the object
instance that sent it.

```bash
cd ws-hibernate && npx wrangler@4 dev --port 8790
node scripts/s06_hibernate.mjs http://127.0.0.1:8790 15,75   # eviction, auto-response, alarm, frame size, closes
node scripts/s06_hibernate.mjs http://127.0.0.1:8790 closes  # how long each kind of close takes
node scripts/s06_hibernate.mjs http://127.0.0.1:8790 reload  # then change a source file
```

- **Sockets outlive their object.** With only a socket open, workerd evicted the object within 15 s, and again
  during a 75 s idle. The socket stayed open. The next request built a new instance (builds 1 → 2 → 3 → 4 in one
  isolate), which found the socket with `getWebSockets()`, with its attachment (`{cursor, accepted_by}`) and its
  tag, and pushed to it.
- **The auto-response lasts.** `setWebSocketAutoResponse("ping", "pong")`, set once when the first socket was
  accepted, answered pings after each eviction without building the object: the next instance was built by the
  request 3 s later. `getWebSocketAutoResponse` still returned it.
- **An alarm can push.** An alarm set 75 s out fired in a new instance, which sent on the socket the first one
  accepted.
- **Frame size.** Text frames of 4,000,000 and 20,000,000 bytes sent from the object arrived whole.
- **The front passes the upgrade through.** `stub.fetch_with_request(req)` with the client's own request, and the
  object's response returned untouched, gave the client its 101.
- **Every raw call returned `Ok`**: accept with tags, `getWebSockets`, `getTags`, the auto-response, and the
  attachment's serialize and deserialize.
- **Closes.**
  - A frame other than `ping` closed with 1003 from `websocket_message`; the client saw 1003, clean.
  - The handler must answer a client's close. Answered from `websocket_close`, the client closed in 2 ms (1000,
    clean). Left unanswered, it gave up after 10 s with 1006.
  - A server close (4001 `reauthorize`) reached the client with its code and reason, clean, but Node's `WebSocket`
    reported it about 10 s later, whether the handler answered the client's echo or not, on live and restored
    sockets alike (once, in the first run, at once).
  - A reload (`wrangler dev` rebuilding after a source change) dropped a hibernated socket with 1006, without a
    close frame.

Consequences for M14:

1. The design holds: cursors in attachments, sockets found after eviction, the alarm pushing, `ping` answered
   without waking the object.
2. Set the auto-response when a socket is accepted. It lasts; `new` need not set it.
3. `websocket_close` answers the client's close.
4. Clients reconnect on 1006 as on 1001: a reload, and perhaps a deploy, drops sockets without a close.
5. A state up to 4 MB goes in one frame.
6. For the real account: how soon an object is evicted, whether a deploy closes with 1001 or drops with 1006, and
   how long a server close takes to reach a browser.

## M15: tokio-postgres through Hyperdrive from a Rust Durable Object ✅ (local)

Run on 2026-12-18 with `worker` 0.9.0 (feature `tokio-postgres`), `tokio-postgres` 0.7.19 (no default features,
`js`), wrangler 4.176.0 (`wrangler dev`, local workerd), compatibility date 2026-11-01, and Postgres 17.12 in Docker, which
requires `scram-sha-256` for every host connection. The Worker is `spikes/hyperdrive-pg`. The local connection
string reaches wrangler only through `CLOUDFLARE_HYPERDRIVE_LOCAL_CONNECTION_STRING_PG` in its environment.

```bash
docker run -d --name gesta-spike-pg -e POSTGRES_USER=spike -e POSTGRES_DB=spike \
  -e POSTGRES_PASSWORD=... -p 127.0.0.1:55432:5432 postgres:17
cd hyperdrive-pg && CLOUDFLARE_HYPERDRIVE_LOCAL_CONNECTION_STRING_PG=postgres://spike:...@127.0.0.1:55432/spike \
  npx wrangler@4 dev --port 8810
curl localhost:8810/obj/a/run                                   # every check, from fetch
curl localhost:8810/obj/b/alarm; curl localhost:8810/obj/b/result  # the same, from an alarm
curl localhost:8810/obj/c/ping                                  # connect and SELECT 1 (stop Postgres first)
curl 'localhost:8810/obj/d/many?n=12'                           # n connections held at once
```

- **It builds for wasm with no flags.** `tokio-postgres`'s `js` feature brings getrandom 0.4.4's JavaScript
  backend for SCRAM's nonce; no `RUSTFLAGS` or `--cfg` is needed.
- **Connecting.** `env.hyperdrive("PG")?.connect()` returns the socket, and `Config` parsed from
  `connection_string()` with `connect_raw(socket, PassthroughTls)` signs in. The binding's string has
  `sslmode=disable`. Postgres logged `connection authenticated: identity="spike" method=scram-sha-256`. A
  connection took 8 to 37 ms locally.
- **From an alarm** every check gave the same result as from `fetch`.
- **Untyped text parameters work.** A `ToSql` that returns `Format::Text` and accepts any type, sent through
  `query_typed` with type OID 0 (or 705, `unknown`), put `"1"`, `"42"`, `{"a": 1}`, `2026-12-18T00:00:00Z`,
  `9007199254740993`, `"1.5"` and `"hello"` into `integer`, `integer`, `jsonb`, `timestamptz`, `bigint`,
  `double precision` and `text` columns, and read back exactly. A `NULL` went in as `IsNull::Yes`. Declared as
  `TEXT`, the same insert failed with 42804 (`column "id" is of type integer but expression is of type text`).
  An integer too large for its column failed with 22003.
- **Errors carry what classification needs.**

  | Case | SQLSTATE | `table` | `column` | `constraint` |
  |---|---|---|---|---|
  | the fence (`ON CONFLICT … SET seq = CASE … END` into `NOT NULL`) | 23502 | `spike_fence` | `seq` | — |
  | a duplicate primary key | 23505 | `spike_t` | — | `spike_t_pkey` |
  | a missing table | 42P01 | — (named in the message) | — | — |
  | any statement after an error in the transaction | 25P02 | — | — | — |

- **Transactions.** `BEGIN`, statements through `query_typed`, `COMMIT` committed. After an error, `ROLLBACK`
  left none of the transaction's rows. Ten inserts one after another in one transaction took 4 ms.
- **An origin that is down.** With Postgres stopped, `connect_raw` failed within 1 ms with `error communicating
  with the server`, which is not a database error (`as_db_error()` is `None`). Once Postgres was back, the next
  connection worked at once.
- **Twelve connections at once** from one object, each running `pg_sleep(0.3)` together, all connected and
  finished in 372 ms. Local workerd does not apply the 6 simultaneous connections Cloudflare allows an invocation.
- **Size.** The spike's wasm (opt-level `z`, LTO) is 407,281 bytes without the client and 845,293 with it:
  438 KB more, 181 KB more gzipped (158,485 → 339,092).

Consequences for M15:

1. The design holds: one connection per `pg:` lane delivery through `hyperdrive.connect()`, `BEGIN`/`COMMIT`
   with `query_typed`, untyped text parameters (OID 0) so Postgres infers each type.
2. Classify by SQLSTATE plus `table` and `column` (23502 on `gesta_projections.seq`, 23505 on `gesta_rewritten`);
   42P01 by code alone, since it names no table.
3. Any failure before the connection is established is `Unreachable`, whatever its kind: locally it is not a
   database error at all, and on the real account Hyperdrive may answer with one. A connection lost mid-batch
   (`is_closed()`, or not a database error) is `Unreachable` too.
4. After an error, a transaction must be rolled back before the connection is used again (25P02).
5. The bank Worker grows by about 440 KB.
6. For the real account: what Hyperdrive answers when the origin is down, whether connections past 6 wait,
   and SCRAM against Neon through Hyperdrive.

## M24.1: `WorkerScript` on the Workers API ✅ (real account)

Run twice on 2026-12-23 on the real account, with compatibility date 2026-11-01. The spike was the ignored
test `the_workers_api_carries_what_the_scripts_upload_does` in `crates/gesta-iac-cloudflare/tests/live.rs`,
in the commit before M24.1's. M24.1 moved the provider and removed it: the live suite now does the same.
It deployed the live suite's counter Worker (JavaScript, one SQLite Durable Object class, one secret) with
`WorkerScript` as 0.2 uploaded (0.3 does the same), then sent plain requests to the Workers API. For the class lifecycle
it wrapped the transport: each multipart `PUT /workers/scripts/{name}` gesta sent went out as
`POST /workers/workers` (once) and `POST /workers/workers/{name}/versions?deploy=true`, with the same
bindings and the same `exports` map. Each run took under 50 s, wrote under 20 Durable Object rows and left
nothing behind.

The spec's eight questions (`docs/superpowers/specs/2026-12-23-m24-cloudflare-coverage-design.md`, Part 2):

1. **A Worker the scripts API made is a Worker of the Workers API.** `GET /workers/workers/{name}` and
   `GET /workers/workers/{id}` both answer it, with its five `gesta:*` tags, its `subdomain`
   (`enabled`, `previews_enabled`, `url`, `preview_url_suffix`) and its `observability`. The scripts
   upload had left version 1, deployed. A version posted with `deploy=true` is serving within seconds;
   the deployment lists it; the counter kept its count and its namespace id.
2. **A version with `deploy=true` applies an `exports` map as the scripts upload does.** Every upload of
   M17's lifecycle went through as a version, in the same number of deploys: a first upload that makes a
   class and binds it (`created`), an aliased rename (`renamed`, then `stale_tombstone` and
   `removable_entries`), a transfer (`transfer_pending`, `transferred` with phase `committed`,
   `transfer_receive_cleanup_complete`) and a delete (`deleted`). The counter counted on through the
   rename and the transfer. `exports_reconciliation` comes back at `result.exports_reconciliation`, with
   the fields and scenario names the scripts upload answers. A refusal is still 400 with code 100402
   and one error per scenario.
3. **A secret a version leaves out is dropped.** The scripts upload keeps it. A version's bindings are
   the whole set, so no `DELETE …/secrets/{name}` is needed after an upload, and every version must
   carry every secret.
4. **A version's JSON body takes the bank's size.** 2,001,477 bytes of JSON (a 1.5 MB module as base64)
   was accepted.
5. **`PATCH /workers/workers/{name}` changes only what it sends**, and tags survive a version. The
   scripts API's settings report the same tags and observability afterwards, and the scripts list
   still holds the Worker with an etag.
6. **A version read reports each Durable Object binding's `namespace_id`.** A `secret_text` binding
   comes back as its name and type only. A version also holds `number`, `source`, `exports`, `urls`
   and `startup_time_ms`.
7. **The scripts upload still works over a Worker the Workers API has versioned.** gesta's own upload
   went through afterwards, the counter kept its count and its namespace id, and `drift` reported
   nothing. So a stage can move back to 0.3.x or earlier.
8. **A delete while a queue consumes the Worker is still refused**: 403 with code 10064 from
   `DELETE /workers/workers/{name}?force=true`. Once the consumer was detached, the first retry
   succeeded.

What the questions did not ask:

- **Reconciliation happens at the deployment, not at the version.** A version with no `exports`, posted
  to a Worker that has a class, was accepted without `deploy=true` (it became version 2) and refused
  with it: 100402, `provisioned_class_missing_from_config`. A version that is not deployed proves
  nothing about its classes.
- **A Worker made by `POST /workers/workers` with tags is visible to the scripts API** at once: its
  settings report the tags, which is how `WorkerScript`'s read claimed it for the second upload, and
  `POST /workers/scripts/{name}/subdomain` enabled workers.dev for it.
- **`POST /workers/workers` and the first version are two requests.** Between them the Worker exists
  with its tags and no version. `DELETE /workers/scripts/{name}?force=true` removed a Worker made this
  way from both listings.
- The docs' warnings did not hold: a version did change a Durable Object class, and a Durable Object
  binding was accepted in the first version, in the request that created its class.

A second test, `a_version_carries_every_binding`, ran once the same day for the bindings the first left
out: a D1 database, a queue, an R2 bucket, a KV namespace, a text and a secret, deployed by
`WorkerScript` through the same transport. It took 21 s and wrote no Durable Object rows.

- **A version takes each binding as gesta spells it today**: `d1` with `database_id`, `queue` with
  `queue_name`, `r2_bucket` with `bucket_name`, `kv_namespace` with `namespace_id`, `plain_text` and
  `secret_text` with `text`. The Worker used each one: a D1 query, a KV read, an R2 head.
- **A version read reports bindings exactly as the scripts API's settings do.** A `d1` binding comes
  back with both `id` and `database_id`; a secret with its name and type. `drift`, which still read
  through the settings, reported nothing.
- **A read's bindings can be sent back.** A version posted with them (and the secret's text) deployed
  and served.
- A Worker with no class sends no `exports`, and its answer holds no `exports_reconciliation`.
  `compatibility_flags` reads as `null` when there are none, and `modules` only with `include=modules`.
- An update and an unchanged plan behaved as they do on the scripts upload: one new version, then
  nothing to do.

M24.1's live suite added, with the provider on the Workers API: a version carries a
`secrets_store_secret` binding; a read of a Worker that does not exist, and of its deployments, is 404
with code 10007; a Worker with no version lists no deployments, and its `versions/latest` is 404 with
code 10222; a `PATCH` of `tags` or of `subdomain` changes only that. Not covered: a Hyperdrive binding
in a version.

M24.1 goes ahead.
