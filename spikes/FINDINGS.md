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
scripts/s02_atomicity.sh https://crucible-spike.<subdomain>.workers.dev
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
