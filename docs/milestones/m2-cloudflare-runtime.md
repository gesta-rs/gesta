# M2: Cloudflare runtime, local

✅ Done 2026-12-10. `gesta-cloudflare`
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
