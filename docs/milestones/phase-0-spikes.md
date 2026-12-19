# Phase 0: scaffold + timeboxed spikes (in `spikes/`, each can invalidate the design)

✅ Done 2026-12-09, all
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
