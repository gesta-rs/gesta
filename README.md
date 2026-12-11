# Crucible

A Rust framework for domain-driven backends built with CQRS and Event Sourcing, running on Cloudflare:
Workers serve the API, Durable Objects host aggregates, views and policies, and a native Rust
Infrastructure-as-Code engine deploys it all. Inspired by [Alchemy](https://alchemy.run).

> Status: pre-alpha. Phase 0 (de-risking spikes, [`spikes/FINDINGS.md`](spikes/FINDINGS.md)), M1 (core kernel,
> object protocol, in-memory runtime, stories, conformance suite) and M2 (the Durable Object runtime, run locally under
> `wrangler dev`) are complete. Next up is M3, the IaC engine. The roadmap is in [`docs/PLAN.md`](docs/PLAN.md).

## Layout

| Path | What |
|---|---|
| `crates/crucible-core` | Pure domain kernel: `Event`, `Command`, `Aggregate`, `Handles<C>`, views, policies, `Model` builder. No I/O, no async. Compiles to native and `wasm32`. |
| `crates/crucible-host` | The object protocol (commit, receipts, outbox, delivery, drain) over a sync `SqlConn` trait, plus wire types. Compiles to native and `wasm32`. |
| `crates/crucible-memory` | rusqlite-backed `SqlConn`, deterministic scheduler with seeded fault injection, and the Story test DSL. |
| `crates/crucible-conformance` | Fixture model and scenarios every platform must pass, behind an async `Driver` trait; `worker/` serves the fixture as a Worker for the HTTP run. |
| `crates/crucible-cloudflare` | `export_model!` (one Durable Object class per model), DO SQLite `SqlConn`, `transactionSync` shim, alarm-driven outbox drain, typed `Client`, generic HTTP `Router`. |
| `crates/crucible-iac` | Resource/Provider engine: plan, apply, destroy, local state. |
| `crates/crucible-iac-cloudflare` | Cloudflare providers: Worker script, D1, Queues. |
| `examples/bank` | Reference app used by every milestone: `bank-domain` (model and stories), `bank-worker` (the Worker), `bank-e2e` (HTTP tests). |
| `spikes/` | Throwaway experiments that validate platform assumptions. Not part of the workspace. |

## Testing

```bash
cargo test --workspace                                   # kernel, protocol, stories, conformance
cargo clippy --workspace --all-targets -- -D warnings
cargo build --target wasm32-unknown-unknown -p bank-domain -p crucible-host
```

Stories read like specifications and run against the real SQL protocol:

```rust
Story::new(bank_domain::model())
    .given::<Account>("a-1", [Opened { owner: "ann".into() }, Deposited { amount: 100 }])
    .when::<Account, Withdraw>("a-1", Withdraw { amount: 500 })
    .then_rejected(Rejection::InsufficientFunds { balance: 100, requested: 500 })
    .then_events::<Account>("a-1", []);
```

Every event committed, rejection made and message dead-lettered after `when` must be asserted, or the story fails.

### On Cloudflare, locally

The same conformance suite runs over HTTP against real Durable Object SQLite under `wrangler dev`, plus end-to-end
tests of the bank (each Worker's `wrangler.toml` has the commands):

```bash
(cd crates/crucible-conformance/worker && npx wrangler@4 dev --port 8787)
CRUCIBLE_URL=http://127.0.0.1:8787 cargo test -p crucible-conformance --test http -- --ignored worker_conforms

(cd examples/bank/bank-worker && npx wrangler@4 dev --port 8788)
BANK_URL=http://127.0.0.1:8788 cargo test -p bank-e2e -- --ignored
```

Add `--var CRUCIBLE_FAULT_DELIVER:0.3 --var CRUCIBLE_FAULT_ACK:0.3` to `wrangler dev` for a chaos run: deliveries fail
and acknowledgements get lost, and every check must still pass (views converge, the welcome bonus is paid once).

## Toolchain

```bash
rustup target add wasm32-unknown-unknown
cargo install worker-build --version 0.9.0 --locked
# Workers build with `worker-build --panic-unwind`, so a panicking `decide` rolls back and answers 500
# instead of trapping the instance. That needs nightly with rust-src (only for Worker builds; the
# workspace itself stays on the stable toolchain in rust-toolchain.toml):
rustup toolchain install nightly --profile minimal --component rust-src --target wasm32-unknown-unknown
npx wrangler@4 --version   # local dev only; deploys use the Cloudflare REST API directly
```

## License

Licensed under either of Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)) or MIT license
([LICENSE-MIT](LICENSE-MIT)) at your option.
