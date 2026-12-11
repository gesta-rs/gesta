# Crucible

A Rust framework for domain-driven backends built with CQRS and Event Sourcing, running on Cloudflare:
Workers serve the API, Durable Objects host aggregates, views and policies, and a native Rust
Infrastructure-as-Code engine deploys it all. Inspired by [Alchemy](https://alchemy.run).

> Status: pre-alpha. Phase 0 (de-risking spikes, [`spikes/FINDINGS.md`](spikes/FINDINGS.md)) and M1 (core kernel,
> object protocol, in-memory runtime, stories, conformance suite) are complete. Next up is M2: the Cloudflare
> Durable Object runtime, run locally. The roadmap is in [`docs/PLAN.md`](docs/PLAN.md).

## Layout

| Path | What |
|---|---|
| `crates/crucible-core` | Pure domain kernel: `Event`, `Command`, `Aggregate`, `Handles<C>`, views, policies, `Model` builder. No I/O, no async. Compiles to native and `wasm32`. |
| `crates/crucible-host` | The object protocol (commit, receipts, outbox, delivery, drain) over a sync `SqlConn` trait, plus wire types. Compiles to native and `wasm32`. |
| `crates/crucible-memory` | rusqlite-backed `SqlConn`, deterministic scheduler with seeded fault injection, and the Story test DSL. |
| `crates/crucible-conformance` | Fixture model and scenarios every platform must pass, behind an async `Driver` trait. |
| `crates/crucible-cloudflare` | Durable Object host, `transactionSync` shim, alarm-driven outbox drain, typed client. |
| `crates/crucible-iac` | Resource/Provider engine: plan, apply, destroy, local state. |
| `crates/crucible-iac-cloudflare` | Cloudflare providers: Worker script, D1, Queues. |
| `examples/bank` | Reference app used by every milestone. `bank-domain` holds the model and its stories. |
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

## Toolchain

```bash
rustup target add wasm32-unknown-unknown
cargo install worker-build --version 0.9.0 --locked
npx wrangler@4 --version   # local dev only; deploys use the Cloudflare REST API directly
```

## License

Licensed under either of Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)) or MIT license
([LICENSE-MIT](LICENSE-MIT)) at your option.
