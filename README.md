# Crucible

A Rust framework for domain-driven backends built with CQRS and Event Sourcing, running on Cloudflare:
Workers serve the API, Durable Objects host aggregates, views and policies, and a native Rust
Infrastructure-as-Code engine deploys it all. Inspired by [Alchemy](https://alchemy.run).

> Status: pre-alpha. Phase 0 (de-risking spikes, [`spikes/FINDINGS.md`](spikes/FINDINGS.md)), M1 (core kernel,
> object protocol, in-memory runtime, stories, conformance suite), M2 (the Durable Object runtime, run locally under
> `wrangler dev`) and M3 (the IaC engine, proven against a fake cloud) are complete. Next up is M4: Cloudflare
> providers and a real deploy. The roadmap is in [`docs/PLAN.md`](docs/PLAN.md).

## Layout

| Path | What |
|---|---|
| `crates/crucible-core` | Pure domain kernel: `Event`, `Command`, `Aggregate`, `Handles<C>`, views, policies, `Model` builder. No I/O, no async. Compiles to native and `wasm32`. |
| `crates/crucible-host` | The object protocol (commit, receipts, outbox, delivery, drain) over a sync `SqlConn` trait, plus wire types. Compiles to native and `wasm32`. |
| `crates/crucible-memory` | rusqlite-backed `SqlConn`, deterministic scheduler with seeded fault injection, and the Story test DSL. |
| `crates/crucible-conformance` | Fixture model and scenarios every platform must pass, behind an async `Driver` trait; `worker/` serves the fixture as a Worker for the HTTP run. |
| `crates/crucible-cloudflare` | `export_model!` (one Durable Object class per model), DO SQLite `SqlConn`, `transactionSync` shim, alarm-driven outbox drain, typed `Client`, generic HTTP `Router`. |
| `crates/crucible-iac` | Infrastructure as code: `Resource`/`Provider` traits, `Stack` with typed references between resources, plan, write-ahead apply with crash recovery, destroy, locked local state, and the shared `plan`/`deploy`/`destroy` command line. |
| `crates/crucible-iac-cloudflare` | (M4) Cloudflare providers: Worker script, D1, Queues. |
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

### Infrastructure

An infra program declares resources; references between them are the dependency graph:

```rust
crucible_iac::run("bank", providers, |stack| {
    let db = stack.add("ledger", D1Database { name: "ledger".into() });
    let api = stack.add("api", WorkerScript { d1: vec![("LEDGER_DB".into(), db.output("id"))], ..script() });
    stack.output("url", api.output::<String>("url"));
}).await
```

`bank-infra plan|deploy|destroy|outputs|unlock --stage dev` then plans the difference from the last deploy and
applies it: creates, updates and replaces concurrently in dependency order, then deletes (resources no longer declared,
and old copies left by replaces) after everything that used them. The plan is the most a deploy will do: a value that
is only known after apply (the id of a bucket being replaced, say) is shown as such, and if knowing it turns a planned
update into a replace, that step is refused and the next plan shows the replace. State lives in `.crucible/state/{stack}/{stage}/`.
Each resource's row is written before every provider call, so a crashed or interrupted deploy resumes where it stopped.
The engine's tests crash the state store at every write of a multi-deploy script, and fail every provider call before
and after it takes effect, and check that the next run converges with nothing duplicated or leaked.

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
