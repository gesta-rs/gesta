# Crucible

A Rust framework for domain-driven backends built with CQRS and Event Sourcing, running on Cloudflare:
Workers serve the API, Durable Objects host aggregates, views and policies, and a native Rust
Infrastructure-as-Code engine deploys it all. Inspired by [Alchemy](https://alchemy.run).

> Status: pre-alpha. Phase 0 (de-risking spikes, [`spikes/FINDINGS.md`](spikes/FINDINGS.md)), M1 (core kernel,
> object protocol, in-memory runtime, stories, conformance suite), M2 (the Durable Object runtime, run locally under
> `wrangler dev`), M3 (the IaC engine, proven against a fake cloud), M4 (Cloudflare providers; the bank deployed
> and tested on a real account) and M5 (macros, D1 projections and migrations, queues, consistency tokens, receipt
> retention, `dev` from the stack) are complete. M6–M14 are planned. The roadmap is in [`docs/PLAN.md`](docs/PLAN.md).

## Layout

| Path | What |
|---|---|
| `crates/crucible-core` | Pure domain kernel: `Event`, `Command`, `Aggregate`, `Handles<C>`, views, policies, D1 projections and migrations, typed `Binding<K>` names, `Model` builder. No I/O, no async. Compiles to native and `wasm32`. |
| `crates/crucible-macros` | `#[derive(Event)]`, `#[derive(Command)]` and `#[aggregate]`, re-exported by `crucible-core` (default `macros` feature). |
| `crates/crucible-host` | The object protocol (commit, receipts and their retention, outbox, delivery, drain, consistency tokens) over a sync `SqlConn` trait, exactly-once D1 projection batches, and wire types. Compiles to native and `wasm32`. |
| `crates/crucible-memory` | rusqlite-backed `SqlConn`, deterministic scheduler with seeded fault injection, in-memory D1 databases and queues, and the Story test DSL. |
| `crates/crucible-conformance` | Fixture model and scenarios every platform must pass, behind an async `Driver` trait; `worker/` serves the fixture as a Worker for the HTTP run. |
| `crates/crucible-cloudflare` | `export_model!` (one Durable Object class per model), DO SQLite `SqlConn`, `transactionSync` shim, alarm-driven outbox drain to objects, queues and D1, queue `consume`, typed `Client`, generic HTTP `Router`. |
| `crates/crucible-iac` | Infrastructure as code: `Resource`/`Provider` traits, `Stack` with typed references between resources, plan, write-ahead apply with crash recovery, destroy, locked local state, and the shared `plan`/`deploy`/`destroy` command line. |
| `crates/crucible-iac-cloudflare` | Cloudflare providers over the REST API: Worker script (modules, bindings, secrets, Durable Object classes, workers.dev), D1 database (with migrations), queue, queue consumer; `DomainWorker` builds a model's Worker with worker-build; `run` adds `dev`, which runs the stack under `wrangler dev`. |
| `examples/bank` | Reference app used by every milestone: `bank-domain` (model and stories), `bank-worker` (the Worker), `bank-infra` (its deployment), `bank-e2e` (HTTP tests). |
| `spikes/` | Throwaway experiments that validate platform assumptions. Not part of the workspace. |

## A domain

Events, commands and aggregates are plain types; macros write the trait impls:

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
pub enum AccountEvent { Opened { owner: String }, Deposited { amount: u64 }, Withdrew { amount: u64 } }

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Balance, rejection = Rejection)]
pub struct Withdraw { pub amount: u64 }

#[aggregate(state = AccountState, event = AccountEvent)]
impl Account {
    fn evolve(state: &mut AccountState, event: &AccountEvent) { /* fold */ }

    #[handles(reply = balance)]
    fn withdraw(state: &AccountState, command: &Withdraw) -> Result<Vec<AccountEvent>, Rejection> { /* decide */ }
}
```

Views (state in Durable Objects, read with a consistency token from the command's receipt), policies (send commands,
or enqueue to a Cloudflare Queue) and D1 projections (SQL computed at commit, applied exactly once) all subscribe to
an aggregate's events. Bindings are typed constants shared by the Worker and its deployment:

```rust
pub const ALERTS: Binding<Queue<Alert>> = Binding::new("ALERTS");
pub const LEDGER: Binding<D1> = Binding::new("LEDGER");
pub const MIGRATIONS: &[Migration] =
    crucible_core::migrations!("../migrations", "0001_accounts.sql", "0002_alerts.sql");

Model::builder("Bank")
    .aggregate::<Account>(Account::handles_all)
    .view::<AccountSummary>(|v| v.of::<Account>())
    .policy::<WelcomeBonus>(|p| p.of::<Account>().sends::<Account, Deposit>())
    .policy::<LargeWithdrawals>(|p| p.of::<Account>().enqueues(ALERTS))
    .projection::<Accounts>(|p| p.of::<Account>())   // writes to LEDGER
    .build()
```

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
crucible_iac_cloudflare::run("bank", |stack| {
    let ledger = stack.add("ledger", D1Database::default().migrations(MIGRATIONS));
    let alerts = stack.add("alerts", Queue::default());
    let api = DomainWorker::build(bank_domain::model().manifest(), "../bank-worker")
        .d1(LEDGER, &ledger)             // the database's id, known once it exists
        .queue(ALERTS, &alerts)          // a Queue<Alert> binding takes only a queue
        .secret("BANK_ACCESS_KEY", key)  // state keeps only a hash
        .workers_dev(true)
        .add(stack, "api");
    stack.add("alert-consumer", QueueConsumer::new(&alerts, &api));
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
and after it takes effect, and check that the next run converges with nothing duplicated or leaked. The Cloudflare
providers get the same treatment against a fake account that enforces the real API's rules (`crates/crucible-iac-cloudflare/tests`).

### On Cloudflare, locally

The same conformance suite runs over HTTP against real Durable Object SQLite under `wrangler dev`, plus end-to-end
tests of the bank. The bank runs from its stack: `bank-infra dev` renders `.crucible/dev/{stage}/wrangler.jsonc` from
what the stack declares (Durable Object class, D1 database and its migrations, queue producer and consumer, vars,
secrets into `.dev.vars`), applies the migrations locally and runs `wrangler dev`. It needs no Cloudflare credentials.

```bash
(cd crates/crucible-conformance/worker && npx wrangler@4 dev --port 8787)
CRUCIBLE_URL=http://127.0.0.1:8787 cargo test -p crucible-conformance --test http -- --ignored worker_conforms

cargo run -p bank-infra -- dev --port 8788
BANK_URL=http://127.0.0.1:8788 cargo test -p bank-e2e -- --ignored
```

Add `--var CRUCIBLE_FAULT_DELIVER:0.3 --var CRUCIBLE_FAULT_ACK:0.3` to `wrangler dev` (for the bank, after `--`) for a
chaos run: deliveries fail and acknowledgements get lost, and every check must still pass (views converge, the welcome
bonus is paid once, each projection row and queued alert is recorded once).

### On Cloudflare, for real

`bank-infra` deploys the bank to your account: it builds `bank-worker` with worker-build and uploads it through the
API, with its Durable Object class and a workers.dev route, creates the D1 ledger and applies its migrations (recorded
in `d1_migrations`, as wrangler does), and creates the alerts queue and its consumer. Requests need
`Authorization: Bearer $BANK_ACCESS_KEY`.

```bash
export CLOUDFLARE_API_TOKEN=… CLOUDFLARE_ACCOUNT_ID=… BANK_ACCESS_KEY=$(openssl rand -hex 32)
cargo run -p bank-infra -- deploy --stage $USER     # prints the url
BANK_URL=<url> cargo test -p bank-e2e -- --ignored  # BANK_ACCESS_KEY is sent along
cargo run -p bank-infra -- destroy --stage $USER --yes
```

The providers' own live test deploys and destroys a throwaway stack (D1, a queue, a Worker and a consumer), so its
token also needs D1 and Queues edit rights: `cargo test -p crucible-iac-cloudflare --test live -- --ignored`.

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
