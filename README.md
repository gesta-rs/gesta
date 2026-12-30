# Gesta

[![CI](https://github.com/gesta-rs/gesta/actions/workflows/ci.yml/badge.svg)](https://github.com/gesta-rs/gesta/actions/workflows/ci.yml)

A Rust framework for domain-driven backends built with CQRS and event sourcing.
Run the bank [on one Linux or macOS host](website/src/content/docs/infrastructure/native.mdx)
from a checkout, or deploy to Cloudflare. On Cloudflare each aggregate instance, view key
and policy key is a Durable Object with its own SQLite database;
Workers serve the HTTP API. `gesta-deploy-cloudflare` maps a model to Cloudflare resources.
The generic provider deploys them through the [gesta-iac engine](https://crates.io/crates/gesta-iac)
and also works without a model.
Inspired by [Alchemy](https://alchemy.run).

> **Status: pre-alpha.** Gesta 0.7.0 includes the [single-node native host](docs/milestones/m30-single-node-native-host.md)
> and requires `gesta-iac` 0.4.1. A checkout adds [opt-in native telemetry](docs/milestones/m31-opentelemetry-for-the-object-runtime.md)
> and local Worker diagnostics.
> See the [roadmap](https://gesta-rs.github.io/gesta/project/roadmap/) for planned work and
> the [milestone records](docs/milestones/) for verification results and known limits.

## Start a new project

Extract the seat booking example and test it with Rust 1.91 or later. Cargo fetches Gesta from
crates.io. You don't need a repository checkout or a Cloudflare account.

```bash
mkdir booking && cd booking
curl -fsSL https://github.com/gesta-rs/gesta/archive/refs/tags/v0.7.0.tar.gz |
  tar -xz --strip-components=3 gesta-0.7.0/examples/first-project
cargo test -p first-domain
```

To run the Worker locally, [install the Worker toolchain](https://gesta-rs.github.io/gesta/start/install/#rust),
then run this from `booking`:

```bash
FIRST_ACCESS_KEY=local-only cargo run -p first-infra -- dev --stage local --port 8787
```

The [model](examples/first-project/domain/src/lib.rs) books one seat at a time. Its
[story](examples/first-project/domain/tests/booking.rs) checks that a second booking fails.
The [Worker](examples/first-project/worker/src/lib.rs) serves commands and reads. The
[infra program](examples/first-project/infra/src/main.rs) runs it locally or deploys it.
Deployment state stays in local files by default. To share a stage with CI, use an existing service
by URL or deploy a [state Worker](https://gesta-rs.github.io/gesta/infrastructure/remote-state/).

[Book a seat and read its availability](https://gesta-rs.github.io/gesta/start/install/#send-a-command).
Use `local-only` only with `dev`. Stop the Worker with Ctrl+C.

## Documentation

The docs site is at **https://gesta-rs.github.io/gesta/**: a tutorial that builds the bank example, the
concepts, infrastructure guides, generated reference, how each guarantee holds, and the API docs. CI
publishes it from `main`. Its sources live in [`website/`](website/); build and preview them locally
(Node.js 22 or later):

```bash
cd website && npm install && npm run dev   # http://localhost:4321
```

Its sources are `website/src/content/docs/`. Start with `start/what-is-gesta.mdx`.

## Run from a checkout

```bash
git clone https://github.com/gesta-rs/gesta.git
cd gesta
cargo test --workspace                                   # the framework, the bank's stories, the docs' code
cargo run -p bank-infra -- dev --port 8788               # the bank under wrangler dev, no credentials
cargo run -p bank-infra -- dev --worker recorder --port 8789   # the store the bank's Feed posts to
BANK_URL=http://127.0.0.1:8788 cargo test -p bank-e2e -- --ignored
cargo test -p gesta-memory --features postgres --test postgres # Postgres projections, in Docker
```

The toolchain (worker-build 0.9, a nightly with `rust-src` for Worker builds, wrangler, and Docker
for the Postgres suites) is on the site's Install page (`website/src/content/docs/start/install.mdx`).

## Repository

| Path | What |
|---|---|
| `crates/` | Domain, runtime, testing, clients, infrastructure, providers and state storage |
| `examples/first-project` | An independent workspace for the registry release: seat bookings, a Worker and an infra program |
| `examples/bank` | The reference app: domain and stories, native server, Worker, infra program, end-to-end tests |
| `website/` | The docs site; `website/snippets` holds the code its pages include |
| `docs/PLAN.md` | The decisions that shape gesta, platform facts, and the milestones to come |
| `docs/milestones/` | Each finished milestone's record: what shipped, results, decisions, findings |
| `.github/workflows/ci.yml` | Checks PRs, reuses verified merge trees, rehearses packages and publishes the site |
| `spikes/` | Experiments (Phase 0, and M14's hibernatable WebSockets); findings in `spikes/FINDINGS.md` |

Contributors and coding agents: read [`AGENTS.md`](AGENTS.md).

## License

Licensed under either of Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)) or MIT license
([LICENSE-MIT](LICENSE-MIT)) at your option.
