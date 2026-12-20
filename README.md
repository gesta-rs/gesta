# Gesta

[![CI](https://github.com/nrf110/gesta/actions/workflows/ci.yml/badge.svg)](https://github.com/nrf110/gesta/actions/workflows/ci.yml)

A Rust framework for domain-driven backends built with CQRS and event sourcing, running on Cloudflare.
Each aggregate instance, view key and policy key is a Durable Object with its own SQLite database;
Workers serve the HTTP API; and a native Rust infrastructure-as-code engine deploys it all through the
Cloudflare REST API. Inspired by [Alchemy](https://alchemy.run).

> **Status: pre-alpha.** M1–M15 and M17–M20 are complete: the domain kernel and in-memory runtime, the
> Durable Object runtime, the IaC engine and its Cloudflare providers, macros, D1 projections,
> queues, signed consistency tokens, history at scale (storage guards, upcasters, bounded refold, the R2
> archive, causal stamps), secrets (colour, secret sources including Infisical, sealed IaC state,
> generated secrets, Cloudflare Secrets Store), backfill (the interleaving explorer, catch-up
> cursors, the directory, an ordered merge), remote state (a state Worker with leases, fencing tokens
> and a version log, and stack references), processes (durable timers, sagas, causal parking, the
> `Domain` client and `gesta-client`), operations (drift, adoption, retain and nuke),
> crypto-shredding (sealed values, forget, reveal and root rotation), multi-aggregate decisions (two-phase commit,
> with views that show a decision whole), live views (watches over hibernatable WebSockets that
> resume from a cursor), Durable Object classes (renames, deletes and transfers, a step per
> deploy), rewriting history (sealing or dropping stored events, archives included, and
> deleting an instance), and external projections (Postgres through Hyperdrive, exactly once, and
> any store through a handler, at least once and in order per stream).
> M1–M7, M11–M13 and M19 are verified on a real Cloudflare account, and so is M10's payment suite, which
> M12's and M13's runs included. M8–M10, M14, M15, M17, M18 and M20 are verified in memory and under
> `wrangler dev`. M16 covers outstanding live checks, a day of the free plan at a time. What comes
> next is in [`docs/PLAN.md`](docs/PLAN.md), and each finished milestone's record in
> [`docs/milestones/`](docs/milestones/).

## Documentation

The docs site is at **https://nrf110.github.io/gesta/**: a tutorial that builds the bank example, the
concepts, infrastructure guides, generated reference, how each guarantee holds, and the API docs. CI
publishes it from `main`. Its sources live in [`website/`](website/); build and preview them locally
(Node.js 22 or later):

```bash
cd website && npm install && npm run dev   # http://localhost:4321
```

Its sources are `website/src/content/docs/`. Start with `start/what-is-gesta.mdx`.

## Quick commands

```bash
cargo test --workspace                                   # every crate, the bank's stories, the docs' code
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
| `crates/` | The framework: `gesta-core`, `-macros`, `-host`, `-memory`, `-conformance`, `-cloudflare`, `-iac`, `-iac-cloudflare` |
| `examples/bank` | The reference app: domain and stories, Worker, infra program, end-to-end tests |
| `website/` | The docs site; `website/snippets` holds the code its pages include |
| `docs/PLAN.md` | The decisions that shape gesta, platform facts, and the milestones to come |
| `docs/milestones/` | Each finished milestone's record: what shipped, results, decisions, findings |
| `.github/workflows/ci.yml` | CI: fmt, clippy and the tests on every push and pull request; publishes the site |
| `spikes/` | Experiments (Phase 0, and M14's hibernatable WebSockets); findings in `spikes/FINDINGS.md` |

Contributors and coding agents: read [`AGENTS.md`](AGENTS.md).

## License

Licensed under either of Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)) or MIT license
([LICENSE-MIT](LICENSE-MIT)) at your option.
