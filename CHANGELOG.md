# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.8.1](https://github.com/gesta-rs/gesta/compare/v0.8.0...v0.8.1) - 2026-12-30

### Other

- Use indexed lane heads with and without drain telemetry
- Merge main to pick up runtime telemetry and the 0.8 release
- Index Durable Object queries and skip outbox backlogs

## [0.8.0](https://github.com/gesta-rs/gesta/compare/v0.7.0...v0.8.0) - 2026-12-30

### Other

- Observe the object runtime with opt-in OpenTelemetry
- Avoid allocating native databases for empty directory passes

## [0.7.0](https://github.com/gesta-rs/gesta/compare/v0.6.0...v0.7.0) - 2026-12-26

### Other

- Run Gesta on a single native host
- Share object recovery across Memory and Cloudflare
- Gate the payment observer with its test-hook callers

## [0.6.0](https://github.com/gesta-rs/gesta/compare/v0.5.1...v0.6.0) - 2026-12-26

### Other

- Separate application deployment from Cloudflare resources
- update Cargo.toml dependencies

## [0.5.1](https://github.com/gesta-rs/gesta/compare/v0.5.0...v0.5.1) - 2026-12-26

### Other

- Wait for authenticated inventory during state init

## [0.5.0](https://github.com/gesta-rs/gesta/compare/v0.4.0...v0.5.0) - 2026-12-26

### Other

- Keep a command's id through a delete
- Separate remote state from Cloudflare resource providers
- Move gesta-iac to its own repository
- Merge main into claude/zealous-leakey-68f62a
- Keep no plan of a decision once it is settled

## [0.4.0](https://github.com/gesta-rs/gesta/compare/v0.3.0...v0.4.0) - 2026-12-25

### Other

- Keep a command's id through a delete
- Merge main into claude/zealous-leakey-68f62a
- Keep no plan of a decision once it is settled

## [0.3.0](https://github.com/gesta-rs/gesta/compare/v0.2.0...v0.3.0) - 2026-12-25

### Other

- Send an erasure a projection refused until it is taken
- Merge main into claude/competent-swanson-86fb70
- Give up held events a view cannot apply, and merge decisions whole
- Erase the errors that quote an erased event
- Keep erased text out of run reports and dead letters
- Quote no data in a policy's dead letter
- Tell the sender of a failed rewrite or delete
- Refuse an erasure that cannot reach every copy
- Let a backfill survive a rollback
- Close four ways a copy could escape an erasure
- Hot keys and long histories
- Keep one instance's text out of another's dead letters
- Mask every word a database's refusal could quote
- Leave no input in the dead letter of a run's pass
- Give gesta-iac its own version
- Secrets and key wrappers ([#9](https://github.com/gesta-rs/gesta/pull/9))
- Move the provider crates to repositories of their own
- Turn preview URLs off whenever a Worker reports them on
- WorkerScript on the Workers API
- Spike the Workers API for M24.1
- Decide a route's and a custom domain's owner by its Worker, also by recorded id
- Cloudflare coverage

## [0.2.0](https://github.com/gesta-rs/gesta/compare/v0.1.1...v0.2.0) - 2026-12-23

### Other

- The real account on the free plan ([#7](https://github.com/gesta-rs/gesta/pull/7))

## [0.1.1](https://github.com/gesta-rs/gesta/releases/tag/v0.1.1) - 2026-12-23

### Other

- Move release configuration to gesta-rs and prepare 0.1.1
- Prepare the first Gesta release with release-plz
- Report projection outages and close rewrite runs
- Sign consistency tokens and rotate vault roots
- External projections
- Keep a rewrite run's input out of its object and status
- Rewriting history
- Live views over hibernatable WebSockets
- Rename crucible to gesta

## [0.1.0](https://github.com/gesta-rs/gesta/releases/tag/v0.1.0) - 2026-12-21

### Other

- Prepare the first Gesta release with release-plz
- Report projection outages and close rewrite runs
- Sign consistency tokens and rotate vault roots
- External projections
- Keep a rewrite run's input out of its object and status
- Rewriting history
- Live views over hibernatable WebSockets
- Rename crucible to gesta
