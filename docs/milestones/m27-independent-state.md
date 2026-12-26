# M27: Independent infrastructure state

Done 2026-12-26. Released in Gesta 0.5.0.
Design: `docs/superpowers/specs/2026-12-25-m27-independent-state-design.md`.

A stack chooses its providers and its store separately. Local files need no registration.
`gesta-state-client` opens a service URL and lists stages. `gesta-state-cloudflare` discovers
named stores and manages the Worker. The bank installs both. The provider alone brings neither
into an application's dependency graph.

## Compatibility

The engine's `StoreChoice::Cloudflare` and single opener give way to named selectors and
`Runner::backend`. The engine owns built-in state commands. The selected backend handles its
own commands before a session opens, so `state init` can create a missing service. The state
Worker's identity, protocol and stored data do not change.

`state destroy` checks ownership before sending the store token. After inventory and confirmation
it checks ownership and the Worker id again. Stop concurrent deployments and stage writes first.
Cloudflare deletes by name, and a stage listing does not lock the store.

## Evidence

- The engine's CLI, selection, migration, history and reference suites passed 72 tests. The
  affected workspace suites passed 254 offline tests. The release scripts passed 45 tests.
- A staged consumer planned and applied a D1 database against the fake account with local files.
  A separate consumer listed a stage by URL. Cargo's normal and build graphs contained no state
  crates in the first consumer and no Cloudflare provider in the second.
- All five HTTP store and inventory tests passed under `wrangler dev`. The published 0.3.0
  Cloudflare client wrote a sealed stage. The new client planned no changes and read the same
  outputs and history. After the new client rotated the generated secret, the old client read
  the changed outputs and the extended history. Neither client migrated the stage.
- `bank-ops dev` resolved different bank URLs and sealed keys from local and remote fixtures
  for the same stage. `bank-infra dev` rendered without a token or a reachable store when the
  program had no stack references.

## Mutation checks

- Selecting local files after a failed lookup let a misspelled remote selector deploy three
  resources. `a_bad_or_unopenable_choice_stops_the_run_before_the_program` failed.
- Skipping the ownership check reached token lookup for a foreign Worker.
  `destroy_yes_never_contacts_a_foreign_worker_or_deletes_it` failed.

Both mutations ran in isolated copies. The unmodified guards passed both tests.

## Release and live verification

The first staged consumers used a local registry. The released consumers used `gesta-iac`
0.4.0 from crates.io. The four external providers shipped as 0.2.0. The release workflow
verified all 12 Gesta 0.5.0 checksums and built the external project from crates.io.

The local budget rehearsal used Rust 1.93.1, nightly 1.102.0 (2026-12-10), worker-build 0.9.0
and Wrangler 4.177.0. Under `wrangler dev`, two sealed stages with 24 generated secrets each
wrote 1,509 Durable Object rows across 232 logged calls. This included repeat deploys, plans,
output reads, ops references and teardown. The fixture exercised the state Worker without
provisioning Cloudflare resources.

On Cloudflare, the first `state init` uploaded the Worker and reached the version endpoint,
but `GET /v1/stages` returned 404. `state list` then succeeded. Repeating `state init` with
the same name and token succeeded. In 0.5.0 the readiness loop retried the version probe
but not the inventory request.

The bank and ops deployed to that store. Plans reported 9 and 1 unchanged resources.
Ops read the bank's URL and sealed access key. The bank returned HTTP 200 with the key
and 401 without it. `state destroy --yes` refused to delete the occupied store.
The inventory still showed 9 bank rows and 1 ops row.

Account usage started at zero. Before teardown the bank reported 28 D1 rows written.
Before and after store deletion, account usage showed 32 D1 rows and zero Durable Object
rows written. Analytics lag and drop deleted namespaces. The reported zero is not a
measurement of the store's writes. Count the local rehearsal against the day's budget.

Ops was destroyed first, then the bank after unprotecting its archive. Both stages had
zero rows before store deletion. The final API inventory found no matching Workers, D1
databases, queues, R2 buckets, KV namespaces, custom domains or routes.
