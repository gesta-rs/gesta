# M27: Independent infrastructure state

Local verification, 2026-12-25. Publication and the real-account run are pending.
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

Local builds used the sibling engine checkout. The staged consumers used its packaged archive
in a local registry. Publish `gesta-iac` 0.4 first, then the external providers on their 0.2
line. Refresh the lockfiles against the published engine. Bootstrap the two new packages and
configure Trusted Publishing before the shared 0.5 release.

The live run still needs approval and a local row measurement. Use an isolated store, check
that destroy refuses an occupied stage, and remove the store only after its stages are empty.
