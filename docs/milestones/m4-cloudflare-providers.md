# M4: Cloudflare providers + real deploy

✅ Done 2026-12-10. `gesta-iac-cloudflare`: an `Api` over a `Transport`
seam (envelope unwrapping, pagination, retries of 429/5xx/no answer with jittered backoff and `Retry-After`; paths are
account-relative so the account id never reaches an error), providers for `WorkerScript`, `D1Database`, `Queue` and
`QueueConsumer`, `Bundle` (reads worker-build 0.9 output) and `DomainWorker` (a model's Worker from its manifest).
`gesta-iac` gained `Secret` and `Stack::error`. `bank-infra` deploys the bank.
Results on the real account:
- Providers' live test (`tests/live.rs`, a throwaway stack: D1, a queue, a JS Worker with a Durable Object class, D1
  and queue bindings, a var, two secrets and workers.dev, and a queue consumer): 4 creates in 3.1 s; an unchanged
  redeploy sends nothing; v2 (new code, a second DO class, one secret dropped, smaller batches) is exactly 2 updates in
  1.6 s, the DO counter keeps its count and the dropped secret is gone; destroy in 1.3 s; nothing left with the prefix.
- Bank: `plan` builds `bank-worker` (~10 s, 1.48 MB wasm) and shows 1 create; `deploy` prints the workers.dev url;
  `bank-e2e` passes 4/4 against it (~10 s) with the access key, and requests without it get 401; the state file holds
  no key. A redeploy plans "No changes" (identical build output, no requests). A code change plans and applies exactly
  one Worker update, live within ~4 s, and an account opened before it keeps its state. `destroy --yes` leaves no
  `bank-` scripts.
Offline (`tests/providers.rs`) against a fake account that enforces the rules the providers rely on (unique names, one
consumer per queue, bindings must exist, existing DO classes must be declared, omitted secrets are kept, nothing in
use can be deleted), with a v1 → v2 → v3 → destroy script: a D1 create-first replace the Worker follows, a Worker
update adding a class and dropping a secret, a queue replace whose consumer plans a delete-first replace (the new
queue's id is unknown) and runs create-first, the old consumer deleted before the old queue. Each of the script's 32
requests failing before and after it takes effect (64 runs) converges on the next run; 6 of them (lost answers to
creates) recover within the run by finding the resource by name. Crashing the state store at each of its 31 writes
converges too. Mutation checks (keeping dropped secrets, no `exports`, a consumer planning an update over an unknown
queue, a 404 on secret delete treated as an error) are all caught; the third by the plan ceiling.
Decisions and deviations:
- **Durable Object classes are declared, not migrated.** The plan was tag-based migrations with `migration_tag` kept
  in attrs. The live run showed no read endpoint returns a script's migration tag (script list, `settings`,
  `script-settings`), so after a crash the provider cannot observe which migration applied; the second upload failed
  with 412/10079. Every upload now sends `exports: {Class: {type: "durable-object", storage: "sqlite"}}` for all
  classes, which is idempotent and is what the script list reports back (Alchemy's main path does the same). Removing
  a recorded class is refused before any request (it deletes the class's data); renames and transfers are deferred.
- `WorkersDev` is a `workers_dev` prop of `WorkerScript`, not a resource: it is one per-script toggle with no identity.
- Typed binding consts (`Binding<K>`, `gesta-bindings`) are deferred to M5; bindings are strings for now.
- `Secret` serialises as `{name, sha256}` (domain-separated hash), so state and plans never hold the value but a new
  value is an update. Values live in a process-local registry; `Secret::env` reads one. Cloudflare keeps secret
  bindings an upload leaves out, so the provider deletes dropped ones itself.
- Eventual consistency is retried where seen or documented: an upload binding a just-created D1 database or queue, a
  consumer whose script's queue handler is not visible yet (11001), a script delete while its consumer detaches (10064),
  a queue delete while in use, and a consumer delete is polled until gone. A failed create re-finds by name.
- `DomainWorker` builds on every plan (worker-build, `--release --panic-unwind`); module hashes are props, so an
  identical build is no change, and a module that changes between plan and apply is refused. A Worker that does not
  export the manifest's class is a plan error.
- The bank Worker requires `Authorization: Bearer {BANK_ACCESS_KEY}` (constant-time compare) when that secret is bound,
  so the deployment (admin routes on) is not open; `wrangler dev` stays open. `bank-e2e` sends the key when set.
- Known limits: a first deploy's workers.dev url can answer 404 for a few seconds before the route propagates (the
  deploy does not wait for it); the deploy uses the floating nightly via worker-build; no `nuke` by tag yet (Workers
  are tagged `gesta:stack:{s}` and `gesta:stage:{st}` for it).
