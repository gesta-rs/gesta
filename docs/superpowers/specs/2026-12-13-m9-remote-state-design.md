# M9 design: remote state on a Durable Object, a version log, stack references

Status: approved 2026-12-13. Roadmap entry: `docs/PLAN.md`, **M9**. This spec refines that entry;
where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| What the state Worker is | Rust. Its logic is a pure protocol crate over a small sync SQL trait, run on rusqlite in tests and on Durable Object SQLite in the Worker. |
| How the store is deployed | `state init` runs crucible's own `WorkerScript` provider against an in-memory state, with a fixed script name. Any machine can init or upgrade; there is no bootstrap state. |
| How a run finds the store | `CRUCIBLE_STATE=cloudflare[:NAME]` finds the Worker through the Cloudflare API; an explicit URL also works. The token is `CRUCIBLE_STATE_TOKEN` from any secret source. |
| Concurrency | A lease per stage with a fencing token. Every write carries the token; any other token is refused. No per-row revision. |
| History | A version log of every write, in the same transaction, kept for `history_days` (30). `state history` and `state restore --to SEQ`. |
| Stack references | OpenTofu's model: outputs are sealed under the referenced stage's data key, and the reader needs a key in that stage's keyring. Resolved at plan time. |

Rejected:
- A small JavaScript Worker: no build at init, but its logic would be tested only under `wrangler dev`.
- A prebuilt Rust bundle in the repo: init needs no toolchain, but the checked-in build must be proven to
  match the source.
- Local bootstrap state (PLAN.md's plan): every machine that upgrades the store needs that directory.
- A self-hosted store, holding its own state: a broken upgrade could leave it unable to read itself.
- Alchemy's login flow (the token in Secrets Store, fetched by a preview Worker, cached under `~/.crucible`).
- Pulumi's model for references (plain outputs readable by anyone with the token): the store would hold
  plaintext.
- History as a snapshot per deploy: misses the states between the writes of a failed deploy.

How others do it, for the record (2026-12-13):
- **Alchemy's Durable Object store** has no lock: writes are unconditional. The Worker sees plaintext and
  encrypts at rest with AES-CTR. Its bucket stores use 60 s leases renewed every 20 s, checked by a read before
  each write and trusted for 5 s, with no fencing. It deploys the store with direct API calls and keeps no state.
- **Terraform and OpenTofu** read another configuration's whole state through `terraform_remote_state`.
  OpenTofu's state encryption makes the reader configure the other stack's key.
- **Pulumi** keeps plain outputs readable to anyone with backend access, and seals secret outputs per stack.

## Part 1: the pieces

### Crates

- **`crucible-state`** (new; wasm and native; no I/O). The store's protocol: request and response types, the
  SQL schema, and two objects, `Stage` and `Index`, over a sync SQL trait (`exec`, `query`, `transaction`).
  Time is passed in (`now_ms`), so tests control expiry. Depends on serde, serde_json, sha2 and thiserror.
  Native tests run it on rusqlite (a dev-dependency).
- **`crucible-state-worker`** (new; wasm; workers-rs). Bearer auth, routing, and two Durable Object classes
  that adapt Durable Object SQLite to the trait: `StateStage`, one per stack and stage, named
  `{stack}/{stage}`, and `StateIndex`, one object named `index`. Built on stable by worker-build, without
  `--panic-unwind`. Clippy denies `unwrap`, `expect`, `panic!` and indexing, as in the runtime crates.
  - Each write and its log entry run in one `transactionSync`, called through `js_sys` as `crucible-cloudflare`
    does. The few lines are copied, not shared: the IaC crates never depend on the runtime crates.
- **`crucible-iac`**:
  - `StateStore` becomes async (`async fn` in the trait, no `Send`). `Engine::open`, `Engine::read` and
    `Session::{rows, stack, plan, plan_destroy, apply, unprotect, outputs}` become async.
  - `Session::close()` (new, async) releases the lock or lease.
  - New store calls: the outputs record, the moved marker, and history (optional per store).
  - Stack references, `state migrate`, `state list`, `state history`, `state restore`.
  - Store selection: `--state`, `CRUCIBLE_STATE`, and `Runner::state(..)` with a hook that builds a store from a
    selector, so `crucible-iac` needs no HTTP.
- **`crucible-iac-cloudflare`**:
  - `DurableStateStore`, the client, over the existing `Transport` seam, so the fault machinery is reused.
  - Finding the store's URL from its script name.
  - `state init` and `state destroy`, handled in its `Runner` beside `dev`, `directory` and `backfill`.
  - `WorkerScript::var` and `DomainWorker::var` take `impl Into<Input<String>>`, and `secret` takes
    `impl Into<Input<Secret>>`, so references can feed them. Existing calls compile unchanged.

### The store trait

```rust
pub trait StateStore {
    async fn lock(&self, stage: &StageId, holder: &str) -> Result<Lock<'_>, StoreError>;
    async fn list(&self, stage: &StageId) -> Result<BTreeMap<String, Vec<u8>>, StoreError>;
    async fn put(&self, stage: &StageId, fqn: &str, row: &[u8]) -> Result<(), StoreError>;
    async fn delete(&self, stage: &StageId, fqn: &str) -> Result<(), StoreError>;
    async fn keyring(&self, stage: &StageId) -> Result<Option<Vec<u8>>, StoreError>;
    async fn put_keyring(&self, stage: &StageId, keyring: &[u8]) -> Result<(), StoreError>;
    async fn outputs(&self, stage: &StageId) -> Result<Option<Vec<u8>>, StoreError>;
    async fn put_outputs(&self, stage: &StageId, record: &[u8]) -> Result<(), StoreError>;
    async fn delete_outputs(&self, stage: &StageId) -> Result<(), StoreError>;
    async fn moved(&self, stage: &StageId) -> Result<Option<String>, StoreError>;
    async fn set_moved(&self, stage: &StageId, to: Option<&str>) -> Result<(), StoreError>;
    async fn force_unlock(&self, stage: &StageId) -> Result<Option<String>, StoreError>;

    /// Log entries before `before`, newest first; `Ok(None)` for a store that keeps no history.
    async fn history(&self, stage: &StageId, before: Option<u64>, limit: usize)
        -> Result<Option<Vec<Entry>>, StoreError> { Ok(None) }
    /// Replace entry `seq`'s bytes in place, under the lease, without logging (rotation only).
    async fn reseal_entry(&self, stage: &StageId, seq: u64, bytes: &[u8])
        -> Result<(), StoreError> { Err(StoreError::NoHistory) }
}
```

- History is two methods with defaults rather than a separate trait: a trait of `async fn`s cannot be used as
  `dyn`.
- `force_unlock` returns the holder it removed, where it used to return a `bool`.
- A store that holds a lease remembers its token and sends it with every write.
- `lock` refuses a moved stage with `StoreError::Moved { to }`.
- New errors: `LeaseLost { holder }`, `Moved { to }`, `Unauthorized`, `Protocol { ours, theirs }`,
  `NoHistory`.
- `LocalFileStore` keeps the outputs record as `.outputs.json` and the marker as `.moved`, beside `.lock` and
  `.keyring.json`.

### The HTTP API, v1

Every route but `GET /v1/version` needs `Authorization: Bearer {token}`. Every request sends
`crucible-state-protocol: 1`.

| Route | Does |
|---|---|
| `GET /v1/version` | `{protocol: 1}` |
| `POST /v1/s/{stack}/{stage}/lease` | Take the lease: `{holder, nonce, ttl_ms}` → `{token, expires_at}`, or 409 with the holder |
| `PUT …/lease/{token}` | Renew |
| `DELETE …/lease/{token}` | Release |
| `DELETE …/lease` | Break (`unlock`): returns the holder it broke, if any |
| `GET …/rows?after=FQN&limit=N` | A page of rows (up to 256) and the next cursor |
| `PUT` or `DELETE …/rows/{fqn}` | Write or delete a row |
| `GET` or `PUT …/keyring` | The keyring |
| `GET`, `PUT` or `DELETE …/outputs` | The outputs record |
| `GET` or `PUT …/moved` | The moved marker |
| `GET …/history?before=SEQ&limit=N` | A page of log entries, newest first |
| `PUT …/history/{seq}` | Re-seal an entry in place (rotation); not logged |
| `GET /v1/stages` | The index, with each stage's row count and lease holder |

- The fqn is one path segment, percent-encoded.
- Writes carry `crucible-lease: {token}` and `crucible-request: {id}`.
- Bodies are the bytes the engine produces: sealed envelopes on a sealed stage. Sent as raw bytes; listings and
  history are JSON with base64 bodies.
- Auth compares the SHA-256 of the presented token with the SHA-256 of the secret, in constant time, so a
  token's length does not leak. A failure is 401 with no detail.
- A Worker refuses a different protocol with 426. A client that meets an older Worker says to run
  `state init`; one that meets a newer Worker says to upgrade crucible.

## Part 2: leases and fencing

- A stage object holds at most one lease: `{token, holder, nonce, since, expires_at}`.
- **`token` is a fencing token**: a per-stage counter that only grows. Each lease taken gets the next value;
  no value is reused, after a release or a break either.
- A lease may be taken when none is live: there is none, it was released, or it expired. Expiry uses the
  store's clock. Clients send a TTL, never a time.
- **Taking is idempotent.** A take with the nonce of the live lease returns that lease, so a lost answer does not
  lock a run out of its own lease.
- **Every write carries the token.** The stage object applies requests one at a time and accepts only the
  current token. Any other gets 409 `LeaseLost`, naming the current holder.
  - Expiry decides only whether another run may take the lease. A run whose token is still current may write and
    renew after expiry: no one can have written meanwhile.
  - The engine treats `LeaseLost` as a store failure. The run stops where it is, as a crash would, and the next
    run resumes from its write-ahead rows.
- **Writes are idempotent.** Each carries a request id. The stage records the ids applied under the current
  lease and answers a repeat without applying or logging it again. The ids are dropped when the lease ends.
- **The heartbeat** is an OS thread with its own HTTP client. It renews every TTL / 3 and retries with backoff.
  It is not a task on the deploy's runtime: `worker-build` and the `[y/N]` prompt block that runtime for
  seconds or minutes.
- TTL: 60 s by default. Allowed: 1 s to 10 min.
- **Release.** `Session::close()` releases the lease. A dropped session's heartbeat thread releases it on the way
  out; failing that, the TTL frees the stage.
- **`unlock` breaks the lease**: it clears it and advances the token, so the old holder's next write is refused.
  It asks first unless `--yes` when the lease is live, naming the holder and when it expires.
- **Reads need no lease**: rows, the keyring, outputs and history. `plan` still takes the lease, as it takes the
  lock today.
- `LocalFileStore` is unchanged: an exclusive lock file, no TTL, no fencing.
- **No per-row revision** (a deviation from PLAN.md). The token already allows one writer per stage, and the
  object serializes its writes.

## Part 3: the version log

- Every write to a stage object appends an entry in the same transaction:
  `{seq, at, holder, token, request, op, fqn, bytes}`.
  - `seq` is per stage and only grows. `at` is the store's clock.
  - `op`: `put`, `delete`, `outputs`, `delete_outputs`, `moved`, `keyring`, `migrated`.
  - `bytes`: the sealed row or record exactly as written; none for deletes.
  - Keyring entries record only metadata: the data key id and the wrapper ids. The log never holds a wrapped key,
    so it cannot bring back a removed one.
- **Retention.** Entries older than `history_days` (30 by default; 1 to 3,650) are pruned, except one
  baseline per fqn: its newest entry older than the horizon. A baseline whose fqn was deleted before the
  horizon is pruned too. So the stage at any `seq` inside the window can be rebuilt. Pruning removes at most 100
  entries per write.
- **`state history [ID] [--limit N]`**: newest first, seq, time, holder, op and fqn. With the stage's keys, a put
  also shows the row's status and instance id. A store without history says so.
- **`state restore --to SEQ [--yes]`**:
  1. Rebuild the stage at `SEQ`: each fqn's latest entry at or before it; an fqn deleted by then is absent. The
     outputs record is rebuilt the same way.
  2. Open each rebuilt row with the current keyring, and print what changes, by fqn: status and instance id, now
     and then.
  3. Ask, then write under the lease through the normal path. The restore is logged, and undone by restoring to
     the seq before it.
  - It never restores the keyring.
  - It refuses a `SEQ` the log cannot rebuild: older than the window, or before the log's first entry. A stage
    migrated from a store without history starts its log at its `migrated` entry.
  - The docs present it as recovery from a bad write. The next `plan` shows what the restored state means for
    the cloud, and the providers' observe-first reconcile converges.
- **Rotation re-seals the log.** `state rekey --rotate-data-key` opens and seals again every log entry under the
  new data key, between sealing the rows and dropping the old key. A key removed and then rotated out opens
  nothing, history included.
- **Which stores keep it**: the durable store and `MemoryStore`. `LocalFileStore` does not.
- **Cost**: each write becomes two Durable Object rows, plus pruning. About 2 KB of storage per entry.

## Part 4: choosing the store, init, auth, migrate

### Choosing

The first that is set wins: `--state VALUE`; `CRUCIBLE_STATE` from the environment or any secret source;
`Runner::state(..)`; `local`.

| Value | Store |
|---|---|
| `local` | `LocalFileStore` at `.crucible/state` |
| `cloudflare` | the Worker `crucible-state` |
| `cloudflare:NAME` | the Worker `crucible-state-NAME` |
| `https://…`, or `http://` on a loopback address | that URL |

- The `cloudflare` values find the URL from the account's workers.dev subdomain (`GET /workers/subdomain`),
  with the deploy's Cloudflare credentials.
- The URL is never printed. Errors replace its host, as the M8 admin commands do.
- The token is `CRUCIBLE_STATE_TOKEN`, from the secret sources.

### `state init [--write FILE] [--history-days N]`

Cloudflare runner only, with a `cloudflare` value.
1. Build `crucible-state-worker` with worker-build (release, stable). The crate is found beside
   `crucible-iac-cloudflare` in the workspace; finding it in a published crate is deferred.
2. The token: from the secret sources, or 32 random bytes appended to `FILE` with `--write`, as `state keygen`
   does. Without either, init refuses. It never prints the token.
3. Run crucible's engine on a `MemoryStore` with one `WorkerScript`: the fixed name; the classes `StateStage` and
   `StateIndex`, both SQLite; the token as a Worker secret; vars `CRUCIBLE_STATE_PROTOCOL` and
   `CRUCIBLE_STATE_HISTORY_DAYS`; workers.dev on; tags for stack `crucible-state` and stage `NAME`. Reconcile
   finds an existing script by name and updates it.
4. Wait until `GET /v1/version` answers the protocol (a new workers.dev route can answer 404 for seconds), then
   make one authenticated call.

Rerunning init upgrades the Worker in place; the Durable Objects keep their data. A new
`CRUCIBLE_STATE_TOKEN` rotates the token; the old one stops working at once.

### The index, `state list`, `state destroy`

- The Worker registers a stage in the index before forwarding its lease take. The index may list a stage that
  has since been emptied, but never misses one with rows.
- `state list`: each listed stage's row count and lease holder.
- `state destroy [--yes]`: refused while any listed stage holds rows, naming them. Otherwise it deletes the
  script by name, with its Durable Objects and their logs. A store already gone counts as destroyed.

### `state migrate --to VALUE [--yes]`

Moves one stage. Every step can be repeated; a crash anywhere converges when it is run again.
1. Take the source's lock or lease, and the target's lease. The target must be empty, or hold exactly the
   source's bytes (a resumed migrate).
2. Copy the keyring, the rows and the outputs record, byte for byte. When both stores keep history, copy the
   source's log first. The target's log then gets a `migrated` entry.
3. Verify: list the target and compare bytes.
4. Write the source's moved marker, then delete its rows, keyring and outputs.

- The AAD names stack, stage and fqn, not the store, so sealed bytes open anywhere: migrate needs no keys.
- A run against a moved stage is refused: "bank/prod moved to cloudflare:NAME; set
  CRUCIBLE_STATE=cloudflare:NAME". An explicit URL is named "a remote store".
- Migrating back into a moved stage clears its marker.

## Part 5: stack references

### The outputs record

- After a deploy in which every step succeeded, the engine writes `{format: 1, deployed_at, outputs}`: the
  resolved outputs, as the report prints them.
- It is sealed like a row, under the name `.outputs` (ids cannot start with `.`), so the AAD binds it to its
  stack and stage. On a plaintext stage it is plain JSON.
- A secret output holds its value, inside the sealed record, as generated secrets do in sealed rows. Secret
  outputs need sealed state (M7), so a value never lands in plaintext.
- A deploy writes the record whenever it differs from the stored one, a deploy with no changes included, so a
  stage deployed before M9 gets its record on its next deploy.
- A deploy with a failed step keeps the previous record.
- `destroy` deletes the record before its first delete step.

### The API

```rust
let bank = stack.reference("bank", "prod");
let url: Input<String> = bank.output("url");          // dotted paths walk into the value
let key: Input<Secret> = bank.output("access_key");   // a secret output arrives as a Secret
worker.var("BANK_URL", url).secret("BANK_ACCESS_KEY", key);
```

- `reference` returns a `StackRef`, not a `Result` (a deviation from PLAN.md). A bad stack or stage name is a
  stack error, so the plan reports every problem at once.
- `output` makes an `Input::Ref` whose fqn is `@bank/prod`. `@` cannot start a resource id, so the existing
  reference walk carries it.

### Resolving

1. Before planning, the engine collects the `@` references in props and outputs, reads each stage's outputs
   record (no lease) and opens it with the run's keys. A typed passphrase is tried there too.
2. The diff sees the values. A changed value is an update of whatever uses it.
3. The plan names what it read: "Reads bank/prod (deployed 2026-12-13 10:42): url, access_key (secret)".
4. The apply uses the values the plan read.

- A secret output becomes a `Secret` in the process's registry, named `bank/prod:access_key`. Props hold only
  its hash, and plans show `(secret)`.
- Plan errors, reported together:
  - `bank/prod has no outputs: has it been deployed?`
  - `bank/prod has no output "url"`
  - `no key opens bank/prod (its keyring holds sk-…, passphrase)`
  - `output "url" of bank/prod is not secret`, and `output "access_key" of bank/prod is secret: read it as a
    Secret`
- References resolve within the run's store only.
- Dependents are not redeployed automatically: their next `plan` shows the change.
- `dev` resolves references read-only through the selected store.

## The bank

- `bank-infra` is unchanged but for `Runner::state` documentation: the store comes from `CRUCIBLE_STATE`.
- **`bank-ops`** (new, `examples/bank/bank-ops`): a stack with one inline JavaScript Worker. Its `BANK_URL` var
  and `BANK_ACCESS_KEY` secret are references to the bank's `url` and `access_key` outputs. `GET /check`
  calls the bank's `/accounts` with the key and reports the status.
- `bank-e2e` gains an ignored test that calls the bank through ops (`OPS_URL`).

## Verification

**Offline**
- A store conformance suite, run against `MemoryStore`, `LocalFileStore`, and `DurableStateStore` over an
  in-process transport that runs `crucible-state` on rusqlite:
  - rows, paging, the keyring, the outputs record, the moved marker;
  - with leases: a stale token refused; expiry and takeover; renewal after expiry while current; `unlock`
    breaking a live holder; an idempotent take; a repeated write applied and logged once;
  - with history: an entry per write, atomically; the baseline kept by pruning; the stage rebuilt at any seq.
- The engine's crash suite (25 write points) and fault suite (26 runs) pass on the durable store.
- A transport fault suite fails each store request of a deploy script before and after it takes effect; every
  run converges on the next.
- The heartbeat: a program that blocks its thread for 3 × TTL keeps its lease.
- Migrate: crashing at every step converges, local → durable, durable → local and durable → durable; a run
  against the source is refused.
- History: a restore and its undo; the keyring untouched by restore; after a rotation, every entry opens without
  the old data key.
- References: every plan error; a changed value planned as an update; the plan naming what it read; a failed
  deploy keeping the old record; destroy deleting the record first.
- Mutation checks, each caught by a named test:
  - a stale token accepted;
  - the log entry written outside the write's transaction;
  - the baseline pruned;
  - rotation not re-sealing the log;
  - migrate deleting the source before writing the marker;
  - the outputs record written after a failed step;
  - destroy deleting the record after its first delete;
  - request-id dedupe dropped;
  - the heartbeat run as a task on the deploy's runtime.

**Under `wrangler dev`**: the state Worker on port 8787. The store suite and a fake-provider deploy script run
over HTTP against it, with TTLs of 1 to 3 s.

**Real account**: store `cloudflare:m9`, stage `m9`, sealed with a state key.
1. `state init --write` a scratch dotenv file.
2. Deploy the bank with remote state; bank e2e.
3. A concurrent `plan` is refused, naming the holder.
4. Deploy `bank-ops`; its e2e through ops.
5. `state history`; a restore and its undo on ops.
6. `state migrate` ops to `local` and back.
7. Destroy both stacks, `state list`, `state destroy`.
8. List scripts, D1 databases, queues, R2 buckets and Durable Object namespaces through the REST API: nothing with
   the `bank-m9-`, `bank-ops-m9-` or `crucible-state-m9` prefixes remains.

About 1,500 Durable Object rows in all, most of them the bank's own e2e. The free plan allows 100,000 a day
across the account, shared with the M10 session.

## Docs

- New guide: remote state (init, selection, tokens, leases, history, migrate).
- New guide: stack references.
- How it works: state (leases and fencing, the log, the protocol).
- Reference: the CLI (regenerated from `USAGE`), limits (TTL, `history_days`, page sizes), the state store's
  HTTP API.
- The infrastructure concept page; AGENTS.md's glossary (lease, fencing token, version log, outputs record,
  stack reference) and repository map.
- PLAN.md's done section and the README status at the end.

## Build order

1. The async `StateStore`, a mechanical change with every test green.
2. `crucible-state` on rusqlite, and the store conformance suite over memory, local and the in-process durable
   store.
3. Leases, fencing and request ids; `DurableStateStore` over `Transport`; the heartbeat thread.
4. The version log, `state history`, `state restore`, rotation re-sealing the log.
5. The outputs record and stack references.
6. `crucible-state-worker`, and the `wrangler dev` rung.
7. Store selection, `state init`, `state list`, `state destroy`, `state migrate`.
8. `bank-ops`, the docs, the real account, the done section.

## To verify while building

- Each write and its log entry commit together in `transactionSync` on Durable Object SQLite, and roll back
  together on an error.
- Deleting a script with Durable Object classes deletes their namespaces and data.
- `GET /workers/subdomain` and the route delay for a new script's workers.dev URL.
- worker-build on stable for a Worker that never panics; the bundle's size.
- `Date.now()` in a Durable Object request is good enough for lease expiry (it advances across I/O only).
