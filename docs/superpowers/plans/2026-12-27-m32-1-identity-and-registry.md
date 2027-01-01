# M32.1 implementation plan: identity, registry and stage publication

Status: plan approved 2026-12-28. Core fixture contract v9 approved and frozen 2026-12-29.
[Phase design](../specs/2026-12-27-m32-1-identity-and-registry-design.md).
[Approved milestone](../specs/2026-12-26-m32-iac-state-management-design.md).

**Exit proof:** two clients racing through different selectors converge on one registered
stage and one active owner. A stale writer cannot change either. After every crash a reader
sees one complete revision or a recovery refusal. Legacy mapping leaves the input untouched.

Work in dependency order. Check off a task only with evidence. This plan does not authorize
commits, pushes, publication, cloud writes or migration of user state.

## 0. Engine inventory and core freeze

Planning baseline: [gesta-iac 0.4.1 at 6ea00d6](https://github.com/gesta-rs/gesta-iac/tree/6ea00d695238def910fd9c16790e32f87649fe90)
and this workspace at `990b3a560fa7b61fa42ccc445bc040a3956ed748`. Paths below are relative
to the external engine repository. Check for intervening changes before implementation.

| Engine source | Required change |
|---|---|
| `src/names.rs`, `src/resource.rs` | Split named `StageId` from identity. Keep existing instance encoding and pinned physical-name inputs. Separate `Cx` identity from `DiscoveryScope` evidence. |
| `src/stack.rs`, `src/input.rs`, `src/generated.rs` | Replace `Declared`, `Handle`, reference and generated-secret fqn keys. Resolve forward slots in one evaluation. |
| `src/engine.rs`, `src/plan.rs`, `src/apply.rs` | Split preview from locked `Session`. Bind `Plan` to head and grants at apply. Replace string-keyed `Run` maps, journal concurrent calls and defer old-copy cleanup until safe. |
| `src/state.rs`, `src/select.rs` | Change `ResourceState`, `Codec`, `StateStore`, `MemoryStore`, `LocalFileStore`, `DynStore`, boxed forwarding and `SelectedStore` together. Replace name-derived file paths with immutable locators. |
| `src/seal.rs`, `src/history.rs`, `src/outputs.rs` | Read old name-bound fixtures only with original context. Bind new records to stable ids. Distinguish journal writes from coherent revisions. |
| `src/cli.rs`, `src/drift.rs`, `src/nuke.rs`, `src/migrate.rs` | Audit direct stage opens and discovery. Disable unsupported mutations on the integration branch. |
| `tests/support/mod.rs`, `tests/engine.rs` | Extend `Crashing`, fake `Cloud`, every-crash and provider-failure loops. Run sealed and plain cases. |
| `tests/{recorded,references,select,history,sealed,sealed_fixture,retain}.rs` | Exercise forwarding, recorded values, typed references, interrupted writes, legacy reading and copy disposition. |

- [x] Produce the [v9 fixtures](../fixtures/m32-1/v9/manifest.json) and their
  [byte contract](../specs/2026-12-27-m32-1-identity-and-registry-design.md#shared-fixture-contract-m321-core-v9).
  Earlier candidates are for comparison, not compatibility.
- [x] Walk every schedule from its declared seed. Reject an unproduced or mistyped digest,
  an uncharged dispatch, a changed approval, a stale journal overwrite or client cursor,
  a visible partial owner batch and a second effect after a lost reply. Check abort retirement,
  typed key reuse, local swap replay and grant renewal independently of successful publication.
- [x] Isolate each authority's input map. Replay the 64+1 split and both abort/decision
  orders. Recover from store, provider and keys alone. Verify outcome CAS, declaration and
  obligations CAS, partial charge and release receipts, promotion after abort and terminal
  reads. Reject an implementation that reads another authority's dictionary directly.
- [x] Run the [offline fixture validator](../../../crates/m32-fixtures/src/main.rs) from
  the repository root. Keep it private and independent of every production Gesta crate:

  ```bash
  cargo run --locked -p m32-fixtures
  cargo test --locked -p m32-fixtures
  ```

  Compare the pin, encodings, typed roots, wire inputs, authority-local transitions and
  schedules before any backend run. Check both lost arbitration replies, the flip and gate
  boundaries, prior-operation reclamation, both reductions, dirty CAS, delayed provider
  completion, both ownership splits, partial renewal and stale release confirmation.
  The validator reports structural checks, static transitions and backend-only cases
  separately. Replay v7 and v8 as historical baselines, not compatibility targets.
  Compare every resolution root and recovery page. Reject cross-client scans and stale
  generations. Interrupt bounds admission at both authorities and at the public reply.
  Retry with a fresh grant. Refuse a changed quote even when the totals match.
  Count checked and deferred steps within schedules separately. Unknown checks fail.
  A structural pass checks bytes or shape, not the
  backend response. The mutation suite changes loaded data after checksum verification.
  Run every case on the actual implementations, including the static subset.
- [x] Add typed `Provider::recover` and opt-in initial creates. Test the default
  inconclusive result, a wrong scope, an impossible deletion result, oversized attrs,
  a lost reply and a writer expiring before the journal write.
- [x] Check all six provider correlation fields. For initial creates, persist the final
  negative result against the current attempt. Consume it once under the writer fence.
  Reject a delayed proof even when two attempts share an unknown journal version.
- [x] Authenticate and settle sealed journals for updates, both replacement orders,
  cleanup and deletion. Compare recovered payloads with v9. Require the linked
  `deleted_prior` before opening a replacement create.
- [x] Fence updates, deletes and cleanup in the memory and local registries. Verify
  predecessor paths and the physical copy before admission. Test expiry on each side
  of the call and recover lost replies without sending another mutation.
- [x] Reserve the new instance and execute both replacement orders. Charge both
  delete-first calls before deletion. Reopen `deleted_prior` before creation.
- [x] Verify each observed provider journal and its copies against the publication
  checkpoint and candidate head. Check both replacement orders in `journal_recovery`.
- [x] Prepare successful provider creates, updates and replacements in the memory
  and local registries. Check every observation and the live checkpoint roots under
  the writer fence. Pin the evidence and return the initial inventory cursor.
- [x] Check typed reachability at admission for successful provider operations.
  Compare staged inventory pages in bounded steps. Resume from the stored cursor
  and retain the final verification proof instead of resetting progress.
- [x] Bind ownership decisions to the stored verification proof and close the
  registry gate in the same transaction. Swap stage-only updates without closing
  the gate. Recover both results after takeover.
- [x] Install the decided candidate against the pinned predecessor. Persist the
  stage acknowledgement and begin the ownership shadow under the closed gate.
  Recover after takeover before installation, after it and after shadow creation.
- [x] Apply ownership batches against the pinned previous owners. Persist each
  batch with its cursor and flip the complete shadow under the closed gate.
- [x] Publish the stage evidence, clear only matching dirtiness and reopen the
  gate with the stage acknowledgement. Recover each receipt after takeover,
  including the terminal receipt.
- [x] Use the terminal publication receipt for writer promotion and capacity
  release. Preserve the current head and completed result after the next open.
- [x] Recover a delete-first replacement from the frozen plan, sealed approvals
  and published predecessor after releasing the previous journal. Check both
  lost replies in memory and on disk.
- [x] Retain completed heads for pinned resource reads in memory and on disk.
  Journal each release and replay its effect after restart. Exercise shared
  branch children and identical versions under distinct leaves.
- [x] Pin a visible publication before final release. Keep dirty membership by
  root, page the pinned ids and retain completed heads until a writer-set
  deadline. Test readers that outlive publication and history expiry.
- [x] Seek after the last resource on the same pin. Bound each read to 256
  entries, 4 MiB of frames and 272 index pages. Check cross-leaf reads,
  expired pins, changed digests and separators.
- [x] Store published pages and sealed frames in private, stage-scoped files.
  Journal changed ids before writing. Resolve interrupted writes and unlinks
  from the committed catalog. Exercise range reads after a move and cleanup.
- [x] Store inventory uploads, prepared proof pages and sealed frames in stage
  files. Promote by digest. Interrupt staging and removal before and after
  each sync.
- [x] Plan resource index changes against a pinned root. Test splits,
  merges and separator changes. Count reads and local writes for a change
  and replay against a tree built from 10,000 resources.
- [x] Measure a full 10,000-resource deployment, including publication and
  retention costs outside the resource index. Run the engine's memory case with
  `cargo test --release --test admission program::deployment_scale -- --ignored --nocapture`.
  It also updates one resource and reads and releases the pinned first revision.
- [x] Prepare and publish delete-only operations against the last physical
  copy. Retire the logical id at final release. Refuse cleanup as deletion.
- [x] Publish confirmed old-copy cleanup as maintenance. Preserve the
  current resource, other copies, ownership generation and deployment.
- [x] Prepare surviving resources and last-copy deletions together. Check
  interleaved ids, shared inventory pages and superseded evidence.
- [x] Record create-first reductions to update or no-op before dispatch.
  Recover the unused instance release before and after registry commit.
- [x] Execute reduced updates against the prior copy. Recover a lost reply
  and publish by stage swap without changing ownership.
- [x] Publish satisfied replacements without a provider journal. Verify the
  unchanged resource and evidence, including after release takeover.
- [x] Compare the phase, journal and prior obligations roots. Record refused
  and blocked resolutions and page outstanding work across takeover.
- [x] Prepare and publish partial checkpoints with the settled obligations
  and availability indexes. Preserve the deployment counter. Recover between
  ownership batches and retain failed and blocked work after capacity release.
- [x] Return unavailable resource ids on each pinned page. Combine published
  marks with the pinned dirty set. Check partial publication and a dirty
  reader that outlives a successful replacement.
- [x] Recover terminal obligations by operation id without the original
  frozen plan. Resume a page across capacity release and a new writer.
  Refuse reads under another operation's recovery grant.
- [x] Review the four core groups, internal messages and stateful scenarios against the
  [freeze criteria](../specs/2026-12-27-m32-1-identity-and-registry-design.md#freeze-criteria).
  Freeze v9. Approval covers the contract, not backend conformance.
- [x] Record the approved manifest digest in both phase PRs. Block implementation while
  any reader and writer disagree.
- [x] Distribute the approved bytes under `tests/fixtures/m32-1/v9/` in the engine and
  vendor them here. Pin and check the artifact before conformance in both repositories.
  Compare the packaged engine's fixture directory byte for byte with the pinned source.
  Keep native code and private decoding out of `gesta-state`.

## 1. Engine: typed keys and declaration matching

- [x] Introduce distinct store, project, stack, stage, logical resource and operation ids
  in the engine's `identity` module. Keep physical instance ids separate. Check canonical
  addresses and root-only selectors against v9 in `tests/identity.rs`.
- [x] Implement the binary frame, private resource and journal variants, sealed records and
  strict JSON transport codec in `src/record.rs` and `src/record/`. Run
  `cargo test --locked --lib record::` against the raw v9 inputs before normalization.
  Round-trip valid frames and optional extensions exactly. Reject a lossy rewrite. Test
  the final stored byte cap independently from JSON transport size.
  Check bounded CBOR parsing before allocation, mixed envelopes, sealed-stage downgrade,
  inline generated values, post-open journal identity and copy-specific safeguards.
- [x] Replace the name pair with `StageAddress` and provider `Scope` with `DiscoveryScope`
  in the engine and Cloudflare integration worktrees. Carry a checked `StageBinding` on a
  bound lock. Legacy sessions have none. Refuse non-default projects before using two-name
  paths, routing or provider discovery. Keep physical names and v1 sealing inputs unchanged.
- [x] Bind memory and local registry sessions at acquisition. Verify current membership
  and generations independently of a replayed registration.
- [x] Exercise the released engine in downstream builds.
- [x] Match typed provider declarations against a pinned tree with `Stack::match_declarations`.
  Test provisional parents and children, foreign handles, same-name siblings, repeated and
  reordered evaluation, and an abandoned program in `tests/declarations.rs`.
- [x] Exercise the stage-side reservation transaction in `tests/reservations.rs`. Reopen
  persisted v9 declaration rows before and after each write. Retry by operation and typed
  path, resolve parents and ordinary dependencies to ids, and read recorded attributes from
  the pinned predecessor. Reject stale pins, collisions and late aborts.
- [x] Fence provisional declaration writes in memory and local transactions. Exercise
  acquisition, renewal, release, administrative break, generation exhaustion, expiry
  and takeover. Recover only the pending operation. Check the v9 grant and action matrix.
- [x] Implement the ownership transaction rules in the engine. Keep sibling keys out of
  claims. Check initial claims, ambiguous dispatch, retired ids, exact prior owners,
  outstanding copies, namespace conflicts and captured versus effective cleanup policy.
- [x] Exercise the publication fence from a decided manifest through the terminal receipt.
  Verify transferred branches, leaf slices, count and byte splits, replay across takeover,
  and refusal of stale acknowledgements. Keep owner changes invisible until gate reopen.
- [x] Charge opening, stage and shared registry quotas in memory and local stores.
  Bind the complete quote to its request and reservation. Verify the public dispatch tree,
  count distinct resources and confirm each allowance before reserving an initial provider
  copy. Test partial charges, takeover, replay, contention and pre-claim release.
- [x] Commit the provisional row before reserving its exact ids and instance in the registry.
  Require the admitted plan root and reject unrelated copies and recovery-only claims.
- [x] Persist publication and its paged frontier in each store. Verify the predecessor,
  sealed evidence and inventory before deciding. Crash and reopen at every boundary.
- [x] Run the reservation protocol under remote grants. Enforce the publication fence and
  registry retirement before publishing or releasing a stage key. Promote a recovery
  writer only after both authorities confirm completion.
- [x] Cover same-name queue and bucket, same child name under two typed parents, ambiguous
  shorthand, exact duplicate siblings, escaped slash, invalid escape, double encoding, invalid
  UTF-8, reserved token and each size limit at the boundary and one beyond.
- [x] Replace fqn-only lookup through declaration, forward and recorded handles, plan, apply,
  row keys and graph edges in the new contract. Test that a reference resolves to the intended
  provider attribute and that a recorded edge adds no execution dependency.
- [x] Drive read-only planning, first apply, retry, both replacement orders, cleanup, retention,
  ordinary deletion and recreation from a Rust program in memory and reopened files. Reject
  a stale preview before acquiring the session. Check logical and physical id lifetimes.
- [x] Exercise the same typed program over the remote store. Check stable derived names,
  unchanged sibling state and refusal of a changed provider scope before mutation.
- [x] Map legacy fixtures read-only, including nested fqns, old copies and sealed inputs. Test
  unresolved edges, unknown graph facts and unchanged source bytes. Do not run an upgrade.

## 2. Engine: registry, ownership and heads

- [x] Share authenticated discovery, conditional registration, paged listing and writer
  acquisition through `Catalog`. Recheck preview membership and reference targets before
  acquisition in memory, on disk and through the remote client.
- [x] Define store capabilities for ownership reservation, publication, pinned read and recovery. Implement memory
  and local stores. Keep provider-specific types and network protocols out of the engine.
- [x] Implement explicit bootstrap, project creation, registration receipts and paged
  discovery in the engine's memory and local registries. Race bootstrap and registration,
  replay lost replies across reopen, and refuse conflicting arguments, stale cursors,
  mixed legacy roots, wrong store pins and copied roots opened together.
- [x] Persist bootstrap, project and registration arguments in a private operation
  directory before sending them. Reopen exact requests and reject damaged records.
- [x] Publish revision zero and verify a failed first lease leaves one registered empty
  stage in memory and on disk.
- [x] Repeat the races over the remote
  protocol. Verify historical receipts after rename and retirement.
- [x] Verify the bounded publication manifest and head against the shared object dictionary.
  Walk the inventory against the predecessor. Reject missing versions, substituted heads or
  deltas, different bytes under a known id, changed owner copies and mismatched acknowledgements.
  Pin availability independently from current producers. Reject unreachable page requests.
- [x] Authenticate sealed approvals against the frozen dispatch index. Check the v9 re-diff
  ceilings and ordered roots. In memory and local registries, mark initial creates dirty,
  journal pending work and admit one attempt. Recover the sealed evidence after takeover.
  Refuse stale versions and replaying a journal write as a second dispatch.
- [x] Bind concurrent dispatch indexes to the approved plan and checkpoint. Lose responses on
  both replacement calls. Recover before and after decision. Assert failed, unknown, successful
  and unstarted steps separately. Require an explicit writer grant for recovery work.
- [x] Resume bounded verification from its durable cursor. Test page substitution after
  verification, stage-local digest scope, dirty changes without a new head, shared child
  pages and shared payloads. Replay edge tickets without a second decrement.
- [x] Implement immutable payloads, copy-on-write indexes, read pins and journaled reclamation.
  With 10,000 synthetic resources change one, then deploy unchanged. Count payload writes:
  one then zero. Bound index writes by touched paths and splits. Read through long version
  histories, expire a pin mid-page and interrupt every cleanup batch.
- [x] Bind store costs to the production schema and provider ceilings. Check sealed intents,
  capacity, dirtiness and the pending journal at dispatch. Inject a provider exceeding its
  declared outcome, interrupted terminal release and cleanup exhaustion.
  Assert zero calls on refusal and durable recovery evidence after an ambiguous success.
- [x] Resolve relative and project-qualified output references for plans, output
  reads and development. Test identical names across projects, missing producers,
  duplicate spellings and refusal by a two-name store.
- [x] Bind the declared output references to registered producer ids in one
  registry read. Preserve relative and qualified spellings. Recheck a preview
  against the current membership and producer bindings.
- [x] Select the project on the engine and both Cloudflare runners. Pass the
  full address to stage sources. Reject invalid names before loading sources
  and keep legacy state and local `dev` files restricted to `default`.
- [x] Recheck the reference snapshot in the writer acquisition transaction.
  Exercise a recovery-only takeover through partial publication.
- [x] Acquire the registered local session against the plan's head and ownership epoch.
  Use its grant and stage key to compile and execute the frozen batch.
- [x] Drive smaller create-first replacements through release confirmation. Reuse the
  prior instance for an update and send no call for a satisfied replacement.
- [x] Publish independent successes after a lost answer and a refused prerequisite.
  Keep the blocked consumer out of the journal. Replan without repeating observed creates.
  Keep unavailable marks across partial publications and preserve historical pins.
- [x] Connect registered sessions to the remote deployment driver.
  Test default project, missing remote project, unused registrations, stale
  cursors, candidate-id collision, duplicate request ids and copied local roots.
- [x] Implement the [publication protocol](../specs/2026-12-27-m32-1-identity-and-registry-design.md#ownership-and-publication).
  Exercise old and new instance records during replacement. A revision with unchanged ownership
  needs no registry publication write beyond admission and lease maintenance. Fail after
  several successful updates. Publish only accounted results with dirty output flags, never
  a successful deployment. Retry without repeating successful effects. Cover both replacement
  orders, old-copy cleanup, retain, delete and refused lookup changes.
- [x] Run the same scenario against memory and reopened files. Crash before and after intent,
  reservation, provider effect, each page, decision, head swap, owner update, release and
  cleanup. Race two recovery attempts and expire a pinned reader during cleanup.
- [x] Run the focused engine suites in the inventory. Record the exact revision tested.
  Develop the public SQL protocol in parallel after the core freeze. Rehearse against the
  actual remote client before requesting any engine release.

## 3. Workspace: state protocol and Worker

- [x] Use isolated M32 integration branches. For rehearsal only, assemble a disposable copy
  of the workspace with the candidate engine version and a local Cargo patch. Keep the patch,
  temporary manifests and lockfile out of commits. Test the actual engine, SQL, Worker and
  client together. Do not require a published engine for this rehearsal.
- [x] In `crates/gesta-state` define the new protocol boundary and
  its validation. Keep the unauthenticated version probe free of store identity. Require
  authentication for identity and inventory. Refuse incompatible versions before mutation.
- [x] In `index.rs` replace lease-driven discovery **for the new protocol** with transactional
  registration, uniqueness constraints, binding generations, request receipts and conditional
  owner changes. In `stage.rs` implement generation checks, immutable pages, fenced decisions,
  pinned reads and stage-head compare-and-set. Keep the index and stage transactions separate.
- [x] Implement registry-first fencing, stage binding, activation, renewal, release and
  recovery-only admission. Check each transition against generation, token, permits and
  expiry. Supersede a stalled handshake and deliver old confirmations.
- [x] Publish the first SQL deployment through the registry gate. Interrupt acknowledgements,
  recover under a successor, promote only on the terminal receipt and release capacity.
- [x] Compare outstanding work to the SQL journal. Retire failed and blocked claims,
  publish observed owners only and keep the previous deployment revision.
- [x] Race takeover with
  both a stage-local swap and a registry decision. No successor dispatch before both barriers.
- [x] Exercise `wire` through the public router and `participants` through trusted dispatch.
  Refuse public participant acknowledgements, wrong-store grants, unrelated recovery work,
  stale confirmation and early promotion. Verify immutable receipt replay after rename
  independently from current binding resolution.
- [x] Update `server.rs` and `crates/gesta-state-worker/src/lib.rs` together. Route by registered
  locator and enforce the same checks over rusqlite and Durable Object SQLite. Never let the
  public API bypass a reservation by addressing an object directly. Keep the new protocol
  confined to isolated test stores until the production upgrade gate.
- [x] Test a late lease grant after a new generation, a broken lease, a delayed old owner update,
  a lost commit response, duplicate final release, failed page validation and a reader held
  across publication. Verify an unknown lease request does not register a stage.

## 4. Workspace: clients and integration

- [x] Drive remote capacity, admission, typed reservations, dirty marks, journal writes,
  checkpoint verification and publication through the authenticated Rust client.
  Verify takeover, obligations pagination, terminal receipts and lost answers.
- [x] Implement the engine capabilities in `crates/gesta-state-client/src/{lib,state}.rs`.
  Extend `crates/gesta-state-cloudflare/src/lib.rs` to resolve a named Worker and verify the
  same authenticated id as URL selection. Never key identity by a normalized URL or print it.
- [x] Extend `crates/gesta-state-client/tests/store.rs` with the shared backend scenarios.
  Drive two clients through independent connections, not a single serialized client. Pause
  both after lookup, race registration, drop the winning reply and reopen before retrying.
  Give the other client the first lease. Apply the same typed declaration from both plans.
  Assert one physical creation, one logical id, one active claim and no unused reservation.
- [x] In the rusqlite harness schedule one real index or stage transaction at a time, not one
  whole `Server::serve` under a shared mutex. Expose deterministic before/after barriers and
  an explicit queue for requests and replies. Hold, drop, duplicate and reorder messages.
  Restart coordinators without resetting either database. Use fixed clocks and seeded ids.
- [x] Exercise two recovery clients after the head install but before owner acknowledgement.
  Assert coherent historical reads or refusal while fenced, then convergence after faults
  stop. An indefinite refusal is not recovery for a known outcome.
- [x] Extend the client and Cloudflare selector suites in each crate's `tests/registry.rs`
  for selector aliases, wrong store pins, pagination restart, authentication and redaction.
  Named and URL selection must hit the same backing service in the race test.
- [x] Audit existing fqn consumers in `crates/gesta-iac-cloudflare/src/{dev,classes,worker,usage}.rs`
  and the deployment runners. Route enabled paths through typed lookup. Refuse unsupported
  paths rather than picking a same-name sibling. Do not enable component or transfer commands.

## 5. Verification and release gate

- [x] Run all 65 v9 `scenarios` using one durable setup per case. Compare individual replies
  and final state, including provider effects and unreachable pages. Never reseed a store
  between steps. Keep these schedules alongside exhaustive crash injection, not in its place.
- [x] Run the focused workspace checks after integration:

```bash
cargo test -p gesta-state --features rusqlite
cargo test -p gesta-state-client --test store --test url
cargo test -p gesta-state-cloudflare --test remote
cargo clippy -p gesta-state -p gesta-state-worker --target wasm32-unknown-unknown --all-targets -- -D warnings
```

- [x] Exercise the same contract on an isolated `wrangler dev` state Worker with a fresh
  persistence directory built from the integration branch. Use the repository's ignored `store`
  and `remote` suites. Keep tokens and service addresses out of logs. Compare normalized
  outcomes with the in-process runs, not randomly allocated ids across independent stores.
- [x] Mutation-check each invariant below. Break one guard, record the named failing case,
  restore the guard and rerun the affected check.

| Guard removed | Failure the test must expose |
|---|---|
| Type or parent in matching | A consumer binds the wrong same-name resource |
| Bootstrap or registration uniqueness | Two clients observe different winning identities |
| Receipt replay | An exact retry fails against the now-stale original generation |
| Pre-dispatch capacity reservation | A refused operation already changed the fake cloud |
| Dirty producer fence | A failed deployment exposes a stale output as current |
| Reclamation pin | Cleanup removes a page that a live read still needs |
| Binding or owner generation | An old plan changes a newer owner's resource |
| Decision fence | Recovery can abort a committed publication |
| Head precondition or read pin | A reader sees mixed revisions or a lost update |
| Lease fencing | A delayed writer publishes after takeover |
| Manifest binding | Installation accepts a substituted head or owner delta |
| Recovery mode | Recovery admits a new deployment before promotion |
| Pin reachability | A reader fetches a page from a different revision |
| Immutable receipt | Replaying registration returns the renamed binding |
| Separate dispatch identity | A delete result authorizes an unjournaled creation |
| Prepared checkpoint | Recovery raises the approved ceiling or drops a pending call |
| Dirty generation | Two pins of the same head report the wrong availability |
| Edge-release ticket | Repeated cleanup reclaims a shared child |

- [ ] Target reviewed phase PRs at the M32 integration branches, not `main`. Before merging
  workspace code that consumes a breaking engine API, rehearse both candidates, obtain
  separate publication approval, publish a compatible engine prerelease and repeat the
  checks with its published version. If publication is not authorized, keep that PR open.
  Never commit path, git or unpublished dependencies. For final cutover after all six proofs,
  publish the stable engine first. Update the workspace caret, external consumer, shared
  breaking version, internal pins, lockfile and install guide together. Rehearse packaging
  without overrides. Only then request the workspace cutover PR to `main`.
- [ ] Complete the repository verification ladder for the enabled behavior. Before any live
  run, measure the local case, document the row budget and request separate approval. Do not
  claim the live rung if it has not run.
- [ ] Update rustdoc and generated references for any exposed contract. Record release versions,
  fixture revisions, enabled paths, refusal cases, crash counts, mutations and outstanding limits
  in the phase verification record. Review the phase PR independently. Keep M32 open.

## Phase verification record (open)

[Engine PR #7](https://github.com/gesta-rs/gesta-iac/pull/7) and
[workspace PR #38](https://github.com/gesta-rs/gesta/pull/38) target `m32` at the
planning baselines. Both drafts carry the digest below. The combined workspace passed
the 21 validator tests with its committed lockfile. With the unpacked engine in a
disposable checkout, 83 scenario, five reclamation and 28 downstream checks passed.
The [engine prerelease](https://crates.io/crates/gesta-iac/0.5.0-alpha.1) from
`cbf4e1e61c52f87db4ffba319b51ce06edf77ed1` matched the rehearsed archive byte for byte.
The same 116 checks, the local HTTP program and all three Cloudflare adapter builds
passed with the registry dependency. Independent workspace review and the live rung remain open.

PRs targeting `m32` run `python3 -B scripts/rehearse.py --m32`. It stages the workspace
in a temporary registry and tests a copy of the first project against the published alpha.
The downloadable example stays on the stable engine. Stable release checks still reject
prerelease engines. No phase package goes to the release job.

Fixture v9, manifest SHA-256 `31a3ac73575215f9f51b3d734c42977a015072e5f2d637ef935fa582c3aca248`.
The independent validator classified all 2,121 v9 schedule steps. The native SQL suite
runs all 65 scenarios from their own seeds. It compares replies, recovery reads and final
state. The driver holds the keys and the external copy ledger. The SQL store has neither.
Two scenarios start at gate 14, not the standalone pin vector's gate 8. Compare the gate
from the scenario and check the standalone vector separately. SQL allocates its own
release ticket. Compare its identity across restart rather than equating it to the fixture alias.

### Verified paths

- Engine `4751dbac49`: 259 checks across 30 focused targets. The first deployment
  recovered at 54 stops in memory and 54 on disk. The local object tests interrupted
  18 staging and 16 removal syncs. The typed suites cover repeated names, forward and
  recorded handles, replacement order, claim retirement and read-only legacy mapping.
- Engine `05f52c4184`: 10,000 creates took 14.88 s in memory. One update took 260 ms.
  Reading 40 pinned pages and reclaiming 293 edges took 26 ms. These are not Worker
  timings. The local 10,000-row tree wrote one payload on change and none on replay.
  At `3841b04943`, a 257-resource deployment, update and no-op wrote 257, 1 and 0
  versions and 9, 2 and 0 resource pages respectively.
- The named and URL clients raced through two connections. The queue adapter sent one
  POST. The loser replanned without a change. At `dfe288db0e`, the SQL checks counted
  one published declaration, one installed owner and no provisional copies, unpublished
  transfers, reservations or outstanding charges. `two_recovery_clients_race_between_head_install_and_owner_ack`
  interrupted publication after head installation and lost the promotion reply.
- Engine `60198728f6` and workspace `57545aedbe`: 64 focused engine checks, 132 SQL
  checks and 26 client checks passed. Native and wasm Clippy passed. The isolated Worker
  ran 13 revisions with both replacement orders, lost provider replies, retention, reductions,
  policy-only publication and unchanged replanning. At `81d82b864f` two HTTP clients raced
  registration. The loser acquired the winning stage. The transport dropped keyed requests
  before delivery and the first successful replayable answers. A lost one-shot permit requires
  observation instead of replay. The admission suites exercise that case separately.
- The focused workspace commands passed before the policy change: 166 state checks,
  30 store, five URL and seven remote checks. A separate local protocol 1 Worker passed
  the four ignored store cases and one remote case. The v2 test build does not upgrade it.
- `cargo package` at engine `60198728f6` produced an archive with identical source and
  v9 fixture bytes. The disposable workspace compiled the unpacked crate and passed
  28 client and Cloudflare checks. This used a local Cargo override, not a published
  prerelease. The guide check passed all 138 pages at `b1d0bda4b0`.

### Final local rehearsal

Engine `85ad30ef29`, workspace `8b37dcfd74`. The engine still declares `0.4.1` in
this rehearsal. That number does not identify a published version of the candidate.
The archive matched the engine source and fixture directory byte for byte. Cargo built
it from a fresh unpack path in the disposable workspace. All 28 client and selector
checks passed against it. The same crate passed the 13-revision HTTP program and
first-registration race on a fresh local Worker. No Cargo override ships with either branch.

The state suite passed 190 checks, including 83 in `v2_scenarios`. Native and wasm
Clippy passed. The extra standalone vectors exercise lease limits, stale grants,
immutable uploads, admission and decision proofs, receipt replay and post-decision abort.
The standalone replacement read starts with a single journal slot. A real delete-first
replacement retains both slots. Its reader rejects the standalone root, then returns
that same create record under the paired root.

The new debit and retained data must fit in four stage work pools. At memory and
file exhaustion, `historical_storage_blocks_dispatch_until_reclaimed` observed no new
provider call. SQL refused the debit with 507, preserved the pinned read and admitted
the retry after reclamation. `v2_reclamation` checks both work pool balances. These
are logical allowances, not host filesystem or account storage guarantees.

### Protocol additions and limits

`RegistryClient::pending_open` starts from the grant alone. `recover/evidence-index` pages
predecessor evidence. `recover/prepared` discovers an interrupted publication. Journal
recovery can request `include_admission` to distinguish a recorded call from an issued
permit. For multiple prerequisites the dispatch id commits to the ordered list. The SQL
store checks the extra proofs before admission. These additions leave the v9 bytes unchanged.

Only isolated v2 stores and opted-in providers use these paths. The compiler refuses
unresolved provider inputs before dispatch. The dirty tests check producer availability,
not serialized output reads. Components and output evaluation belong to M32.2. No production
upgrade, live account run, phase PR or publication has taken place.

### Mutation evidence

Each row names a test that failed with the guard removed and passed after restoration.
A refusal test proves the boundary it reached, not a downstream provider effect.

| Guard | Test | Observation without the guard |
|---|---|---|
| Parent matching | `a_reordered_evaluation_matches_the_pinned_tree_not_slots_or_root_names` | Root 3 matched instead of child 2. |
| Bootstrap uniqueness | `concurrent_initializers_publish_one_identity_and_its_receipt` | Two identities won. |
| Receipt replay | `v9_registration_replays_before_preconditions_and_reuses_the_stack` | Retry failed with `StaleMembership`. |
| Capacity | `replacement::delete_first_must_cover_both_outcomes_before_reserving` | Admission succeeded without funding both calls. The test stops before dispatch. |
| Dirty producer | `program::partial_deployments_keep_proven_effects_and_refusals_separate` | The failed producer was absent from the unavailable set. The test does not read an output. |
| Reclamation pin | `replacement::delete_first_requires_deleted_prior_even_after_takeover` | Cleanup issued a release ticket while the pin was live. |
| Binding generation | `admission_requires_an_existing_stage_and_current_permits` | A stale binding acquired a grant. |
| Decision fence | `recovery_cannot_abort_a_committed_retention_decision` | Removing both decision and gate checks admitted abort. Either fence alone blocked it. |
| Read pin | `a_reader_is_not_live_until_the_registry_rechecks_its_sample` | A revision 0 pin read revision 1. |
| Lease fencing | `a_delayed_local_swap_cannot_publish_after_takeover` | The delayed swap succeeded. |
| Manifest binding | `a_delayed_local_swap_cannot_publish_after_takeover` | Swap accepted a digest for a substituted head. It did not install substituted bytes. |
| Recovery mode | `abort_replays_lost_retirement_and_promotes_only_after_both_refunds` | A new opening succeeded before promotion confirmation. |
| Pin reachability | `a_reader_is_not_live_until_the_registry_rechecks_its_sample` | A revision 0 pin fetched revision 1 resources. |
| Immutable receipt | `registration_replay_ignores_a_renamed_or_retired_live_binding` | Replay used the live binding. The earlier round-trip tests missed this mutation. |
| Dispatch identity | `deleting_the_prior_does_not_authorize_an_unjournaled_creation` | Creation reused the delete result. |
| Prepared checkpoint | `recovery_cannot_checkpoint_a_pending_dispatch` | Freeze accepted a pending call. |
| Dirty generation | `pins_on_the_same_head_keep_their_own_dirty_generation` | An older pin reported generation 1 rather than 0. |
| Edge-release ticket | `cleanup_crash_preserves_the_shared_branch_and_its_payload` | Replaying an edge removed a shared object. |
