# M28 design: independent application deployment

Status: approved 2026-12-26. [Roadmap](../../PLAN.md).

A program can deploy a SQLite-backed Durable Object without compiling a Gesta model. A bank
projection can require Postgres without knowing that Cloudflare reaches it through Hyperdrive.
A stack can do both, using one Worker provider and one state store.

The compatibility test is an existing bank stage. Given the same bundle, bindings and secrets,
the first plan after upgrading must show no changes. A retry of an interrupted deployment must
make the same safety checks as a fresh deployment.

## Scope

M27 separated the store from the resources it records. M28 separates the application from the
resources that host it. There are three decisions: what the model requires, how a target meets
those requirements, and how a provider reconciles the resulting resources.

Cloudflare is the only deployment target in M28. Do not introduce a host trait, a portable
Worker bundle, a native server, scheduling or placement. M29 covers the object protocol and
M30 the first native target. Do not move the provider to a new repository, change state
selection, translate SQL, or change application data or HTTP routes.

## Package boundaries

| Package | Owns | Must work without |
|---|---|---|
| `gesta-core` | Typed logical bindings, model manifest, projection dialects and validation | IaC, HTTP, a deployment target |
| `gesta-deploy` (new, native) | Checking a target's supplied bindings against requirements, application admin commands and their HTTP protocol | Cloudflare, IaC state, a Worker build |
| `gesta-iac-cloudflare` | Cloudflare resources, account API, Worker builds, class transitions, generic Wrangler rendering and execution, `usage` | `gesta-core`, `gesta-deploy`, the runtime and remote state backends |
| `gesta-deploy-cloudflare` (new, native) | `DomainWorker`, typed Cloudflare bindings, deployment guards, endpoint discovery, object inventory and model-specific `dev` setup | A particular IaC state backend |
| `gesta-state-cloudflare` | The M27 state Worker lifecycle using generic Workers | The domain and both deployment crates |
| `gesta-sqlite-migrations` (new, no I/O) | Embedded migration files, name checks, tracking table and apply SQL | A model, an engine, a database driver |

`gesta-deploy-cloudflare` depends on `gesta-deploy`, `gesta-iac-cloudflare`, `gesta-iac` and
`gesta-core`. `gesta-deploy` can use core's manifest and validators. Neither the Worker runtime
nor a model depends on the native deployment crates. The application binary selects the target
and registers any state backends. No default feature on a generic package pulls the target in.

### The remaining dependency on core

Moving `domain.rs` alone leaves `d1.rs`, `dev.rs` and `names.rs` importing core. Move the
migration definitions from `gesta-core/src/projection.rs` to the small shared leaf above.
The provider, Memory and any crate embedding migrations use that leaf directly. Move
`migrations!` with `Migration` so the macro constructs the same type everywhere. Migrate imports
in the bank, external example, tests and snippets. Keep `MigrationFile` as the provider's owned
props. Keep file ordering, immutable applied SQL, the `d1_migrations` schema and the single
query recording each migration. This is not a new migration system.

A third package costs a release, but avoids copying the validator and SQL into the provider or
making Memory depend on an infrastructure stack. The leaf must build for wasm without a driver.

## Requirements and target bindings

Use one source of requirements: `Model::manifest()` and its ordered `RequiredBinding` entries.
Keep the binding name, logical kind and `used_by` list. Keep `vault.root` and `vault.older` as
roles, not provider resource IDs. `GESTA_TOKEN_KEY` is required even without a vault.
`GESTA_TOKEN_OLDER` is optional. Derive roles from the reserved names and vault declaration,
never from display strings in `used_by`.

Replace the provider-shaped Rust `BindingKind` cases with `Sql(Dialect)`, `Queue`, `BlobStore`
and `Secret`. Use `Binding<Sqlite>`, `Binding<Postgres>`, `Binding<Queue<M>>`,
`Binding<BlobStore>` and `Binding<Secret>` in model code. `SqlDatabase::DIALECT` and the
binding's SQL dialect must agree. Reject conflicting declarations for one name at model build.
Only the target selects a physical resource. The bank's `PG` constant remains a
`Binding<Postgres>`; its kind stops being `Hyperdrive`.

| Model requirement | What the Cloudflare target accepts | What it checks |
|---|---|---|
| SQLite projection | D1 database handle | SQLite dialect; preserve migrations and `?N` parameters |
| Postgres projection | Postgres Hyperdrive handle | Postgres dialect and enabled Worker support; preserve `$N` parameters and `SETUP` |
| Queue of `M` | Queue handle | Producer binding name; message type remains a compile-time constraint |
| History archive | R2 bucket handle | The declared archive name; no implicit bucket or change in removal policy |
| Vault root or older root | Direct Worker secret or immutable Secrets Store secret | Immutable identity and separation from signing keys |
| Token signing or verification | Direct Worker secret only | Synchronous access, key encoding and uniqueness |

A dialect describes SQL, not all properties of a backend. The target must implement the
existing transactional projection and deduplication guarantees. A connection string, plain
variable or resource with a matching name is not evidence of that support. Do not infer
features from a binding name. The Cloudflare builder must check Postgres support against the
Worker build configuration. For prebuilt bundles require an explicit capability declaration
when the model needs Postgres. Do not infer support from a JavaScript class export.

### One validation pass before apply

1. The target collects supplied bindings from typed calls on `DomainWorker`. Each records the
   name, logical capability and delivery mode, plus a target-owned handle or secret input.
   The generic `WorkerScript` methods accept ordinary binding names. They neither depend on
   core's marker types nor accept a model. Keep typed conversion in the target, not an impl of
   a foreign trait for a foreign type.
2. `gesta-deploy` compares the manifest with a borrowed view of those capabilities. Return all
   missing, duplicate, wrong-kind, wrong-dialect and reserved-name errors in stable name order.
   Identify the binding and its consumers. The target adds the concrete remedy, such as
   `.hyperdrive(PG, &pg)`. Extra non-conflicting Worker bindings such as the recorder URL
   remain legal. Never put a secret's contents in the report or serialize a mistaken plaintext
   signing or vault variable into the plan.
3. The target validates bundle exports, class settings, immutable secret declarations and
   known keys. Report errors through `Stack::error` before any provider write. Do not create
   resources to satisfy missing requirements. Handles stay `Input` references until the engine
   resolves them. The provider must check any deferred facts before uploading the Worker.
4. Lower to the same `WorkerScript` and `Handle<WorkerScript>` as today. Stack references,
   queue consumers, recorded peer references and outputs keep their existing paths. Do not add
   a synthetic application resource, a second plan or another state row.

`Manifest.class_name` and `binding` are existing host identity hints. Preserve explicit values
and the `{Model}Domain` and `DOMAIN` defaults for the Cloudflare export and client. They do
not require another target to allocate a Durable Object. Moving runtime addressing is not M28.

### Wire and history compatibility

Rust names change, persisted names do not. Implement explicit serialization for the logical
kinds at existing wire boundaries. In order, SQLite, Postgres, queues, blobs and secrets still
encode as `d1`, `hyperdrive`, `queue`, `r2` and `store_secret` on the current manifest route.
Read those spellings as well. Do not emit a new tagged enum to an old admin client. Keep the
current `wire_rev`, manifest defaults and binding order. Unknown kinds fail rather than silently
becoming a different capability.

Change the matches in core, Memory and `gesta-cloudflare` together. `Model::target_name`,
`parse_target` and `Target` display must still agree on `d1:`, `pg:` and `queue:`. Preserve
existing object names, sink lanes, dead letters, fences, inboxes and archive keys. A pending
Postgres delivery must drain after the Rust type change without rewriting any row.

## One Worker provider, with a deployment guard

Keep `Cloudflare.WorkerScript` as the only resource type. Keep the generic provider responsible
for diff, physical names, observation, `Cx::claim`, bindings, class migration, version upload,
activation and deletion. A wrapper resource would change the type under the bank's existing
FQN. Registering a second provider for that type is an engine error. A builder-only check
cannot see resolved secrets, prior state on resume or the serving namespace.

Add a provider factory that takes one optional Worker guard. `gesta-deploy-cloudflare` installs
its guard when constructing the target runner. Plain Workers in the same stack use the same
provider and skip the guard when both desired and stored state are plain. The provider alone
can deploy a non-Gesta Worker, the recorder or the state Worker. It must refuse to manage a
guarded Worker without its guard. An installation error must never silently disable signing or
root checks.

### State and dispatch

Keep target metadata in the existing flat serialized positions. The provider carries opaque
extension fields on Worker props and attrs. The target decodes and validates them. Preserve
`signed_tokens`, `vault`, `vault_model`, `vault_retirement`, `vault_namespace` and `vault_epoch`,
including their defaults and omission rules. Do not send extension fields as Cloudflare API
fields. No credentials, closures, tokens or live verification results belong in this metadata.
Keep binding fingerprints, immutable secret IDs, `class_records`, aliases, tombstones, Worker
and version IDs, legacy etags, stable attrs and drift exclusions. Read after deploy must equal
the attrs reconcile returned.

Classify both sides before making a decision. A signed Worker without a vault is guarded.
Recognize legacy vault evidence even when newer fields are absent. A raw `WorkerScript` cannot
clear the guard by omitting its fields. Refuse malformed, unknown or contradictory policy data
instead of ignoring it during serde. Keep the supported upgrade of old Secrets Store bindings
that lack an immutable ID only when the same store and name can be established. Do not infer
that an arbitrary Worker is a model merely because it has a Durable Object class.

### Plan, apply and recovery

`gesta-iac` 0.4's `plan::decide` can return create before `Provider::refuse` on a new, deleting
or missing row. An interrupted update's `row.props` may describe the attempted deployment,
while `row.prior` holds the last successful one. Checking just the diff arguments is insufficient.

Add a defaulted provider preflight to the engine for this gap. Give it a read-only view of the
operation, desired props if any, and stored copies, including the successful baseline and
pending generation. Run it for plan and again on resolved apply before replacing the baseline
or deleting a copy. Include refresh of a missing resource, undeclared removals and resumed
replacements. The engine owns traversal, not Worker policy. The default accepts the operation.
Keep the view non-exhaustive. Exercise it in the engine crash suite and publish a compatible
engine release first. Do not implement a second unlocked lookup of the stage in the CLI.

| Point | Required result |
|---|---|
| Preflight | Refuse absent guard, policy downgrade and known invalid changes. Preserve removal policy, destructive details and the plan ceiling. Explicit destruction with the correct guard is still possible. |
| Resolved reconcile | Recheck direct and referenced signing keys and root identities before the first Worker write, even on a retry. Missing or unresolved evidence fails closed. |
| After observe and claim, before upload | Compare the last successful deployment with the serving version. Verify retirement if needed. Produce reserved bindings from that evidence, not user input. |
| After upload and on read | Derive the actual namespace from Cloudflare's serving bindings. Retain the pinned model and completed epoch. Refuse missing required evidence; never invent a fresh namespace on a failed read. |

The guard receives bounded views of Worker inputs, previous copies, serving settings and the
class plan. It may refuse, supply reserved bindings and derive target attrs. It cannot issue a
Worker upload, change ownership, weaken a class refusal or change the planned action. Keep HTTP
calls to the application out of the Cloudflare account transport. Supply the authenticated
rotation reader from the target. A plain provider never needs the bank's admin key.

### Checks that must survive extraction

- Require one direct `GESTA_TOKEN_KEY` and, if present, one direct `GESTA_TOKEN_OLDER` list.
  Each key is 32 bytes of unpadded base64url. Reject duplicates and reuse of any vault root,
  including a referenced Secrets Store value checked by hash. Never read back secret contents.
- Keep the old active root bound during a change. Removing an older root is a separate deploy
  with the same active identity, model, script, classes, namespace and workers.dev route.
  Require the pinned run, target and a strictly newer safe epoch. Compare live Cloudflare
  bindings with the recorded physical namespace and logical provisioning ID. Verify the root
  that the proposed upload will install, not just the one the old Worker reports.
- Read fresh authenticated rotation status on every attempt, including after a lost upload
  acknowledgement. Require the matching run, model, namespace, epoch and root IDs, complete
  scans and advances of all 64 partitions, verified inventory and no failure. A stale success
  is not permission to retry. Persist the epoch only with the successful result.
- Preserve deterministic provisioning IDs and the existing `GESTA_VAULT_FRESH` rules. A
  transfer, adoption or restored namespace must not inherit an unsupported claim of freshness.
  Keep alias-assisted renames and transfer handshakes in the generic class planner. Never
  replace a namespace to make a failed migration pass.

## Administration and local development

`gesta-deploy` owns the application command parser, HTTP requests, polling, retry limits,
redaction and exit statuses. It accepts an explicit endpoint and optional bearer credential,
or asks the target to resolve one. It also accepts an inventory source for commands needing
object enumeration. Use opaque identities and paged results. The shared layer never sees a
Cloudflare account client, `WorkerScriptAttrs` or Wrangler configuration.

| Command | Portable behavior | Cloudflare responsibility |
|---|---|---|
| `backfill`, `rewrite`, `projection`, `vault rotate` | Existing routes, argument checks, `--wait`, failed-run exit status, replay and skip selection | Resolve the endpoint unless `--url` is explicit |
| `directory seed` | Touch stored objects in batches of 100, at most eight requests at once; distinguish missing and empty | Enumerate the selected Worker's namespaces and stored IDs |
| `vault inventory` | Validate the independent manifest, count acknowledgements, verify only after complete coverage | Match state to the live serving namespace and page through holder IDs |
| `dev` | No portable process launcher | Build and render the selected Worker, write local bindings, run D1 migrations and Wrangler |
| `usage` | No application dependency | Generic provider reads account analytics and optionally attributes usage to a stage |

Preserve the bank's command lines. The target runner composes the generic runner rather than
copying its secret, store and key-wrapper setup. Factor the existing unlocked stage reader out
of `admin.rs` so `usage` still works without application administration. Resolve the stage,
secret sources and M27 selector once. Honor `without_env`, per-stage key wrappers and moved
markers. `--url` skips state discovery, not stage secret lookup. Reject it for seed and
inventory. Do not follow redirects with credentials or print service URLs, keys or IDs.

Choose an application by explicit `--worker` FQN, then the configured default, then a unique
matching model Worker in state. Validate explicit choices too. Ambiguous, absent or unrecognized
targets fail before sending a token. The bank's recorder and a third-party Durable Object must
never receive a model admin request. An explicit URL is an operator-supplied endpoint, not
proof of a physical namespace. Missing admin credentials never authorize retirement.

Reject incomplete pages, repeated cursors, mismatched namespaces and partial authoritative
acknowledgements. A Cloudflare listing can discover objects but cannot certify that none were
omitted. Only an independently supplied manifest with all holders acknowledged can establish
coverage. Unsupported target operations must report that fact before submitting a command.

Keep generic Wrangler rendering, local migrations and process execution in the provider. Pass
model-specific dev bindings from the target. Preserve the default and alternate Worker data
directories, `token-key`, `vault-root`, `vault-indexed` and owner-only secret file permissions.
Explicit bindings win. Do not create a new key or claim an existing unindexed vault is fresh.
`dev --render-only` without references needs neither account access nor a state service. With
references, load the selected stage's sealed outputs. Keep local Hyperdrive URLs out of files.

## Cutover and release

1. Land and release the engine preflight first. Keep the existing provider default behavior and
   verify the four external providers against the compatible engine line.
2. Extract the migration leaf and convert logical binding kinds and runtime matches together.
   Freeze the old manifest, lane strings and sealed Worker rows as compatibility fixtures.
3. Introduce the Worker guard and move the model builder, signing and vault rules. Move admin
   and split `dev` in the same branch. Remove domain dependencies from provider tests and
   shared fakes as well as production code. Keep generic class and migration tests there.
4. Move the bank's `DomainWorker`, model runner and tested compatibility date imports to
   `gesta-deploy-cloudflare`. Keep `WorkerScript`, `D1Database`, `Hyperdrive` and other resources
   in `gesta-iac-cloudflare`. `bank-ops` stays generic. Migrate the first project, examples,
   docs snippets, CI, package rehearsals and generated references. Remove old exports without
   forwarding shims. Preserve stack names, resource IDs, outputs, secret names and selectors.
5. Ship a breaking shared minor after M27's 0.5 line. Bootstrap each new public crate below the
   shared release and configure Trusted Publishing. Update exact pins, release-plz, rustdoc,
   dependency checks and the external project. No change to the Rust minimum or Worker toolchain
   is required by this design. The provider stays in this workspace for M28.

No `state migrate`, `state init`, rotation or application redeploy is required just to upgrade
the infra program. For rollback, end the current session before running the old binary. Test
both directions on settled stages. Resume an interrupted operation with its initiating release
unless the cross-version recovery case is proven. Do not claim a no-op when the operator has
also rebuilt different Worker bytes.

## Verification and exit criteria

### Offline

- Extend `scripts/state_graph.py` and the staged consumer rehearsal. Check normal and build
  edges on all targets. A standalone third-party Durable Object stack uses local files and the
  generic Cloudflare provider without core, macros, deployment or state integrations. A named
  state Worker stack needs no application crates. A portable admin client can use an explicit
  endpoint without Cloudflare or a stage store. The bank installs both independent choices.
- Run the same requirements through the Cloudflare adapter and a test-only capability table.
  Cover missing, duplicate, conflicting and extra bindings, wrong dialect, unavailable Postgres
  support, missing exports, reserved names and unresolved secrets. Assert all known errors are
  reported before provider writes. Check wasm dependency boundaries and shared migration SQL.
- Deploy the 0.5.1 bank against the fake account. Reopen the sealed stage with the new binary,
  identical modules and the same provider inputs. Require a no-change plan, including refresh,
  no writes and identical names, class records, namespace IDs, binding hashes and outputs.
  Repeat with a fake key service and a remote store. Read the result with 0.5.1. Resume
  pending rows and drain pre-upgrade D1 and Postgres deliveries in the respective runtimes.
- Exercise mixed generic and guarded Workers, raw-provider downgrade, missing-on-refresh,
  interrupted create, update, replacement and deletion. Crash before and after each state write
  and lose each provider acknowledgement. Check ownership, protection, plan ceilings, class
  rename and transfer, signing overlap, root change and retirement. A lost upload followed by
  stale rotation evidence must refuse another upload.
- Exercise explicit URLs, ambiguous Workers, invalid inventory cursors, omitted holders, partial
  acknowledgements, restore, wait failures and redaction. Reopen an existing local dev directory
  without replacing keys. Run the workspace, provider, engine, documentation and package checks.
- Mutation-check removing resolved signing validation, skipping live retirement evidence on
  resume and treating any Durable Object as a model Worker. Record the failing tests.

### Local Worker and real account

Run a non-Gesta counter Worker and the bank under `wrangler dev`. Exercise Durable Object
storage across restart, the bank HTTP suites, local D1 migrations, Postgres through Hyperdrive,
ops references, admin commands and the state Worker. Compare old and new manifest responses.
Measure Durable Object writes before proposing a live run.

With separate approval and room under the 50,000-row budget, use isolated stages. Deploy the
counter without application crates. Deploy the bank with the released program, plan with the new
one against the same bundle, then exercise a controlled update and verify preserved reads.
Read usage before and after. Destroy dependents first, then the stages and any isolated store.
Check the REST inventories for leftovers. Record counts, toolchains, old/new compatibility,
mutations and any untested cases without account identifiers or service URLs.
