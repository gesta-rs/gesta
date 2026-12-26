# M27 design: independent infrastructure state

Status: implementation approved 2026-12-25. [Verification record](../../milestones/m27-independent-state.md).

A program chooses which resources it can deploy and where it keeps its stage independently.
An AWS-only stack can use an existing state service by URL without compiling a Cloudflare
provider. A Cloudflare stack can use local files without compiling a remote state client.
A program that installs both integrations keeps today's commands and can open yesterday's stage.

## Scope

State here means the IaC engine's rows, keyring, outputs, moved marker and version log. It does
not mean an aggregate's events or an object's SQLite database. A stage lease protects an IaC
run. It grants no right to handle an application's messages.

Keep M9's protocol and M26's key wrappers. Do not add a server, change the wire format, migrate
stored data or add a second lock. M28 separates application deployment and administration from
the Cloudflare provider. M27 changes how those commands find state, not what they do with it.
Object hosting and cluster membership are out of scope.

## Ownership after the split

| Package | Owns | Must not require |
|---|---|---|
| `gesta-iac` (external repository) | `StateStore`, `DynStore`, selection, local files, the runner, sealing, migration and recovery commands | Any particular remote protocol or provider |
| `gesta-state` | HTTP and wire types, stage and index operations over synchronous SQL | The IaC engine, a native HTTP client or a Worker runtime |
| `gesta-state-client` (new, native) | HTTP transport, the `StateStore` implementation, protocol probe, URL opening and listing stages | Cloudflare APIs, application crates or Worker builds |
| `gesta-state-worker` | The existing server on Durable Object SQLite | The native client or IaC engine |
| `gesta-iac-cloudflare` | Cloudflare resources and their API, including generic Worker builds and uploads | `gesta-state`, its client or the state Worker integration |
| `gesta-state-cloudflare` (new, native) | Named store discovery, state Worker build, init and destroy | A running state service to bootstrap itself |

The last crate depends on `gesta-iac-cloudflare` and `gesta-state-client`. Neither depends back
on it. The application binary installs the integrations. Do not put a default feature on the
provider that pulls them back in. Check normal and build dependencies, not only imports. The
provider still uses `gesta-core` until M28.

## Selection and runner contract

Today `gesta-iac-cloudflare/src/dev.rs` dispatches commands before handing the rest to the
engine. `remote.rs` builds a second `SelectedStore` for other readers. Its `Opener` and the
lifecycle commands separately implement discovery, authentication and probing. Changing only the
engine's opener would leave `dev`, `usage` and the admin commands on a different store.

### Registration

Extend `gesta-iac` first. Keep `StateStore` and its erased form. Replace the closed set of named
providers in `StoreChoice` with local, URL and a named choice carrying a scheme and optional
name. Keep the existing URL parser and transport restrictions. Parse a URL before splitting a
named selector at `:`. The engine owns `local` and reserves the URL forms. A named resolver owns
its name validation and safe description. It cannot claim another resolver's scheme.

A runner accepts resource providers, store registrations and command handlers independently.
One registration declares a selector, an opener and the store commands it supports. The engine
rejects duplicate selectors and conflicting command registrations at construction, before reading
secrets. It owns `state migrate`, `history`, `restore` and the other built-in operations. Extensions
cannot shadow them. Dispatch a store command by both command and selected scheme, so two stores
can each implement `state list`.

Use the existing `StoreOpener` contract to open a selected remote store with stage secrets and
return `Box<dyn DynStore>`. A registration can also expose a typed open to its own commands.
Listing is not a requirement on every `StateStore`. Do not downcast a `DynStore` or add methods
for deploying servers to the storage trait. Keep local futures usable without `Send`.

| Program installs | Selectors available in addition to `local` | Extra commands |
|---|---|---|
| Engine only, with any resource providers | None | None |
| `gesta-state-client` | Explicit service URL | `state list` for that URL |
| Client and `gesta-state-cloudflare` | URL, `cloudflare`, `cloudflare:NAME` | List either remote form. Init and destroy named Cloudflare stores only. |

The Cloudflare registration uses the client directly for named stores. It does not register the
URL handler a second time or add providers to the user's stack. Installing Cloudflare resource
providers alone must never select a remote backend.

### One selection path

1. Resolve the stage as today. Build its secret sources once, respecting `without_env`. Use the
   same stage, sources and key wrapper factory for built-in and extension commands.
2. `SelectedStore` resolves `--state`, then `GESTA_STATE` from those sources, then the program's
   `Runner::state` default. The default is local. Validate the winning choice. An unknown scheme,
   missing registration, invalid name or unsupported operation is an error. Never try local files
   after a remote error.
3. Give a command the resolved choice and a lazy way to open it. Do not acquire a lease or
   require a live server just to resolve a choice. `state init` must work against an absent store.
   `dev` without stack references must not open a store. `usage` and admin keep their unlocked,
   decrypted reads. A command that mutates stage state still uses the engine session.
4. Open a URL directly. For a Cloudflare name, discover the account's workers.dev endpoint and
   pass it to the same client. Resolve `GESTA_STATE_TOKEN` from stage secrets and probe `PROTOCOL`
   before use. Missing credentials, an unreachable endpoint and a protocol mismatch are distinct
   failures. None permits a provider write. Only the named resolver can suggest `state init`.
5. Reuse the selection for stack references, with each referenced stage's own key wrappers.
   Migration explicitly selects a second store through the same registry. Preserve existing
   same-store refusals and the restriction on URL-to-URL migration. Do not infer distinct stores
   from different spellings of an endpoint.

Keep the existing safe descriptions in diagnostics and moved markers. Never print a service URL,
account identifier, token, key or raw HTTP error containing one. A newly registered named store
must supply a stable, non-secret description before it can participate in migration. A missing
registration must not make a moved stage writable again.

## Remote client

Move `state.rs` from the provider into `gesta-state-client`, including `DurableStateStore`,
`StateTransport`, `Connect`, `HttpTransport` and the heartbeat implementation. Move the common
probe, `STATE_TOKEN`, paged `stage_summaries` and list formatting with it. Keep a typed client
for bootstrap probes and inventory. A server only needs to speak `gesta-state`'s protocol.

- Keep the 60 second lease and renewal every third of its lifetime. The heartbeat owns its
  transport and runtime. Stop it on close and drop, including error exits.
- Preserve fencing tokens and request ids. A retry after a lost response repeats the same request
  id. A stale holder cannot write after takeover. Preserve bounded backoff on missing answers,
  429 and server errors. Do not retry a refusal as a fresh operation.
- Keep rows opaque to the client. The engine seals and opens them. Moving the client must not
  rewrite a keyring, reseal a row, advance history or change a stack reference's output path.
- Keep the stage index paged. A failed page or summary is an error, never an empty inventory.

## Cloudflare lifecycle

Move the account-specific parts of `remote.rs` and `remote/build.rs` into
`gesta-state-cloudflare`. Preserve `gesta-state[-NAME]`, the `gesta/state` bootstrap stage,
resource id `worker`, class names, namespace bindings, ownership markers and history retention.
Changing an identity can create a fresh empty store while the original still holds every stage.

`state init` builds the exact matching `gesta-state-worker` package in a temporary directory.
Keep `GESTA_STATE_WORKER_DIR` for local builds, the isolated build environment and the bundle's
lifetime through upload. Use the integration crate's version, not the provider's. Refuse
`--write` if a token already exists. Persist a generated token before upload. A retry after a
lost upload must reuse it. Use `MemoryStore` and the normal Worker provider for the bootstrap
plan. Never adopt an unrelated Worker. Wait for a matching protocol with the existing deadline.

`state destroy` only accepts a Cloudflare selector. Check the named Worker's ownership, read all
stage summaries and refuse while any stage holds rows. Keep the warning about deleting history
and require confirmation unless `--yes` is present. `--yes` bypasses no safety check. Require
operators to stop concurrent runs before destruction. A list of stages is not a global lock.
Expose a checked Worker deletion operation from the provider instead of making its private raw
delete helper public. Keep state-specific policy in the integration.

## Cutover and compatibility

1. Release the engine registration API in `gesta-rs/gesta-iac`. Replacing the public
   `StoreChoice::Cloudflare` variant breaks exhaustive matches. Use a new minor before 1.0,
   provide constructors and mark new extensible public types `#[non_exhaustive]`. Test a third
   named resolver outside the engine. Update providers that will share a stack to one compatible
   engine line before releasing the workspace.
2. Extract the client and move the transport and store contract tests with it. Keep the Worker
   and protocol unchanged. Extract Cloudflare lifecycle code and its fake-account tests. Move
   cross-crate integration fixtures out of provider unit tests if they would introduce a cycle.
3. Let the Cloudflare runner forward registrations to the engine and use its selection context
   for every command. Remove the hard-coded `Opener` and remote command interception. Keep the
   runner's existing Worker, admin key, secret source and key wrapper settings.
4. Migrate `bank-infra`, `bank-ops`, the external first project, compiled site examples and
   `scripts/state_bundle.rs`. Programs using only local files need no registration. URL users
   install the client. Users of the named selector install the Cloudflare integration too.
   Move public imports to their owning crates. No compatibility re-exports from the provider.
5. Ship a shared minor release. Bootstrap each new public crate below the shared version, then
   configure Trusted Publishing, internal pins, release-plz, packaging order and the API site.
   Update the CLI reference, state guide, install example and release rehearsal together.

This is a Rust source change, not a state migration. Existing command lines, environment names,
local paths, sealed records and wire versions stay valid. No `state init`, `state migrate`, key
rotation or application redeploy is required to switch clients. Roll back by running the old
binary against the same store after the current session ends.

## Verification and exit criteria

### Offline

- Build two clean consumers from staged packages. One uses an explicit URL with no Cloudflare
  credentials or provider dependency. The other plans a Cloudflare resource against the fake
  account with local state and no state packages. Assert both dependency graphs with Cargo.
- In the engine, exercise precedence, duplicate registration, reserved selectors, unknown names,
  unsupported commands, disabled environment sources and a third resolver. Verify that invalid
  selection neither creates local state nor calls a provider.
- Run the existing `store`, `remote` and state build cases in their new homes. Exercise a lost
  write response, expiry and takeover, heartbeat shutdown, stale writes, paging, version mismatch,
  bad authentication and redaction. Run migration crash points in both directions between local
  and remote. Check moved markers, sealed outputs, history, restore and key rotation.
- Use the bank and ops to read a referenced output through the new runner. Cover `dev` with and
  without references, `usage` and an admin read. Give the local and remote stages different
  values so an accidental fallback fails the test.
- Against the fake account, interrupt init after token persistence and after upload. Retry without
  replacing the class or taking over another script. Refuse destroy on foreign ownership, a
  failed inventory page or a nonempty stage on the last page, even with `--yes`.
- Mutation-check the new guards. Allow fallback after failed selection and skip the ownership
  check separately. Record the failing test for each restored guard in the milestone record.

### Local Worker and real account

Run the HTTP store suite against `gesta-state-worker` under `wrangler dev`. Use separate old and
new consumer binaries against one persisted Worker. Write a sealed stage and an outputs record
with the released client. Read both with the new client, check an unchanged plan, then make one
change and read it back with the old client. Compare history and verify that no bootstrap or
migration took place. Rehearse the external project and the bank locally.

Measure rows locally first. On an agreed day, below the 50,000-row budget, initialise an isolated
named store, deploy a small bank stage, read its outputs from ops and check a no-change plan.
Prove destroy refuses the occupied store. Read usage before teardown. Destroy dependent stages
first, then the empty store. Confirm no run resources remain. Record counts, toolchains,
compatibility results and any deviations without account identifiers or service URLs.
