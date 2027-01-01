# M32 design: IaC state management

Status: approved 2026-12-27. [Roadmap](../../PLAN.md). [Store boundary](2026-12-25-m27-independent-state-design.md).

From an empty directory, list the projects in a remote store. Back up a stack, rename it and
move a resource to a different project's stack. Neither repository, infrastructure binary nor
Rust toolchain is present. The Worker still serves the same URL and the same Durable Object
namespaces. Losing a reply at any step must not give two stacks control of the resource.

The teams can change their declarations independently. Until they do, the old program cannot
recreate the resource and the new one cannot delete it as undeclared. A state operation takes
effect without building either program or editing a checkout.

A snapshot answers a different question: what did this stack manage when I took the backup?
Restoring it changes state, never the cloud. It does not restore a database, a bucket's contents,
a Worker version or application data.

M32 is a breaking release. Replace the old restore, deletion and provider contracts. Do not
maintain two execution paths or infer permission from an older engine's behavior. Upgrading
stored data is a one-way operation, not a promise to run old programs against the new store.

## Trust boundary

The selected store is authoritative for its administrative records. The operator and CLI
are trusted to relay actual decisions between stores. A participant cannot detect a dishonest
administrator of both stores. Provider APIs are trusted only for the evidence each operation
declares. Treat snapshots as untrusted input until validated. A disconnected copy cannot be
fenced remotely. Direct cloud writes by a malicious administrator are outside the guarantee.
If ownership evidence is missing or contradictory, stop rather than infer authority.

## One registry per remote store

Extend `StateIndex`, which today lists stacks and stages before their first lease. Do not add
a global service. A project groups stacks. It is not a repository, Cargo workspace, executable
or security boundary. One repository can deploy several projects. Several repositories can
deploy different stacks in a project. A stage is still one deployed copy of a stack.

| Registry entry | Unique within | Records |
|---|---|---|
| Project | Store | Immutable project id and name binding |
| Stack | Project | Immutable stack id, project id and name binding |
| Stage | Stack | Immutable stage id, stack id, name binding and object locator |
| Deployment | Stage | Last successful revision, time, known consumer and producer stage ids, optional source revision |
| Operation | Store | Reservations, retired names, participants, decision and acknowledgements |
| Ownership | Logical resource id | Current stage id, ownership generation, node kind, active instance ids, provider type, evidence reference and last operation id |

Names can change. Allocate opaque ids once and never recycle them. Resolve names to ids before
taking locks. Check the binding generation again before applying. Name allocation, registration
and retirement are conditional writes. Two first deploys cannot assign different ids to the
same name. A lease attempt alone does not create an inventory entry. Paginate listings in name
order and mark empty, pending, moved and retired entries distinctly.

The stage object remains authoritative for rows, outputs, keyring, graph, lease and history.
The registry never holds props, secrets, output values or a second resource database. Send
listing summaries through a durable stage outbox at the published state revision.
Ignore older revisions. Do not route ordinary resource writes through the registry.

### Administrative ownership

A resource id answers which logical resource this is. Provider evidence answers which physical
copy exists. The ownership record answers which stage may manage it. Keep the record in the
registry, or the local root's administrative metadata. Store opaque ids and a pointer to sealed
evidence, never provider credentials or raw account identifiers. Record old and new physical
copies separately until replacement cleanup ends. A retained copy is not an active claim.

Reserve a new id before provisioning. Commit the initial owner with the verified instance.
Fence changes to ownership or the set of copies under the same publication protocol as the
stage. An update that changes neither needs no registry write. Before provider mutation, match
the stage, instance, generation and active reservation against the record. Compare and advance
the generation once per handoff. It follows the logical id across stages and stores, independently
of either stage's epoch. A physical replacement invalidates plans for the previous instance.

Within one store, change the owner conditionally under the transfer gate. Across stores, prepare
an inactive destination claim, record the source departure and superseding generation, then
activate the destination claim. Neither side can use the staged claim before global completion.
The source keeps the departure permanently. A verified return uses a higher generation. Do not
recreate a live claim from a snapshot of the registry. A foreign cloud marker vetoes an otherwise
valid record. An unmarked resource needs physical continuity plus a current authoritative record.

### Published stage revision

| Identifier | Advances when |
|---|---|
| State revision | A coherent stage publication commits, including administrative changes and recovery |
| Deployment revision | A program deploys successfully. Record which state revision published it. |
| Ownership epoch | The stage gains or loses administrative ownership |
| Membership generation | A registry binding or membership changes |
| History sequence | One durable write is logged, including intermediate work |
| Operation id | Assigned once per administrative operation and reused on retry |

One stage head selects the tree, graph, reference manifest, output metadata, policies, ownership
generations and pending obligations. Stage immutable pages first. Commit the head conditionally
against its predecessor and fencing token. A reader pins one head for the whole read, including
pagination, or restarts. Never combine revisions. Keep referenced pages until readers release
them. Registry changes and other stages use the operation gates, not a cross-object transaction.

Write-ahead rows and unfinished provider calls remain recoverable outside the published head.
Before dispatch, record which producers might change. Readers must check that dirty set under
the same read fence. A failure may publish updated availability flags but never invent a
successful deployment. Preserve each value's producing stage and deployment revision. A move
advances state revisions on both sides, not deployment revisions. `resource show` reports
both counters and the ownership epoch. Revisions from different stages are not comparable.

### Graph publication

Publish two views of the same graph at one stage revision:

- The store-visible reference manifest contains opaque stage, resource and output ids, consumer
  and producer edges, revision and completeness. It reveals graph topology, not path names,
  resolved values, credentials or provider configuration. Give each published output path a
  stable opaque id. Both ends record it when resolving a reference.
- The detailed graph contains names, path mappings, configuration, provenance and provider
  identities. Seal it under the stage key like rows. Keep component and stack outputs there
  or in separately sealed records, never in the registry.

Stage paged records privately. Switch a single revision pointer to publish the manifest,
detailed graph and outputs together. Bind the manifest digest and revision into the sealed
graph. Do not trust the listing cache. The authenticated store is trusted to serve complete,
current manifests. It cannot independently verify the private graph. Check both representations
when opening a sealed participant and reject a mismatch.

### Authoritative dependency checks

Use the registry summary for hints only. Scan authoritative reference manifests in participating
stores. Follow opaque edges to the affected set. Open detailed graphs only where the decision
needs private facts. Report missing access to an affected stage, never request unrelated keys.
For preview, record the membership generation and graph revisions.
For apply, take exclusive store graph permits in store-id order before membership and stage
locks. Drain earlier writers. Re-enumerate membership and validate the scan against the locked
revisions. Recompute the plan and ask again on any difference. Keep affected edges fenced
through publication, using the reservations below.

Ordinary graph-changing runs take a shared permit before resolving references and keep it
through publication. Include first registration, restore, migration and deletion. Fence permits
by generation at stage objects as well as the index. An expired permit cannot authorize a late
publication. Unfinished writes or an inaccessible or incomplete graph block any decision that
needs those facts. Report the stage. Never treat silence as absence. Page the scan. Do not
make ordinary deploys scan the store. Cross-store references remain unsupported.

Keep unrelated stages available during provider failures. Before committing, persist reservations
on the affected stages and on their incoming reference paths. New runs must check both the
producer's reservation and the revision they read before publishing. Once those checks fence
every affected edge, release the broad permit. Resume under the same reservations.

Build artifacts and collect approval outside permits. Revalidate after acquisition. Queue
requests in arrival order, granting consecutive readers together. A waiting writer blocks new
readers. Bound acquisition by a 60-second default deadline across all stores. On timeout release
partial acquisitions and report a retryable conflict. Renew active permits with the existing
lease heartbeat. Remove abandoned waiters on expiry. Fence abandoned holders before granting a
conflicting generation. Never expire a durable operation reservation with its temporary lease.

Local discovery walks a selected `.gesta/state` root. Keep ids and bindings in that root's
metadata. No machine-wide registry or remote dependency. A copied root is a backup, not a new
owner. Reject distinct roots with the same id when observed together. Disconnected copies
cannot detect each other. A named service and its URL are two ways to reach one store.

### Program registration and lifecycle

`Runner::new("backend").project("bank")` selects `bank/backend`. Omitting `project` selects
`default`, provisioned with the store. Create other remote projects explicitly. Local deploys
can create a project in the selected root. A first deploy registers the stack and stage under
the membership gate. A preview uses provisional identities and creates neither. An explicit
empty registration can receive a transfer. `stack.reference("storage", stage)` stays within
the current project. `stack.project("platform").reference("storage", "prod")` selects another
project in the same store. Record the supplied spelling and the resolved ids.

| Command | Contract |
|---|---|
| `gesta project rename bank finance` | Reserve both names and all affected stacks. Apply stack rename rules to the prefix, including stale writers and read-only references. |
| `gesta stack move bank/backend platform/backend` | Change project membership in one store. Keep all ids, stages and physical resources. Require an existing destination project and an unused name. Retire the old binding. |
| `gesta stage delete bank/backend/dev` | Remove only a never-used empty registration with no rows, outputs, keyring, history, incoming references, pending work or ownership evidence. |
| `gesta stack delete bank/backend` | Require no stages or incoming references. |
| `gesta project delete bank` | Require no stacks. Never delete `default`. |

Registry deletion never calls providers, cascades, erases tombstones or substitutes for
`destroy`. Keep retired ids reserved. Refuse active operations and conflicting name reuse.
Do not rename `default`. Use the same preview and approval rules as stack rename. On project changes preserve the resolved
producer ids of relative references. Report required qualification edits and refuse a deploy
that would silently bind an existing reference to a different producer. The first adoption of
a new producer requires an explicit reviewed reference change.

Never reissue a retired project, stack or stage name in its original namespace, including
after deletion. An unused placeholder replaced during recovery has no deployment history.
Do not auto-follow a retired name for writes. There is no required checkout identity file.
Selecting another store is an explicit trust decision. Show its opaque id in every mutation
preview. Automation can pin the expected store id and reject a different binding before writes.

## Standalone commands

```text
gesta project list
gesta project create platform
gesta stack list --project bank
gesta stack create platform/storage
gesta stage list --stack bank/backend
gesta stage create platform/storage/prod
gesta state export bank/backend --out ./bank.json
gesta state import bank/backend --in ./bank.json
cat ./bank.json | gesta state import bank/backend --in - --yes
gesta stack rename bank/backend payments
gesta state move bank/backend/prod::Cloudflare.R2Bucket=archive platform/storage/prod::Cloudflare.R2Bucket=archive
gesta state resume OP
gesta refactor stack bank/backend bank/payments
```

Examples are independent. Ship `gesta` as an installable binary. Inventory, registration,
inspection, history, restore, export, import, rename, move and resume use store APIs, never a
project executable. `plan`, `deploy` and `dev` still run the program. Both entry points use the
same engine for addresses, locking, validation and recovery. Source editing is a separate
local command. Remote builds, repository access, hosted execution and project RBAC are outside
M32.

`--state` or `GESTA_STATE` selects the store, defaulting to local. `local:PATH` selects a
specific state root. Move accepts `--from-state` and `--to-state`, each defaulting to the
selected store. Cross-store resume requires the same participant stores, verified by id.
Use separately configured operator credentials, key wrappers and provider registrations for
each side. Never load an executable, provider, key service or endpoint named by untrusted state.
The binary includes Cloudflare support. A missing provider blocks operations that need it, not
inventory or backup. Do not put provider code or keys in the registry.

Ship the official CLI with Cloudflare and other official providers only as their transfer
contracts pass the provider suite. Expose the same command builder and explicit provider
registration API in `gesta-iac` for custom binaries. List installed type tokens, compatible
row schemas and capabilities with `gesta providers`. Refuse duplicate registrations or an
incompatible schema before preparation. Resume must use compatible implementations of the
recorded operations. No dynamic plugin discovery, downloading or execution from state.

A stack selector covers every stage in that store. Stack export, import and rename reject `--stage`
and ignore stage defaults. Refuse split stacks with moved stages and identify the stages to
consolidate using `state migrate` first. Move requires explicit stage addresses and a registered
target. An empty target needs no initial deploy. Reject identical source and target addresses.

`gesta state rename bank/backend/prod::Cloudflare.Queue=events notifications` changes only
the local name. It expands to an in-stage `state move` with the same type and parent. To
reparent, supply the full destination path, for example
`bank/backend/prod::Bank.Service=payments/Cloudflare.Queue=events`. Both commands preview
the entire subtree and use the same approval and recovery rules as cross-stage moves.

Import, rename and move print a redacted preview. `--dry-run` stops there. Otherwise ask on the
terminal unless `--yes` was given. Never consume a pipe as confirmation. Show typed addresses,
ownership and policy changes, affected outputs, known consumers, provider actions, pending
declaration changes and refusals. Never print props, output values, credentials, store URLs or
account identifiers. Bind approval to the inputs, registry generations, graph and state revisions
and provider observations. A change invalidates approval. A refusal exits nonzero. On interruption
print the operation id and resume command. `--yes` bypasses no check.

### Packaging

Publish `crates/gesta-cli` as `gesta-cli` with a single binary named `gesta`. Install with
`cargo install gesta-cli`. The CLI depends on `gesta-iac`, `gesta-state-client`,
`gesta-state-cloudflare` and `gesta-iac-cloudflare`. Neither the engine nor the state Worker
depends on the CLI. Include the package in shared versioning, release rehearsal, publishing
and the installation guide. Prove the packaged binary works outside the workspace.

### Inventory and automation

```text
gesta resource list bank/backend/prod --tree
gesta resource list bank/backend/prod --type Cloudflare.Queue --json
gesta resource show bank/backend/prod::Bank.Service=public --json
gesta resource outputs bank/backend/prod::Bank.Service=public --json
gesta resource outputs bank/backend/prod::Bank.Service=public --json --values-only
gesta resource output bank/backend/prod::Bank.Service=public /url --raw
```

`stage list` lists stages. `resource list` lists canonical addresses and logical ids, optionally
filtered by type or rendered as a tree. `resource show` includes the node kind, parent, children,
effective policies, current instance if any, deployment revision and redacted outputs. Read only
persisted data. `resource outputs` returns the full output object. `resource output` selects
one field with a JSON Pointer. Use the same selectors for provider attributes permitted for
display. Do not expose provider internals or raw state through these commands.

`--json` on inventory, inspection, previews, status and mutations writes one versioned JSON
document to stdout. Success has `format: 1`, `ok: true` and `result`. Failure has `format: 1`,
`ok: false` and `error` with a stable category, message and operation id when available.
Human diagnostics go to stderr. No color, progress or prompts on stdout. Exit 0 on success,
2 for invalid input, 3 for missing selectors, 4 for conflicts or stale state, 5 for denied
access or redaction, 6 for blocked or unavailable operations, 1 for other failures. Require
`--yes` for noninteractive writes. `--raw` is exclusive with `--json` and prints one non-null
scalar followed by a newline. Fail with no stdout for missing, unavailable or secret raw values.
Snapshot files have their own format, independent of the CLI envelope.

`resource outputs --json --values-only` is the one values-only exception to the envelope.
On success emit just the output object. On failure emit nothing to stdout and send the
structured error to stderr with the usual exit status. Validate the entire selection before
writing. Reject redacted, stale, unavailable and unpublished fields by default. With explicit
`--allow-partial`, omit affected top-level fields, report omitted paths on stderr and preserve
genuine nulls. Never reveal secrets. A wholly unpublished record still fails. Reject these
flags outside their documented combination.

`state rename` changes a resource name. `state move` can combine a name, parent, stage, project
and store change in one preview and decision. `stack move` changes project membership in one
store. `state migrate` changes only a stage's backend. `state import` reads snapshots.
`state restore` selects a committed checkpoint in the chosen stage's history.

## Resource identity

Use a typed, qualified address for selection and a surrogate key for continuity. A name alone
cannot distinguish a queue from a bucket. A random id alone cannot match a new declaration on
the next run. A name-derived URN used as a primary key changes when an ancestor moves. Keep
those jobs separate.

| Identity | Example or rule | Lifetime |
|---|---|---|
| Declaration key | `(parent resource id or stage root, type token, local name)` | Unique among siblings in one stage |
| Qualified address | `bank/backend/prod::Cloudflare.Queue=archive` | Human selector in the chosen store, derived from current names |
| Resource id | Opaque, globally unique logical id allocated by the engine | Survives explicit rename, move, reparent and physical replacement |
| Instance id | Existing id for one physical copy | Survives a move, changes on replacement |
| Provider identity | Provider scope, type and immutable cloud id or stable lookup key | Proves which live object a copy represents |

A resource id is not a capability. Verify the current stage, ownership epoch and provider
claim. Destroying a logical resource and later declaring the same key allocates a fresh id.
Never infer a move from equal names, props or cloud names. A type change is a different
declaration, not a way to reuse an existing id. Reject type changes in a transfer.

Provider configuration is not a fourth declaration key. To manage two buckets of the same
type in different accounts, use different logical names or parent scopes. Record the provider's
normalized physical scope independently of credentials. Rotating credentials within that scope
does not replace the resource. Reject a scope change before adoption, replacement or an ordinary
move. Moving between cloud accounts requires a separate provider-specific migration, not M32.

### Address grammar and lookup

```text
stage    = project "/" stack "/" stage-name
address  = stage "::" segment ("/" segment)*
segment  = type-token "=" local-name
```

Use the provider's persisted `TYPE`, not a Rust type path. Components have stable, namespaced
type tokens distinct from provider tokens. Encode parts separately as UTF-8. Leave only ASCII
letters, digits, `.`, `_`, `-` and `~` unescaped. Use uppercase percent escapes for other bytes.
Split before decoding once. Reject empty parts, noncanonical encodings, invalid UTF-8, invalid
domain names and excessive lengths or depth before writing. Compare decoded names exactly.
The stage selector is scoped by the store option, never an embedded URL.

The engine owns these limits. Enforce them for declarations, stored data, CLI input, aliases
and imports. Check the longest descendant address before renaming or moving a subtree.

| Field | Limit and encoding |
|---|---|
| Project, stack, stage | 1–64 ASCII letters, digits, `_` or `-` |
| Local resource or component name | 1–512 decoded bytes. Each slash-separated part obeys the 64-byte name rule. A literal slash encodes as `%2F`. |
| Type token | 1–128 ASCII bytes. Dot-separated nonempty identifiers starting with a letter, then letters, digits, `_` or `-`. Components require at least two parts. |
| Typed path | At most 32 nodes including the leaf. The complete encoded address is at most 4,096 bytes. |
| Store, project, stack, stage, logical resource and operation ids | 128 random bits encoded as 32 lowercase hex digits. Reject collisions. Keep existing physical instance ids unchanged. |

Reserve `Gesta` for built-ins and each registered provider's first token part for its resources.
Record the node kind and namespace owner. Reject a component claiming a provider namespace or
a conflicting registration even when that provider is absent from a later CLI. Check legacy
tokens during upgrade. Never truncate or reinterpret one to fit.

```text
bank/backend/prod::Cloudflare.Queue=archive
bank/backend/prod::Cloudflare.R2Bucket=archive
bank/backend/prod::Bank.Service=public/Cloudflare.Queue=archive
bank/backend/prod::Bank.Service=internal/Cloudflare.Queue=archive
bank/backend/prod::Cloudflare.WorkerScript=api%2Fworker
```

These five declarations can coexist. The last is a root resource named `api/worker`, not a
child. Preserve existing slash names. A typed path includes every parent's type **and name**.
The CLI may accept `bank/backend/prod::archive` for a unique root match. On ambiguity list
the typed alternatives and change nothing. A short selector never searches descendants.
Preview and approval always use the canonical address and the resolved id.

`Stack::add` matches by scope, type and name. `Stack::handle::<T>` resolves in that same
scope, including forward references. Resolve a declaration tree top down against the previous
state. Use symbolic typed keys for a preview of new declarations. Allocate ids durably with
the first write-ahead record, never on a read-only plan. Two identical sibling keys are a
definition error even if their props differ. Keep the existing protection against collisions
in actual provider names, including fixed names.

Carry the typed key through `Input::Ref`, recorded handles and plan construction. Persist
resolved edges by resource id. Key stage rows, files, logs and cursors by id rather than by a
flattened fqn. Include resource and instance ids in plans where needed to reject stale actions.
Audit every untyped lookup, including Worker selection, local dev names and directories, class
peers, bindings, usage, admin discovery, import, `forget`, `unprotect`, drift and `nuke`.
Never select the first matching string. Give local dev resources distinct deterministic names
even when the display names coincide.

### Rust component API

A component is a logical resource with an id, type, name and optional parent. It has no cloud
instance. Its implementation declares resources in the caller's program. A library can ship
components as ordinary Rust types without a macro, a provider or a plugin.

```rust
pub trait Component {
    const TYPE: &'static str;
    type Outputs: ComponentOutputs;

    fn build(self, scope: &mut Scope<'_>) -> Self::Outputs;
}

pub struct ComponentHandle<C: Component> {
    identity: DeclarationId,
    pub outputs: C::Outputs,
}

pub struct Scope<'a> {
    stack: &'a mut Stack,
    parent: DeclarationId,
}
```

`DeclarationId` is private to the engine. It identifies a declaration in this stack, even
before the engine allocates a persistent resource id. A handle owns its identity and does not
borrow the scope. Both `Stack` and `Scope` expose these methods:

```rust
pub fn add<R: Resource>(&mut self, name: &str, resource: R) -> Handle<R>;
pub fn component<C: Component>(&mut self, name: &str, component: C) -> ComponentHandle<C>;
pub fn children<R: Resource, T>(
    &mut self,
    parent: &Handle<R>,
    build: impl FnOnce(&mut Scope<'_>) -> T,
) -> T;
```

Keep `add` for provider resources. `component` registers the logical parent, calls `build`
once per declaration and returns its identity and outputs. Separate methods preserve the
existing `add` contract without overlapping blanket implementations for resources and
components. `Scope` borrows the same stack and uses the same graph, validation and diagnostics.
`scope.handle::<R>(name)` resolves a sibling in that scope. Report definition errors with the
full typed path. Like the rest of the program, `build` declares resources synchronously. It
does not call providers, perform I/O or depend on resolved cloud attributes.

`Scope` exposes `protect`, `retain`, `alias`, `depends_on`, typed and recorded handles,
`project` and `stage` identity, qualified and relative stack references, `secret`,
`generated_secret` and `error`. Use the same validation and secret handling as `Stack`.
Generated resources belong to the scope. A component may consume a handle passed by its caller
but cannot declare a child outside its subtree through `scope.children`. The root stack can
extend a child scope explicitly. Do not expose a mutable root or stack output publication
through `Scope`. Return outputs to the caller instead.

A scope can read outputs from an external handle, pass it as input and depend on it. It cannot
protect, retain, alias, reparent or register children on that handle. Check the subject of
`depends_on` as well as the receiver of policy changes. Aliases must originate and end inside
the scope's own subtree. Use the root for a migration across sibling scopes. Validate against
the resolved tree before provider work, including forward handles.

Pass provider selections, tags, naming rules and stage-specific options as ordinary Rust fields
on the component. For example, a caller can pass `protect_archive: bool` and the component can
call `scope.protect(&archive)` when true. No implicit inheritance of provider configuration.
Effective removal policies still apply to the whole tree.

### Component evolution and declarative aliases

A crate version is not part of a declaration key. An unchanged `TYPE`, parent and name match
across versions. A new type cannot adopt the old node or its children. Removing a component
plans removal of its subtree under the ordinary effective policies.

After declaring `notifications`, `scope.alias(&notifications, "events")` names its former
sibling of the same type. `stack.alias` works at the root. For reparenting, pass a typed
stage-relative former path instead of a sibling name. Aliases are same-stage only. Resolve
them against the pre-deploy tree, top down. Match an aliased component's unchanged children
by their existing parent id. Reject cycles, ambiguous sources, simultaneous old and new rows,
two claims on one id, a still-declared source or a type mismatch. Never resolve by props.

Resolve the source against the old tree and the destination against the complete proposed
tree. A deployment can introduce a logical component and alias an existing child into it
in one plan. For example, `payments/events` can become `payments/messaging/events` when
`messaging` is a new component. Reserve new component ids top down and stage the parent
nodes with the alias mapping. Publish both or neither. On abort discard provisional nodes.
A new physical parent must deploy first. A standalone move cannot synthesize a parent.

On a fresh stage an absent former key requires no move. On a repeat deploy the matched new
key wins if the former key is absent. Preview each actual match as a move, not a create and
delete. Use the same ownership, collision and policy checks as an explicit move. Commit the
mapping before ordinary provider work and resume it by operation id. The declaring program
must satisfy both in-stage obligations. A failed later deploy retains those obligations.
Removing an alias after all stages have migrated must be a no-op. Without an alias or explicit
move, a changed key follows the ordinary create and removal path. Never guess a rename.

An alias is temporary source intent. Address history is durable state. Record former typed paths,
their logical ids and ownership epochs on every move, including each descendant of a renamed
component. Keep history through alias removal, replacement, export, restore and migration.
Reject a stale program at a former path even after reconciliation. A verified explicit move
back can reactivate its own path. A different logical id cannot claim a historical path in M32.
Use a new name or parent for an unrelated resource. Unlike a never-moved resource's ordinary
deletion, removing a moved node does not release its historical reservations.

Index historical paths separately from active declarations by stage id and typed path. Use
shared immutable path prefixes and exact member entries, not a wildcard that reserves names
never declared. A subtree move reserves one entry per former member. Keep the last generation
and logical id for lookup and the operation history for audit. Include both in capacity
planning and backup. Hide historical paths from normal inventory. `resource list --history`
shows retired addresses and their operation ids. No expiry or unrelated reuse in M32.

### A reusable service

```rust
use gesta_iac::{Component, ComponentHandle, ComponentOutputs, Handle, Input, Scope, Stack};
use gesta_iac_cloudflare::{CustomDomain, Module, Queue, R2Bucket, WorkerScript};

pub struct Service {
    pub module: Module,
    pub public: bool,
}

#[derive(ComponentOutputs)]
pub struct ServiceOutputs {
    pub worker: Handle<WorkerScript>,
    pub events: Handle<Queue>,
    pub archive: Handle<R2Bucket>,
    pub url: Option<Input<String>>,
}

impl Component for Service {
    const TYPE: &'static str = "Bank.Service";
    type Outputs = ServiceOutputs;

    fn build(self, scope: &mut Scope<'_>) -> Self::Outputs {
        let events = scope.add("events", Queue::default());
        let archive = scope.add("archive", R2Bucket::default());
        let worker = scope.add(
            "api",
            WorkerScript::new(self.module, "2026-11-01")
                .queue("EVENTS", &events)
                .r2("ARCHIVE", &archive)
                .workers_dev(self.public),
        );

        ServiceOutputs {
            url: self.public.then(|| worker.output("url")),
            worker,
            events,
            archive,
        }
    }
}
```

`TYPE` is a stable token chosen by the author. Moving the Rust type to another crate does
not change it. The component's fields are its inputs. `ComponentOutputs` captures the output
shape without consuming the returned values. The caller still gets typed handles and inputs.
Reading `url` creates a reference to the Worker, not to every service child.

```rust
fn bank(stack: &mut Stack, public_js: Module, internal_js: Module) {
    let public = stack.component("public", Service {
        module: public_js,
        public: true,
    });
    let internal = stack.component("internal", Service {
        module: internal_js,
        public: false,
    });

    stack.protect(&public);
    stack.protect(&internal.outputs.archive);
    if let Some(url) = public.outputs.url {
        stack.output("url", url);
    }
}
```

Both instances declare `events`, `archive` and `api`. Each child belongs to its own service.
`protect` accepts either handle kind. The first call protects the public subtree. The second
protects only the internal bucket. The internal Worker has no `workers.dev` route. Its
component returns `None`, which publishes `url: null` without looking up a missing attribute.
A requested reference to an absent attribute is an error. A present JSON null is valid only
for a nullable value. Neither case silently supplies a default.

### Serialized component outputs

Publish component outputs automatically. Do not require `stack.output` for CLI access.
Only `stack.output` and `stack.output_secret` promote values to the stack's cross-stack
interface. Component inspection does not grant another program a new way to read secrets.

```rust
pub trait ComponentOutputs {
    const SCHEMA_VERSION: u32 = 1;

    fn describe(&self, outputs: &mut OutputBuilder);
}

pub trait OutputValue {
    fn describe_value(&self, value: &mut ValueBuilder);
}
```

The engine calls `describe` once on the borrowed return value before returning the handle.
`OutputBuilder::field<T: OutputValue + ?Sized>(&mut self, name: &str, value: &T)` captures
one named expression. `secret_field` has the same signature and marks the whole subtree.
The derive for named structs calls these methods in declaration order. Manual implementations
are supported. The top level is an object. `()` implements `ComponentOutputs` with no fields.
The derive also implements `OutputValue` for nesting. A manual nested type delegates to
`ValueBuilder::object` with its `ComponentOutputs` implementation.

`ValueBuilder` accepts exactly one scalar, null, object, array, typed resource or component
handle, deferred input or secret expression. Builders own the resulting expressions and
accumulate path-qualified errors with the stack's other definition errors. Reject missing
or multiple values, duplicate keys and foreign handles. Only engine methods taking typed
handles or inputs may construct references. A literal object cannot impersonate a reference.
Walk every nested expression to collect dependencies and sensitivity before evaluation.
Do not add a blanket implementation for Serde types. Domain types implement `OutputValue`
or derive named fields. No component code is needed to read the published record.

| Rust field | Persisted and CLI representation |
|---|---|
| Scalars, nested output structs, string-keyed maps, lists and options | JSON scalars, objects, arrays and null. `()` produces an empty output object. |
| `Input<T>` | Resolved value of `T`, with producer ids and paths in provenance, never an unresolved sentinel |
| `Handle<R>` | A resource reference containing the logical id and type. Resolve the current address for display, never dump provider props. |
| `ComponentHandle<C>` | A component reference by id and type. Query its outputs separately. Never recursively embed the resource tree. |
| `Secret` or a value derived from a secret | A redacted marker. Do not persist ordinary secret-source plaintext. An explicitly published secret output must be sealed. |

Field names default to their Rust spelling. Support `#[output(rename = "name")]` for a stable
script-facing name, `#[output(skip)]` for a Rust-only field and `#[output(secret)]` for an
explicitly sensitive subtree. Reject duplicate serialized names, unsupported unskipped types,
non-finite numbers and unresolved references. Do not accept a blanket `Serialize` implementation
that loses secret or dependency metadata. Track secret propagation through inputs and nested
collections. Reject secret publication on an unsealed stage. Never include plaintext secrets
in diagnostics, previews, history headers or the registry.

The component author sets a positive `SCHEMA_VERSION`, default 1, with
`#[outputs(version = 2)]` on a derived struct or the associated constant on a manual one.
Report added, removed and changed field names and types in plans, including a version change.
Compare declared shapes where known. Flag dynamic map keys or types as unknown until resolution.
A version bump is the author's responsibility, not a deploy prerequisite. Refuse broken
references known to Gesta. Do not block a schema change on unknown external scripts.
Keep prior records for the history retention window. Removing a field removes it from the
next successful publication, not from history.

### Output availability

Resolve expressions after provider results are known. Publish component records with their
schema version, resolved JSON, secret paths and per-field producer ids, attribute paths, stage
and deployment revision. Publish stack outputs at the same boundary. Preserve provenance
through transfers. Secrecy is independent of availability.

| Status | Read rule |
|---|---|
| `current` | Published successfully. No dependency has changed since verification. Readable. |
| `transferred` | A move preserved the producer and verified the referenced attributes. Readable before reconciliation. |
| `stale` | A dependency changed or might have changed since publication. Do not serve its previous value as current. |
| `unavailable` | A required producer or path disappeared. Report the path and cause. |
| `unpublished` | No successful publication exists. Report the missing record, not an empty object. |

Before a provider call can change attributes, mark all dependent fields dirty. This includes
lost replies and calls interrupted before the result was stored. A failed deploy preserves
the last successful record but exposes those fields as stale. Keep unrelated fields readable.
Where attribution is incomplete, mark the whole affected record stale. Clear a dirty mark
only with proof of unchanged dependencies or successful republication. If a move cannot
verify a preserved value, mark it stale or unavailable instead of transferred. A removed
producer takes precedence over a dirty mark. Apply these rules to consumers as well as CLI
reads. Never let an unavailable field satisfy a reference.

For example, `gesta resource outputs bank/backend/prod::Bank.Service=public --json` returns
this shape, with illustrative values:

```json
{
  "format": 1,
  "ok": true,
  "result": {
    "state_revision": "47",
    "deployment_revision": "42",
    "schema_version": 1,
    "status": {
      "/worker": "current",
      "/events": "current",
      "/archive": "current",
      "/url": "current"
    },
    "outputs": {
      "worker": {"id": "11111111111111111111111111111111", "type": "Cloudflare.WorkerScript"},
      "events": {"id": "22222222222222222222222222222222", "type": "Cloudflare.Queue"},
      "archive": {"id": "33333333333333333333333333333333", "type": "Cloudflare.R2Bucket"},
      "url": "https://service.example.com"
    },
    "redacted": [],
    "unavailable": []
  }
}
```

A full read reports status by JSON Pointer. Substitute null for stale, unavailable and secret
fields. List redacted and unavailable paths separately. A genuine null can be current.
Selecting any field containing stale, unavailable or redacted data fails rather than returning
a partial value. Return no value for an unpublished record. Never print a secret with
`--raw`. Reading `/url` with `--raw` prints only the URL. For example:

```bash
url=$(gesta resource output bank/backend/prod::Bank.Service=public /url --raw)
gesta resource outputs bank/backend/prod::Bank.Service=public --json | jq -er '.result.outputs.url'
```

Include component outputs in snapshots and history under their own record kind. Rotate and
re-seal them with the stage.
On transfer apply field-level invalidation to both stack and component outputs. Move a
component's record with its logical id, preserve valid internal references and re-seal it
at the destination. A component cannot keep a live reference to a child it no longer owns
unless the graph contains a valid external reference.

### Nested components and physical parents

```rust
pub struct Application {
    pub module: Module,
}

#[derive(ComponentOutputs)]
pub struct ApplicationOutputs {
    pub service: ComponentHandle<Service>,
}

impl Component for Application {
    const TYPE: &'static str = "Bank.Application";
    type Outputs = ApplicationOutputs;

    fn build(self, scope: &mut Scope<'_>) -> Self::Outputs {
        let service = scope.component("service", Service {
            module: self.module,
            public: true,
        });
        ApplicationOutputs { service }
    }
}

fn payments(stack: &mut Stack, module: Module, hostname: &str) {
    let app = stack.component("payments", Application { module });
    let worker = &app.outputs.service.outputs.worker;
    stack.children(worker, |scope| {
        scope.add("domain", CustomDomain::new(hostname, worker))
    });
}
```

`children` opens a scope under an already declared physical resource and returns the closure's
result. The explicit handle selects the parent, not the caller's current scope. Reject foreign
stack handles and unresolved parents. Leaving the closure restores the caller's scope. Here
`domain` belongs to `api`, which belongs to `service`, which belongs to `payments`. The domain
also consumes a Worker attribute. The input edge comes from `CustomDomain::new`, not `children`.

### Parentage and lifecycle

Remote component execution, language plugins and automatic provider inheritance are outside M32.

- A root has no parent. A child has exactly one parent in the same stage. Allow a component or
  a provider resource to expose a child scope. Persist `parent_id` separately from `upstream`.
  Reject missing parents, cycles, cross-stage parents and duplicate sibling keys. Validate the
  combined execution order as well as each graph separately.
- Register parents before children and remove children before parents. Parentage does not
  invent an input reference. A component output preserves the actual producing resource edges.
  An explicit dependency on a component waits for its descendants. Recorded references retain
  their existing non-ordering semantics.
- `stack.depends_on(&monitor, &service)` expands after the complete declaration tree is built.
  Include every physical descendant, including nested components' resources and later
  `children` calls. Recompute on every plan. An empty component adds no physical work. If
  the dependent is a component, expand that side too. Deduplicate edges, reject self-edges
  and cycles after expansion, and reverse the order on deletion. Persist the expanded edges.
  Do not expand an ordinary reference to one output into a subtree dependency.
- Preview every member of a subtree. Moving a parent moves all descendants in one operation,
  preserving internal ids and links. Map the root to the explicit destination parent, which
  must exist outside the subtree at publication, or to the stage root. Only a declarative
  alias can introduce a new logical parent in the same operation. A child selected alone can
  detach or reparent explicitly. Reject implicit orphaning, self-parenting and collisions.
  A failure on one member refuses the entire move. Never select a subtree by string prefix.
- Check each member's removal policy. Component protection blocks deletion of the subtree.
  A protected descendant blocks a parent delete. Preserve retention and exclusions on each
  physical copy. A component itself is never a candidate for cloud discovery or deletion.
  Neither a reparent nor a component rename is a physical replacement.

### Effective removal policy

Keep a declared policy on each node. Its effective policy is the strongest of its own and
all ancestor policies, ordered `protect` above `retain` above `destroy`. A protected parent
therefore protects a retained child. A retained parent cannot weaken a protected child.
`unprotect` changes only the node's own policy. Report any ancestor still imposing protection.
Check effective policy for replacement, deletion, `forget`, import, restore and `nuke`.

Before any move or alias compute the old and proposed effective policies for every member.
Where an inherited safeguard would be lost, persist it explicitly on the moved node and show
the promotion in the preview. Preserve the underlying retention rule when lifting protection.
Track protection separately from the removal action so unprotecting a formerly retained child
restores `retain`, not `destroy`. Reconciliation must preserve both. Weakening either requires
a separate explicit, approved policy change. Never delete a parent if a protected descendant
would be lost. Remove retained rows only by the normal retention path.

### State-only resources

Distinguish provider resources, logical components and state-only resources in the node
schema. A component stores its structure and published outputs. A state-only resource such
as `Gesta.GeneratedSecret` owns a durable value. Neither has an external physical identity.
Both require administrative ownership. Neither calls a cloud provider to prove it.

Move a generated secret only between sealed stages with authorized access to both keys.
Open the original envelope and re-seal the same bytes for the destination, retaining the
logical id, value generation, generation settings and rotation history. Only the ownership
generation advances at handoff. A transfer or first
reconciliation cannot regenerate or rotate the value. Require a separate approved change
after reconciliation. Never include its plaintext in a journal, preview or CLI response.
Apply the same graph and departure checks as for provider resources, including consumers
of secret outputs. A verified return moves the existing value, not a newly generated one.

During recovery authenticate the value at its original address and verify its administrative
lineage against a trusted current record independent of the snapshot. Require no cloud lookup.
An authentic old ciphertext alone does not prove that the secret was not moved or rotated.
Without current ownership and generation evidence keep it quarantined.

## The snapshot

Use one UTF-8 JSON document. This is the stack payload inside the snapshot envelope, with
abbreviated ids:

```json
{
  "format": 1,
  "project": {"id": "p1", "name": "bank"},
  "stack": {"id": "s1", "name": "backend", "retired_names": []},
  "stages": [
    {"id": "t1", "name": "dev", "epoch": "0", "state_revision": "1",
     "deployment_revision": null, "keyring": null, "rows": [],
     "outputs": null, "component_outputs": [], "graph": null, "departures": [],
     "historical_addresses": [], "pending": []}
  ]
}
```

- Ids above are abbreviated. Order stages by name and rows by resource id. Each row has `id`
  and `value` fields. `value` is the stored JSON row or its sealed envelope. Preserve the
  parent tree, graph revision, transfer exclusions and pending reconciliation requirements.
  `outputs` and `keyring` hold their stored JSON
  objects or `null`. Preserve all fields, including instance ids, prior and old copies, removal
  policies, provider metadata and the last successful outputs record. Preserve number precision.
  Do not resolve the program, refresh resources or serialize decrypted secrets.
- `epoch` is the stage ownership epoch, encoded as a decimal string. Include the published
  state and deployment revisions and per-resource ownership generations separately.
  `departures` are permanent transfer exclusions. Export them with the stage. Do not export
  locks, fencing tokens, service configuration, operation journals or the version log. This is a
  snapshot of current state, not a replica of the store. Refuse an unknown stack rather than
  produce an empty backup for a typo. Ignore index entries left by a lease alone.
- Hold the stack membership gate and every stage lock while capturing the snapshot. Verify that
  the run still owns them before publishing. Reject unfinished seal, rotation, migration or
  transfer work. Preserve interrupted provider writes for recovery at the original address.
- Stream to a new owner-only temporary file beside the requested path. Sync it, publish without
  replacing an existing path, then sync the directory. Never follow a final symlink. Clean up on
  error. No implicit stdout export. Treat even unsealed snapshots as sensitive.

### Snapshot completeness and evolution

The envelope has a format version, required features, manifest, payload and integrity records.
The manifest names the snapshot id, capture time, source store id, bindings, stage revisions,
epochs, counts and a sorted inventory of record kinds, ids, lengths and content digests.
Cover graph pages, output records, policies, history of addresses, exclusions and outstanding
obligations as well as rows. Validate the complete inventory before publication and import.
Reject missing, extra, duplicate or substituted records even when the remaining graph is valid.

Use a versioned canonical byte encoding for the manifest and bind each stored record's exact
bytes to its entry. A checksum detects accidental corruption, not a forged snapshot. For
sealed stages use the engine's authenticated sealing with a distinct snapshot record kind
to bind the complete manifest, including membership and metadata, to each participating
stage key. Require an independently configured expectation of sealed membership or a trusted
external snapshot inventory for disaster recovery. A file cannot prove the absence of a
deleted authentication record by itself. Never downgrade a sealed backup to plain recovery.

Refuse newer formats and unknown required features before mutation. Read older documented
snapshot formats only through explicit lossless converters. Preserve opaque provider bytes
without loading a provider on export. Never silently discard unsupported data.

### Import is a restore, not a clone

Read the file or stdin once into private staging. Bound memory by paging rows and spooling the
index. Apply the destination's limits per record, not to the whole file. Reject invalid UTF-8,
duplicate JSON keys, trailing input, unsupported formats, duplicate ids or sibling keys, local
path aliases, invalid names and row/address mismatches. Check lifecycle fields, prior and old
copies, parentage, graph closure, cycles, output shape and keyring state. Authenticate every
sealed value at its original address. Use only operator-configured wrappers. A snapshot cannot choose a
key service, plugin, program, file path or endpoint. Never run a provider to validate an import.

Require the selected project and stack names. Restore missing bindings with the original ids.
Reject an id bound elsewhere or a name bound to another id. Check external graph endpoints
against the destination and refuse unresolved references. Never overwrite another project's
metadata. Compare the complete stage sets, including stages and rows the
snapshot would remove. Identical state is a no-op. An empty target needs no replacement flag.
Any other difference on a populated target requires `--replace` as well as approval. Refuse a
replacement that forgets a protected instance, weakens its policy, revives a departed instance,
rolls back an ownership epoch or replaces a retired address. Keep all existing exclusions,
retired names and outstanding reconciliation requirements. Rebuild registry summaries from
the restored graphs. A snapshot cannot clear a pending requirement by omitting it.
A removed stage gets a restore floor, not an empty directory that old history can repopulate.

For an existing sealed stage open the backup with an authorized backup key, then seal under the
current destination keyring. Never reinstate a revoked wrapper. For an empty destination require
explicitly configured destination wrappers and make a fresh keyring for sealed input. Refuse a
sealed-to-plain downgrade and plaintext input for a sealed destination. Retain ordinary sealing
rules for plain stages. The backup remains readable by whoever held its keys when it was made.

Finish validation before writing destination state. Stage the approved bytes durably before
commit so recovery never needs stdin again. Publish all stages under the operation gates below.
Record a new restore floor and advise `drift` before deploy. A state restore cannot prove that
another disconnected store has stopped managing a resource. Require the operator to retire or
isolate any other live copy before disaster recovery. Use move or migrate when the source is
available. Never present a file checksum as proof of ownership.

### Disaster recovery and registry backups

Ordinary import restores matching identities. It never clones resources. For loss of the
registry, `gesta state import --recover --in FILE` restores original project, stack, stage
and resource ids into a clean store. Require operator confirmation that the old writers are
isolated. `--replace-empty` additionally permits replacing never-used registrations that pass
the empty-delete checks. List the discarded placeholder ids and reserve them permanently.
Neither option overrides a live binding, a newer ownership epoch or a departure.

Accept repeated `--in` for a recovery set, with at most one stdin. Resolve all original ids
in a private catalog before validating references. A and B can refer to one another without
either being imported first. Validate every endpoint against the set or a verified live stage.
Distinguish references to already published outputs from cycles in execution order. Publish
the set behind one recovery gate or publish nothing. Missing producers, inconsistent revisions
or duplicate identities fail before commit. Keep historical producer ids on output records.

`gesta state export --all --out store.json` takes the membership and graph fence across the
selected store and captures one consistent set of stack snapshots plus a versioned registry
manifest. Include empty registrations, bindings, reservations for retired names, ownership
exclusions, generation counters and completed decision receipts. Record source store identity
as provenance. The recovery store keeps its own distinct id and fresh fencing tokens. Rebuild
locators and indexes, never credentials, leases or executable configuration. Refuse active
or blocked operations. An export is not a substitute for preserving a live coordinator journal.

A stack snapshot alone cannot reconstruct unrelated empty projects, store-wide reservations,
other stacks' references or operation decisions. Report these limits before partial recovery.
Never use partial recovery to release a surviving participant's gate. Neither format includes
the version log or restores pre-backup history. Begin each recovered stage at a fresh floor.
Preserve project, stack, stage, logical resource, instance and provider identities. Keep
completed operation ids and old store ids as historical evidence only. Rebind live administrative
locators through operator-selected stores, never snapshot endpoints. Require operators to update
store selectors and pins. Do not reconstruct active coordinator authority from an export.

### Recovery quarantine

A snapshot can predate a transfer. Isolating the failed store does not isolate another
legitimate owner. Import never calls a provider. For each member record independent recovery
facts rather than one stage-wide boolean:

| Fact | Values |
|---|---|
| Physical identity | Unknown, verified, conflicting, not applicable |
| Administrative ownership | Unknown, verified, transferred or conflicting |
| Deployment graph | Missing, incomplete or current |
| Reconciliation | Pending or satisfied |
| Lifecycle | Stable or interrupted |

Allow inspection and export while quarantined. Block normal deployment, adoption, deletion,
transfer and publication to consumers. `gesta state verify PROJECT/STACK/STAGE` observes
providers read-only and records evidence under the stage lock. A provider id alone cannot
establish ownership. Check current markers or an authoritative ownership record independent
of the restored bytes. Check state-only generations separately. Report conflicts by typed
address. Missing or contradictory evidence blocks mutation even with `--yes`.

Once physical identity where applicable and administrative ownership are verified, permit
two narrowly scoped actions under the recovery gate:

1. `gesta state verify PROJECT/STACK/STAGE --resolve-interrupted` reads the original intent
   and re-observes its outcome. Record a proven completed effect or a proven unchanged
   preimage. Never blindly replay a create, delete, rotation or replacement. If observation
   cannot establish the result, retain the intent and report the exact blocker. A first
   create with no recorded physical id may establish identity by read-only observation of
   a unique operation marker during verification. A matching name cannot establish it.
2. `deploy --recover-graph` runs the declaring program against verified, stable rows. Permit
   only an exact match of typed identities, parents, provider scopes, resolved inputs and
   policies. Rebuild references and provenance from declarations and recorded attributes,
   without provider writes, adoption, generation, aliases or deletion. Reject differences
   that require ordinary apply. Publish the graph and manifest as an administrative state
   revision, not a successful deploy. Leave unverified outputs unavailable.

Verify again under the publication fence. Release normal reconciliation only after all
members have verified identity and ownership, stable lifecycle and a current graph. Reinstate
pending obligations before release. A pending obligation does not prevent the matching
deploy needed to satisfy it. Never reconstruct a lost ownership decision from graph data.
If proof is permanently lost, availability is not guaranteed.

### History restore

`gesta state restore PROJECT/STACK/STAGE --to SEQ` accepts only published checkpoints, not
individual row writes. A checkpoint contains the complete tree, lifecycle state, props,
attributes, graph, reference manifest and stack and component outputs at one revision. Verify
current ownership, policy and provenance as for import. Refuse incomplete checkpoints,
conflicting lifecycle work and pre-floor sequences. Publish through normal fenced writes.

Never restore bindings, ownership decisions, epochs, historical address reservations,
departures, reconciliation obligations, key wrappers or fencing tokens from history.
Preserve current protection and retention. Every ownership or tree migration establishes a
new floor after the complete publication. Keep an administrative audit trail distinct from
restorable checkpoints. No compatibility path replays an arbitrary legacy log sequence.

## Names and ownership

Pin the original naming inputs for every existing physical instance before changing its address.
Use them for read, diff, reconcile, drift, resume, delete and discovery. A later replacement
derives a new physical name from the current address and a fresh instance id. Use stable stage,
resource and instance ids for ownership markers where supported. A marker must distinguish
projects even when stack and stage names coincide. Never rewrite arbitrary strings in props,
resolved ids or URLs. Providers identify any address-bearing fields explicitly.

### Stack rename

Reserve both bindings in the same project. Reject occupied or retired targets. Keep stack,
stage and resource ids, physical locators, graph edges, output values and deployment times.
Change the name binding. A registry-only rename requires no transfer proof for unchanged
instances whose claims already use stable ids. Require provider evidence for any change to
a cloud marker or claim. Never change cloud metadata merely for display. Retire the old binding for
every stage, including future stages. A write using the old name fails with the new name.
Existing recorded edges resolve by id. Permit old names only for read-only stack references
through the retired binding, with a diagnostic naming the replacement. Never redirect a deploy,
adoption or destructive command. List known consumers that still use the old spelling.

Bind new sealed records to immutable stack and stage ids, record kind and resource id where
applicable. Bind keyring wrappings to stable stage identity and data key id. Version the
associated data. Once migrated, a stack rename needs no row re-encryption. A transfer to a
different stage must always open and re-seal under the destination policy. Never downgrade
sealed data or transfer a stage data key.

### Optional source refactoring

`gesta refactor stack OLD NEW` works in a checkout, never as a participant in a state operation.
Default to the current root. Repeat `--project-root PATH` for additional roots. Respect ignore
rules and exclude generated output, `.gesta`, vendored code and symlinks. Resolve Gesta runner
constructors and `Stack::reference` calls before editing literal arguments. Check project and
store context so a same-named stack in another project is untouched. Preview only the changed
expressions with paths and line numbers. Preserve permissions, formatting and raw string syntax.
Leave package names, prose, other APIs, environment variables and hostnames alone.

Report computed names, macros and unresolved sites for manual edits. Never guess or claim to
cover unselected repositories. Write approved edits through a private local journal, check
preimage hashes, replace atomically and accept only the preimage or intended result on retry.
A concurrent edit stops the patch, not the remote operation. A team can instead edit by hand.

### Resource move

Resolve both selectors and the source subtree using the stores alone. Open the source and
destination under independent credentials. For ownership changes verify each physical member's
provider type, account scope and live claim. An in-stage move that changes no cloud metadata
requires only logical checks. Refuse outstanding old copies or in-flight provider work for
rename and move. Refuse an occupied destination key, a second live row for the same resource
id or physical identity, a missing required capability or an incompatible scope. Carry resolved
props, attributes, protection, retention, parent links, logical ids and physical instances.
Generate the destination address from the requested path. Never stage decrypted material on
disk. Generated secrets require sealed destinations.

Every successful deployment persists a versioned graph in the stage alongside its outputs.
Record resource ids, parent links, ordinary and recorded edges, output producers, resolved
cross-stack producer stage ids and paths, provider type and schema versions, scope and lookup
identity. Protect sensitive metadata like rows. Publish graph and outputs for the same revision.
A failed deploy makes an earlier graph unsafe for transfers if rows have changed. Check the
graph against the actual state revision. An explicitly empty stage needs no graph.

Preview incoming and outgoing edges. Rewrite internal references by id. Refuse a cut across a
local input, recorded handle or provider attachment that would dangle. Name the blocking edges.
Move their common parent where appropriate, or deploy an explicit stack reference or stable
external input first. Stack references still resolve within one store. Do not manufacture
cross-store links or infer dependencies by searching resolved props. Reject cycles and dangling
parents before writing. The graph describes the last deployment, not uncommitted program edits.

Record producer resource ids and upstream output paths for each published output, including secret
outputs. Track transitive dependencies. Distinguish a constant with no producer from missing
provenance. When an output combines several resources, invalidate the whole output if any
required producer changes owners. Keep unrelated outputs, their original deployment revision
and sealing. Never present an edited record as a new successful deploy. Same-stage renames and
reparents keep unchanged values. Refuse a transfer needing unknown provenance.

Before commit, simulate publication of the new graphs. Mark affected output paths unavailable
with the operation id. Do not forward a secret to a new owner or publish an output on its behalf.
Trace affected readers in the fenced scan. A reader of an invalid path gets a diagnostic, not
a stale value. An unrelated URL remains readable. Compute a deploy order using only edges
that need republication. Reject a cycle with no available starting value and show the blocking
paths. List required program edits and the order in the preview. Check the actual new graph
again on reconcile. Only a successful deployment can publish replacement values.

### Pending reconciliation

Commit the following obligations with the transfer, independently of the transient operation
gates. No checkout is required to release the gates.

| Side | Required proof from its next program |
|---|---|
| Source | The departed typed declarations are absent. No remaining handle resolves to a departed member. |
| Destination | Every incoming member matches the expected parent, type, name, provider scope and instance. The plan keeps it without deletion, replacement or loss of protection. |

For an in-stage change require both proofs together. For a moved subtree check every member.
Persist operation id, expected addresses, ids, policies and epoch. Show mismatches at plan time
and refuse apply even with `--yes`. The teams may deploy in either order when they have no
output dependency. Clear only that stage's obligations in the successful matching deployment's
publication. A preview, failed deploy or crash before publication clears nothing. A deployment
built against an earlier epoch must replan.

Until then block destroy, `nuke`, `forget`, unprotect, conflicting transfers and any restore,
import or migration that could discard the proof. Preserve permanent departures after the
source acknowledges the move. A later intentional return requires an explicit transfer checked
against the previous departure. Never let an old declaration silently reclaim a live object.

### Reversal and abandoned programs

`gesta state pending PROJECT/STACK/STAGE` lists each obligation, its operation id, affected
addresses, proof still needed and permitted recovery actions. Distinguish an unfinished
transfer from a completed transfer awaiting declarations.

`gesta state move --reverse OP` plans a new transfer using the original receipt. Require
the original participants, current owner, unchanged member identities and a free return path.
Recheck live claims, references, epochs and effective policies. Do not overwrite intervening
deployments or restore old bytes. Atomically supersede the original obligations with the
return obligations. Allow this specific resolution while ordinary conflicting moves are
blocked. A reverse operation has its own id and may itself require reconciliation.

`gesta state reconcile OP` reports each side's proof without running a program. It can finish
recording an already verified successful deployment, never invent one. For an abandoned side,
`--retire-stage PROJECT/STACK/STAGE` previews permanent administrative retirement. Require
explicit approval, a fresh ownership and dependency scan, no unresolved provider work and no
remaining live consumers of its outputs. Fence normal writes from that program permanently.
Keep the rows, departures, policies and history. Replace that side's pending obligation with
a retirement receipt, not a successful deploy. Allow inspection, export and validated onward
transfers from quarantine so an operator can evacuate resources without running old code.
A retired stage cannot receive a move or publish outputs. Onward moves record source retirement
instead of requiring the missing program. The receiving side still owes its own proof.
Neither retirement nor reversal permits `nuke`, forced adoption or loss of protection.

### Provider contract and destructive discovery

Replace the provider contract in `gesta-iac`. Require an explicit capability declaration
per operation. Unsupported operations fail before mutation with the type and missing evidence.
Do not retain legacy fallbacks for claims or deletes. The provider observes the live resource,
verifies physical identity and scope, describes attachments and returns any marker change.
The engine verifies administrative ownership. For an unmarked object with proven continuity,
the registry handoff supplies the ownership change. No synthetic cloud marker is required.
The transfer plan may contain only ownership metadata changes. No create, replace, data
migration, code upload or
ordinary reconcile. Re-read before changing markers. Accept the expected source or the exact
already-applied target. Refuse missing, foreign or ambiguous resources. Verify by reading back.
A provider that cannot safely retry its update must refuse before the operation commits.

Declare evidence per resource type and operation. The provider reports the strongest evidence
it can actually verify. Record the expected evidence at provisioning, bind it to the scope,
logical resource and instance, and verify it again before publication and destructive actions.

| Operation | Authority required |
|---|---|
| Inspect recorded state | State read access. No claim is established. |
| Refresh or update | Verified scope, current claim and applicable identity evidence. Never adopt by matching a name. |
| Rename or reparent without changing owner | No transfer capability if cloud identity, scope and markers stay unchanged. Validate the logical mapping and policies. |
| Transfer ownership | Provider transfer capability, current source claim, physical continuity and verified destination claim |
| Delete, replace, destroy or `nuke` | Explicit delete capability, current ownership and physical continuity at deletion, plus effective removal policy. Discovery alone never grants authority. |

If a provider cannot meet the new deletion contract, refuse the operation even for an existing
resource. Do not grandfather a recorded name. Surface this restriction during upgrade.

| Evidence | Required check |
|---|---|
| Immutable external id | Read the same id in the same provider scope. A replacement under the same name fails. |
| Ownership marker | Verify the exact owner and instance. Change the marker conditionally and verify the result. |
| Stable creation fingerprint | Match independently observable, immutable creation evidence. Mutable settings or a hash of the name do not qualify. |
| Name only | Refuse ownership transfer and destructive discovery. Neither a recorded lookup name nor `--yes` proves continuity. |
| Shared object | Never transfer exclusive ownership. Transfer a separately owned attachment only if its provider proves it safe. |

Require agreement among all available proofs. A foreign marker vetoes an id match. An
idempotent retry must distinguish this operation's result from a later transfer. Before enabling
a type, document the supported API operations and test deletion followed by recreation under
the same name. In particular, the existing R2 read by recorded name is insufficient. Refuse
R2 transfers unless the provider establishes stronger evidence. The CLI example illustrates
address syntax, not a claim that R2 currently qualifies.

| Cloudflare case | Required behavior |
|---|---|
| Worker | Preserve script name, code, bindings, classes, tombstones and namespace ids. Change only Gesta ownership tags. |
| Store secret | Preserve id and value. Change only the ownership part of the comment. Refuse if the API needs a replacement value. |
| D1, KV, R2, Queue, Hyperdrive | Keep physical lookup names and ids. Do not rename the cloud object to match the new prefix. |
| Route, custom domain, queue consumer | Check the owning Worker and queue together. Reject a split that makes discovery or deletion ambiguous. |
| Shared Secrets Store | Never claim the account-wide store as exclusive or delete it. |

A departure records the former typed address, resource id, ownership epoch, operation id and,
for physical members, the instance, provider scope and physical identity. Keep it outside
ordinary rows, sealed where applicable. Reject stale declarations at the former address.
For a cross-stage move also veto source claims on the departed physical identity, including
`--adopt`. An in-stage rename retires only the old address, not the current owner's claim.
A verified return supersedes the prior veto for that resource at the new epoch, never for a
stale plan. `forget`, restore, migrate and import cannot erase this protection.
Migration carries the exclusions and leaves the old store fenced. A rename retires the whole
source name. Do not treat a departed address as a live resource in `resource list`.

A name match alone cannot authorize deletion after a move. This matters even if the old state
directory is lost. Change `nuke` so name-only evidence is diagnostic, never authority for a delete,
including indirect matches through a queue. Require both current administrative authority
and verified physical continuity. A foreign marker or departure vetoes deletion. Apply the same test at
delete time, not only in the preview. Fail closed on unavailable ownership evidence. Document the
loss of name-only orphan cleanup. For unmarked resources, refuse takeover by name alone on the
normal claim path too. No local ledger can protect against an operator with independent cloud
credentials and a stale copy of state. Upgrade all writers and retire stale copies before transfer.

## Publication and recovery

### Capacity before commitment

Estimate peak storage per participant, including the registry, before reservation. Account for
existing rows, source and destination shadows, re-sealed values, graph and output pages,
history baselines, address reservations, decision receipts, indexes and cleanup work.
Include the maximum growth of a retry, not just the final row count. Report required and
available capacity separately per store and object. The per-value limit is not a space budget.

During prepare materialize bounded payloads and reserve the remaining publication and recovery
space under each participant's fence. Charge outstanding reservations against concurrent writes.
Use preallocated space or an enforced quota with reserved headroom for metadata, completion
and abort. A free-space observation alone is not a reservation. If a backend cannot guarantee
the bound, refuse before commit. No participant votes ready until its reservation is durable.
Recover reservations by operation id after a crash. Release only after terminal acknowledgement
and cleanup. Capacity loss outside the backend guarantee after commit blocks recovery in place,
never authorizes rollback or a second owner.

### Commit protocol

A local file rename cannot commit two stores and a provider call. Make intermediate state
unusable instead. The operation owns durable gates independent of leases. Only recovery for the
same operation may pass them. The source store coordinates rename and move. Import uses the
destination. Assign a random operation id and an immutable participant manifest. Record opaque
store identities, not URLs or tokens. Each participant stores its own prepared bytes, expected
revision, operation id and progress. Keep the decision until every participant acknowledges it.

1. **Reserve.** Take required graph permits first, then membership gates in canonical
   `(store id, project id, stack id)` order,
   then stage locks in that order plus stage id. Coalesce aliases. Register new stages through the same
   membership gate so a first deploy cannot slip past enumeration. Recheck the preview.
   Record coordinator intent before reserving participants or their capacity.
   A partial reservation blocks only the
   reserved addresses. No cloud resource has changed.
2. **Prepare.** Persist each participant's operation gate and shadow data, including output
   changes, exclusions and the recovery plan. Fence all ordinary writers and readers of affected
   state, including outputs, history restore, migrations, admin commands, `dev` and `nuke`.
   Recheck the complete participant set, revisions and live claims. Record each ready vote.
   On failure before the decision, durably decide abort and discard shadows. A participant
   never decides abort from a timeout. An unreachable coordinator leaves the gate in place.
3. **Decide.** Once all are ready, conditionally write `commit` once at the coordinator. It
   cannot change to abort. On a lost reply read the decision. After this point always finish
   forward. Store a write-ahead step before each marker change. Re-observe on retry.
   Stop on a conflicting owner, retaining the gate and reporting the exact step.
4. **Publish.** With gates still closed, install destination rows before source removals.
   For an in-stage move, prepare the new tree under the same ids. Install departures, ownership
   handoffs and reconciliation obligations. Update registry bindings and graphs. Switch stage
   heads, record restore floors and advance epochs for ownership changes only. Each step has a durable id and
   verifies its postcondition. Record completion only after all participants match.
   Release gates only after that global completion record. A lost last reply cannot run the
   move a second time.
5. **Recover.** `state resume OP` reacquires locks in the same order and reads the durable
   decision. Abort an undecided interrupted prepare by conditional write. Finish a commit from
   staged data. A completed operation reports its result. Retain a compact decision receipt
   after cleaning temporary material. `unlock` breaks a lease, never an operation gate.

### Operation states and blocked work

The coordinator records the phase and next step with a conditional write. Participants record
their vote, fencing generation and last applied step. Only the coordinator can decide. Inspect
with `gesta state operations` or `gesta state status OP` from any participant. Report the last
confirmed step, unreachable participants, blockers and permitted next action without secrets.

| Phase | Allowed transition and authority |
|---|---|
| Preparing | The coordinator reserves and collects votes. Advance to Prepared or Aborting. |
| Prepared | All votes are durable. Decide Committed or Aborting exactly once. |
| Aborting | Discard shadows, release reservations and collect acknowledgements. Resume until Aborted. |
| Aborted | Terminal. No provider work or state change. |
| Committed | Irreversible decision. Start Applying. |
| Applying | Verify and apply each external effect. Advance to Publishing or Blocked. |
| Publishing | Install and verify all stages, then complete and release gates. A permanent failure enters Blocked. |
| Blocked | Keep the decision and failed phase. Resume only at that phase after restoring access or resolving the exact conflict. |
| Completed | Terminal decision. Retry missing release acknowledgements. Pending reconciliation is separate. |

`gesta state cancel OP` can win only before commit. A cancelled operation remains Aborting
until every reservation is accounted for. A lost coordinator reply is not permission to abort.
While a participant is offline, retain the current phase, gates and last confirmed result.
Inspection and recovery remain available on reachable participants. Unaffected stages continue.
Persist the global completion record before releasing any gate. A delayed recovery cannot
reinstall rows after a participant has acknowledged release.

For a blocked commit restore credentials, connectivity or provider access, then resume. For an
uncertain external effect, the provider must verify the precise expected preimage or postimage
before retrying or acknowledging it. With a conflicting owner, repair the conflict independently
and verify again. A permanently lost coordinator requires restoration of its durable decision
journal. Without that decision or sufficient ownership evidence, keep the participants fenced.
No timeout, force-unlock, retirement or reversal can bypass an unfinished commit.
Safety takes precedence over availability. Retain unfinished journals indefinitely. After all
terminal acknowledgements, discard staged payloads and retain compact decisions, member ids,
return paths and epochs for the lifetime of the store.

### Coordinator trust boundary

The operator's CLI drives every step. The source store is the durable decision authority for
moves, not an executor. The destination store is the authority for import. Neither store calls
the other or receives its credentials. The CLI authenticates independently to both, verifies
participant ids and relays the decision and step receipts. This trusts an authorized operator
and client to relay the actual decision. It does not defend against a malicious administrator
of both stores. A participant never infers commit or abort from elapsed time.

For remote-only operations persist every required recovery input except credentials and keys
in the participating stores. A second machine with the same authority and compatible provider
implementations can resume by operation id. No machine-local receipt, checkout or original
stdin is required. Local participants still require access to their state roots.

### Graph permit contention

Acquire permits in the documented order. A run that needs to upgrade a shared permit to
exclusive releases it and replans under the exclusive permit. Never wait for an upgrade while
holding a reader slot. After narrowing to durable reservations, unrelated deployments must
progress even while provider recovery is blocked.

Use the existing lock file or renewable stage lease for each active writer. Check fencing tokens
and the operation phase on every store mutation. Stop dispatching work on lease loss. A new
lease must not erase operation progress. The current remote request-id cache lasts only one
lease, so it cannot be the recovery journal. Serialize recovery attempts at the coordinator.
Require quiescent provider writers before transfer. A lease cannot cancel an external HTTP call.
Use conditional marker updates where supported. Never issue a blind retry that can revert a
later owner. Refuse a provider without a safe way to resolve an uncertain result.

### Store changes and compatibility

- The external `gesta-iac` repository owns CLI parsing, snapshot format, graph checks, local
  locking, typed identity, components, sealing, provider contracts and operation coordination.
  The standalone binary in this workspace assembles those commands, the store integrations
  and Cloudflare providers. The engine remains independent of Cloudflare.
  Expose capabilities through the store abstraction. Unsupported stores refuse before writing.
  Exercise the same contract against memory, files and the remote client.
- Ordinary stage opens take a shared membership permit before the stage lock. Stack operations
  take an exclusive permit before enumeration. Bootstrap membership from existing stage
  directories or the remote index under that permit. Resolve `resume` by operation id at the
  coordinator, not by the current compiled stack name, which may already have changed.
- Local stores keep a stable id, membership and operation records outside movable stage
  directories. Sync files and parent directories. Publish through atomic replacements under
  gates. Do not assume two roots share a filesystem. Protect temporary data as strictly as state.
- `gesta-state` owns the next protocol version. The index object serializes membership,
  reservations and decisions. Stage objects own fenced prepare, install and release steps.
  Register membership before granting the first stage lease. Drain existing leases and block
  new grants while reserving. Bind grants to the current membership generation so a delayed
  grant cannot pass a reservation. Check stage gates inside the same SQL transaction as each
  protected read or write. Never assume a transaction spans objects. Page manifests and shadow
  records within the existing 4 MiB value limit. The Worker stores opaque payloads.
- `gesta-state-client` implements the capabilities and retries. `gesta-state-worker` routes
  requests. `gesta-state-cloudflare` must refuse store destruction while operations or live
  reservations need it. Keep named and URL access to the same service on one store identity.
  Protocol mismatch returns 426. No fallback to an older path or local state.
- Start a new history baseline with the complete checkpoint at administrative publication. Do not let
  `state restore` cross the floor or select a partial install. Retire pre-floor payloads before
  discarding their keys. Preserve audit metadata without replayable old ownership. Local stores
  need the epoch and exclusions even without M25's version log.

### Upgrading existing stores

```text
gesta state upgrade --dry-run
gesta state upgrade --yes
gesta state upgrade --resume
```

Stop old writers. Take a consistent legacy backup before conversion. For remote stores deploy
the upgrade-capable Worker over the existing object bindings. It recognizes the old schema,
blocks normal traffic during migration and exposes only authenticated, versioned upgrade
operations plus the version probe. The new CLI detects a legacy-only service with the probe
and explains the Worker update. Never retry a rejected normal request using the old protocol.
Local stores use an exclusive root lock and an upgrade journal outside the old directories.

Preview the current and target protocol and row versions, proposed ids and bindings, marker
changes, key requirements, unsupported types, incomplete graphs, name collisions and history
conversion. A dry run changes no state. Refuse incompatible input before committing. Bind the
approval to the preview and take the same durable decision used for transfers. Resume from
the recorded mapping, not a fresh inventory. Verify all converted rows, history and claims
before switching the store version and enabling new clients. Retire the upgrade routes on
completion. Upgrade all runners before reopening writes. Old local binaries cannot honor retired
addresses. No safe downgrade after migration. Document wire, row, marker and `nuke` changes.

Bootstrap old stacks into project `default`. Existing runners without a project select it.
Unqualified stack references resolve in the caller's project. Require an explicit project for
cross-project reads. Keep the old remote object locator behind its stable stage id. Migrate
local paths to id-keyed storage under the same gated, resumable protocol. Preserve an explicit
mapping of each legacy fqn to its new resource id before copying any rows. Resolve old edges
through that mapping, not through a last-path-segment guess. Preserve nested names as root
names, prior and old copies, instance ids, pinned lookup names, policies and outputs.

Open legacy envelopes under their old address and re-seal under the new binding. Require all
retained wrappers to rewrap the keyring or an explicit rekey first. Verify old marker claims
before converting them. Keep legacy log entries as read-only audit evidence, not restore
targets. Establish the first new checkpoint only from a consistent graph and verified rows.
Report lost restore range before approval. Refuse conversion if ownership cannot be established
safely or preserve the affected resources in quarantine.

Old resolved props cannot recover every recorded reference or output producer. Mark incomplete
graphs explicitly. Support inventory and export without a build. Require a successful
graph-publishing deploy before the first move that needs missing facts. Name the affected
stages. Never interpret an unknown graph as empty. Newly deployed M32 stacks need no program
access for state operations.

## Build order and exit criteria

M32.1: [Scoped design](2026-12-27-m32-1-identity-and-registry-design.md) and
[implementation plan](../plans/2026-12-27-m32-1-identity-and-registry.md).

M32 has six independently reviewed phases. Target the M32 integration branch in each
affected repository. Require a scoped design, phase PR and verification record covering
enabled paths, refusals, fixture upgrades, crashes before and after every durable step,
mutation checks and limits. Merge a phase there only when its exit proof stands alone.
After all six proofs, use a final cutover PR per repository. Link the proofs in the record.

Freeze the [shared core](2026-12-27-m32-1-identity-and-registry-design.md#format-freeze-before-implementation)
before M32.1 implementation. Freeze later payloads before their first writer. Rehearse one
public migration. M32.1 reserves capacity for ordinary stage publication. M32.3 extends it
to administrative operations and rehearses the upgrade only on isolated fixtures. Keep
production on the released line until the complete coordinator, capacity and restricted
recovery checks pass. Rehearse both repositories together before publishing the engine.
Consume only published `gesta-iac` versions in committed workspace dependencies.

| Phase | Scope | Exit proof |
|---|---|---|
| M32.1 | Stable ids, typed addresses, projects, ownership and stage heads | Resolve legacy names and service aliases. Race registration without duplicate bindings or active owners. |
| M32.2 | Components, serialized outputs, parentage, policies and authoritative graph | Compile a component crate. Publish resolved outputs with their graph. Preserve edges and safeguards across crashes. |
| M32.3 | Standalone CLI, inventory, provider evidence, coordinator, capacity and upgrade recovery | Upgrade files and remote fixtures once. Reject old writers. Script against JSON and raw outputs without either program. |
| M32.4 | Stack and store snapshots, restore and disaster recovery | Rebuild a lost registry, including dependent stacks, from a pipe after a crash. |
| M32.5 | Stack, project and resource renames, in-stage reconciliation, aliases and local refactoring | Preserve identity, sealed outputs, provider claims and file edits across retries. |
| M32.6 | Cross-store handoff, reconciliation and transfer recovery | Move between independent stores, block unsafe providers, reverse a transfer and retire an abandoned side. |

Run the store contract over memory, files, rusqlite and Durable Object SQLite. Exercise named
and URL aliases. Audit callers that derive names, discover owners or open a stage outside deploy.
Update CLI help, generated reference, state, sealing, stack references, component, adoption,
`nuke` and recovery guides. Publish the upgrade order, provider evidence matrix and remaining
limits in the milestone record.

| Proof | Required result |
|---|---|
| Ownership | Transfer an unmarked resource with a verified immutable id. Race a superseded generation against the new owner. Refuse both a foreign marker and a stale registry claim. |
| Restricted recovery | Recover an incomplete legacy graph and an interrupted write without mutating the provider. Refuse a conflicting graph and an ambiguous outcome. |
| Output contract | Compare derived and manual descriptions. Disable the Worker route and publish null without a missing lookup. Reject a missing required attribute. Show a schema change and preserve prior records. |
| Freshness | Fail a deployment after a Worker update. Refuse its stale URL but preserve an independent field. Read a verified transferred value before reconciliation. Reject partial values-only output by default. |
| Scope | Consume an external handle without administering it. Alias a child under a newly introduced component. Refuse an undeployed physical parent. |
| State-only | Transfer a generated secret between sealed stages without regeneration. Reject a stale generation after recovery and an unsealed destination. |
| Capacity | Exhaust each participant's quota before its vote. Abort without provider writes. Race competing reservations, crash at cleanup and prove no leaked space or duplicate charges. |
| Limits and aliases | Test each boundary and one beyond. Rename a nested child by alias, repeat, then remove the alias. Reject conflicting claims, cycles, provider token collisions and a type change. |
| Policy | Detach a retained child from a protected parent, then unprotect it. Retention survives. Reject a move, import or alias that would drop an inherited safeguard. |
| Dependencies | Delay a consumer summary and race a new edge against a move. Preserve an unrelated secret output and reject an unsatisfiable republication order. |
| Recovery set | Restore mutually referencing stacks into a fresh store and over unused placeholders. Reject occupied bindings, missing producers and active journals. |
| Blocked work | Lose credentials after a marker change, race cancellation against commit and interrupt gate release. Restore access and resume. A missing decision never permits takeover. |
| Administrative resolution | Reverse a completed move before either program runs. Retire an abandoned destination and transfer onward without weakening policy. |
| Standalone | Run from an empty directory without Git, Cargo, project binaries or source. List, inspect, export, import, rename, move and resume. Exercise two remote projects and two explicit local roots. No machine-wide configuration is required. |
| Registry | Race first deploys and rename against registration. Test two projects with identical stack names, stale references, delayed summary publication, old name retirement and service aliases. |
| Identity | Declare a queue and bucket with the same name and identical children under two component instances. Round-trip escaped slash names. Typed handles select the right row. Ambiguous shorthand and duplicate siblings fail. Replace one instance without changing its logical id or its sibling. |
| Component API | Compile a component in a separate crate. Instantiate it twice, nest it and add a physical child via `children`. Check final dependency expansion, cycle refusal, scoped bindings and both protection levels. Reject a foreign parent. |
| Component outputs | Without the crate, query resolved URLs, handles, nested collections, null and redacted secrets in JSON. Pipe a raw URL to a consumer. Check skipped fields, failed deploys, moves, rotation and checkpoint restore. |
| Historical names | Remove an alias and deploy the old library. Reject stale creation and unrelated reuse. Allow a verified move back. |
| Verification | Recover a pre-transfer backup into a fresh store. A matching physical id cannot override another owner. Changing provider account cannot silently replace it. |
| Completeness | Remove an independent row or stage from a snapshot. Refuse partial membership and missing authentication. |
| Concurrency | Race a new dependency against a transfer. No unrelated stage keys are needed. Unrelated deploys proceed after narrowing reservations. Resume a remote-only move on a second machine. |
| Restore | Reject a partial sequence between transfer writes and any pre-reparent checkpoint. Never resurrect an old key wrapper or weaken effective protection. |
| Parentage | Move a nested subtree, reparent a child and reject cycles, missing parents, protected deletes, dangling edges and one unsupported member. No partial transfer. Component creation makes no provider call. |
| Upgrade | Migrate legacy sealed histories, slash names, bindings and references. Interrupt each write. Missing graph facts block unsafe moves, not backup. |
| Export and import | Two stages, nested ids, plain and sealed rows, generated secrets, keyring, interrupted deploy and outputs round-trip via file and non-seekable stdin. A snapshot larger than one page succeeds. No secret appears in output, logs or plaintext temporary files. |
| Invalid input | Truncation after a valid stage, duplicate keys, bad formats, path traversal, wrong wrapper, swapped ciphertext, stale epochs, occupied targets and missing approval change no live state. A pipe cannot answer a prompt. |
| Rename | Rename a multi-stage bank before opening either checkout. Old references still read secret outputs. The old stack cannot deploy or destroy. Separately patch `bank-ops`. Test a computed reference, concurrent edit and unrelated same-spelling string. |
| Move | Use independent roots, keyrings and stores in both directions. Change the typed path. Test protection, retention, a dependent Worker, recorded references, a target collision, wrong account and a provider refusal. A successful transfer has one owner and no replacement. |
| Reconciliation | Run both stale programs, then update them in each order. Refuse source recreation and destination deletion, even via restore or `nuke`. Fail a deploy before publication. Only a successful matching deploy clears its own requirement. |
| Discovery | Test old and new `nuke` previews and actual fake deletes, including lost source state, colliding prefixes, queue consumers, stale markers, stale backups and `--adopt`. Only the destination can delete the transferred instance, subject to its removal policy. |
| Recovery | Crash before and after every journal, provider, file, index and stage write. Drop each reply, expire leases, break locks, race two resumes and start a new stage during export. Reopen from disk in a new process. Each run ends at the old state or the approved result, never two usable owners. |

Mutation-check typed lookup, subtree closure, the reconciliation guard, membership gate,
decision fence, history floor, address re-sealing and name-only deletion guard. Record a failing
test for each. Repeat the remote suite under
`wrangler dev`, including a lost response after commit. Run the bank and a second project against
the fake account, then measure the proposed live case locally. With separate approval and fewer
than 50,000 measured rows, verify a disposable transfer on Cloudflare. Check cloud ids and seeded
data, both plans, drift and cleanup under both original and destination prefixes. Never run a
live destructive test against an unrelated name match.
