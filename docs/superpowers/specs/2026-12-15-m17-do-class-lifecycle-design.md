# M17 design: Durable Object class lifecycle

Status: approved 2026-12-15, section by section. Roadmap entry: `docs/PLAN.md`, **M17**. This spec refines
that entry; where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| How a rename is paced | Declared once. Each deploy of the same program takes the next step, and the Worker's attrs record which steps are done. An aliased rename takes three uploads (alias, rename, drop the alias); a plain one takes one. |
| Who writes the alias | Gesta: a wrapper main module that re-exports the built main module and adds `export { New as Old }`. `DomainWorker::renamed_from` always aliases; `WorkerScript` chooses with `rename_class` or `rename_class_aliased`. |
| How the two sides of a transfer name each other | Through recorded references: a `Handle` read as state held it before the run. They add no dependency edge, so two Workers can name each other, and the same read paces the steps. A new engine feature, open to every provider. |
| Which side a `DomainWorker` can take | It only receives (`received_from`). The source of a transfer is always a `WorkerScript` (`transfer_class`). |
| How the plan shows class changes | A provider hook, `details`, gives lines printed under a step. A line marked `destroys` is refused on a protected resource, and the apply refuses one the plan did not show. |
| Where tombstones live | In the Worker's attrs (`class_records`, unobserved), sent on every upload until Cloudflare lists them in `removable_entries`. |

Rejected:
- The user editing the program for each step, as Cloudflare documents it. The user chose one declaration
  that gesta advances: the steps are mechanical, and the record of which step was taken is state.
- One upload doing all three rename steps with waits in between. A crash between them leaves state that
  no read can recover (tombstones and code aliases are not observable), so each step is its own run.
- Transfer peers named by strings, or transfers across stacks only. Strings make the user break the cycle
  by hand and pace the steps by editing; across-stacks-only rules out the common case.
- `DomainWorker::transfer_to`. A model's Worker gives its class away only to retire; a `WorkerScript` can do
  that, and the `DomainWorker` API stays small.

## Cloudflare's rules

From Cloudflare's docs (`durable-objects/reference/durable-objects-migrations`) and wrangler's source
(`workers-utils/src/types.ts`, `deploy-helpers/src/deploy/helpers/exports-reconciliation.ts`), current on
2026-12-15:

- Every upload compares three things: the classes the code exports, the `exports` map, and the namespaces
  already provisioned for the script. A class only in code is ignored; nothing is provisioned implicitly.
- An entry is `{ "type": "durable-object", "state": …, … }`. Fields by state:

  | `state` | Required | Forbidden |
  |---|---|---|
  | `created` (default) | `storage` | `renamed_to`, `transferred_to`, `transfer_from` |
  | `deleted` | none | `storage`, `renamed_to`, `transferred_to`, `transfer_from` |
  | `renamed` | `renamed_to` | `storage`, `transferred_to`, `transfer_from` |
  | `transferred` | `transferred_to` | `storage`, `renamed_to`, `transfer_from` |
  | `expecting-transfer` | `storage`, `transfer_from` | `renamed_to`, `transferred_to` |

- A refused upload is HTTP 4xx with error code 100402 and `meta.details[]`, one per class:
  `{ class, scenario, message, namespace_id?, suggestion?, referencing_scripts? }`. Scenarios gesta's fake
  enforces: `provisioned_class_missing_from_config`, `config_export_not_in_code`,
  `config_references_nonexistent_class`, `orphaned_provisioned_namespace`, `invalid_export`,
  `tombstone_delete_class_still_in_code`, `tombstone_delete_blocked_by_external_bindings`,
  `tombstone_renamed_to_occupied`, `transferred_pending_not_found`, `transferred_target_mismatch`,
  `phase_one_transfer_source_missing`, `phase_one_transfer_source_namespace_missing`,
  `phase_one_transfer_target_class_provisioned`, `phase_one_transfer_duplicate`,
  `phase_one_transfer_after_commit_mismatch`, `storage_type_mismatch`.
- An accepted upload answers `result.exports_reconciliation`: `{ created, updated, deleted: [class],
  renamed: [{from, to}], transferred: [{class, to, phase: "committed"}], transfer_pending: [{class, from}],
  warnings, info: [{class, scenario, message, referencing_scripts?}], removable_entries: [class] }`. Every
  array is present.
- A tombstone is **stale** once applying it changes nothing. It is **removable** (listed in
  `removable_entries`) when it is stale and no other Worker binds its class.
- A deleted namespace is gone for good: there is no trash.
- `exports` and tag-based `migrations` cannot be mixed. Gesta has sent `exports` on every upload since M4.

## Part 1: declaring class lifecycle

```rust
// WorkerScript: the user's own JS
WorkerScript::new(main, date)
    .durable_object("COUNTER", "CounterV2")          // a class the code defines, and its binding
    .rename_class("Counter", "CounterV2")            // one upload
    .rename_class_aliased("Counter", "CounterV2")    // three uploads; gesta adds the alias
    .delete_class("Legacy")                          // accepts the data loss
    .transfer_class("Widget", &shop)                 // source side
    .receive_class("WIDGET", "Widget", &api)         // target side: the class, then its binding
    .durable_object_in("REMOTE", "Widget", &shop)    // a binding to a class another Worker hosts

// DomainWorker: the model's one class
DomainWorker::build(manifest, dir)
    .renamed_from("BankDomain")    // export_model! now names a new class: three uploads
    .received_from(&old_api)       // the model's class moves here from another Worker
```

### Props

```rust
pub struct WorkerScript {
    // …as today. durable_object_classes: the classes the code defines.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub class_changes: Vec<ClassChange>,
}

#[serde(tag = "change", rename_all = "snake_case")]
pub enum ClassChange {
    Rename { from: String, to: String, alias: bool },
    Delete { class: String },
    Transfer { class: String, to: Peer },
    Receive { class: String, from: Peer },
}

/// Another Worker in the stack, read as state held it before the run.
pub struct Peer {
    pub fqn: String,
    pub name: Input<Option<String>>,                                     // recorded "name"
    pub records: Input<Option<BTreeMap<String, ClassRecord>>>,           // recorded "class_records"
}

pub enum Binding {
    DurableObjectNamespace {
        name: String,
        class_name: String,
        /// The Worker that hosts the class, if not this one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        script_name: Option<Input<String>>,
    },
    // …as today
}
```

- `rename_class` and `rename_class_aliased` add `to` to `durable_object_classes` if it is missing (no
  binding). `receive_class` adds the class and its binding, as `durable_object` does. `transfer_class`
  expects the class declared with `durable_object`: the code keeps defining it until the user retires it.
- `delete_class(c)` declares the class gone; `c` must not be in `durable_object_classes`.
- `durable_object_in(binding, class, &handle)` binds with `script_name: handle.output("name")`, an
  ordinary reference: the hosting Worker deploys first.
- The new fields are skipped when empty, so the props of existing rows serialize as before and diff as
  unchanged.
- `DomainWorker::renamed_from(old)` is `rename_class_aliased(old, manifest.class_name)`;
  `DomainWorker::received_from(&source)` is `receive_class(manifest.binding, manifest.class_name, &source)`
  in place of the usual `durable_object`.

### The alias

When an upload must export the old name, the provider adds a module `gesta-main.js` and makes it the
main module:

```js
export * from "./index.js";
export { default } from "./index.js";
export { CounterV2 as Counter } from "./index.js";
```

The built modules are not touched. worker-build's `index.js` always has a default export (the bank's
build ends `export{… as BankDomain,…,Je as default}`). `rename_class_aliased` on a `WorkerScript` needs a
default export in its main module; its docs say so.

## Part 2: the record and the upload

### Attrs

```rust
pub struct WorkerScriptAttrs {
    // …as today. durable_object_classes: the live entries the last upload sent.
    /// Entries that are not live: tombstones and pending transfers, by class. Not observed.
    #[serde(default)]
    pub class_records: BTreeMap<String, ClassRecord>,
    /// Old class names the code exports as aliases of new ones (old → new). Not observed.
    #[serde(default)]
    pub aliases: BTreeMap<String, String>,
}

#[serde(tag = "state", rename_all = "snake_case")]
pub enum ClassRecord {
    Renamed { to: String, removable: bool },
    Deleted { removable: bool },
    Transferred { to: String, committed: bool, removable: bool },
    Expecting { from: String },
}
```

`class_records` and `aliases` join `durable_object_classes` in `UNOBSERVED`: a read keeps the recorded
ones.

### Computing an upload

One pure function computes the upload from the props (with recorded references resolved) and the
recorded attrs. The plan calls it for `diff`, `refuse` and `details`; `reconcile` calls it to build the
metadata. Each class takes the first row that matches:

| Declared | Recorded | This upload | Detail |
|---|---|---|---|
| aliased rename A→B | A live, no alias | alias `B as A`; `{A: live}`; bindings of B point at A | `class A → B: rename, step 1 of 3 (alias)` |
| aliased rename A→B | A live, alias A→B | `{A: renamed→B, B: live}`; alias kept | `class A → B: rename, step 2 of 3` |
| aliased rename A→B | `Renamed`, alias A→B | alias dropped; tombstone sent | `class A → B: rename, step 3 of 3 (drop the alias)` |
| rename A→B | A live | `{A: renamed→B, B: live}` | `class A → B: rename` |
| delete C | no record | `{C: deleted}` | `class C: delete, with its data` (destroys) |
| transfer W to t | no record; t has `Expecting{from: me}` | `{W: transferred→t}`; own bindings of W get `script_name: t` | `class W → t: transfer, step 2 of 3 (commit)` |
| transfer W to t | no record; otherwise | `{W: live}` | `class W → t: transfer waits for t to expect it` |
| receive W from s | no record, W not live | `{W: expecting-transfer, transfer_from: s}`; no binding of W | `class W ← s: transfer, step 1 of 3 (expect it)` |
| receive W from s | `Expecting`; s has `Transferred{to: me, committed}` | `{W: live}` and its binding | `class W ← s: transfer, step 3 of 3 (bind it)` |
| receive W from s | `Expecting`; otherwise | `{W: expecting-transfer, …}` | `class W ← s: transfer waits for s to commit` |
| no receive; W not declared | `Expecting` | no entry: Cloudflare drops the pending transfer | `class W: cancel the transfer from s` |
| no receive; W declared | `Expecting` | `{W: live}`: Cloudflare drops the pending transfer and makes W afresh | `class W: cancel the transfer from s; W starts empty` |
| any | a record, not removable | its tombstone, as recorded; bindings of a transferred class point at its target | none |
| a live class | none of the above | `{c: live}` | `class c: new` if not recorded live |

Rules that hold whatever is declared:
- **Tombstones stay until removable.** A record that is not removable is sent on every upload, declared
  or not. A removable record is not sent. It stays in attrs while its change is declared, so the step is
  not taken again, and is dropped at the first upload after the declaration goes. A removable record never
  causes an upload. A declared change whose record is removable shows `class C: done; Cloudflare reports
  its tombstone removable, so its declaration can go`.
- **The answer updates the record.** `removable_entries` sets `removable`. After an upload that sends an
  uncommitted `transferred` tombstone, the provider lists the account's Durable Object namespaces: the
  record is `committed` once the class's namespace belongs to the target. The commit is observed, not
  inferred from the answer, so a lost answer is recovered by the next run's look.
- **A step is due** when the table gives it a detail other than a wait or "done". `diff` is `Update` when the
  props changed (peer records aside) or a step is due, and `Noop` otherwise: a waiting transfer and a
  removable tombstone cause no upload.
- **Each step is one idempotent upload.** A lost answer leaves the row `Updating` with its prior attrs, so
  the next run sends the same step again, and Cloudflare treats a repeated step as a stale tombstone.

### Refusals at plan time

`refuse(news, olds, attrs)` refuses:
- dropping a recorded live class that the upload neither keeps live nor covers with a tombstone:
  `removing Durable Object class X from script S would delete its data; keep it, rename it (rename_class),
  transfer it (transfer_class), or delete it with its data (delete_class)`;
- declaring a class (`durable_object_classes`) that has a recorded tombstone, without the change that made
  it: a fresh empty class would be made under a name Cloudflare still tracks. A transfer's source keeps
  its class declared while `transfer_class` is declared, since its code still defines it;
- `delete_class` of a class that is also declared live;
- a rename whose target is already a recorded live class while its source is too
  (`tombstone_renamed_to_occupied`);
- two changes for one class;
- `receive_class` from a peer with no recorded name (`deploy {fqn} first`).

The apply-time `check_classes` goes: the plan refuses first, and Cloudflare refuses a dropped class too.

## Part 3: engine changes (`gesta-iac`)

### Recorded references

```rust
let shop = stack.handle::<WorkerScript>("shop");    // declared later in the program
let api = stack.add("api", WorkerScript::new(..).transfer_class("Widget", &shop));
stack.add("shop", WorkerScript::new(..).receive_class("WIDGET", "Widget", &api));
```

- `Handle::recorded::<T>(path) -> Input<Option<T>>`: the attribute as state held it before the run.
- `Reference` gains `recorded: bool` (`#[serde(default, skip_serializing_if = "Not::not")]`).
- A recorded reference adds no dependency edge.
- Plan and apply resolve it from the rows the plan was made from (stored attrs; for a row left
  `updating`, its prior attrs), never from attrs written during the run. A missing row or path is `null`.
  It is never "known after apply".
- `Stack::handle::<R>(fqn)` names a resource that may be declared later. When planning, every recorded
  reference's fqn must be declared, and every `handle` call's fqn must be declared with that type. An
  ordinary reference through a later handle is refused as today (`not declared before it`).
- An output cannot hold a recorded reference (stack error).

### Plan details

```rust
pub trait Provider<R: Resource> {
    /// What a change does that its action does not say, shown under its step. Empty by default.
    fn details(&self, news: &R, olds: Option<&R>, attrs: Option<&R::Attrs>) -> Vec<Detail> { vec![] }
    fn refuse(&self, news: &R, olds: &R, attrs: Option<&R::Attrs>) -> Option<String> { None }
    // …
}

pub struct Detail {
    pub text: String,
    /// It deletes data for good.
    pub destroys: bool,
}
```

- `Step` gains `details: Vec<Detail>`. The plan prints each indented under its step; a destroying one is
  painted as a delete. A no-op step with details is listed, so a waiting transfer shows; `has_changes`
  still counts actions only.

  ```
    ~ update                       api   Cloudflare.WorkerScript
        class Counter → CounterV2: rename, step 2 of 3
        class Legacy: delete, with its data
  ```

- **Protect.** A step on a protected resource with a destroying detail is a plan error:
  `"api" is protected, and its change deletes data (class Legacy: delete, with its data); unprotect it
  first`.
- **The ceiling.** The plan hands its destroying details to the apply. The apply computes them again with
  every value known; one the plan did not show is refused before anything is sent, as
  `StepResult::ExceedsPlan`, which gains `destroys: Vec<String>` and renders `NOT DONE: it would delete
  data (…), which the plan did not show; plan again to review it`.

## Part 4: the fake account and Cloudflare's answers

### The fake (`crates/gesta-iac-cloudflare/tests/support/mod.rs`)

- **Namespaces belong to the account**: `{ id, script, class, storage }`. Rename keeps the id, transfer
  changes `script`, delete removes it, and deleting a script removes the namespaces it owns. The namespace
  list reports them. A test proves data survives by the namespace id.
- **Code exports** are read from the uploaded modules: `export class X`, `export { a as B }` lists, and
  `export * from "./m.js"` followed into the named part. The suites' scripts export their classes.
- **Rules**, each refusal a 400 with code 100402 and one `meta.details[]` entry per class:
  - each entry against the field table (`invalid_export`);
  - a live entry for a class the code does not export (`config_export_not_in_code`, or
    `config_references_nonexistent_class` when nothing is provisioned); a provisioned class with no entry
    (`provisioned_class_missing_from_config` if in code, else `orphaned_provisioned_namespace`);
  - `deleted`: not while in code; not while another script binds it; else delete, or stale;
  - `renamed`: `renamed_to` must be a live entry of the same map; not onto an existing namespace; else
    rename (info `tombstone_class_still_in_code` if the old name is in code), or stale;
  - `transferred`: needs the target's pending record for this source (`transferred_pending_not_found`,
    `transferred_target_mismatch`); commits by moving the namespace; stale when already moved;
  - `expecting-transfer`: the source must exist and own the class (`phase_one_transfer_source_missing`,
    `phase_one_transfer_source_namespace_missing`), the target must not (`…_target_class_provisioned`,
    unless it was moved here from this source: stale), one pending record per class
    (`phase_one_transfer_duplicate`); a target that drops the entry cancels its pending record;
  - a Durable Object binding without `script_name` must name a live entry of this upload; with
    `script_name`, a class that script owns once this upload is reconciled.
- **The answer** carries `exports_reconciliation` in wrangler's shape. A tombstone is removable when it is
  stale, no other script binds its class, and the code no longer exports its class.
- Out-of-band changes for tests: a test can add a binding on another script (a referencing script) or
  provision a namespace directly.

### The provider

- Reads `exports_reconciliation` from the upload's answer and marks `removable_entries`.
- Lists the account's namespaces after an upload that sends an uncommitted `transferred` tombstone.
- `ApiError`'s messages keep a 100402 error's `meta.details`: each class's line is
  `[scenario] class: message (suggestion)`, so the user sees Cloudflare's reason in the step's failure.
- `dev` keeps declaring the props' live classes through its local tag migration; a received class is live
  locally, and `script_name` passes into the wrangler config. Local data under a renamed class's old name
  is left behind; the local-dev page says so.

Risks the fake cannot settle (the real-account step would):
- whether a repeated `transferred` tombstone after its commit is stale or `transferred_pending_not_found`;
- whether a binding with `script_name` to the target is accepted in the same upload that commits the
  transfer (the docs' step 3 shows both together);
- when exactly Cloudflare lists a tombstone in `removable_entries` while its class is still in code.

## Verification

Test first, every test failing before its code exists.

- **`gesta-iac` unit tests:** a recorded reference adds no edge, reads the plan's rows, resolves to `null`
  when missing, and gives the apply the plan's value after its upstream changed earlier in the same run;
  `Stack::handle` checks the fqn and type; details render under their step (and on a no-op step); protect
  refuses a destroying detail; an unplanned destroying detail exceeds the plan.
- **`gesta-iac-cloudflare` unit tests:** the upload computation, row by row through the table above; the
  wrapper's text; the 100402 lines; refusals.
- **Provider suites against the fake:**
  - `SCRIPT` grows: v4 (an aliased rename of `Second`, deployed three times) and v5 (`delete_class` of a
    third class), before the destroy. The sweeps (every request failing before and after it takes effect;
    the state store crashing at every write) must converge to the uncrashed shapes, with the renamed
    namespace's id unchanged.
  - A two-Worker transfer program, run three times, under the same two sweeps; the namespace id is
    unchanged and ends with the target.
  - Focused tests: a dropped class refused at plan time with no request sent; `delete_class` blocked by
    protect; a tombstone kept while another Worker binds its class, then not sent once removable; the plan
    showing class changes before any request; a cancelled transfer; a repeated commit treated as stale;
    a `DomainWorker` with `renamed_from` uploading the wrapper and pointing its binding right at each step.
- **Mutation checks**, each restored with a fresh modification time:
  1. no plan-time refusal of a dropped class;
  2. protect ignoring destroying details;
  3. a tombstone dropped before it is removable;
  4. empty plan details (the plan no longer shows class changes);
  5. no destroying-detail ceiling at apply;
  6. recorded references resolved from the run's live attrs instead of the plan's rows;
  7. a transfer committing without the target's recorded `expecting-transfer`.
- **Ladder:** rung 1 in full; rung 2 with `bank-infra dev --port 8800` and `bank-e2e` (the `dev` config
  change); rung 3 is `durable_object_classes_keep_their_data` in `tests/live.rs` (`#[ignore]`): a small JS
  Worker writes to an object, the class is renamed and then transferred, and the object is read back each
  time. It runs only with the user's go-ahead (the account's Durable Object write quota was spent on
  2026-12-15); otherwise the done section records it as pending.

## Docs

- `reference/providers/worker-script.mdx` and `reference/providers/domain-worker.mdx`: the new builders,
  props, attrs, the upload computation, the Cloudflare API rows.
- `infrastructure/durable-object-classes.mdx` (new): renames, deletes and transfers step by step, with
  snippets from compiled tests in `website/snippets/tests/`.
- `infrastructure/plan-and-apply.mdx` (details, the ceiling), `infrastructure/protecting-resources.mdx`
  (protect blocks class deletes), `infrastructure/stacks-and-resources.mdx` (recorded references,
  `Stack::handle`), `infrastructure/local-dev.mdx` (renamed classes locally), `how-it-works/iac-engine.mdx`.
- AGENTS.md's glossary: **Tombstone**, **Recorded reference**, **Detail**.
- No CLI flag changes.

## Build order

1. Engine: recorded references and `Stack::handle`; `details`, `refuse` with attrs, protect, the ceiling.
2. The fake account's namespaces, code exports, rules and answer.
3. The provider: props, attrs, the upload computation, the alias, the answer, the commit look, errors.
4. `DomainWorker`, `dev`.
5. The suites: `SCRIPT` v4 and v5, the transfer program, focused tests; mutation checks.
6. Docs; the ladder; PLAN.md's done section.
