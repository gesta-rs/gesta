# M17: Durable Object class lifecycle

✅ Done 2026-12-16.
Split out of M11 (decided 2026-12-13). Design: `docs/superpowers/specs/2026-12-15-m17-do-class-lifecycle-design.md`
(approved 2026-12-15).

*Why.* A Durable Object class owns its objects' data, and Cloudflare ties it to the script and the class name.
Gesta could add a class and refuse to drop one, nothing else: renaming a class or moving it to another Worker
started it empty, and there was no way to delete one on purpose. Cloudflare's `exports` map (since 2026-06-30)
can rename, delete and transfer classes, in steps across several uploads.

What shipped:
- **Declared once, a step per deploy.** `WorkerScript` gained `rename_class`, `rename_class_aliased`,
  `delete_class`, `transfer_class(class, &target)`, `receive_class(binding, class, &source)` and
  `durable_object_in(binding, class, &host)` (a `DurableObjectNamespace` binding with `script_name`). Each deploy
  of the same program takes the next step:
  - an aliased rename takes three uploads: the code also exports the new class under the old name (gesta writes
    the wrapper module `gesta-main.js`), then the `renamed` tombstone, then the alias goes; a plain rename takes
    one;
  - a transfer takes three deploys once the source exists: the target expects the class (`expecting-transfer`,
    no binding), the source commits (`transferred`, and its own bindings follow the class), the target binds it;
  - a delete is one upload, shown as deleting data.
- **`DomainWorker::renamed_from(old)` and `received_from(&source)`.** A model's Worker can rename its class (always
  aliased) or receive it; it never gives one away.
- **The record.** `WorkerScriptAttrs` gained `class_records` (tombstones and expected transfers) and `aliases`,
  both unobserved. A tombstone is sent on every upload until the answer's `exports_reconciliation` lists it in
  `removable_entries`, and is dropped at the first upload after its change is no longer declared. A transfer's
  commit is observed: after an upload that sends an uncommitted `transferred` entry, the provider lists the
  account's namespaces.
- **One pure function** (`classes::plan`) computes the exports map, the bindings, the record, the plan's lines,
  whether a step is due, and the refusals, from the props and the recorded attrs. `diff`, `refuse`, `details` and
  `reconcile` all call it.
- **Refused at plan time, before anything is sent:** dropping a recorded live class (the apply-time
  `check_classes` is gone), declaring a class over its tombstone, delete plus declare, a rename onto a live class
  or from a declared one, two changes for a class. Cloudflare's own refusal (code 100402) now shows each class's
  scenario, reason and suggestion.
- **Engine (`gesta-iac`):**
  - **Recorded references.** `Handle::recorded(path)` reads an attribute as state held it before the run, adds no
    edge, and resolves at plan and apply from the plan's rows (`null` when missing). `Stack::handle::<R>(fqn)`
    names a resource declared later; the plan checks its fqn and type. Outputs refuse recorded references.
  - **Detail lines.** `Provider::details(news, olds, attrs) -> Vec<Detail>`, printed under a step; a no-op step
    with details is listed. A `Detail::destroying` line on a protected resource is a plan error, and the apply
    refuses one the plan did not show (`StepResult::ExceedsPlan { destroys }`).
  - `Provider::refuse` takes the attrs too.
- **The fake account** keeps namespaces apart from scripts (rename keeps the id, transfer moves it, delete removes
  it), reads the classes the code exports (`export class`, `export {a as B}`, `export *`), enforces the exports
  rules with Cloudflare's scenarios (field table, tombstones, pending transfers, bindings by `script_name`), and
  answers `exports_reconciliation`.
- **`dev`** passes `script_name` into the wrangler config. Class changes are not replayed locally.
- **Docs.** New page: infrastructure/durable-object-classes. Updated: the WorkerScript and DomainWorker provider
  pages, plan and apply (detail lines, the ceiling for data), protecting resources, stacks and resources
  (recorded references), local dev, the IaC engine, and AGENTS.md (Detail, Recorded reference, Tombstone).

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates) are clean.
  `cargo test --workspace`, rebased on M14: 873 passed, 61 ignored. The site builds: 90 pages, every internal
  link valid.
  - New suites: `gesta-iac` recorded (8); `gesta-iac-cloudflare` classes (8) and exports (6), and 12 unit tests
    of the upload computation, the 100402 message and `dev`.
  - Fault suites, each request failed before and after it takes effect, every run converging:

    | Suite | Requests | Runs |
    |---|---|---|
    | the providers' script, now v1 → v2 → v3 → v4 ×3 (an aliased rename) → v5 (a delete) → destroy | 87 | 174 |
    | a two-Worker transfer, its program run three times, then destroy | 16 | 32 |

  - Crash suites: the providers' script at 65 points (66 sealed; M11's had 57); the transfer at 16.
  - Mutation checks, every file restored with a fresh modification time:

    | Mutation | Caught by |
    |---|---|
    | no plan-time refusal of a dropped class | `dropping_a_durable_object_class_is_refused_before_anything_is_sent` |
    | protect ignoring destroying details | `a_class_delete_is_shown_as_deleting_data_and_a_protected_worker_refuses_it` |
    | a tombstone dropped before it is removable | `a_tombstone_is_sent_while_another_worker_binds_its_class_and_dropped_once_removable`, once it dropped the declaration: it first survived |
    | empty plan details | `an_aliased_rename_keeps_the_namespace_through_three_deploys_of_one_program` |
    | no destroying-detail ceiling at apply | `a_destroying_detail_the_plan_did_not_show_exceeds_it` |
    | recorded references resolved from the run's live attrs | `a_transfer_runs_a_step_a_deploy_and_a_repeated_commit_is_stale` |
    | a transfer committing without the target's `expecting-transfer` | `a_transfer_waits_for_a_deployed_target_to_expect_it`, added when it first survived (every target was undeployed) |
    | the fake ignoring pending transfers | 2 exports tests |
    | `dev` dropping `script_name` | `another_workers_class_and_a_received_class_render_locally` |
- **Under `wrangler dev`.** M17 changes no runtime code; `dev`'s wrangler config only gains `script_name`.
  Under `bank-infra dev` (port 8800): base e2e 7/7 in 2.9 s, moves 4/4 in 1.3 s, payments 6/6 in 22.4 s,
  sealing 4/4 in 0.7 s. `ops` needs a deployed `bank-ops`, and `backfill` its own two-phase run: neither ran.
- **Real account: pending.** The account's Durable Object write quota (free plan) was spent on 2026-12-15, and the
  run needs the user's go-ahead. `durable_object_classes_keep_their_data` in `tests/live.rs` is written and
  compiles: a counter object is written, its class renamed with an alias (three deploys) and transferred to a
  second Worker (three more), and the count must grow after every deploy. It settles what the fake cannot:
  - whether a repeated `transferred` tombstone after its commit is stale or `transferred_pending_not_found`;
  - whether a source may send `transferred` while its code still exports the class (the fake allows it, with
    an info);
  - whether a binding with `script_name` to the target is accepted in the upload that commits;
  - when Cloudflare lists a tombstone in `removable_entries` while its class is still in code.

  It ran on 2026-12-20 and passed, and answered all but the first: [M16's record](m16-real-account.md).

Decisions and deviations:
- **Chosen with the user:** gesta advances one declaration a step per deploy, recording the steps in attrs (not
  the user editing the program per step); gesta writes the alias; transfer peers name each other through
  recorded references; a `DomainWorker` only receives (no `transfer_to`).
- **A transfer is three deploys, not four.** The roadmap counted the source declaring the class; it already
  does.
- **The transfer's fault suite checks paced convergence.** A failed run keeps the steps that succeeded (the
  target expects while the source's upload fails), so the next run can take the following step early. Each step
  ends at an unfaulted shape of that step or a later one, and the script at the unfaulted end: across the 32
  faulted runs, 12 steps ended a step ahead. The providers' script is still checked exactly.
- **`receive_class` from a Worker never deployed fails at apply, not at plan.** The engine calls `refuse` only
  for updates, and a create has no prior attrs to refuse against. The step's error says to deploy the source
  first.
- **A received class's binding is held back until it arrives.** Until the third deploy the target cannot reach
  its objects; the source's binding follows the class at the commit, so the source keeps serving.
- **`durable_object_exports` and `check_classes` were removed.** The exports map is computed with the record, and
  the dropped-class refusal moved to the plan with a new message.
