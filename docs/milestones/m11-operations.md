# M11: Operations: drift, adoption, retain and nuke

✅ Done 2026-12-13.
Design: `docs/superpowers/specs/2026-12-13-m11-operations-design.md` (approved 2026-12-13).

*Why.* The engine trusted state. A change made outside gesta stayed invisible until something failed. A
deploy uploaded a Worker over whatever held its name. A stage could not let go of a resource without deleting
it. And a stage whose program or state was gone could only be cleaned up by hand, in an account that holds
unrelated resources.

What shipped:
- **`Provider::read`.** It returns `Observed::Gone` or `Found { attrs, owner }`, with `Owner::{Ours, Unmarked,
  Other(who)}`. A read right after a deploy equals the stored attrs, for every provider. `UNOBSERVED` lists the
  paths a provider copies forward instead of reading. `reconcile` starts with `read` and passes the owner to
  `Cx::claim`, which refuses what is not the stage's unless the step adopts it (`ProviderError::not_ours`).
- **Attrs became a record of what the cloud reported.**
  - Worker: etag, compatibility date and flags, bindings (name, type, target), tags, observability, workers.dev.
  - D1: jurisdiction and applied migrations. Queue: settings. Consumer: settings and dead-letter queue.
  - R2: location, jurisdiction and storage class. Store secret: scopes.
  - New fields are `#[serde(default)]`, so rows written before them decode. Drift reports their paths as
    unchecked until a deploy writes the row again.
- **Markers.** Every Worker upload sends five tags: `gesta`, `gesta:stack:`, `gesta:stage:`,
  `gesta:fqn:` and `gesta:instance:`. Every store secret create and update sends the comment
  `gesta {stack}/{stage} {fqn}`. D1, queues, consumers and R2 are the stage's by recorded id or derived name.
- **`drift`.** Reads every settled row without the program and without the lock, `concurrency` (8) at a time.
  Verdicts: in sync, drifted (path, stored → observed), missing, not ours, unsettled and failed, with unchecked
  paths listed. Exit codes: 0 in sync, 1 a read failed, 2 drifted, missing or not ours, 3 unsettled.
- **`plan --refresh` and `deploy --refresh`.** Every declared, settled row is read before diffing. Missing plans
  `+ create (missing)` under the row's instance id. Drifted plans `~ update (drifted: path)`, even with unchanged
  props. Not ours is a plan error unless `--adopt`. The plan opens with `Refreshed N resources: …`.
- **Adoption.** A declared resource with no row, or with a row left `creating`, is probed at plan time. A name
  derived from a new instance id is answered without a request, so only fixed names cost one. `Ours` plans
  `~ adopt (it is this stage's)` without a flag. `Unmarked` and `Other` are plan errors, all reported together,
  unless `--adopt`. An adopt step writes its row first, then reconciles with no prior. A create that meets
  someone else's resource at apply fails: "it appeared after the plan".
- **Retain.** `Stack::retain`. Rows carry `removal: destroy | protect | retain` in row format 2, and format-1
  `protected` still reads. A retained row no longer declared, or destroyed, plans `- forget`: the row is removed
  and no provider is called. A create-first replace forgets the old copy; a delete-first replace is refused. A
  policy change alone shows as `retain` or `unretain`. `state forget ID [--yes]` forgets one row, and refuses a
  protected one.
- **Nuke.** `nuke [--yes] [--empty-buckets]`, a command of `gesta-iac`'s CLI.
  - Providers gain `NUKE_RANK` (`None` never deletes), `list` (nothing by default) and `nuking` (the props to
    delete with, a note, or a reason to keep).
  - Cloudflare's listings: Workers by their stack and stage tags (rank 1, with a note naming their Durable
    Object namespaces); store secrets by comment, in every store (2); D1, queues and R2 by the derived name's
    shape (3); consumers from the queue list, when their script is tagged or their queue derived (0). The
    Secrets Store is never deleted.
  - When the stage's state opens, nuke adds every copy it records and keeps what is protected, retained,
    someone else's or unmarked (found by name, not by a recorded id). R2 keeps a non-empty bucket unless `force_destroy` or `--empty-buckets`.
  - Deletes run one at a time, by rank, then by name. The outputs record goes first. Each row goes once every
    resource it records is deleted. A dry run exits 0; `--yes` exits 1 on any failed delete.
- **Docs.** New pages: infrastructure/drift, infrastructure/adopting and infrastructure/nuke. Updated: protecting
  resources (retain, `state forget`, row format 2), plan and apply, stacks and resources, state, the IaC engine,
  every provider page (attributes, read and ownership, nuke, API calls), the CLI reference (regenerated) and
  AGENTS.md (terms, the claim rule, nuke's dry run).

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates) are clean.
  `cargo test --workspace`: 659 passed, 44 ignored. The site builds: 77 pages, every internal link valid.
  - New suites in `gesta-iac`: adopt (8), drift (11), nuke (9) and retain (10); the CLI suite grew to 38.
    In `gesta-iac-cloudflare`: drift (8) and nuke (5).
  - Fault suites, each request failed before and after it takes effect, every run converging:

    | Suite | Requests | Runs |
    |---|---|---|
    | the providers' v1 → v2 → v3 → destroy script (13 runs recover within the run) | 71 | 142 |
    | a refreshed deploy repairing every out-of-band change | 29 | 58 |
    | `nuke --yes --empty-buckets` | 40 | 80 |
    | the engine's refreshed deploy (3 reads, 3 reconciles) | 6 | 12 |
    | the engine's adoption (a probe, 2 reconciles) | 3 | 6 |

  - Crash suites: the providers' 57 points (58 sealed); every state write of a nuke (4); every write while
    forgetting.
  - Mutation checks, every file restored (checked with `cmp`):

    | Mutation | Caught by |
    |---|---|
    | forgotten rows deleted | 3 retain tests |
    | a replaced retained copy not marked retained | `a_create_first_replace_of_a_retained_resource_forgets_its_old_copy` |
    | rows written in the format they were read in | 2 tests |
    | drift comparing props, not attrs | 3 drift tests |
    | `--refresh` minting a new instance id for a missing resource | `deploy_refresh_repairs_drift_and_recreates_what_is_missing_under_its_instance_id` |
    | unsettled rows read | `unsettled_rows_are_listed_and_not_read` |
    | `UNOBSERVED` paths compared | `unobserved_paths_are_unchecked_whatever_they_hold` |
    | a drifted `Noop` not forced to `Update` | 2 drift tests |
    | anything found adopted without `--adopt` | 2 adopt tests |
    | no probe | 5 adopt tests |
    | every apply step allowed to adopt | `something_that_appears_between_plan_and_apply_fails_its_step_until_adopted` |
    | a resumed create taking someone else's resource | the same test |
    | `Unmarked` always claimable | the claim's unit test |
    | the Worker's reconcile skipping its claim | `a_worker_that_appears_between_plan_and_apply_is_not_overwritten` |
    | the store secret's PATCH without the comment | `what_an_account_holds_under_fixed_names_is_refused_then_adopted_with_adopt` |
    | `ApiError.unanswered` ignored | `a_create_whose_answer_was_lost_and_retried_takes_what_it_made` |
    | a store secret's scopes taken from the record, not the cloud | `every_change_made_outside_gesta_is_found_and_repaired_by_a_refreshed_deploy` |
    | probes requiring resolved props | 3 drift tests; a first attempt mutated a shadowed binding and survived as a no-op |
    | a Worker without an fqn tag counted as someone else's | `init_takes_over_a_state_worker_deployed_before_fqn_tags…` |
    | a queue setting the props leave out not restored | the repair test |
    | the Worker's `UNOBSERVED` dropped | `a_read_after_each_deploy_equals_the_stored_attributes` |
    | Workers listed by the stack tag alone | 4 nuke tests |
    | D1 listed whatever its name's shape | 4 nuke tests |
    | consumers listed only through their queues | 2 nuke tests |
    | R2's listing cursor not followed | `a_stage_whose_names_extend_the_prefix…`, once it held two pages: it first survived |
    | the store secret's comment matched without its trailing space | 4 nuke tests |
    | R2's emptiness not checked | 5 nuke tests |
    | the Secrets Store given a rank | 3 nuke tests |
    | consumers ranked with Workers | 4 nuke tests (the fake refuses deleting a consumed script) |
    | nuke deleting a protected resource | `protected_and_retained_resources_are_kept_with_their_rows` |
- **Under `wrangler dev`.** M11 changes no runtime code. HTTP conformance passes 4/4 in 24.4 s. Under
  `bank-infra dev`, base e2e passes 7/7 in 2.8 s and payments 6/6 in 24.6 s.
- **Real account** (stage `m11`, sealed under a new state key; the bank generated its access key):
  1. `deploy`: 6 creates in 15.9 s, build included. `drift`: 6 in sync, the Worker's Durable Object classes
     unchecked.
  2. Through the REST API: the queue's `delivery_delay` set from 0 to 30, the Worker's workers.dev route turned
     off, and the ledger's D1 database deleted. `drift` exits 2: the queue drifted (`settings.delivery_delay:
     0 → 30`), the Worker drifted (`url` → null, `workers_dev: true → false`), and the ledger is missing.
  3. `deploy --refresh --yes`: "Refreshed 6 resources: 2 drifted, 1 missing." It planned a create of the
     ledger (missing), an update of the queue, and an update of the Worker, whose binding took the new
     database's id (known after apply). 3 done in 15.4 s, build included. The ledger came back under its name,
     with its instance id and 3 migrations. `drift`: 6 in sync.
  4. The providers' live tests, 3/3 in 49.7 s. In the new operations test, a bucket made outside gesta was
     refused and then adopted with `--adopt`. `destroy` forgot the retained queue and left it in the account.
     The program was deployed again, and with no state nuke listed exactly 6: the consumer and the Worker by
     tags; the database and three queues by name (`jobs`, the new `kept`, and the `kept` the destroy had
     forgotten). It deleted all 6.
  5. `unprotect archive`, then `destroy`: 6 deletes in 15.3 s. Nothing with the `bank-m11-` or `smoke-` prefix
     remains in scripts, D1 databases, queues or R2 buckets.

Decisions and deviations:
- **Chosen with the user:** Durable Object class lifecycle moved to M17; repair is `deploy --refresh`, with no
  `drift --repair` (state holds a Worker's module hashes, not its code); markers are a Worker's tags and a store
  secret's comment, and D1, queues and R2 are owned by recorded id or derived name; nuke uses state when it
  opens; `read` returns attrs, as Alchemy's does.
- **Probes cover rows left `creating`.** Without them, a resource that appeared between plan and apply could
  never be adopted: its row exists, so no probe ran. `Other` there is a plan error; `Ours` or `Unmarked` is
  taken by the resumed create.
- **Probes cover unresolved creates.** A fixed-name Worker binding a bucket made in the same run was never
  probed, and failed at apply with "appeared after the plan". A provider that needs an unresolved value to find
  the resource answers `Gone`.
- **Instance ids are minted at plan time** (`Plan.minted`), so a probe and its apply agree on the name.
- **`ApiError.unanswered`.** A retried create whose earlier attempt got no answer may have made the resource.
  A create that then finds its fixed name taken counts what it finds as the stage's own.
- **The plan error names the resource, not its physical name**: `Observed` carries no name.
- **Labels and types.** A retain-to-destroy change shows `unretain`, matching `unprotect`. `Generation.retained`
  fixes an old copy's fate when it is replaced. `Cleanup { delete, forget }` replaces `Cleanup { copies }`.
  Drift's change type is `Difference`: `history` already exports `Change`.
- **Provider attrs.**
  - A Worker's `durable_object_classes` is unobserved: Cloudflare does not report classes.
  - `StoreSecret` has no `status` (transient). A Worker's `secrets` come from its settings' `secret_text`
    bindings.
  - R2 reads the bucket after creating it, since the create's answer may lack the location.
  - D1's jurisdiction defaults to `default`; migrations are read from `d1_migrations` (no table, none applied).
  - A `StoreSecret` whose store is unresolved is looked for in the account's one store.
  - A queue setting the props leave out is restored to the recorded value on repair; otherwise drift in
    `delivery_delay` could never be repaired.
- **`state init` refuses a script it did not deploy** with its own advice (`--state cloudflare:NAME`), not
  `--adopt`, which `init` lacks.
- **`Provider::nuking`** was added. R2's emptiness check in `list` would miss fixed-name buckets known only to
  state, and state's props (`force_destroy` false) would override `--empty-buckets`. `Listed` carries no note.
- **R2 is listed in the default jurisdiction only.** `R2Bucket` has no jurisdiction prop, and a delete
  elsewhere needs the `cf-r2-jurisdiction` header gesta never sends.
- **Nuke deletes the outputs record first**, as destroy does (M9). **Rows of resources nuke never deletes**
  (the Secrets Store) are forgotten, so a nuked stage holds only the rows of what it keeps. **A state entry
  with no `name` attr** is shown by its row id, not its cloud id.
- **The real account's Worker drift turned workers.dev off**, not a var as the spec had it. Setting a var
  through the REST API sends every binding, the access key's included.

Findings:
- **Rows written before an attr existed failed to decode** ("missing field `region`"). Every new attr field is
  `#[serde(default)]`, documented on `Resource::Attrs`.
- **The refreshed deploy's fault suite first failed out of bounds**: it counted the reference's `drift` reads
  as the deploy's requests. Counted before the check, the deploy makes 29.
- **The real account showed a misleading reason.** The Secrets Store test planned `~ adopt store (its markers
  name this stage)`, and the store has no markers: it is the stage's because every stage shares it. `Ours` now
  reads "it is this stage's", which is true for markers, recorded ids, derived names and the shared store.
- **The commit's security review found nuke deleting an unmarked resource.** State recorded a bucket under a
  fixed name; once that bucket was deleted outside gesta and another took its name, the read found the
  new one by name, and nuke deleted it with `state` as its only evidence. Nuke now keeps an `Unmarked` copy
  as it keeps `Other`, since a claim would refuse it. `an_unmarked_resource_under_a_name_state_records_is_kept`
  fails without the fix.

Known limits:
- Without state, nuke finds D1, queues and R2 only under derived names. A stage whose name extends another's
  (`test-b` beside `test`) matches the shorter one's name shape; Workers and secrets do not, since their
  markers name the stage. The dry run shows what would go.
- A Worker's Durable Object classes and a store secret's value are unobserved, so drift cannot see them change.
- Cloudflare's Resource Tagging (beta) could mark D1, queues and R2; it is deferred.
