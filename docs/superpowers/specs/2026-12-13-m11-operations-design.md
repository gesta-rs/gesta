# M11 design: drift, adoption, retain and nuke

Status: approved 2026-12-13. Roadmap entry: `docs/PLAN.md`, **M11**. This spec refines that entry;
where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| Scope | Drift, adoption, retain and nuke. Durable Object class renames, deletes and transfers move to a milestone of their own (M17). |
| How a provider reads the cloud | `read` returns the resource's attrs as the cloud reports them, or `Gone`, with an ownership verdict. Drift compares them with the stored attrs, as Alchemy does. |
| How drift is repaired | `plan --refresh` and `deploy --refresh`: the program runs, every resource is read, and drift becomes an ordinary update through the normal plan, confirmation and plan ceiling. `drift` itself only reads and reports. |
| What marks a resource as crucible's | Native markers only. Worker tags (stack, stage, fqn, instance) and the store secret's comment. D1, queues, consumers and R2 are owned through state: their recorded id, or a name that carries the row's instance suffix. |
| Nuke and state | Nuke uses the stage's state when it opens: protected and retained resources are kept, and the rows of what it deleted are removed. Without state, it lists every resource whose markers or name shape match. It is a dry run unless `--yes`. |

Rejected:
- Observed props instead of attrs (`read` maps the cloud back into props and the engine compares props).
  It would keep attrs a thin cache of ids, but the user chose Alchemy's shape: one record of what the
  cloud reported, compared as a whole.
- `drift --repair` reconciling to the stored props without the program. State keeps a Worker's module
  hashes, not its code, so a Worker whose code changed out-of-band cannot be put back without the build.
  Alchemy's repair rebuilds from the current checkout, which is a deploy under another name.
- Cloudflare's Resource Tagging API (beta) as a marker for D1, queues and R2. It is exact, but it costs a
  second request per create, has a known 500 on untagged resources, an account-wide tag cap, and may need a
  token permission the account lacks. Revisit when it leaves beta.
- An account-wide nuke, as Alchemy's. The account holds unrelated resources; nuke is scoped to one stage.

## Part 1: reading the cloud

### The `read` method

```rust
pub enum Observed<A> {
    Gone,
    Found { attrs: A, owner: Owner },
}

pub enum Owner {
    Ours,
    Unmarked,
    Other(String),   // who the markers name, e.g. "web/prod api"
}

pub trait Provider<R: Resource>: 'static {
    // ...diff, reconcile, delete as today...
    fn read(&self, cx: &Cx, props: &R, attrs: Option<&R::Attrs>)
        -> impl Future<Output = Result<Observed<R::Attrs>, ProviderError>>;
    /// Attr paths `read` copies forward from the stored attrs instead of observing.
    const UNOBSERVED: &'static [&'static str] = &[];
}
```

- `read` is required: every provider implements it. `Erased` gains the JSON form, and the engine's fake
  cloud implements it for `Bucket`, `Function` and `Trigger`.
- **The contract: a read right after a clean deploy equals the stored attrs.** `reconcile` returns attrs in
  the exact shape `read` builds, from what it last observed or set. Every provider has a test that deploys,
  reads, and compares.
- **`reconcile` starts with `read`.** Observe, ensure, sync: the observe step is `read`, so the two cannot
  disagree about what exists or who owns it.
- `UNOBSERVED` paths are compared as equal and listed as unchecked.
- Comparison is canonical JSON (sorted keys). A path missing from the stored attrs, because the row was
  written before M11, is unchecked, not drifted, until a deploy rewrites the row. New attr fields are
  `#[serde(default)]`.
- `ProviderError` gains a kind: `NotOurs { owner }` beside the plain message, so reports and the CLI can
  tell an ownership refusal from a failure. `Cx` gains `adopting()`.

### What each provider observes

| Provider | Attrs after M11 (new in bold) | Read through | Unobserved |
|---|---|---|---|
| `WorkerScript` | name, durable_object_classes, secrets (names), url, **etag**, **compatibility_date**, **compatibility_flags**, **bindings** (name, type, target; var text; secrets by name only), **tags**, **observability**, **workers_dev** | `GET …/workers/scripts/{name}/settings`, `…/subdomain`, `…/secrets`, and the script list for `etag` | none |
| `D1Database` | id, name, **jurisdiction**, **migrations** (applied names) | `GET …/d1/database/{id}`, the `d1_migrations` query | none |
| `Queue` | id, name, **settings** (delivery_delay, message_retention_period) | `GET …/queues/{id}` | none |
| `QueueConsumer` | id, queue_id, script, **settings** (batch_size, max_retries, retry_delay, max_wait_time_ms, max_concurrency), **dead_letter_queue** | `GET …/queues/{id}/consumers` | none |
| `R2Bucket` | name, **location**, **jurisdiction**, **storage_class** | `GET …/r2/buckets/{name}` | none |
| `SecretsStore` | id, name, adopted | `GET …/secrets_store/stores` | none |
| `StoreSecret` | id, name, store_id, value_sha256, **scopes**, **status** | `GET …/stores/{id}/secrets/{id}` | `value_sha256` (values are write-only) |
| `GeneratedSecret` | secret | no request | none |

- Workers are read through the legacy endpoints the provider already uploads with. Cloudflare has marked
  them deprecated with no end date; moving the provider to the new Workers API is a follow-up.
- The Worker's `etag` catches code uploaded outside crucible. Its secrets are compared by name only.
- A D1 database's location hint is set at create and never reported back, so it stays a prop only.

### Ownership

| Provider | `Ours` when | `Other` when | Otherwise |
|---|---|---|---|
| `WorkerScript` | its `crucible:stack:` and `crucible:stage:` tags name this stage, and its `crucible:fqn:` tag names this fqn or is absent (a Worker made before M11) | crucible tags name another stage or fqn | `Unmarked` |
| `StoreSecret` | its comment is `crucible {stack}/{stage} {fqn}` for this row | the comment names another | `Unmarked` |
| `D1Database`, `Queue`, `R2Bucket` | it was found by the row's recorded id, or its name carries the row's instance suffix | never | `Unmarked` |
| `QueueConsumer` | it was found by the row's recorded id, or it joins the queue and script its props name (both this stage's) | never | `Unmarked` |
| `SecretsStore` | always: the account's one store is adopted by design and never deleted | never | |
| `GeneratedSecret` | always | never | |

- **Worker tags.** Every upload sends `crucible`, `crucible:stack:{stack}`, `crucible:stage:{stage}`,
  `crucible:fqn:{fqn}` and `crucible:instance:{instance}`: five tags. Tags may not contain `,` or `&`;
  stack, stage and fqn segments cannot, by `names.rs`.
- **The store secret's comment** is sent on every update too, not only on create.
- **The state Worker** deploys as stack `crucible`, stage `state`, fqn `worker`, on a throwaway
  `MemoryStore`. Every `state init` is therefore a create that finds its own script: `Ours` by its tags,
  adopted without a flag. A state Worker made before M11 has no fqn tag and still counts as ours.

## Part 2: drift and refresh

### `drift [--stage S] [--state VALUE]`

- Reads the stage's rows without running the program and without taking the lock. A sealed stage needs its
  key, because attrs are sealed.
- Reads every settled row (`created`, `updated`) with `read`, at most 8 at a time (the engine's
  concurrency). Old copies are not read. Rows in the middle of an operation are listed as unsettled.
- Verdicts, one line per row:

  ```
  Drift for bank/m11:
    drifted    alerts    Cloudflare.Queue         settings.delivery_delay: 0 → 30
    missing    ledger    Cloudflare.D1Database
    not ours   api       Cloudflare.WorkerScript  tags name web/prod api
    unsettled  files     Cloudflare.R2Bucket      left creating; the next deploy resumes it
    in sync    archive   Cloudflare.R2Bucket
    unchecked  key       Cloudflare.StoreSecret   value_sha256 (write-only)
  1 drifted, 1 missing, 1 not ours, 1 unsettled, 2 in sync. Repair with deploy --refresh.
  ```

  A drifted line names each differing path with its stored and observed values. A row can be both in sync
  and have unchecked paths; the unchecked line lists them.
- A failed read is reported on its row, and the others are still read.
- Exit codes:

  | Code | Meaning |
  |---|---|
  | 0 | everything settled is in sync |
  | 1 | a read failed |
  | 2 | drift, a missing resource, or one that is not ours |
  | 3 | in sync, but some rows are unsettled |

- Needs the provider's credentials (for Cloudflare, the API token), like a deploy.

### `plan --refresh`, `deploy --refresh`

- The program runs as usual. The plan then reads every settled row the program declares, before diffing.
  Orphaned rows are not read: they are deleted or forgotten anyway.
- **Gone:** the row plans `+ create (missing)` with its instance id kept, as a re-declared `deleting` row
  does today.
- **Drifted:** the row plans `~ update (drifted: settings.delivery_delay)` even when its props are
  unchanged. When the props changed too, the provider's diff decides as usual (update or replace), and the
  drift note is added to the step.
- **Not ours** (`Other` or `Unmarked` on a row state says is ours): a plan error naming the resource and
  who its markers name. With `--adopt` it plans `~ adopt` instead (Part 3).
- The observed attrs replace the stored ones for the diff and for resolving stable attrs. The plan writes
  nothing; the apply diffs again, and the plan ceiling holds.
- A refreshed plan prints a summary line: `Refreshed 7 resources: 1 drifted, 1 missing.`
- A plan without `--refresh` makes no reads, as today.

## Part 3: adoption

- **A probe at plan time.** For a declared resource with no row, the plan calls `read` with the instance id
  the create would use and no attrs. A provider whose name derives from that instance id returns `Gone`
  without a request: the name is new. Only fixed names (`D1Database::named`, `Queue::named`,
  `R2Bucket::named`, `WorkerScript::name`, `StoreSecret::name`), and consumers whose queue already exists,
  cost a request.

  | Read result | Plan |
  |---|---|
  | `Gone` | `+ create` |
  | `Found`, `Ours` | `~ adopt`, no flag needed: the markers prove it is this stage's (recovering lost state) |
  | `Found`, `Unmarked` or `Other`, without `--adopt` | plan error `OwnedBySomeoneElse` |
  | `Found`, `Unmarked` or `Other`, with `--adopt` | `~ adopt (--adopt)` |

- The plan error reports every such resource at once: "api: a Cloudflare.WorkerScript named shop-api
  already exists and is not this stage's (tags name web/prod api); deploy with --adopt to take it over".
- A fixed-name D1 database, queue or bucket found without a row is always `Unmarked`, so it always needs
  `--adopt`, even if crucible made it before state was lost.
- A probe whose props hold a reference not yet known cannot name the resource. Its check moves to apply.
- **`--adopt` applies to the whole run** (plan and deploy). The plan names each adoption; the deploy
  question counts them: "Deploy bank/m11? This deletes 1 resource and takes over 1."
- **Apply.** An adopt step writes `creating` with the new instance id (write-ahead), then calls `reconcile`
  with `cx.adopting()` true and no prior. The adopted row ends `created`. Its physical name is the fixed
  name.
- **Something new between plan and apply.** When `reconcile`'s read finds a resource that is not ours and
  the step was not planned as an adoption, it returns `ProviderError::NotOurs`. The step fails with
  "appeared after the plan; plan again", and its dependents are blocked. This ends `WorkerScript`'s blind
  upload over an existing script.
- **The plan ceiling.** An adoption ranks with update and create (severity 1). A planned create that finds
  its own resource at apply (a lost answer, a crash) proceeds; one that finds someone else's fails.

## Part 4: retain and forget

### The removal policy

- `stack.retain(&handle)` beside `stack.protect(&handle)`. Declaring both on one resource is a stack error.
- A row's `protected: bool` becomes `removal: Removal`, one of `destroy` (the default), `retain` or
  `protect`.
- **Row format 2.** Rows written by M11 carry `format: 2`, so an older binary refuses them ("written by a
  newer crucible") instead of silently dropping `retain`. Format-1 rows still read: `protected: true` maps
  to `protect`, `false` to `destroy`.
- A policy change alone is a no-op step that rewrites the row, shown as "(and retain)", "(and protect)" or
  "(and destroy)" as protect is today.

### What retain does

- **Forget instead of delete.** A retained row that is no longer declared, or is destroyed, plans
  `- forget`. The apply removes the row and never calls the provider; the resource stays in the cloud.
  Forgets run in phase 2 with deletes, and rank 0 in the plan ceiling.
- **Replaces.** A create-first replace of a retained resource forgets its old copy instead of deleting it.
  A delete-first replace is refused at plan time, as for protect: it would delete the only copy.
- **`state forget ID [--yes]`** removes one row under the stage's lock without touching the cloud, its old
  copies' records included (those copies stay in the cloud too). It asks first unless `--yes`. A protected row is refused ("unprotect it first"). Stores that keep a log record
  the delete.
- The summary line counts forgets: `… 1 to delete, 1 to forget, 4 unchanged.`

## Part 5: nuke

### `nuke [--stage S] [--state VALUE] [--yes] [--empty-buckets]`

- A command of `crucible-iac`'s CLI, generic over providers. It does not run the program; the stack name
  is the program's.
- Without `--yes` it lists and stops. With `--yes` it lists, then deletes.

### Finding candidates

Each provider gains `list`:

```rust
pub struct Scope<'a> { pub stack: &'a str, pub stage: &'a str, pub empty_buckets: bool }
pub struct Listed<R: Resource> {
    pub props: R,            // enough for delete, rebuilt from what was observed
    pub attrs: R::Attrs,
    pub evidence: Evidence,  // Tags or Name
    pub note: Option<String>,
}
fn list(&self, scope: &Scope<'_>) -> impl Future<Output = Result<Vec<Listed<R>>, ProviderError>>;
const NUKE_RANK: u8;       // lower deletes first
```

| Provider | Candidates | Rank |
|---|---|---|
| `QueueConsumer` | consumers of candidate queues, and consumers whose script is a candidate Worker | 0 |
| `WorkerScript` | scripts whose `crucible:stack:` and `crucible:stage:` tags name the scope; the note names the script's Durable Object namespaces, whose data goes with it | 1 |
| `StoreSecret` | secrets whose comment names the scope | 2 |
| `Queue`, `D1Database`, `R2Bucket` | names of the exact shape: the cleaned `{stack}-{stage}-` prefix, then any characters, then `-` and 8 lowercase base32 characters, at most 63 long. R2 is listed in every jurisdiction. | 3 |
| `SecretsStore`, `GeneratedSecret` | none, ever | — |

- Listing reads whole pages; only matches are kept or printed. Nothing that does not match is printed.
- `R2Bucket::list` sets `force_destroy` on the rebuilt props from `scope.empty_buckets`. A non-empty bucket
  without it is listed as kept: "not empty; --empty-buckets deletes its objects".

### State

- **When the stage's state opens**, nuke takes the stage's lock and adds every row's resource (current and
  old copies), which covers fixed names and names too long to keep the full prefix. Its evidence is `state`.
- A resource whose row is protected or retained is listed as kept and never deleted.
- After deleting, nuke removes each row whose resources are all gone, and the outputs record if any row
  went, so references see the stage as empty.
- A stage whose rows cannot be opened (sealed, no key) is refused: the key is needed to know what to keep.
- **Without state** (no rows), fixed-name D1 databases, queues and buckets, and names whose prefix was
  truncated, cannot be found. Stack `a-b`, stage `c` and stack `a`, stage `b-c` share a name prefix, so a
  dry run can list another stage's D1, queues or buckets; each line shows its evidence. Workers are matched
  by tags and never confused.

### Output and order

```
Nuke for bank/m11 (state: 7 rows):
  - delete  bank-m11-api-k3j2q7ma         Cloudflare.WorkerScript  tags, state  with Durable Object namespace BankDomain (its data)
  - delete  bank-m11-ledger-p2x9d4ka      Cloudflare.D1Database    name, state
    keep    bank-m11-archive-q8w3e5ra     Cloudflare.R2Bucket      state: protected
    keep    bank-m11-files-z5b7c2ja       Cloudflare.R2Bucket      not empty; --empty-buckets deletes its objects
Dry run: nothing was deleted. Run again with --yes to delete 2 resources.
```

- Deletes run by rank, then name, each through the provider's own idempotent `delete`, which already
  retries "in use" and eventual consistency.
- Failures are collected and reported together; the exit code is 1. A rerun converges.

## The CLI

| Command or flag | Where | What |
|---|---|---|
| `drift` | `crucible-iac` | Part 2 |
| `--refresh` | `plan`, `deploy` | Part 2 |
| `--adopt` | `plan`, `deploy` | Part 3 |
| `state forget ID [--yes]` | `crucible-iac` | Part 4 |
| `nuke [--yes] [--empty-buckets]` | `crucible-iac` | Part 5 |

The `USAGE` text, the generated CLI reference and the infrastructure pages change with them.

## The bank

Unchanged. Its archive bucket stays protected. The real-account run uses the providers' live test for
adoption, retain and nuke, and the bank for drift and refresh.

## Verification

Offline:
- **The fake account** (`crucible-iac-cloudflare/tests/support`) stores tags, compatibility settings,
  observability, etags and comments. It gains routes for script settings, the script list, script secrets,
  the subdomain, the R2 bucket list and location, and Durable Object namespaces, plus helpers that change
  it out-of-band.
- **Read:** for every provider, deploy, read, and compare equal to the stored attrs.
- **Drift and refresh:** each out-of-band change is found by `drift` on the expected path: a queue setting,
  a consumer's batch size, a Worker var, compatibility date and tag, a re-uploaded Worker (etag), a deleted
  D1 database and bucket, a store secret's scopes. `deploy --refresh` repairs each, and `drift` is clean
  after.
- **Adopt:** a pre-existing fixed-name resource of each type is refused, then adopted with `--adopt`; a
  marked one is adopted without a flag; one that appears between plan and apply fails `NotOurs`; `state
  init` still upgrades a state Worker made before M11.
- **Retain:** forget on undeclare and on destroy; a create-first replace forgets its old copy; a
  delete-first replace is refused; `state forget`; a format-2 row is refused by a format-1 decoder.
- **Nuke:** a fake account holding the stage, a stage with a colliding prefix, and unrelated resources. The
  dry run lists exactly the expected candidates; with state it keeps protected and retained resources and
  removes rows; with the state deleted it removes exactly the stage's resources and nothing else.
- **Crash and fault suites:**
  - The existing suites pass with their reference shapes updated for observe-first.
  - Every request of `deploy --refresh` and of `nuke --yes` fails before and after it takes effect; each
    rerun converges.
  - Every state write of `nuke`, `state forget` and a forget step is crashed; each rerun converges.
- **Mutation checks**, each caught by a named test:
  - drift comparing props instead of attrs;
  - an `Unmarked` resource adopted without `--adopt`;
  - a forget step calling `delete`;
  - nuke deleting a protected resource;
  - `--refresh` minting a new instance id for a missing resource;
  - `reconcile` skipping its ownership check;
  - the store secret's comment not re-sent on update.

Under `wrangler dev`: M11 changes no runtime code. The rung reruns HTTP conformance and the bank's e2e
under `bank-infra dev`, to confirm that nothing changed.

Real account (stage `m11`; it writes almost no Durable Object rows, since there is no e2e traffic):
1. Deploy the bank. `drift` is clean.
2. Change a queue's delivery delay and a Worker var through the REST API, and delete the bank's D1
   database. `drift` reports each.
3. `deploy --refresh` repairs them. `drift` is clean.
4. The providers' live test, extended: a fixed-name bucket made through the API is refused, then adopted
   with `--adopt`; a retained queue is forgotten on destroy and found in the account after; the stage's
   local state is deleted, `nuke` lists exactly its resources (the retained queue among them), and
   `nuke --yes` deletes them.
5. Destroy the bank. A REST check lists scripts, D1 databases, queues and R2 buckets: nothing with the
   `bank-m11-` or the live test's prefix remains.

## Docs

- New pages: infrastructure/drift.mdx (drift and refresh), infrastructure/adopting.mdx,
  infrastructure/nuke.mdx.
- infrastructure/protecting-resources.mdx: retain, forget and `state forget`.
- reference/providers/*.mdx: what each provider reads, how it decides ownership, and what stays unchecked.
- how-it-works/iac-engine.mdx: `read`, refresh, the adoption probe, forget, row format 2.
- reference/cli.mdx: regenerated.
- AGENTS.md: the terms (drift, refresh, owner marker, adopt, retain and forget, nuke) and the provider
  doctrine (reconcile starts with `read`; `read` after a deploy equals the stored attrs).
- PLAN.md: M11's entry rewritten to this spec, and a new **M17: Durable Object class lifecycle** (renames,
  deletes and transfers through the `exports` map), with its roadmap row.

## Build order

1. The removal policy: row format 2, `stack.retain`, forget steps, `state forget` (engine, fake cloud).
2. `read`, `Observed`, `Owner`, `ProviderError::NotOurs`, `Cx::adopting` (engine and its fake cloud).
3. `drift` and `--refresh` (engine).
4. The adoption probe and `--adopt` (engine).
5. The Cloudflare providers: new attrs, `read`, observe-first `reconcile`, Worker tags and the secret
   comment; the fake account; reference shapes; the fault and crash suites.
6. `list` and `nuke` (engine, providers, CLI).
7. Docs, AGENTS.md and PLAN.md; the `wrangler dev` rung; the real account; the done section.

## To verify while building

- The tag limit for ordinary Worker scripts (Workers for Platforms documents 8; M11 uses 5).
- Whether the legacy settings GET returns var values and omits secret values, and whether a settings change
  moves the script list's `etag`.
- The consumer listing's settings field names, and the R2 jurisdictions to list.
- Whether the D1 list's `name` filter matches exactly (the provider filters exactly either way).
- That deleting a Worker with `force` deletes its Durable Object namespaces (M9's cleanup suggests so).
- That a D1 database can be recreated under the name of one just deleted (deletes are soft for 7 days);
  the real-account run's refresh depends on it. If not, that step deletes a queue instead.
