# M3: IaC engine with a fake in-memory provider

✅ Done 2026-12-10. `gesta-iac`: `Resource`/`Provider`,
`Input<T>` references (JSON sentinels; walking props yields the graph), `Stack`/`Handle`, plan, two-phase write-ahead
apply, destroy from state alone, `MemoryStore` and `LocalFileStore` (locked), and the shared CLI (`run()`, `Cli`).
33 tests against a fake cloud that enforces real orderings (a function or trigger needs its bucket; a bucket in use
cannot be deleted; a trigger cannot move to another bucket). The script v1 → v2 → v3 → destroy covers create, update, create-first replace, delete-first replace, orphan
delete, cleanup and destroy. Crashing the store at each of its 24 writes, then restarting, always converges to the
uncrashed result with nothing duplicated or leaked; so does failing each of its 13 provider calls before and after it
takes effect (26 runs). That test found one bug: settling a replaced row took two writes, and a crash between them left
it `replaced` forever; now the last old copy's removal settles it in the same write. Mutation checks (no write-ahead
before create, a fresh instance id on resume, deletes before dependents, deletes despite failures) are all caught.
Follows Alchemy (`Plan.ts`, `Apply.ts`, `State/ResourceState.ts`):
- Seven statuses (`creating`, `created`, `updating`, `updated`, `replacing`, `replaced`, `deleting`), each `-ing` one
  written before its provider call, with the new copy's instance id. Recovery: `creating` resumes with the same id (the
  provider finds the half-made resource by its derived name); `updating` resumes from the baseline captured when it
  began; `replacing` resumes, or restarts if the props now need another replace; `deleting` but declared again is
  recreated with the same id.
- Replace is create-before-delete unless the provider's diff says `delete_first`. Deletes (resources no longer
  declared, and old copies) run in a second phase, only if every create/update/replace succeeded, each after whatever
  referenced it. A failed step blocks its dependents; independent steps carry on.
- Default diff: update if the props differ, else noop. Destroy plans an empty stack, finding providers by stored type.
Decisions and deviations:
- Providers use `async fn` (RPITIT, no `Send`); the engine runs them concurrently in one task (`FuturesUnordered`), so it
  needs no runtime. `run()` is async: M4's HTTP providers run on the caller's tokio. Concurrency is capped (default 8,
  for API rate limits; Alchemy is unbounded).
- **The plan is a ceiling.** A value from an upstream changing in the same run reaches the provider's diff as an
  `Input::Ref` (shown as "known after apply"), and the plan shows what the diff decides from that. The apply diffs
  again with every value known and may do less than planned (a replace that turns out to be an update, an update that
  turns out unchanged), never more: a step that now needs something more destructive (severity: noop < create/update
  < create-first replace < delete-first replace) is refused with `StepResult::ExceedsPlan` before anything is written,
  its dependents are blocked, nothing is deleted in that run (so the old copy of a replaced upstream survives), and
  the next plan shows the replace for approval. Alchemy instead fixes the action at plan time and never re-diffs, so
  a provider that bails out on unknown values (`if (!isResolved(news)) return undefined`) gets an update that runs
  with a changed immutable field; careful providers check identity fields first and plan the replace (its
  `Queues/Consumer.ts`, issue #3960). Both styles work here, and a careless provider is caught instead of trusted.
  `Provider::STABLE_ATTRS` (Alchemy's `stables`) lets the plan resolve references to attributes an update never
  changes, so a code-only Worker update plans as exactly one change. No plan files: approval and apply happen in one
  process; a saved plan (for "plan in a PR, apply later") is easy to add on top, but would hold prop values, so it
  waits until secrets exist (M4).
- References only point backwards (a `Handle` exists only once its resource is added), so the graph cannot have
  cycles; Alchemy's cycle support (precreate) is deferred.
- Old copies are a flat `old: Vec<Generation>` rather than nested state. Rows carry `format`; newer ones are refused.
- `LocalFileStore` adds what Alchemy's local store lacks: an exclusive `.lock` file naming its holder, `unlock` for a
  run that died, `/` in fqns encoded as `.` (unambiguous: ids cannot contain `.`), 0600 files, tmp + fsync + rename.
- Plans report every problem at once (bad or duplicate ids, unregistered types, references to undeclared resources, a
  type change under an existing id, no provider for a row that must be deleted); apply refuses a plan whose rows have
  changed, or that is for another stage.
- Deferred: provider `read`/drift, adoption, retain and protect policies, cycles, secrets (M4, with `Secret<String>`),
  remote state.
