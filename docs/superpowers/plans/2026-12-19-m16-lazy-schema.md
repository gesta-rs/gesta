# M16 plan: tables by kind, created by group

Spec: [`2026-12-19-m16-lazy-schema-design.md`](../specs/2026-12-19-m16-lazy-schema-design.md).
It comes before Task 15 of [`2026-12-19-m16-real-account.md`](2026-12-19-m16-real-account.md):
the runs are rehearsed after it lands.

**Method.** First the mechanism, with every kind creating all of its groups on first touch. That
change only removes other kinds' groups. Then one group at a time becomes lazy. After each step
the whole suite runs in memory, where a heal is an error. So every site a group still misses shows
up as a failing test, and the survey below lists where to look.

**Sites.** Surveyed from `gesta-host`'s source: the functions that read (R) or write (W) each lazy
group's tables. A write gets `ensure`; a read entry point gets a presence check.

| group | sites |
|---|---|
| keys | `keys.rs`: `insert_key` W, `tombstone` W, `key_row` R |
| refold | `object.rs`: `refold` RW, `finish_refold` R, `refold_inline` R |
| decisions | `decide.rs`: `prepare_decision` W, `hold_decision` RW, `tell` RW, `told` RW; reads `attempt`, `decided`, `decision_outcome`, `decisions`, `held_attempt`, `intent_tx`, `intents`, `is_held`, `plan_ask` |
| backfill | `control.rs`: `control` RW, `join_runs` W, `poke` W, `send_go` W, `route_ready` R, `settle_pokes` R; `discover.rs`: `feed` W, `hold` W, `feed_ends` R, `reconcile_routes` R, `release` R, `route_settled` R; `rewrite.rs`: `fits_inline` R and the `held` copies |
| park | `park.rs`: `park` W, `skip` W, `keep_group` W, `unpark`; reads `apply_one`, `dead_at_key`, `dead_cause`, `dead_reason`, `group_of`, `is_parked`, `parked_before`, `parked_heads`, `release_group`, `release_parked`, `skipped`; `merge.rs`: `entry` R, `unbuffer` R; `rewritten.rs`: `apply` |
| archive | `object.rs`: `plan_archive` W, `seal_segment` W, `index_sources` W; reads `history_page`, `pending_segment`, `refold_inline`, `segments`; `control.rs`: `written_only_after` R; `garbage.rs`: `queue_garbage` W, `garbage_failed` W, reads `collected`, `plan_garbage`, `reschedule_garbage`; `rewrite.rs`: `rewrite_swap` RW, `stop_rewrite`, reads `finish_delete`, `fits_inline`; `rewritten.rs`: `index_entries` RW, `pass_swap` RW, `replan_inbox` W, reads `pend`, `pending_stage` |
| rewrites | `rewrite.rs`: `set_rewrite`, `advance_rewrite`, `finish_rewrite`, `stop_rewrite`, `rewrite_panicked`, `rewrite_copies`, `rewrite_refold`, `rewrite_segment`, `rewrite_sent`, `rewrite_swap`, `stage_notices`, `store_change` W; reads `active_rewrite`, `rewriting`, `rewrite_answer`, `rewrite_copy`, `rewrite_passed`, `project_again`, `deletes`; `control.rs`: `rewrite_report` R; `object.rs`: `prune_receipts` R |
| merge | `merge.rs`: `buffer` W, `hot_report` W, `set_merge_state` W, `merge_control` RW, `store_pull` RW; reads `blocking_feed`, `entry`, `finish_merge`, `merge`, `merge_buffer`, `merge_state`, `unbuffer`; `rewritten.rs`: `rewritten` RW, `apply`; `discover.rs`: `mark_routes_live` W |
| heard | `rewritten.rs`: `pend` W, `give_up_pass` RW, `record_covered` RW, `rewrite_pass` RW, `rewritten` RW, `pass_swap`, `pending_stage` R; `object.rs`: `caught_up` R, `prune_receipts` R |

---

### Task 1: groups declared

- [ ] `schema.rs`:
  - `enum Group` (the spec's 17) and `struct Groups(u32)`, a bitset;
  - `STATEMENTS` and `INDEXES` become `&[(Group, &str)]`;
  - `fn groups(kind) -> (eager: Groups, lazy: Groups)`, matching the spec's table.
- [ ] Unit tests:
  - every `CREATE TABLE` and `CREATE INDEX` names a group;
  - every table is in one group, and every group is some kind's;
  - a kind's eager and lazy groups don't overlap;
  - the core group is eager for every kind.
- [ ] Rustdoc on `Group` and the kinds' table, from the spec.

### Task 2: `prepare` by group

- [ ] `Object` gains `present: Cell<Groups>`.
- [ ] `prepare` (`object.rs`):
  - reads `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'gesta_%'` into
    `present`, a group counting as present when any of its tables exists;
  - runs the statements of `eager | present`;
  - writes the identity row as today;
  - runs upgrades: `UPGRADES` becomes `&[(u32, &[(Group, &str)])]`, and a statement runs only if
    its group is in `eager | present`;
  - runs the indexes of `eager | present`;
  - sets `present = eager | present`.
- [ ] `fn has(&self, group) -> bool`. `fn ensure(&self, conn, group)`:
  - refuses a group outside the kind's eager or lazy set, with `HostError::corrupt`;
  - otherwise runs the group's tables and indexes and sets the bit.
- [ ] Every lazy group is still in each kind's eager set for now (`fn groups` returns them as
  eager), so only other kinds' groups go away.
- [ ] Presence checks where a shared check reads a group its kind may lack:
  - `is_held` is false without `decisions`;
  - `refuse_if_held` follows from `is_held`;
  - `rewriting` and `active_rewrite` return none without `rewrites`;
  - `prune_receipts` builds its `MIN` query from the present tables: `receipts` (log), `rewrites`
    and `rewritten_at` (heard);
  - `caught_up` treats `rewritten_at` as empty without `heard`.
- [ ] `cargo test --workspace`. Each failure is a cross-kind read: give it a presence check. Green.

### Task 3: healing

- [ ] `guard`: on `HostError::Sql` whose text contains `no such table: gesta_`, it sets
  `heal: Cell<Option<String>>` (the table) as well as resetting `ready`.
- [ ] `prepare`, with `heal` set:
  - runs every statement and index, as today's code does;
  - sets `present` to all groups;
  - adds the table to `Warnings::healed` (`Vec<String>`; drop `Copy` if needed);
  - clears `heal`.
- [ ] `gesta-cloudflare` `host.rs`: log a `healed` warning with the object and table, beside the
  existing warnings.
- [ ] `gesta-memory`: `journal_warnings` and its callers return an error, `HostError::Healed {
  object, table }` (a new variant: 500, never returned by the host itself), when `healed` is
  non-empty. A test drops a table under an object and checks that the next call heals, warns and
  errors in memory, and that the call after it succeeds.
- [ ] Docs for the variant in `error.rs`, and the status-codes page if a 500 needs a line.

### Tasks 4–12: one group at a time

Order: keys, refold, decisions, backfill, park, archive, rewrites, merge, heard.

For each group:

- [ ] Move it from eager to lazy for its kinds (aggregate and view keep `keys` lazy; a key object
  keeps it eager).
- [ ] Add `ensure` before every write in the survey's W sites, and a presence check at each R entry
  point. A read that finds nothing returns what an empty table would.
- [ ] `cargo test --workspace`, then `cargo test -p bank-domain --features sealed-notes --test
  rewrites` for archive, rewrites, merge and heard. Every heal error names a missing site: fix it.
  Green.
- [ ] Nothing in the group's tables is written outside `ensure`'s reach: grep the group's table
  names in `gesta-host/src` and check each W site is preceded by `ensure` in its function.

### Task 13: the new tests

In `gesta-memory/tests/schema.rs`:

- [ ] A new object of each kind holds exactly its eager groups' tables.
- [ ] A lazy group created in a call that fails and rolls back is gone, and the next call creates
  it again. Use a decision rejected after `prepare_decision` or a crash through `crash_at`.
- [ ] An object holding every table (all statements run by hand first) works through a command,
  a delivery and a read, and creates nothing.
- [ ] An upgrade statement on an absent group is skipped. Use a test-only upgrade list, or check
  `prepare`'s selection function directly.
- [ ] The heal test from Task 3.

Mutation checks, each restored with a fresh mtime and written into M16's record:

- [ ] Remove `ensure` from `park`'s write: a named test fails.
- [ ] Remove the presence check from `is_held`: a named test fails.
- [ ] Make Memory ignore `healed`: the heal test fails.

### Task 14: docs

- [ ] `how-it-works/object-protocol.mdx`:
  - under "Schema upgrades in place": groups, first touch and first write, healing, and the
    upgrade rule;
  - `SCHEMA_VERSION` set to 9, with its row in the table (from `git log -S 'SCHEMA_VERSION: u32 =
    9'`);
  - "Reads never create storage" still holds: say a read never creates a group either.
- [ ] `reference/limits.mdx`: what a new object writes, by kind, and each lazy group's cost.
  Replace "a new object writes 137 rows" with the per-kind figures.
- [ ] `guides/free-plan.mdx`: an account's cost.
- [ ] `docs/milestones/m16-real-account.md` (draft): the trace's findings and the new figures.

### Task 15: the ladder

- [ ] Offline: fmt, native and wasm clippy, `cargo test --workspace`, the sealed-notes rewrites,
  and the Postgres suites.
- [ ] `(cd website && npm run check && npm run build)`.
- [ ] Conformance Worker under `wrangler dev`, then `cargo test -p gesta-conformance --test http --
  --ignored`.
- [ ] The bank on a fresh stage `m16dev2` with the recorder:
  - the four base suites and the watch suite;
  - each suite's figure from `rows.json`;
  - one account's open and one deposit, as before;
  - the fresh lines' rows per kind.

  Expected: an open about 300 rows, the base suites about 60,000. Record both.

Then Task 15 of the real-account plan.
