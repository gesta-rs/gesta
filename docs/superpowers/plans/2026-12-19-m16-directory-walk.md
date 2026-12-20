# M16 plan: a walk that skips empty subtrees

Spec: [`2026-12-19-m16-directory-walk-design.md`](../specs/2026-12-19-m16-directory-walk-design.md).
It comes before the account runs of [`2026-12-19-m16-real-account.md`](2026-12-19-m16-real-account.md).
The runs are rehearsed again after it lands.

**Method.** The work goes in this order:

1. The wire fields and the schema bump, which change no behaviour.
2. The masks, with no node skipping anything yet: every child node is still forwarded, but it is
   waited for by its bit. The suite must stay green.
3. Skipping, then announcing and the replay.

The tests come before the code they prove (Task 7 lists them; write each one ahead of its task).

**Sites.** All in `gesta-host/src/object/control.rs` unless named:

| function | change |
|---|---|
| `control` | dispatch `Occupied`; pass a `Pass`'s `served` to `node_pass` |
| `is_split`, `list` (its split) | read and write `NodeState`, not `{"split":true}` |
| `node_pass` | masks, skipping, `empty`, `served` passed on |
| `receive_report`, `pass_done_if_complete` | the mask path, the `empty` bit, done only at `waiting = 0` |
| `list`, `list_message`, `list_self` | `since`, announcing |
| new `occupied` | the parent's side: bit, replay, forward up |
| `written_only_after` | shares a helper with `since` |
| `discover.rs` `reconcile_routes` | passes `before` to `list_self` |
| `gesta-core/src/kit.rs` | `List::since`, `Report::empty`, `Control::Occupied` |
| `schema.rs` | `SCHEMA_VERSION` 10, `gesta_pass` columns, the upgrade |

---

### Task 1: the wire

- [x] `kit.rs`:
  - `List` gains `since: u64`, with `#[serde(default, skip_serializing_if = "is_zero")]`;
  - `Report` gains `empty: bool`, with `#[serde(default, skip_serializing_if = "is_false")]`;
  - `Control::Occupied { path: String, since: u64 }`, after `List`.
- [x] Rustdoc:
  - `since`: the instance's first write, 0 when unknown;
  - `empty`: nothing at or below the reporter took part;
  - `Occupied`: what a node sends its parent the first time it holds something, and again for an
    older `since`;
  - `Pass::served`: now also set on a replay.
- [x] Fix every constructor (`cargo check --workspace --all-targets`). New fields are 0 or false.
  Green.

### Task 2: schema 10

- [x] `schema.rs`:
  - `SCHEMA_VERSION = 10`;
  - `gesta_pass` gains `waiting INTEGER NOT NULL DEFAULT 0` and
    `skipped INTEGER NOT NULL DEFAULT 0`, with a comment on each mask;
  - `UPGRADES` gains `(10, [(Passes, "ALTER TABLE gesta_pass ADD COLUMN waiting …"), (Passes,
    "… skipped …")])`, with a comment.
- [x] `SCHEMA_VERSION`'s rustdoc names 10's change.
- [x] Tests that pin 9 (`runtime.rs`, `timers.rs`) say 10. The schema module's upgrade counts are
  updated.
- [x] Green.

### Task 3: node state

- [x] `struct NodeState { split: bool, empty: u16, occupied: u16, announced: Option<u64> }`:
  - all fields `#[serde(default)]`;
  - read from `gesta_meta.state`, where a `null` or `{}` state is the default;
  - `fn node_state(conn)` and `fn set_node_state(conn, &NodeState)` (one `UPDATE`, only when
    changed).
- [x] `is_split` reads it. The split in `list` sets `split` and keeps the rest.
- [x] `fn child_nodes(&self) -> Vec<(String, u16)>`: each child's object name and bit, for nodes
  that have child nodes (inner, or split).
- [x] `fn parent_path(&self) -> Option<String>`: `None` at the root.
- [x] Green.

### Task 4: waiting in the mask

- [x] `node_pass`:
  - a child node is sent the pass and its bit added to `waiting`;
  - the `INSERT INTO gesta_pass` writes `waiting` (and `skipped`, 0 here);
  - `gesta_waits` rows only for listed instances;
  - the instances' `Pass` carries the `served` the node received.
- [x] `receive_report`, for a reporter that is one of `child_nodes`:
  - `UPDATE gesta_pass SET waiting = waiting & ~?b, sources = sources + …
    WHERE target = ? AND pass = ? AND waiting & ?b != 0 RETURNING 1`;
  - nothing matched falls to the `DELETE FROM gesta_waits` path (instances, and passes from before
    the upgrade);
  - nothing matched there either: return, as today;
  - failures are recorded as today.
- [x] `pass_done_if_complete`: the `UPDATE … SET finished` also requires `waiting = 0`.
- [x] Green: no skipping yet, so every existing test holds.

### Task 5: skipping

- [x] `node_pass`:
  - skip a child node whose bit is in `empty & !occupied`, adding the bit to `skipped`;
  - a node that forwards to no one answers `empty: true`;
  - a nonexistent leaf answers `empty: true` and writes nothing, as today.
- [x] `receive_report`: `report.empty` from a child node sets its `empty` bit, unless that bit or
  its `occupied` bit is set.
- [x] Green, apart from the Task 7 tests that wait for Task 6.

### Task 6: announcing and the replay

- [x] `since`:
  - `list_self(conn, holding, before, now)`: `since` is `now` when `before == 0`; otherwise
    `first_written`.
  - `fn first_written(conn) -> Millis`: 0 if any events segment is archived, else the first
    event's `at`, else now.
  - `written_only_after` uses it.
  - `reconcile_routes` passes `before`.
- [x] `list`, for each listing:
  - a hand-down keeps `since`;
  - a split's moved listings carry the leaf's `announced`, or 0;
  - a newly inserted row with `since` older than `announced` (or none yet) sets `announced` and
    queues `Occupied { path, since }` to the parent, unless at the root.
- [x] `fn occupied(conn, path, since, now)` at a node:
  - Nonexistent: `Note::Applied`, nothing written.
  - Otherwise:
    - `prepare`;
    - the bit for `path`, refused as corrupt if `path` is not a child;
    - set `occupied`;
    - replay with `SELECT p.target, p.pass, p.go, i.input, p.began FROM gesta_pass p LEFT JOIN
      gesta_run_input i ON i.target = p.target WHERE p.skipped & ?b != 0 AND ?since <= p.began +
      ?drift ORDER BY p.began, p.target, p.pass`;
    - each row becomes a `Pass` to the child, `from` this node, `served = began`;
    - one `UPDATE gesta_pass SET skipped = skipped & ~?b WHERE` the same condition.
  - Then forward up as `list` does: when `announced` is none or `since` is older, set it and
    queue `Occupied` to the parent.
- [x] Dispatch `(Directory, Occupied)` in `control`.
- [x] Module docs at the top of `control.rs`: skipping, announcing, replay.
- [x] Green.

### Task 7: tests

In `gesta-memory/tests/backfill.rs`, beside the directory tests.

- [x] **Object-level** (`Object::receive` on SQLite, as `an_empty_leaf_answers_a_pass_and_writes_nothing`
  does, reading `gesta_outbox` bodies and `gesta_pass`):
  - `an_inner_node_skips_the_children_that_answered_empty`;
  - `a_skipped_leaf_that_announces_old_history_gets_the_passes_it_missed` (each replayed `Pass`
    carries `served`);
  - `a_leaf_first_written_after_a_pass_replays_nothing`;
  - `a_duplicate_report_changes_neither_the_mask_nor_the_counts`;
  - `a_duplicate_announcement_replays_nothing`;
  - `an_empty_answer_after_the_announcement_leaves_the_child_occupied`;
  - `a_node_that_does_not_exist_ignores_an_announcement`;
  - `a_pass_begun_at_schema_9_finishes_after_the_upgrade`: drop the two columns, set the schema
    to 9, write wait rows, report, finished;
  - the existing empty-leaf test also asserts `empty`.
- [x] **Memory**: `a_second_run_skips_empty_leaves_and_backfills_every_instance`. Depth 1, leaves
  of 4: runs on `without_projection`, then on `consumers`; the second run's passes reach only
  occupied leaves (counted from `gesta_pass` rows), and every history arrives.
- [x] **Explorer**: `an_announcement_racing_a_walk_misses_no_history`:
  - setup:
    - history on `a`;
    - `without_projection` rolled out;
    - Trail's run settled, so the root learns its empty leaves;
  - explored:
    - `x`, at a leaf other than `a`'s, written under that build;
    - `consumers` rolled out;
    - `projection:Adds` backfilled;
  - bounds: one fault and one crash;
  - invariant: when Adds' run reads complete, `a`'s and `x`'s rows are in `adds`;
  - check: everything converges, the run is complete and none is late.
- [x] `cargo test -p gesta-memory --test backfill`, then the workspace. Green.

### Task 8: mutation checks

With `mutate.py`, restored with a fresh mtime. Each must fail a named test:

- [x] `list` queues no `Occupied`;
- [x] `occupied` replays nothing;
- [x] the report's `waiting & ?b != 0` guard is removed;
- [x] the replay ignores `since`.

Record each result for M16's record.

### Task 9: the offline rung and the docs

- [x] `cargo fmt --all --check`, native clippy, wasm clippy (the five crates), and the CI feature
  clippies. `cargo test --workspace`. The Postgres suites.
- [x] Docs:
  - `how-it-works/backfill.mdx`: "The directory" (a walk skips empty subtrees after learning
    them; the 273 nodes are the most) and "Runs and passes" (masks, `empty`, `Occupied`, the
    replay and `since`'s bound, the known limits);
  - `how-it-works/object-protocol.mdx`: `SCHEMA_VERSION` 10;
  - `reference/limits.mdx`: the fan-out row's note;
  - `guides/free-plan.mdx`: a walk's cost;
  - AGENTS.md's **Directory** entry: a walk skips subtrees known empty.
- [x] `(cd website && npm run check)`, then `npm run build`.

### Task 10: under `wrangler dev`

- [x] The conformance Worker on 8787, then `cargo test -p gesta-conformance --test http --
  --ignored`. Its repeated backfill walks a tree that learned its empty leaves.
- [x] Back to the M16 plan: rehearse each run again with `GESTA_ROW_LOG`. The record gives the
  directory's share before and after.
