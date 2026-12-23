# M16 design: a walk that skips empty subtrees

Status: approved 2026-12-19; built. Part of M16, after
[`2026-12-19-m16-lazy-schema-design.md`](2026-12-19-m16-lazy-schema-design.md). Like that change,
it lands before the account runs, and each run's figure is measured again after it.

## Why

After the lazy schema, the rehearsals of M16's six runs need about 180,000 rows: five days of the
free plan at under 50,000 a day. The directory is the largest cost that does not shrink with a
run's knobs: about 15,000 rows on each stage that runs a backfill, a rewrite run or a merged view.

A run's pass visits every node of the tree, empty or not. The bank's account tree has 273 nodes:
the root, 16 middle nodes and 256 leaves. At an inner node, each child costs about 7 rows a pass:

| step | rows |
|---|---|
| `INSERT INTO gesta_waits` (composite key) | 2 |
| the `Pass` in the outbox (row and lane index) | 2 |
| its acknowledgement deletes it | 1 |
| the child's report: `DELETE FROM gesta_waits` | 1 |
| the child's report: `UPDATE gesta_pass` sums | 1 |

So each pass writes about 1,900 rows at the 17 inner nodes, even with 25 accounts on 25 leaves.
Run 5's rehearsal measured about 770 rows at each inner node over its phase one.

## Decisions

| Question | Decision |
|---|---|
| Approach | Skip children known empty, and wait for child nodes in a mask, not in a row each. Chosen with the user over skipping alone and over sending one outbox row per pass. |
| How a node learns a child is empty | From the child's own answer: a node that forwards a pass to no one says so on its `Report` (`empty`). |
| How it learns a child is no longer empty | The child announces itself (`Occupied`) the first time it holds something. Set-only masks, with occupied winning, make the order of the two irrelevant. |
| A pass that skipped a child that was not empty | Replayed to it when its announcement arrives, as a leaf already replays passes to an instance listed late. Chosen with the user over replaying every skipped pass, and over masks without skipping. |
| Which skipped passes are replayed | Only those an instance under the child could need: `since`, the oldest first write it announces, is no later than the pass's start plus `max_drift` (60 s). |
| `SCHEMA_VERSION` | 12 (10 as designed; M19 and M20 released 10 and 11 first): `gesta_pass` gains `waiting` and `skipped`. Upgraded in place on first touch, in the passes group only. |
| Where the masks live | In the node's `gesta_meta.state`, beside `split`, which is read on every pass already. |

Facts that shaped these (2026-12-19):

- An empty leaf answers a pass at once and writes nothing, and records no pass to replay
  (`node_pass`). Inner nodes always exist after their first pass.
- A leaf replays every pass it recorded to an instance listed after it. The instance takes the pass
  as any other. A lagging one joins the run with `Begin`, and the run waits for its report,
  reopening if it was complete. So a run never completes without an instance its tree knows of.
  Skipping must keep that true.
- A new instance written by code that knows a target needs no pass of that target's run. Its
  cursor starts live, or holding for a merged view, and a holding instance's leaf asks the run,
  which answers `Settled` once a `go` pass has begun. A rewrite run's late poke already skips an
  instance first written more than `max_drift` after the pass (`served`).
- Stamps are refused beyond `max_drift`, so objects' clocks agree within it.
- Answers to a delivery (`Note::Answered`) return to the sender in its lane report, and an object
  can take other requests while a delivery of its own is out. So a child's empty answer may reach
  its parent after the child's announcement.
- Control messages dead-letter after `max_attempts` (10), as any other delivery does.

## How it works

### What a node knows

A node that has child nodes (an inner node, or a split leaf) keeps two 16-bit masks in its
`gesta_meta.state`. Each child is a bit, by its last hex digit.

- `empty`: children that answered a pass `empty`.
- `occupied`: children that announced themselves.

Bits are only ever set. A child is **skipped** when its `empty` bit is set and its `occupied` bit is
not. A node made before this change has neither mask and skips nothing.

Every node also keeps `announced`, the oldest `since` it has sent its parent.

### A pass

`node_pass` forwards a pass to every child node not skipped, and to every listed instance. A rewrite
run's pass skips no child (changed after review, 2026-12-23): only the pass reaches a rewrite's
instances, so a run that skipped a leaf before its announcement arrived completed without them. A
child that answers a rewrite run's pass `empty` is recorded in `skipped`, and `Occupied` also sends
again a rewrite run's pass that still waits for the child. A node that has split sends a late
instance the passes it recorded before it hands the listing down, as `moved`.

- **`gesta_pass` row.** It records two masks:
  - `waiting`: the child nodes it forwarded the pass to;
  - `skipped`: the ones it did not.
- **Instances.** Listed instances keep their `gesta_waits` rows.
- **A node that forwards to no one.** It reports `empty: true` at once.
  - A leaf that does not exist answers in the delivery's reply and writes nothing, as today.
  - An inner node whose children are all skipped records the pass as finished, and reports
    through its outbox. A redelivered pass is then a duplicate, which would lose a report sent
    in the reply. Its `skipped` mask is what a later replay reads.
- **A replayed pass.** It carries `served`: the time the pass began at the node that replays it. A
  node passes `served` on to its children and instances; today it always sends 0.

### A report

A report from a child node clears its bit and adds its counts in one statement:

```sql
UPDATE gesta_pass SET waiting = waiting & ~?bit, sources = sources + ?, …
WHERE target = ? AND pass = ? AND waiting & ?bit != 0
```

A duplicate matches no row and changes nothing. A report the mask does not cover falls to today's
`DELETE FROM gesta_waits … RETURNING`. That covers an instance's report, and a child's report for a
pass begun before the upgrade. A pass is done when `waiting` is 0 and no wait row remains.

A report with `empty: true` sets the child's `empty` bit, unless that bit or its `occupied` bit is
already set.

### Announcing

- **A leaf.** When a listing's `since` is older than the leaf's `announced`, or the leaf has never
  announced, it sends `Occupied { path, since }` to its parent in the same transaction. This
  happens at its first listing, and later only for an older instance.
- **A node with child nodes.** It does the same with the `since` of a child's `Occupied`.
- **The root.** It has no parent.
- **A parent that does not exist yet.** It ignores `Occupied` and writes nothing: it has served no
  pass, so it has skipped nothing, and no empty answer can be on its way to it.

A parent that exists sets the child's `occupied` bit, then replays to it each pass recorded with
the child's bit in `skipped` and `since <= began + max_drift`. Each replayed pass is a `Pass` with
the input from `gesta_run_input`, and `served` set to its `began`. Its bit is cleared from
`skipped`. A duplicate `Occupied` finds nothing left to replay.

A replayed pass is new to the child, which forwards it down as usual. The instance at the bottom
takes it as a late listing takes one today. The reports that come back match no `waiting` bit and
no wait row, and are dropped, as a late instance's report is today.

### `since`

`List` carries `since`, the instance's first write, set by `list_self`:

- the `at` of its first stored event;
- 0 when part of its history is archived;
- now when it has none.

A leaf that hands a listing down passes `since` on. A split hands its listings down with
`since: 0`. A message written before this change decodes with 0, which replays everything.

A pass need not be replayed to an instance first written more than `max_drift` after the pass
began at the parent. The pass began after its run did, so the instance was written by code that
knows the target, and the facts above say it needs nothing from the run. Clocks agree within
`max_drift`, which is the margin.

### Why the order of messages does not matter

The `empty` and `occupied` bits are set-only, and occupied wins. So an empty answer that arrives
after the child's announcement changes nothing.

Each pass at a node falls into one of two cases:

- **Skipped.** It was recorded in `skipped`, and the child's next announcement with an old enough
  `since` replays it.
- **Forwarded.** The child took part, or answered empty because it did not exist yet. The second
  is today's late listing at a new leaf, which this change leaves as it is.

Each node replays the passes it skipped itself, and announces an older `since` up. So a pass
skipped high in the tree reaches a new leaf by one path: down from the node that skipped it.

## What it saves

These are estimates; the rehearsals measure them again.

| | today | after |
|---|---|---|
| a pass at 17 inner nodes, 25 leaves occupied | about 1,900 | about 300 |
| per occupied child node, per pass | 7 | 4 |
| the first pass at 17 inner nodes, which learns | about 1,900 | about 1,300, plus one row per empty child |
| announcing, per leaf first occupied | — | about 4 |
| a replayed pass | — | about 20 |
| run 5, phase one, directory | 15,797 | about 5,500 |

A new account written more than 60 s after a pass replays nothing.

## Known limits

- **A dead-lettered `Occupied`.** If the parent refuses it `max_attempts` times, the leaf stays
  skipped by later walks, and the dead letter stays in the leaf's `gesta_dead`. This is the same
  failure as a dead-lettered `List`, but it hides every instance under the leaf.
- **No gradual deployment across the bump**, and no rollback. As with every `SCHEMA_VERSION` bump,
  older code refuses an object at 12.

## Verification

Offline, new tests in `gesta-memory`:

- **A skipped child.** After one pass, a node skips the children that answered empty, and its
  next pass writes no row for them.
- **Old history at a skipped leaf.** An instance with history from before a run, listed at a leaf
  its parent skips, is reached by a replay when the leaf announces itself.
- **A new instance.** One written more than `max_drift` after a pass, at a skipped leaf, replays
  nothing: no `Pass` leaves the parent.
- **A duplicate report.** It changes neither the mask nor the counts.
- **A duplicate `Occupied`.** It replays nothing more.
- **Late answers.** An empty answer that arrives after the child's announcement leaves the child
  occupied.
- **The upgrade.** A pass begun at schema 9 (wait rows, `waiting` 0) finishes after the upgrade.

An explorer scenario:

- two consumers rolled out one after the other, so the first run teaches the root which leaves
  are empty;
- an instance written before the second rollout, at a leaf the root learned empty;
- its `List` and `Occupied` race the second run's walk;
- one fault and one crash, at depth 1 and leaves of 4.

Whenever the second run reads complete, every history written before its rollout has been
applied. The existing walk explorers (`a_walk_racing_new_instances_and_a_split_misses_none` and
`a_listing_delayed_past_the_walk_keeps_the_run_open_until_its_source_reports`) keep passing.

Mutation checks, recorded in M16's record. Each must make a named test fail:

- a leaf sends no `Occupied`;
- a parent replays nothing;
- a report clears its bit without the `waiting & bit` guard;
- the replay ignores `since`.

Then the ladder's offline rung, and the conformance suite over HTTP under `wrangler dev`. Then each
run's rehearsal again, with `GESTA_ROW_LOG`: the record gives the directory's share before and
after.

## Docs

- `how-it-works/backfill.mdx`, sections "The directory" and "Runs and passes":
  - what a walk skips, and how a node learns it;
  - the replay, and why `since` bounds it;
  - the known limits.
- `concepts/backfill.mdx`, if it states that a walk visits every node.
- `how-it-works/object-protocol.mdx`: `SCHEMA_VERSION` 12.
- `reference/limits.mdx` and `guides/free-plan.mdx`: what a walk costs.
- Rustdoc on `Control::Occupied`, `List::since`, `Report::empty` and the node masks.
