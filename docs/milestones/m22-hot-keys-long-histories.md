# M22: Hot keys and long histories

Done 2026-12-23. Specs, both approved 2026-12-23:
`docs/superpowers/specs/2026-12-23-m22-compaction-design.md` and
`2026-12-23-m22-hot-keys-design.md`.

*Why.* An aggregate instance kept every event it ever recorded, and a refold read them all. A view
key was one object, however many sources wrote to it and however many clients watched it.

What shipped:

- **Compaction.** `Compaction::roll_up` computes, from an instance's state, the events that rebuild
  it. The object folds them from `initial()` first and refuses a roll-up that gives another state
  (422 `CompactionLossy`). They are appended under the command id `~compact:{before}`.
  - The **base** is the version before the roll-up, where folds start. The **floor** is the last
    position removed.
  - Views, projections, policies and sagas that heard the events never hear the roll-up. A consumer
    added later starts from it.
  - The `compact` job hands each older page to the **keeper**, then removes it. It stops at the
    slowest route, the lowest event in an outbox or held row, a merging key that may still pull, and
    a recall the keeper has not taken. It removes nothing while a consumer the build does not declare
    keeps its place.
  - `Domain::compact_history`, `DomainExt::compact::<C>`, `POST` and `GET /_gesta/compact/…`, and
    `after_events(n)` for an instance that compacts itself. `ModelBuilder::retire(target)` drops the
    cursor of a consumer that is gone.
- **Recall.** An instance records each **holder** of events it removes (`gesta_holders`). A rewrite or
  delete after a compaction is sent to every holder, which runs it over its own copies: view keys,
  SQL projections (`RecallOf`), handler projections (`RecallHandlerOf`) and the keeper. A recall to a
  view key or the keeper is never dead-lettered. A rewrite run still reaches an instance only
  through the directory's pass.
- **Batches.** A view key applies a delivery's events in one transaction: 2 rows an event and 2 a
  batch, from 4 an event.
- **Overload.** A call Cloudflare refuses because the object is overloaded counts no attempt.
- **Relays.** `relays(n)`, 1 to 64, puts a key's watchers on `n` objects that hold sockets and no
  tables. The key sends each its state after a change.
- **Split views.** `split(p)`, 2 to 64, spreads a key's events by source over `p` partitions. Each
  reports its state to the key's own object, the root, which combines them (`Combine`). Reads, tokens
  and watches still name the key.
- **Schema 13**, one bump: eight tables in five groups made at their first use. No table is altered,
  and an object at any earlier version upgrades at its first touch.
- **Knobs and routes.** `GESTA_COMPACT_ROWS`, `GESTA_PUSH_MS`, `GESTA_FAULT_OVERLOAD`, and
  `GET /_gesta/hot/{view}/{key}`.
- **The bank.** `BringForward` rolls an account up to one `BroughtForward` event, its keeper writes the
  removed pages to R2, and the feature `totals` adds `BankTotals`, one key split over 4 partitions
  behind 2 relays.

## What 0.3.0 breaks

- **API.** `Domain::compact_history` and `AggregateKit::recall_projection` are required methods. New
  variants: `KitError` (`CompactionLossy`, `NotSplit`), `HostError` (`SplitChanged`, `NotSplit`),
  `DefinitionError` (`HotView`, `Compaction`, `Retire`), `ObjectKind` (`Part`, `Relay`),
  `CallError::Overloaded`, and one each in `Message` and `Target`. New fields: `Limits.compact_rows`,
  `Warnings.undecided`, `Config.push_timeout`, and `overloaded` in both `Faults`.
- **Models that add a compaction.** If the aggregate can be rewritten or deleted, each SQL projection
  of it needs `RecallOf`, each handler projection a recall handler, and the compaction a keeper. The
  model or `Handlers::check` refuses otherwise. A model without a compaction changes nothing.
- **Stored data.** An object at schema 13 refuses older code, so there is no rollback and no gradual
  deployment across it. An older build would count a compacted instance's events twice.

## Results

**Offline**, on `main` with M24 and M26 merged: 1,494 tests and 3 doc tests pass. 70 tests are ignored,
since they need a running Worker or an account. The bank's `totals` and `sealed-notes` builds pass, and so do the Postgres suites (18 tests). Every lint
line of CI is clean. The site builds: 133 pages, every internal link valid.

Every step crashed before and after, each run ending with the uncrashed result:

| Operation | Steps | Runs |
|---|---|---|
| A compaction, its consumers still catching up | 276 | 552 |
| A rewrite's recalls | 79 | 158 |
| A delete's recalls | 68 | 136 |
| A session with watchers behind relays | 67 | 134 |
| A session with partitions | 85 | 170 |

The explorer, one deviation from the default order in each schedule:

| Search | With a fault | With a crash |
|---|---|---|
| a compaction racing deliveries | 593 | 602 |
| a compaction racing a streaming backfill | 184 | 435 |
| a compaction racing a merging backfill | 374 | 582 |
| a rewrite racing a removal | 259 | 1,155 |
| a sealing rewrite racing a removal | 311 | 1,599 |
| a delete racing a removal | 259 | 819 |
| watchers behind relays | 425 | 265 |
| a split key's reads and watchers | 1,703 | 1,168 |

The bank's searches run without a fault: a deposit racing a compaction, 161 schedules, and its split
total, 109.

**Under `wrangler dev`**, with `GESTA_ROW_LOG`:

- Conformance passes 7 of 7 HTTP tests: calm in 96 s, with 30% failed deliveries, 30% lost acks and
  10% overloads in 110 s, and with watches capped at 2 s in 95 s.
- 1,000 sources sent 10 events each to one key, 64 at a time:

  | | Unsplit | `split(8)` |
  |---|---|---|
  | Events a second | 277 | 281 |
  | Rows at the key, or its partitions | 40,863 | 41,186 |
  | Rows at the root | none | 7,362, in 3,670 calls that wrote |
  | With 30% / 30% faults, events a second | 214 | 217 |

  No event was dead-lettered. The local front takes about 280 commands a second, so this measures rows
  and correctness, not what one key can take.
- 2,000 watchers over `relays(4)` were shown a change after 40 to 73 ms at the median and 55 to 88 ms
  at the 99th percentile. With faults the 99th was 64 to 720 ms. The relays wrote no rows.
- The bank, 1,000 deposits to one account:

  | | History archived (about 40 segments) | History local |
  |---|---|---|
  | The deposits | 84,925 rows | 84,237 rows |
  | The compaction | 386 rows, 83 alarms | 1,048 rows, 4 alarms |
  | A delete after it | 5,411 rows, 1,240 alarms | 8,308 rows, 38 alarms |

- `BankTotals`: 400 watchers opened in 223 ms, and a deposit reached all of them in 19 to 31 ms (64 to
  90 ms with faults).
- **Erasure.** 40 accounts held plain notes and every second one was compacted. Before `SealNotes`,
  1,576 bank rows and 640 recorder rows held a note. After it, no row in 672 databases and none of
  358 stored blobs did, while a control id was still found in 1,104 places.

**The real account: not run.** It needs an agreed day.

## Mutation checks

70 mechanisms were broken one at a time, in clones: 43 of compaction and recall, 27 of hot keys. Tests
caught 69. The last, a rule that kept the keeper's lane from dead-lettering, changed nothing because
another rule already covered it, and it was removed. 24 survived at first, and each got a test or a
stronger one.

Which searches fail when a mechanism is removed:

| Search | Fails without |
|---|---|
| deliveries | keeping the state as it was at a roll-up |
| a streaming backfill | the rule that a consumer which has the events never hears the roll-up |
| a merging backfill | the same rule; the bound at a route that is behind |
| a rewrite | folds from the base; holders; the recall to view keys, projections or the keeper; the bound while the keeper has a recall to take; a recall applied once |
| a sealing rewrite | the recall to view keys |
| a delete | holders; the recall to projections or the keeper; the keeper recalled through the base |
| relays | the push after a start; the retry of a failed push |
| a split key | a token's answer from the partition it names |

The searches do not reach every rule. The bound at an outbox row, a held row or a merging key, a page
that changed under the keeper, a removal during a rewrite and a page the keeper refused are caught by
named tests alone.

## Findings

- **An HTTP test assumed a live view.** `a_read_after_a_token_waits_for_the_delivery` failed once under
  faults, on a new Worker: the key held events back until the view's first backfill passed, 0.2 s
  after the read gave up. With 60% of deliveries failing, the old test failed 4 times of 4, and one
  that waits for the key's first event passed 4 of 4.
- **Four ways a copy could escape.** The automated review of the commit found the first two, and
  checking them the others. Each has a test that failed before its fix, and six mutations of the fixes
  are each caught.
  - Holders were worked out from the running build's routes, so events a rolled-back consumer had been
    sent were removed with no record of its copies. Nothing is removed now while an undeclared
    consumer has a place.
  - A rewrite passed over a holder, or a keeper, that the build did not declare, and answered `Done`.
    It now ends failed and names it.
  - A delete forgot its holders even when one could not be told. It keeps them now, and the next
    delete reaches them.
  - A rewrite run skipped an instance listed late whose only copies were at the keeper. It counts the
    keeper now.
- **A search that could not fail.** The late-consumer searches passed with the bound's cursor check
  removed. A discovery page held two events, the history had two left, so the commit staged both and
  the outbox's own guard hid the missing one. Deeper random walks did not help; one event a page did.
- **An erased copy escaped at a partition.** The rewrite worked out a key's route by cutting its name at
  the first `/`, which in a partition's name comes before the key. It parses the address now, and a
  name it cannot parse is an error.
- **A delete could lose to an earlier rewrite** at a key with an archived inbox, since M18: the
  rewritten entry was applied over the dropped range. The dropped range wins now.
- **Three faults in the Cloudflare host**, which only the `wrangler dev` runs cover: a read waited on
  another caller's push, a failed push could lose its retry to an earlier alarm, and one partition's
  failed answer discarded the others'. All three are fixed.

## Decisions and deviations

- **Chosen with the user:** two specs, compaction first; relays and split views with a root; consumers
  keep what they built, and a rewrite recalls the copies.
- **A recall is a message of its own**, not a field of `Rewritten`: a build that does not know it refuses
  it, and it is sent again.
- **`Domain::compact_history`** is the untyped call, as `rewrite_history` is, because `DomainExt::compact`
  is the typed one.
- **`GESTA_RELAY_PUSH_MS` became `GESTA_PUSH_MS`**: it bounds reports too, at twice its value.
- **A root's version counts the reports it applied**, not events.
- **The 2,000 watchers ran with a cap of 600 sockets a relay**, not 500. Watchers pick a relay at random,
  so a cap equal to the average refuses some. The scaling guide gives the headroom to leave.
- **Two of the spec's searches are named tests instead:** a compacted instance listed late in a rewrite
  run, and a watcher across a compaction.
- **A roll-up refused by its own count** waits for `after_events` more events before the next try.

## Known limits

- An ordered view's key, and an aggregate instance, are still one object each for their writes.
- `split(p)` is fixed by the first deploy, and a view cannot gain or lose it later.
- What `combine` costs at 64 partitions with large states was not measured, nor whether waiting for a
  push holds back an object's other deliveries on Cloudflare.
- The keeper has no timeout of its own: it bounds its calls itself.
- A view key's inbox is not compacted. No run compacts every instance of a type, and no CLI command
  starts one.
- A retired consumer's name must not be used again.
- A rewrite or delete run by a build that does not declare a consumer does not reach that consumer's
  copies of events the instance still holds, and answers `Done`. It was so before M22. Only copies of
  removed events make it fail.
- With 30% failed deliveries and 30% lost acks, a backfill can stay unfinished when a directory message
  is dead-lettered after 10 attempts: 14 of 60 seeds, and the same on the code before M22.
