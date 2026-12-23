# M8: Interleaving explorer, directory, catch-up and backfill

✅ Done 2026-12-12.
Spec: `docs/superpowers/specs/2026-12-12-m8-explorer-backfill-design.md` (approved 2026-12-12).

*Why.* A view or projection added after aggregates had history started empty and saw only new events. Rebuilding
one from history in order needs a source for every instance, a cursor that switches to live without a gap, and an
order across sources. Proving that needs every interleaving, not a few hand-written ones.

What shipped:
- **The explorer.** `gesta_memory::explore::Explorer` runs a scenario under every schedule within `Bounds`
  (deviations from the default order, faults, crashes, depth), and `.walks(n, bounds)` adds seeded random walks.
  - A step is one lane delivery, one background transaction or fetch, one pull, one scripted client action, or
    one object moving to another build. A rollout and a rollback gap are therefore schedules.
  - Checks run on every schedule: convergence to the default schedule's state (objects, inboxes, D1 rows),
    `.check(..)` after the run and `.invariant(..)` after every step. A failure prints a trace such as `14:2`, and
    `Explorer::replay` re-runs it exactly. Walks shrink a failing trace.
  - Sleep sets skip reorderings of steps on unrelated objects. Each object's due work is cached on SQLite's
    `total_changes()`.
- **Catch-up cursors.** `gesta_routed` keeps one row per (instance, target): lagging, holding or live. A target
  new to an instance with history is lagging. Its live deliveries are dropped, and token marks are computed before
  the drop, so a read after a token waits for backfill.
- **Discovery.** A background job per lagging target reads history in steps of `discover_rows` (1,000) through
  the M6 reader, archived segments included, upcasts it and routes it for that target only. The step that reaches
  the version switches the cursor in the same transaction. A step stages only while the target has less than a
  page waiting, and pauses at the storage watermark. Schema v4 marks existing targets live.
- **Two paths.** Projections and views declared `keyed_by_source()` stream history down the source's lane.
  Other views merge.
- **The directory.** `{Model}.dir:{Aggregate}/{path}` objects, fan-out 16, instances at depth 2, a leaf splits past
  256: a walk visits 273 nodes per aggregate type. An instance lists itself at its first commit or on the v4
  upgrade.
- **Runs.** `{Model}.run:{kind}/{Name}`, one per consumer, started by traffic or by
  `POST /_gesta/backfill/{view|projection}/{name}` (`202` with the status). `Begin` inserts the run only if
  absent; a different plan under the same name is refused with `409` (`PlanChanged`). A run moves in passes,
  `discover` then `go` for a merge view. Nodes relay passes down and reports up, and a listing that arrives after
  its pass gets a late poke. `GET` on the same route reads the status: state (`idle`, `discovering`, `merging`,
  `complete`), passes with counts and times, late and joined sources, and up to 20 hot keys.
- **The merge.** Discovery pushes each key the first `feed_page` (100) events of each feed; the key pulls the
  rest through `/pull`, a read-only call. After the barrier (`go`), a key applies the smallest
  `(hlc, stream, seq)` among its feeds' heads, `merge_rows` (200) per transaction, and never passes a feed that
  has history left and nothing buffered. A new instance holds its live events at the source (`gesta_held`)
  until its leaf says the barrier passed. A key fed by more than `hot_feeds` (1,000) feeds is reported hot.
- **Objects reached by id.** `POST /_gesta/touch` wakes up to 100 objects by Durable Object id. Such an object
  reads its name from `gesta_meta`; an id with no stored name counts as missing and writes nothing (`400` for
  an id that does not parse).
- **The CLI** (`gesta-iac-cloudflare`, beside `dev`): `directory seed` lists the Worker's Durable Objects
  through the Cloudflare API and touches every one that stored data, 100 per request, 8 requests at once.
  `backfill start|status view/NAME|projection/NAME [--wait]` wraps the two routes. The Worker comes from the
  stage's state, or `--url`; `Runner::admin_key` names the secret sent as the bearer key. Nothing prints the
  Worker's URL, and errors have its host replaced.
- **Config.** `GESTA_DISCOVER_ROWS` (1,000), `GESTA_FEED_PAGE` (100) and `GESTA_MERGE_ROWS` (200).
  `hot_feeds` (1,000) is a `Limits` field only.
- **The bank** gains transfers (`Transfer`, `ReceiveTransfer`, the `Transfers` policy) in its base model, and
  three late consumers in `definition_with_late_consumers`, behind bank-worker's `late-consumers` feature:
  `OwnerActivity` (a merge view, a timeline per owner), `AccountTotals` (`keyed_by_source()`) and `Movements` (a
  projection, migration 0003). `GET /movements?account=` and `GET /accounts?id=` read the ledger.
- **Docs.** New pages: concepts/backfill, how-it-works/backfill, guides/exploring-schedules. Updated: views,
  projections, policies, ordering, causal stamps, upgrading state, testing with stories, the tutorial (transfers),
  limits, status codes, and the generated configuration, HTTP and CLI references.

Results:
- **Offline.** `cargo test --workspace` passes 422 tests (30 ignored) on the branch with `main` merged. Clippy is
  clean native and wasm (bank-worker with and without `late-consumers`), and the site builds.
- **The explorer on M6** (release unless noted):
  - An order-dependent view is found at one deviation in 4 schedules; the walk shrinks it to `1:1`.
  - Relay, two chains of policy-relayed commands with faults: 1,946 schedules (998 pruned) in 14.3 s; at wider
    bounds 29,290 in 210 s. A rollout refolding archived history while commands race it: 906 in 8.6 s.
    Archiving under faults and crashes: 4,210 in 18.8 s.
  - Two reintroduced M6 bugs are found: the pending segment not reused after a crash (`36:1`, a duplicate segment)
    and a view's duplicate check off by one (`14:2`, an event applied twice).
- **M8's scenarios**, all passing:

  | Search | Schedules | Time |
  |---|---|---|
  | commands racing the switch to live (release, wide) | 2,212 | 13.2 s |
  | discovery of archived history with crashes (release, wide) | 4,658 (1,363 pruned) | 35.5 s |
  | a walk racing listings and a split (release, 1 deviation) | 296 | 7.0 s |
  | a delayed listing | 66 (32 pruned, 30 walks) | 1.5 s |
  | racing the merge | 59 (36 pruned, 30 walks) | 5.3 s |
  | settled after the barrier, a fault and a crash | 36 | 2.4 s |
  | relay, archive, rollout over the explorer (debug, one-node directory) | 1,084, 623, 315 | 55, 30, 22 s |
  | a transfer between bank accounts (debug) | 417 (29 pruned) | 12.6 s |

  The first draft of the transfer scenario failed after 10,682 schedules: the welcome bonus and the transfer can
  reach the second account in either order, so its history depends on the schedule. That is correct behaviour;
  the scenario now settles its setup first, and the guide shows both versions.
- **Mutation checks.** Every file restored (checked with `cmp`).

  | Mutation | Caught by |
  |---|---|
  | the switch to live one page early | 4 tests, 2 of them explorer searches |
  | token marks computed after the drop | 4 tests |
  | a lagging target's live deliveries kept | 6 tests |
  | a source reports settled before its history is delivered | the walk racing listings (invariant) |
  | a split node stops relaying passes to its children | 2 tests |
  | a run completes while a late listing is outstanding | 1 test |
  | a lagging target never joins its run | 4 tests |
  | a holding route's deliveries sent at once | 2 tests, one the merge explorer's invariant |
  | the go pass before discovery (`Go` before feeds are delivered) | 3 tests |
  | a waiting key applies a delivery instead of buffering it | the merge explorer |
  | a pull answer accepted at the wrong cursor | 1 test |
  | a new instance starts live, not holding | 2 tests |
  | a redelivered listing answers nothing | 1 search (21 schedules), added after the mutation first survived |
  | a pull answers two pages | the merge buffer bound (peak 27 > 15) |
  | a feed's next page pulled before its page is applied | the merge buffer bound (peak 109 > 15) |
  | `directory seed` stops after the first page of the listing | 1 test |

  Two mutations survive by design: a split node keeping its rows (a node relays passes to its own rows too, so
  moving them is a size bound, not a safety one), and no poke for a late listing (a lagging route's own alarm
  joins the run).
- **Merge buffer.** `Memory::merge_peak` records each view key's high-water mark after every commit. With
  `feed_page` 3, `merge_rows` 1 and owners of up to 5 accounts, the peak is 15: the bound, five feeds times a page.
- **Conformance.** 15 scenarios, 3 new: a merge view backfills by itself, a repeated backfill changes nothing,
  objects touched by id. Under `wrangler dev` they pass with 3 HTTP tests in 5.5 s, and in 10.8 s with 30% failed
  deliveries and 30% lost acks.
- **The bank under `wrangler dev`** (archive_keep 4, segment_rows 5: most history archived):
  - 1,993 accounts written in 165 s (2.9 GB of local state), then the late build. Traffic started all three runs:
    2,063 sources and 24,761 events, pass 1 41.9 s (the three targets together), `OwnerActivity`'s go pass
    22.4 s, complete at 64.9 s. Every late consumer equals a replay of the stored history at the first check.
  - Under chaos (30% failed deliveries, 30% lost acks), fresh state, started by the admin route: 1,993 sources,
    23,916 events, pass 1 54 s, go pass 28.0 s, complete at 82.5 s, equal to the replay at the first check.
  - Base e2e 7/7.
  - The CLI's `backfill start --wait` and `backfill status` follow a run that traffic started, and refuse an
    unknown consumer with the Worker's own message.
- **Real account** (stage `m8`), stopped at the seed by the free plan's cap on Durable Object writes:
  - `main`'s bank wrote 1,993 accounts in 64.2 s. M8's base build then took the stage over: migration 0003 and
    the Worker updated in place. It wrote 210 accounts with transfers in 11.4 s.
  - A rerun on a fresh stage: 140 accounts through `main`'s build in 6.4 s, then M8's base build, base e2e 7/7 in
    17.9 s, and 70 accounts with transfers in 4.8 s.
  - Cloudflare's listing of a namespace's objects trails writes. A seed right after the writes touched 97
    objects. Sampled each minute, the listing grew for about 25 minutes (1,591, 2,535, 3,859, 5,974, 7,733,
    8,764, 9,102, 9,219, 9,252) and settled at 9,253 objects, all with stored data. The rerun's settled at 1,058
    after 9 minutes. One page at `limit=10000` held them all.
  - The next seeds got `503`: "Exceeded allowed rows written in Durable Objects free tier". The account's
    analytics show 788,392 rows written on the first day, about 360 per account or 36 per command, counting
    every object, outbox row, delivery and index. The free plan allows 100,000 a day, account-wide. The rerun hit
    the cap again on the next day.
  - The backfill did not run there: M16 runs it. Both stages were destroyed, and nothing with the `bank-m8-`
    prefix remains in scripts, D1 databases, queues, R2 buckets or Durable Object namespaces. It ran on
    2026-12-23 and passed: [M16's record](m16-real-account.md).

Decisions and deviations:
- **Hold at the source, not at the key** (chosen with the user). A key-side hold cost every new instance four
  messages per merge key forever, and the explorer's delivery search went from seconds to over a minute.
- **The explorer is a separate `Explorer`**, not `Story::explore`: a story asserts one outcome, an exploration
  properties of every outcome.
- **The real account deployed `main`'s bank first**, so the v4 upgrade and the seed met objects written before M8.
- **About 2,000 accounts under `wrangler dev`, not 10,000.** Local workerd keeps about 0.5 MB per object and the
  bank has about 6 objects per account: 10,000 accounts needed about 30 GB, and the disk had 29 GB free.
- **No `gesta-backfill: merging` read header.** A read of a merging key answers its state so far; the run's
  status says when it is complete.
- **A discovery step cannot be timed in a Worker.** Workers advance `Date.now()` only across I/O, and a step is
  synchronous SQL. Pass times stand in for it.
- **`OwnerActivity` is keyed by the account id's owner prefix** (`{owner}.{n}`), not by the owner in the event:
  only `Opened` carries the owner.
- **Migration 0003 (`movements`) is always applied**, so `bank-infra` needs no feature of its own.
- **`RunState::Merging`** was added: a merge target's go pass is its own state.
- **A new instance's listing carries its holding plans** (about 200 bytes), so the runtime test of oversized
  messages needed a first command.
- **Memory keeps orphaned objects** (dormant) and revives them when a later build hosts them again, so a run
  survives a rollback.
- **Rollout gaps stay memory-only** in conformance: a Worker build cannot change its model mid-suite. The explorer
  and the bank's two builds cover them.
- **A merge view's first run walks the whole default directory** (273 nodes a pass). Pruning empty subtrees needs a
  registration protocol, left out of M8.
- **`/accounts?id=`.** On a stage with thousands of accounts the ledger test's account fell outside `/accounts`'
  last 100, so the test reads its own row.
- **No backfill on the real account** (decided with the user). The free plan's 100,000 Durable Object rows a day
  hold about 250 of the bank's accounts, and both attempts blocked the account's Durable Object writes for the
  rest of the day. Backfill is verified in memory and under `wrangler dev` at 2,000 accounts, calm and under
  chaos. M16 repeats the real-account run.
- **A seed waits for the listing.** Cloudflare's listing trails new objects by up to about 25 minutes, so
  `directory seed` says to run again once it has caught up. Touching an object twice changes nothing.
