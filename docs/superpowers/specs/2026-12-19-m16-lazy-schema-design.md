# M16 design: tables by kind, created by group

Status: approved 2026-12-19; built. Part of M16: it amends
[`2026-12-19-m16-real-account-design.md`](2026-12-19-m16-real-account-design.md), whose scope said
no change to the rows the runtime writes. This change lands before any of that spec's runs is
rehearsed, and every run's figure is measured after it.

## Why

Every new object writes 137 rows before it does any work: 51 `CREATE TABLE` and `CREATE INDEX`
statements and its identity row. Durable Objects bill schema like data. A bank account brings
about seven new objects, so opening one wrote 1,137 rows under `wrangler dev`, and a deposit to it
then wrote 49. The bank's four base suites wrote about 165,000 rows; `payments` alone, 105,000,
more than a day of the free plan. M8 measured 360 rows an account when the schema had fewer
tables.

Most objects use few of the tables. A trace of the whole test suite (every statement's tables,
by object kind) found a saga using 8 of 47, a policy 10, an aggregate 23, a view 28, a projection's
status object 3. A policy's extra tables are read by checks every kind runs (`is_held`,
`rewriting`), though only an aggregate holds or rewrites.

## Decisions

| Question | Decision |
|---|---|
| Approach | Each table belongs to one group. A kind creates its eager groups on first touch and its lazy groups on first write. Chosen with the user over tables by kind alone and over `WITHOUT ROWID` tables. |
| Reads of an absent group | Find nothing. The guard sits at each group's entry functions. |
| A missed guard | A "no such table" error makes the object's next call create every table, once, and warn. Memory answers that call with an error, so the suite catches it. |
| `SCHEMA_VERSION` | Stays 9. Table shapes do not change; which tables exist is already settled by `CREATE TABLE IF NOT EXISTS` on first touch. |
| Upgrades | From now on each upgrade statement names its group and runs only where the group is present. |
| Existing objects | Untouched: they hold every table, so every group is present. |
| Rollback to older code | Works: older code creates every missing table on first touch, at today's cost, once. |

Facts that shaped these (2026-12-19):

- Measured under `wrangler dev`: `CREATE TABLE` writes 2 rows with a rowid key and 3 with a text or
  composite key; `CREATE INDEX` writes 1; `CREATE … IF NOT EXISTS` of an existing one writes 0.
  The schema's 51 statements and 2 indexes write 136 rows, and a second run 0.
- Every protocol call runs in one platform transaction (`storage.transactionSync`, or
  `BEGIN IMMEDIATE` on rusqlite), and `prepare` already creates tables inside it.
- `Object::guard` resets `ready` when a call fails, because the platform rolls back.
- `retire` drops a saga's tables by listing `sqlite_master`, and Memory's `find` reads every table
  it lists. Neither assumes a fixed set.
- `gesta_jobs` has 50 write sites, and `gesta_lanes` is a subquery of every outbox query. Both stay
  in the core group.
- No table SQL lives outside `gesta-host`.

## Groups

| group | tables | kinds | created |
|---|---|---|---|
| core | `meta`, `outbox`, `jobs`, `lanes`, `dead` | all | first touch |
| log | `events`, `receipts`, `routed`, `held`, `listed` | aggregate | first touch |
| consumer | `checkpoints` | view, policy, saga | first touch |
| inbox | `inbox` | view | first touch |
| directory | `dir`, `barrier`, `run_input` | directory | first touch |
| passes | `pass`, `waits`, `run_failed` | directory, run | first touch |
| run | `run`, `late`, `hot` | run | first touch |
| status | `status` | projection status | first touch |
| keys | `keys` | key object; aggregate | first touch for a key object, first write for an aggregate |
| park | `parked`, `skipped`, `grouped` | view, policy, saga | first write |
| archive | `segments`, `garbage`, `segment_sources` | aggregate, view | first write |
| refold | `refold` | aggregate, view | first write |
| decisions | `decisions`, `intents` | aggregate | first write |
| rewrites | `rewrites`, `rewrite_changes`, `rewrite_reached` | aggregate | first write |
| backfill | `pokes`, `fed` | aggregate | first write |
| merge | `merging`, `feeds`, `gos`, `merge`, `merge_marks`, `feed_rewrites` | view | first write |
| heard | `rewrite_heard`, `rewrite_pending`, `rewrite_pass`, `rewritten_at` | view | first write |

Tables keep their `gesta_` names. An index belongs to its table's group.

`held` was first in backfill. A route to a merged view (one not keyed by source) starts holding
on a new instance, which keeps its first events in `held` until the directory lists it; built so,
every bank account paid backfill's 8 rows at its first event. In the log it costs every aggregate
2 rows instead.

## How it works

- **Declared in `schema.rs`.** Each `CREATE` statement carries its group, and each kind lists its
  groups, eager and lazy. A test checks that every table is in exactly one group, and every group
  is some kind's.
- **First touch.** `prepare` reads which `gesta_` tables exist (one read of `sqlite_master`, no
  write) into a bitset of present groups. It creates the kind's eager groups, and runs the
  statements of every present group again, so a table a later version adds to a group appears. All
  are `IF NOT EXISTS`: an existing table costs nothing.
- **First write.** Every write to a lazy group's table is preceded by `ensure(group)`, which
  creates the group's tables and indexes in the current transaction and sets its bit. A group a
  kind does not list is refused, as a bug.
- **Reads.** A read of a lazy group that is absent finds nothing: no rows, no state. The checks run
  on every call test the bit first: `is_held` is false without `decisions`, `rewriting` is none
  without `rewrites`, a view key is not merging without `merge`, nothing is parked without `park`,
  no segment exists without `archive`. The receipt prune reads only the tables present.
- **Rollback.** A group created in a call that fails is rolled back with it. Both platforms call
  `Object::rolled_back(&error)` after a rollback, which resets `ready` and the bitset, and the
  next `prepare` reads `sqlite_master` again.
- **Healing.** `rolled_back` also reads the error: one naming a missing `gesta_` table marks the
  object for healing. Its next `prepare` creates every table, as today, and records the table,
  which the platform takes with `Object::take_healed` after the commit. The Cloudflare host logs
  it. Memory answers the call that healed with `HostError::Healed { object, table }`, so no
  retried delivery can hide a missed guard. (Built so, rather than through `guard` and
  `Warnings`: `guard` sees errors that do not roll back, and `Warnings` is `Copy` and cleared on
  every rollback, where a heal must survive one.)
- **Upgrades.** `UPGRADES` lists each statement with its group; `prepare` runs it only where the
  group is present. Every upgrade written so far runs only on objects created before this change,
  which hold every table.

## What a new object writes

Rows on first touch, the identity row included:

| kind | today | after |
|---|---|---|
| aggregate | 137 | 27 |
| view | 137 | 20 |
| policy, saga | 137 | 17 |
| key object, projection status | 137 | 17 |
| directory | 137 | 32 |
| run | 137 | 31 |

Lazy groups, when first written: park 10, archive 9, refold 2, decisions 7, rewrites 9, backfill 6,
merge 18, heard 11, keys 3. A bank account's open falls from about 1,137 rows to about 300; the
base suites from about 165,000 to about 60,000. Both are measured again under `wrangler dev`.

## Verification

Offline:

- The ladder's offline rung, with Postgres. The whole suite runs in memory, where a heal is an
  error, so every path the suite reaches proves its guards.
- New tests in `gesta-host` or `gesta-memory`:
  - a new object of each kind holds exactly its eager groups;
  - a lazy group created in a call that rolls back is gone, and the next call creates it again;
  - an object holding every table (created by today's code) works unchanged and creates nothing;
  - a missing table heals once, with the warning, and Memory reports it;
  - an upgrade statement skips an absent group.
- Memory's crash machinery covers `ensure` inside each background step it already crashes.
- Mutation checks: remove one `ensure` (a named test fails); remove one read guard (a named test
  fails); make healing silent in Memory (the heal test fails). Results go in M16's record.

Under `wrangler dev`:

- The conformance suite over HTTP, so Durable Object SQLite runs the same DDL inside
  `transactionSync`.
- The bank's base suites and the watch suite again, with `GESTA_ROW_LOG`: the record gives an
  account's open, a deposit, and each suite, before and after.
- A probe of `prepare`'s cost per kind from `rows.json`'s fresh lines.

No real-account step of its own: M16's runs measure it there.

## Docs

- `how-it-works/object-protocol.mdx`: the groups, first touch and first write, healing, and the
  upgrade rule; its `SCHEMA_VERSION` (8 there, 9 in code) corrected.
- `reference/limits.mdx`: what a new object writes, by kind, and each lazy group.
- `guides/free-plan.mdx`: an account's cost.
- `schema.rs`'s rustdoc for the groups and `ensure`.
