# M16: The real account on the free plan

Draft, in progress. Spec: `docs/superpowers/specs/2026-12-19-m16-real-account-design.md` (approved
2026-12-19).

*Why.* Six milestones left checks to the real account, and the account is on the free plan:
100,000 Durable Object rows written a day, account-wide. M8's backfill blocked the account's writes
for the rest of a day twice. M16 measures what each run writes before it runs, and reads what the
account recorded after.

Results:

- **Under `wrangler dev`** (the bank and the recorder, default knobs), bank rows and alarms by
  suite, with every table made at once (stage `m16dev`) and by group (stage `m16dev2`):

  | suite | tests | every table | by group | recorder rows (by group) |
  |---|---|---|---|---|
  | `bank` | 7 | 32,541 | 18,532 | 388 |
  | `moves` | 4 | 17,450 | 7,638 | 324 |
  | `payments` | 6 | 105,266 | 43,154 | 1,356 |
  | `sealing` | 4 | 9,728 | 3,187 | 84 |
  | `watch` | 7 | 20,495 | 15,600 | 1,004 |

  The four base suites wrote 161,401 rows and 3,584 alarms over 4,801 calls, 1,343 of them an
  instance's first; by group, 69,018 rows and 3,493 alarms over 4,677 calls, 1,333 first. The
  watch suite made 53 objects, so its history, not its tables, is most of its rows.
- **One account.** Opening a new account wrote 1,137 rows over 23 calls: its aggregate, directory
  entry, two views and three policies, each new. By group it wrote 352. Each object's first call:
  the account 68, a new directory leaf 44, `AccountSummary` 25, `OwnerBalance` 48 (it merges, so
  its first event creates the merge group), the policies 20 to 24. A deposit to it then wrote 49,
  either way.
- **A new object wrote 137 rows before it did any work.** gesta's schema (version 9) is 51
  statements and 2 indexes: 36 tables with a text or composite key at 3 rows each, 11 rowid tables
  at 2, 6 indexes at 1, and the identity row. Run again, it writes 0. Every object created every
  table, though a trace of the workspace's suites found them touching, across every object of a
  kind, 23 tables on aggregates, 28 on views, 10 on policies and 6 on key objects.
- **Tables by kind, created by group** (spec `2026-12-19-m16-lazy-schema-design.md`). An object's
  first write now creates its kind's groups: an aggregate 27 rows, a view key 20, a policy or saga
  17, a directory 32, a run 31, a key object or projection status 17. Each other group is created
  before the object's first write to it: keys 3, park 10, archive 9, refold 2, decisions 7,
  rewrites 9, backfill 6, merge 18, heard 11. A read creates nothing. A table found missing makes
  the next call create every table, logged by the Durable Object host and an error in memory.
  No `SCHEMA_VERSION` bump: an object made before keeps every table and works as it did.
- **What new objects use at once.** A view key that merges (one not keyed by source) runs a merge
  at its first event, so it creates the merge group then. A route to it starts holding on a new
  aggregate instance, whose first events wait in `gesta_held` until the directory lists it: built
  in the backfill group, that cost every bank account 8 rows, so `held` moved to the log group (2
  rows on every aggregate).
- **A stage's directory tree.** A fresh stage's first accounts create the directory's nodes:
  up to 273 (the root, 16 below it, 256 leaves), 32 rows each. On `m16dev2` the `bank` suite ran
  first and paid them (18,532 billed; 9,870 when it ran second); on `r16w` the watch suite did,
  9,723 rows of its 22,525. Every stage the account runs pays it once.
- **Rehearsal of run 2, stage `r16w`** (`dev` with `BANK_ARCHIVE_KEEP=4`, `BANK_SEGMENT_ROWS=5`,
  `BANK_WATCH_MAX_SOCKETS=200`; the suites with `BANK_STRANDED=10`, `BANK_PAYMENTS=6`,
  `BANK_WATCH_DEPOSITS=60`), billed rows (rows and alarms, bank and recorder):

  | part | billed |
  |---|---|
  | `watch` | 22,525 |
  | `bank` | 9,870 |
  | `moves` | 8,521 |
  | `payments` | 16,074 |
  | `sealing` | 3,212 |
  | resume past the maximum age (a second `dev`, `BANK_WATCH_MAX_AGE_MS=3000`) | 1,973 |

  60,202 in the first session and 1,973 in the second; the redeploy test adds about 2,000. No line
  of either session's output reports a missing table.
- **Rehearsals of runs 3 to 6**, billed rows, each on a fresh stage:

  | run | stage | knobs | billed |
  |---|---|---|---|
  | 3, Postgres | `r16pg2` | `BANK_POSTGRES_LOCAL` for both `dev`s | 12,068 (3 tests) |
  | 4, remote state | `r16st` | `bank.rs` | 18,995, plus the state Worker (about 1,500) |
  | 5, rewrites, phase one | `r16rw` | `late-consumers`, archive 4 and 5, `BANK_NOTES_ACCOUNTS=25` | 46,555 |
  | 5, phase two and `bank.rs` | `r16rw` | `late-consumers,sealed-notes` | 16,103 and 14,330 |
  | 6, backfill, phase one | `r16bf` | archive 4 and 5, `BANK_BACKFILL_OWNERS=14` (about 49 accounts), 3 rounds | 57,199 |
  | 6, phase two | `r16bf` | `late-consumers`; `backfill start view/OwnerActivity --wait` | 43,426, then 168 for the test |

  Run 5 is about 32,900 plus 1,760 per notes account. Run 6's one `backfill start` caught up
  all four late consumers: its walk touched every account, and each account fed every consumer
  it had not fed.
- **A run's walk of the directory.** A run visits each inner node (the root and 16 below it),
  and each records a wait for each of its 16 children: about 8 rows per child per pass (the
  `gesta_waits` row and its key, the `Pass` message's outbox row and lane, the report's update
  and delete), about 770 per inner node for the six consumers of the `late-consumers` build. The
  directory wrote 15,797 of run 5's phase one, and 14,222 and 15,211 of run 6's phases: the
  largest share that does not shrink with a run's knobs.
- **A walk that skips empty subtrees** (spec `2026-12-19-m16-directory-walk-design.md`,
  `SCHEMA_VERSION` 10):
  - A node that forwards a pass to no one answers `empty`, and its parent skips it after that.
  - A node announces itself to its parent (`Occupied`) at its first listing, and again for an
    instance first written earlier than any it announced.
  - The parent then replays each pass it skipped that began no earlier than `max_drift` before
    that first write.
  - A node waits for its child nodes by a bit of `gesta_pass.waiting`, not by a `gesta_waits`
    row: 4 rows per child per pass instead of 7.
- **Rehearsals with the walk**, each on a fresh stage with the knobs above (`w16*`), billed rows
  and the directory's share:

  | part | billed before | billed after | directory before | directory after |
  |---|---|---|---|---|
  | 2, five suites | 60,202 | 57,867 | 13,028 | 10,422 |
  | 2, resume past the maximum age | 1,973 | 1,978 | 62 | 67 |
  | 3, Postgres | 12,068 | 7,003 | 9,554 | 4,482 |
  | 4, `bank.rs` | 18,995 | 14,280 | 10,632 | 5,923 |
  | 5, phase one | 46,555 | 39,522 | 16,231 | 9,172 |
  | 5, phase two | 16,103 | 14,330 | 2,783 | 988 |
  | 5, `bank.rs` | 14,330 | 15,480 | 1,003 | 1,683 |
  | 6, phase one | 57,199 | 52,655 | 14,222 | 9,714 |
  | 6, phase two | 45,682 | 37,156 | 15,211 | 6,639 |
  | 6, the check | 168 | 168 | 0 | 0 |

  273,275 rows before, 240,439 after: the directory 82,726 before and 49,090 after, the rest
  190,549 and 191,349. Run 6's phase two includes the recorder's rows during the backfill (2,256
  each time), which the first table left out. On run 2 the inner nodes wrote 8,418 rows before
  and 4,100 after, the leaves 3,695 and 5,400. Four parts went up: run 5's `bank.rs` by 1,150,
  and run 2's `bank`, `moves` and `payments` by 609, 885 and 1,128. Their accounts were opened
  within `max_drift` of a pass that had skipped their leaves. Each leaf got the pass replayed
  when it announced itself, then replayed it to every instance listed there after (below).
- **Runs shrunk to fit a day**, each rehearsed again on a fresh stage (`x16*`):

  | run | knobs | billed |
  |---|---|---|
  | 2, without `moves` | `BANK_WATCH_DEPOSITS=30`, `BANK_PAYMENTS=3`, `BANK_STRANDED=5`, `BANK_HISTORY_DEPOSITS=30` | at most 39,773, plus 1,978 to resume past the maximum age |
  | 4, with run 2's `moves` | `BANK_HISTORY_DEPOSITS=30` | 21,047 (`bank.rs` 12,626, `moves` 8,421), plus the state Worker |
  | 5 | `BANK_NOTES_ACCOUNTS=10`, `BANK_HISTORY_DEPOSITS=30` | 38,450 (19,297, 6,567 and 12,586) |
  | 6 | `BANK_BACKFILL_OWNERS=7` (about 25 accounts), 3 rounds | 47,234 (28,339, 18,811 and 84) |

  Run 2 with all five suites wrote 48,251, too close to 50,000 with its redeploy, so `moves`
  went to run 4's stage. Without it, run 2 writes no more than 48,251 less `moves`' 9,651, plus
  the directory nodes and runs `moves` created before the later suites (1,173). Run 5's
  `bank.rs` runs past the run's window on the account, so it pays no replay there: 12,586 is an
  upper bound.
- **The days**, measured rows (each under 50,000):

  | day | runs | rows |
  |---|---|---|
  | 1 | 1, the class lifecycle; 2, watches (without `moves`), the redeploy and the maximum age | about 43,900 |
  | 2 | 3, Postgres; 4, remote state, with `bank.rs` and `moves` | about 29,600 |
  | 3 | 5, rewrites | 38,450 |
  | 4 | 6, backfill | 47,234 |

  About 159,000 rows over four days. Day 1 counts the redeploy test at about 2,000, and day 2
  the state Worker at about 1,500.
- **What a statement writes**, by a probe Durable Object under `wrangler dev`:
  - `CREATE TABLE` 2 rows with a rowid key, 3 with a text or composite key (its index), 2 with
    `WITHOUT ROWID`;
  - `CREATE INDEX` 1; `ALTER TABLE … ADD COLUMN` 1; `CREATE … IF NOT EXISTS` of an existing one 0;
  - `INSERT` 1 plus 1 per index; `UPDATE` 1 plus 1 per index on a column it sets (a no-op
    `SET b = b` counts); `DELETE` 1.
- **Watches write nothing.** The socket handlers run no SQL. A `socket` line first showed 22 rows
  and 3 alarms: a fetch's rows that it took when it interleaved with the fetch. A socket line now
  takes no count.
- **The conformance suite** passed with the log on (93.5 s, 2,839 rows lines, 81,742 rows, 1,713
  alarms) and off (94.4 s, no lines).
- **The conformance suite with the walk** (`SCHEMA_VERSION` 10) passed in 91.9 s. Under chaos
  (`GESTA_FAULT_DELIVER` and `GESTA_FAULT_ACK` at 0.3) it passed in three runs of four. In the
  fourth, a saga's delete finished after the harness's 100 rounds of 100 ms. Read minutes later,
  the saga had heard both outcomes, in order. With `GESTA_PATIENCE=400` it passed.
- **The state Worker** under the store suite (4 tests): 16,617 rows over 5,189 requests, about 3.2
  a request, on 71 objects (`index` and one per stage), each line named after its stage.
- **Mutation checks** of the lazy schema, each restored with a fresh mtime and compared with its
  backup:
  - park's `ensure` removed: 9 of `gesta-memory`'s parking tests fail, among them
    `a_view_key_parks_an_effect_until_its_cause_is_applied`, on `no such table: gesta_parked`
    and the heal after it;
  - `is_held`'s group check removed: the 4 tests of `gesta-memory/tests/schema.rs` fail, on `no
    such table: gesta_intents`;
  - memory ignoring a heal: `a_missing_table_is_healed_by_creating_every_table` fails.
- **Mutation checks** of the directory walk, the same way, each run against
  `gesta-memory/tests/backfill.rs`:
  - no `Occupied` sent: 4 tests fail, among them
    `a_leaf_announced_after_a_walk_skipped_it_gets_the_pass` (the run completes, and `x0`'s
    history never reaches the projection);
  - no replay on `Occupied`: the same 4 fail, on the same assertion;
  - the report's `waiting & bit` guard removed: 3 fail, among them
    `a_duplicate_report_changes_neither_the_mask_nor_the_counts`;
  - the replay's `since` bound ignored: `a_leaf_first_written_after_a_pass_replays_nothing`
    fails;
  - the empty report of a node that recorded the pass answered in the delivery's reply, as first
    built: `memory_conforms_under_faults` fails (below).

Findings:

- **A node that records a pass must report through its outbox.** As first built, an inner node
  whose children were all skipped recorded the pass and answered `empty` in the delivery's reply.
  A lost acknowledgement lost the answer. The redelivered pass found the pass recorded and
  answered `Duplicate`, so the parent waited forever. The conformance suite under faults found it:
  a merged view's `go` pass never finished. Only a leaf that writes nothing answers in its reply
  now; it computes the same answer on every redelivery. The directory's explorers in memory had
  no tree where every child of a node was skipped.

- **A leaf replays every pass it holds to each instance listed after.** A leaf sends a late
  instance every pass it recorded, served at the pass's start, without the `since` filter the
  parent's replay uses. A rewrite run's instance then answers at once, written after the window.
  A consumer run's instance runs the pass: that is how a holding instance is released. Before
  the walk, a leaf created after a pass never held it. Now a leaf first listed within
  `max_drift` of a pass gets it replayed, and pays it again for each later instance. Filtering
  the leaf's replay by `since`, keeping every pass of a target the instance holds for, would
  save it; it is not built.
- **The rewrites suite counted the welcome bonus as a note.** `write_notes` waited for 8
  deposits on its first account and then compared their notes. The welcome bonus is a deposit
  too, with no note, so the wait could end before the 8th note reached D1. At 10 accounts the
  writes ended soon enough to lose the race. Phase two's last check waited for 9 deposits after
  a 9th note, which phase one's 9 already met, and its assertion held of the 8th note as well. All
  three waits now count the bonus.

- **The explorer reads every object before its checks.** Its `finish` reads each object, as
  clients eventually do. That wakes an instance a walk missed: the instance finds the consumer
  lagging and joins the run itself. So the walk's explorer (`an_announcement_racing_a_walk_misses_no_history`)
  passed with the replay removed. A deterministic test, which holds the leaf's announcement back
  by hand and only settles alarms, proves the replay. On Cloudflare nothing reads an idle
  instance, so the walk is the only thing that reaches it.

- **Two `dev`s of one program race on its build.** The program builds every Worker it declares
  each time it runs, so `bank-infra dev --worker recorder` builds the bank's Worker too, into
  `bank-worker/build/`, and wrangler reloads the bank from that file. Started beside a bank with
  `BANK_POSTGRES_LOCAL` but without it, the recorder's build finished last: the bank served the
  build without `postgres`, and `/projection/PgAccounts` answered 404. The projections suite's
  header said to set the variable for the first `dev` only; it now says both, as `.env` does.
- **`dev` under a pipe.** wrangler prints `console.log` lines bare, with no prefix. Its hotkeys
  (`b`, `d`, `x`) are gone: wrangler draws them only when its stdout is a TTY. Ctrl-C stops
  wrangler, `dev` prints the table, and exits 130. A user's `-- --var GESTA_ROW_LOG:0` wins: the
  recorder then logged nothing.
- **`dev`'s migrations step asks for a confirmation under a TTY.** `wrangler d1 migrations apply
  --local` inherits the terminal's stdin and asks before applying a fresh stage's migrations. With
  stdin not a TTY it applies them without asking. This predates M16.
