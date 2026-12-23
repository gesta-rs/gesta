# M16: The real account on the free plan

Done 2026-12-23. Specs, all approved 2026-12-19: `docs/superpowers/specs/2026-12-19-m16-real-account-design.md`,
`2026-12-19-m16-lazy-schema-design.md` and `2026-12-19-m16-directory-walk-design.md`.

*Why.* Six milestones left checks to the real account, and the account is on the free plan:
100,000 Durable Object rows written a day, account-wide. M8's backfill blocked the account's writes
for the rest of a day twice. M16 measures what each run writes before it runs, and reads what the
account recorded after.

What shipped:

- **The row log.** With `GESTA_ROW_LOG` on, the Durable Object host and the state Worker log a line
  for each object call that wrote rows, set an alarm or was an instance's first. It counts every
  statement's rows, committed or rolled back, and one for each alarm, and writes no row itself.
  `dev` turns it on and keeps each stage's totals in `rows.json`, by object type and entry point.
- **`usage`**: a UTC day's Durable Object and D1 rows and Hyperdrive queries from Cloudflare's
  analytics, beside the free plan's limits. `--stage` adds a stage's share.
- **Tables by group.** An object creates its kind's tables at its first write, and each other group
  before its first write to it. A new object writes 17 to 32 rows of schema, not 137.
- **A walk that skips empty subtrees** of the directory, and replays to a child the passes it
  skipped once the child announces itself.
- **Fixes the runs found**: one TLS config for all of `gesta-client`'s watches; sockets kept across
  a deploy in memory, as on Cloudflare; a query bound JavaScript can hold; and the fake Hyperdrive
  API's answers.
- **The free plan guide**, and live checks in `tests/live.rs` for the analytics schema and for
  resources left behind.

Every check the earlier milestones left to the real account has run, but for one question of M17's
(Known limits):

| run | milestone | day | what passed |
|---|---|---|---|
| 1 | [M17](m17-do-class-lifecycle.md), class lifecycle | 1 | a counter kept its count through a rename and a transfer |
| 2 | [M14](m14-live-views.md), watches | 1 | 200 watchers of a key, a deploy that kept every socket, a resume past the maximum age |
| 3 | [M15](m15-external-projections.md), Postgres | 2 | exactly once to Neon through Hyperdrive, and an endpoint disabled and restored |
| 4 | [M9](m9-remote-state.md), remote state | 2 | a refused concurrent plan, a stack reference, a restore and its undo, a move and back |
| 5 | [M18](m18-rewriting-history.md), rewrites | 3 | 80 notes sealed, and no plain copy left in D1 or R2 |
| 6 | [M8](m8-explorer-backfill.md), backfill | 4 | four late consumers equal to a replay of the history |

Durable Object rows written, measured before and observed after:

| day | measured | observed | stages |
|---|---|---|---|
| 1 | about 43,900 | 66,620 | `m16w` |
| 2 | about 29,600 | at least 29,032 | `m16pg`, `m16st` |
| 3 | 38,450 | 35,755 | `m16rw` |
| 4 | 47,198 | 44,964 | `m16bf` |

Day 1 ran over because the watch suite ran twice and the redeploy test made 282 deposits where its
rehearsal made about 50. Days 3 and 4 read low by about the alarms (Findings).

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
- **Rows a command.** Day 4's phase one sent 184 commands to 23 new accounts and wrote 28,307 billed
  rows in its rehearsal, 154 a command and about 1,230 an account: opening it, 7 more commands and
  the deliveries they cause, archiving at 4 and 5, and its part of a new directory. A deposit to an
  account that is open writes 49. M8's figure, 36 a command, was an average over 1,993 accounts.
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
  `SCHEMA_VERSION` 12; 10 on days 1 to 3, before M19 and M20 merged with 10 and 11):
  - A node that forwards a pass to no one answers `empty`, and its parent skips it after that.
  - A node announces itself to its parent (`Occupied`) at its first listing, and again for an
    instance first written earlier than any it announced.
  - The parent then replays each pass it skipped that began no earlier than `max_drift` before
    that first write.
  - A node waits for its child nodes by a bit of `gesta_pass.waiting`, not by a `gesta_waits`
    row: 4 rows per child per pass instead of 7.
  - A rewrite run skips no child (Findings), so its walk costs up to 1,100 rows every time.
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
- **Day 1 on the account**, 2026-12-20 (UTC), runs 1 and 2. The gate read 0 rows written at
  04:23.
  - **Run 1, the class lifecycle**, passed in 13 s. The counter read 1, 3, 4, 5, 6, 7 and 8 over
    seven deploys (a rename, then a transfer). The destroy succeeded and nothing was left.
    Against M17's four questions:
    - a source may send `transferred` while its code still exports the class: the answer notes
      `tombstone_class_still_in_code` and commits the transfer;
    - the upload that commits a transfer may bind the class at its target with `script_name`:
      it answered 200, and the counter kept counting;
    - `removable_entries` listed a tombstone only once it was stale and its class was gone from
      the code (`Counter`, at the rename's third deploy), never while its class was in code;
    - what a repeated `transferred` tombstone gets after its commit stays open: no deploy
      uploaded the source after its commit.

    The fake account (`tests/support/exports.rs`) answers the same on every field gesta reads.
    The real `info` entries add a `namespace_id`, and a `transfer_receive_cleanup_complete` note
    when the target drops `transfer_from`. gesta reads neither.
  - **Run 2, stage `m16w`.** The deploy created 6 resources. `bank` (7 tests), `payments` (6)
    and `sealing` (4) passed. `watch` failed 1 of 7: one of 200 watches opened at once was cut
    off mid-handshake (Findings). With the client fixed, all 7 passed: 200 watchers opened in
    4.7 s, one deposit reached all of them in 145 ms, and the 201st was refused with 503.
  - **A deploy keeps the sockets.** The redeploy test held a state watch and an events watch
    while the stage was deployed again with `BANK_WATCH_MAX_AGE_MS=3000`. In the tail, each of
    the account's 6 objects starts a fresh instance on the new version 41 s after the test's
    first deposit. Neither watch saw a close in 600 s, and every frame of 282 deposits arrived
    in order. M14's question, a close with 1001 or a drop with 1006, has the answer neither.
    Sockets opened before the deploy kept their old deadline, which their attachment holds.
  - **Past the maximum age**, on the redeployed stage, the watch closed with 4001
    `reauthorize`, resumed, and saw 26 frames over 25 deposits, in order.
  - **Rows**: 66,620 Durable Object rows written, all stage `m16w`'s, and 1,660 D1 rows
    (`usage`, settled at 05:08, confirmed at 05:18). Measured for the day: about 43,900. The
    redeploy test made 282 deposits where the rehearsal made about 50 (at least 11,665 rows in
    the tail for its account), and the watch suite ran twice.
  - **The tail** (lower bounds: it drops lines under load) logged 19,694 billed rows over 2,402
    calls, 17,535 rows and 661 alarms in the bank and 1,498 in the recorder. No `socket` line
    wrote a row.
  - **Idle objects.** Outside the deploy, 19 objects started a fresh instance after a gap. The
    gaps before them were 2 s at the least, 27 s at the median and 815 s at most. Lines the
    tail dropped can only lengthen a gap, so each is an upper bound on how long its object sat
    idle.
  - **Cleanup.** `destroy` deleted the 6 resources, `nuke --stage m16w` found nothing, and no
    resource remains under `bank-m16w-` or the class test's `smoke-c…-` prefix.
- **Day 2 on the account**, 2026-12-21 (UTC), runs 3 and 4. The gate read 0 rows written at
  00:25.
  - **The Hyperdrive API** (`hyperdrive_configs_on_cloudflare`) passed in 11 s. Seven sockets
    opened at once through one config. A read and an update answered 200, a create under the
    taken name 400 `[2017]`, a delete while a Worker bound the config 200, and a read after the
    destroy 404 `[2006]`. Nothing was left. The fake now answers as the account does
    (Findings).
  - **Run 3, stage `m16pg`**, with Hyperdrive to Neon's direct host. The deploy created 7
    resources, and Cloudflare checked the origin as it made the config.
    `postgres_holds_each_account_as_the_ledger_does` passed, signing in with SCRAM through
    Hyperdrive. Both Feed tests passed, the stop test once given time for a deployed stage's
    backoff (Findings): each of its lanes stopped 514.7 s after its first refusal, against 511 s
    of backoff, and the test took 1,033 s.
  - **The origin unreachable.** The user disabled the Neon endpoint through Neon's API at 00:50.
    Three deposits were accepted. The account's outbox held their three `pg:` entries for the
    minute it was read, and no dead letter. Hyperdrive relayed Neon's refusal as SQLSTATE `28000`,
    "The endpoint has been disabled". The lane counts it as unreachable, because it comes before
    the connection opens: it retried at 16 s, 16 s and 32 s and spent no attempt. Re-enabled at
    00:53:51, the endpoint took the entries at the lane's next retry, at 00:55:09. The row read a
    balance of 16 over 4 transactions, and the Postgres test passed again.
  - **Run 4, stage `m16st`**, its state in the state Worker `gesta-state-m16`:
    - `bank.rs` (7 tests) and `moves.rs` (4) passed in 22 s. No state was written locally.
    - While a deploy waited at its prompt, `plan` was refused: "bank/m16st is locked by process
      … (at the state store)". The deploy was answered `n` and changed nothing.
    - `bank-ops` reads the bank's `access_key` output, which a sealed stage publishes only for a
      key it generated. With the stage sealed (`state seal`, 6 rows) and `BANK_ACCESS_KEY` set
      aside, a deploy made the key. `bank-ops` read it through its stack reference, and its e2e
      passed: from one workers.dev Worker to another, 200 with the key and 401 without. Both
      Workers that fetch another workers.dev Worker set `global_fetch_strictly_public`, the ops
      Worker and the bank posting to its recorder in run 3. Without the flag, neither was tried.
    - `state history` listed 29 entries. A restore to 22, before the key, changed 3 rows and the
      outputs record. `outputs` lost `access_key`, `drift` found all 6 resources in sync (the
      redeploy had changed secret values only), and `plan` wanted the key, `api` and `recorder`
      again. The restore to 29 undid it: 7 in sync, no changes, and 33 named as its own undo.
    - `state migrate` to local and back moved 7 rows, the keyring and the outputs record each
      way. Each old store then refused a plan and named where the stage went. The plan in the
      new store showed no changes.
  - **Rows**: at least 29,032 Durable Object rows written (29,030 at 01:12 and 29,032 at 01:24),
    against about 29,600 measured. Both reads came within 25 minutes of the last write, and day 3
    showed a figure that age can still grow (Findings), so this is a lower bound. `m16pg` wrote 8,225 against 7,003: its stop test ran twice,
    and each run's lanes spent their 10 attempts. `m16st` wrote 20,214 against 21,047. The state
    Worker and the rest wrote 593 against about 1,500. D1: 554 rows. Hyperdrive: 203 queries.
  - **Cleanup.** `destroy` deleted `bank-ops` (1 resource) and the bank (7) of `m16st`, then
    `state destroy` the state Worker, then `m16pg` (7). The dry-run nukes found nothing, and no
    resource remains under `bank-m16pg-`, `bank-m16st-`, `bank-ops-m16st-`, `gesta-state-m16` or
    the Hyperdrive test's `smoke-h…-`. In Neon, the run's five tables were dropped and no user
    table remains. The local store kept `bank/m16st`'s moved marker past the store it names
    (Findings); it was removed by hand.
- **Day 3 on the account**, 2026-12-22 (UTC), run 5. The gate read 0 rows written at 03:10.
  - **Run 5, stage `m16rw`.** The base build (`late-consumers`, archive 4 and 5) took phase one:
    10 accounts with 8 plain notes each, in 1.4 s. The `sealed-notes` build then changed the API
    Worker alone.
  - **The `SealNotes` run** completed in 3.0 s in one pass: 11 instances reached, 80 events
    changed, none failed. The suite found no plain note in any account's history, and every
    ledger box opened to the note written. A new deposit's note was sealed at ingress. The
    account's delete passed too: its history dropped, its ledger rows gone, its id open again.
  - **The scan**, of every D1 row and every R2 object through the REST API:

    | | marker before | marker after | control before | control after |
    |---|---|---|---|---|
    | D1 rows | 80 | 0 | 12 | 21 |
    | R2 segments | 50 of 50 | 0 of 50 | 5 | 5 |

    The scan after ran 16 s after the suite. All 50 segments were then of a later generation, and
    no old one was left.
  - **Begun again** from the CLI (`rewrite start SealNotes --run n1 --wait`), the complete run
    changed nothing: exit 0, the same status.
  - **Past the run's window**, 75 s after the suite, `bank.rs` passed (7 tests).
  - **Rows**: 35,755 Durable Object rows written, all stage `m16rw`'s, against 38,450 measured,
    and 1,350 D1 rows. The figure settled 57 minutes after the last write (Findings).
  - **Cleanup.** `destroy` deleted the 6 resources, `nuke --stage m16rw` found nothing, and no
    resource remains under `bank-m16rw-`.
- **Day 4 on the account**, 2026-12-23 (UTC), run 6, on `main`'s M19, M20 and 0.1.1 merged into this
  branch. The gate read 0 rows written at 04:29.
  - **Rehearsed again** on the merged code (stage `y16bf`): 47,198 billed rows against 47,234
    before the merge.
  - **Run 6, stage `m16bf`.** The base build, with archive 4 and 5, took phase one: 23 accounts of
    7 owners and 3 rounds, in 3.2 s.
  - **The listing** showed no object for 4 minutes after the last write, 20 at 04:41, and settled
    at 397 at 04:49, 13 minutes after it. A seed 8 s after the writes touched 0. Two seeds of the
    settled listing each touched 163 and found that 234 had stored nothing: by count, the
    directory leaves with no account, which answered a pass `empty` and wrote no row.
  - **The backfill.** The `late-consumers` build changed the API Worker alone. One
    `backfill start view/OwnerActivity --wait` completed in 4.4 s and caught up all four late
    consumers, each on 276 events from 23 accounts: the merged view in two passes (2.1 s and
    2.4 s), `AccountTotals`, `Movements` and `Audit` in one each (1.1 s to 1.2 s).
  - **Phase two** passed at its first check: every key of every late consumer equals a replay of
    the stored history (277 events), `Audit`'s entries at the recorder included.
  - **Rows**: 44,964 Durable Object rows written, all stage `m16bf`'s, and 1,451 D1 rows. Phase
    one wrote 27,191, the seeds 0, the backfill 17,692 and phase two 81. The rehearsal measured
    44,758 rows and 2,440 alarms, which this figure seems to leave out (Findings). Both
    groupings agreed 5 minutes after the last write and held for ten reads.
  - **Rows per backfilled event**, from the rehearsal's exact counts, alarms included. An
    account writes 6.75 to send an event to one consumer. `AccountTotals`' keys write 8.25 to take
    it (the stream path, 15.0 in all) and `OwnerActivity`'s 13.2 (the merge path, 20.0). `Audit`'s
    recorder writes 4. The directory's walk (3,749) and the four runs (571) do not grow with the
    events. The tail caught 69 of about 890 calls in the backfill, too few to measure from.
  - **Cleanup.** `destroy` deleted the 6 resources, `nuke --stage m16bf` found nothing, and no
    resource remains under any prefix of the four days.
- **The merged code, offline and under `wrangler dev`**: the workspace's tests, the sealed-notes
  stories, the three Postgres suites and every clippy CI runs; the conformance suite over HTTP (7
  tests, 95.5 s) and under chaos (108.5 s, `GESTA_PATIENCE=400`); the bank's five suites (28
  tests) and the state Worker's (4). No line reports a missing table.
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
- **Mutation checks** of a rewrite run's walk, against `gesta-memory/tests/close/mod.rs`:
  - rewrite runs skip empty children again:
    `a_run_waits_for_an_instance_whose_leaf_has_not_announced_it_yet` fails, and so does the
    explorer's `no_schedule_of_a_run_misses_an_instance_written_before_it`;
  - an empty answer not recorded as missed: 3 fail, among them
    `an_instance_listed_late_at_a_leaf_that_answered_empty_is_rewritten`;
  - a pass still waited for not sent again:
    `an_announcement_that_overtakes_an_empty_answer_gets_the_pass_again` fails;
  - a node that split hands a listing down without the passes it recorded:
    `an_instance_listed_late_below_a_node_that_split_since_the_pass_is_rewritten` fails, and so does
    the explorer's `no_schedule_of_a_run_racing_a_split_misses_an_instance`;
  - passes of closed runs sent too:
    `a_listing_racing_close_is_rewritten_exactly_if_it_won_at_the_leaf` fails.
- **Mutation checks** of day 1's fixes, the same way:
  - `wss` given no connector, as before: `every_wss_watch_shares_one_tls_config` fails;
  - `Memory::upgrade` dropping a hosted object's sockets again:
    `a_deploy_keeps_sockets_and_each_hears_the_new_revision` fails (the socket closed with 1006);
  - the explorer's rollout step dropping them again:
    `watchers_keep_their_sockets_through_a_rollout_under_every_schedule` fails on its default
    schedule (the total's watch ends at 1.2);
  - the watch oracle reading the point first, in a transaction that commits: the same scenario
    fails, on the frames at 1.3 and 2.3 (below).

Findings:

- **The account's rows seem to leave alarms out.** Cloudflare bills each `setAlarm` as a row
  written, so the measured figures count one for each. Day 4's rehearsal measured 44,758 rows
  and 2,440 alarms, and the account showed 44,964. The recorder, which sets no alarm, matched
  exactly in each phase (1,114, 1,104 and 8). Day 3's rehearsal measured 36,425 rows and 2,025
  alarms, and the account showed 35,755. Cloudflare's docs do not say what `rowsWritten` counts,
  so this is inferred. A gate read from `usage` may be about 5% low.
- **An integer JavaScript cannot hold.** Discovery asked for every entry of a lane with `id <=
  i64::MAX`. A Durable Object's SQL takes JavaScript numbers, so the bound was rounded, and
  worker-rs logged a warning at every step of a backfill: 207 in a rehearsal, 27 in day 4's
  tail. The comparison still held, and nothing stored the value. The bound is now 2^53 - 1.
  Memory binds any `i64` and hid it, so its connection now refuses an integer past 2^53 - 1: 16
  of the 28 backfill tests failed on the old bound. Made after `m16bf` was deployed, the fix ran
  under `wrangler dev` only: run 6 again, with no warning and 47,099 billed rows.
- **Merging two schema changes conflicts where git sees none.** `main` released versions 10 and
  11 while this branch used 10 for the walk's columns, which became 12. Three conflicts lay
  outside git's markers:
  - A node replayed a closed rewrite run's pass to a child it had skipped. The run's input was
    gone, so the pass read it as null. Replays now leave closed runs out.
  - A vault inventory took an aggregate with no key table for a damaged one. From version 12 it
    is an aggregate that never sealed anything.
  - M19's maintenance path opened an uncounted connection, so the row log missed what vault
    rotation wrote: 146 rows of the conformance suite.
- **A deployed stage's backoff outlasts the Feed test's wait.** The stop test waits for a
  refused entry to stop its lane. `dev` retries in 20 ms to 500 ms, about 25 s to stop; a
  deployed stage keeps the defaults, 1 s doubling to 5 minutes over 10 attempts: 511 s. The
  suite waited 60 s, so it failed on the account while the lane carried on and stopped 514.7 s
  in. Its patience now defaults to 600 s for a bank that is not local, so AGENTS.md's rung 3
  passes it unchanged.
- **Hyperdrive deletes a config a Worker still binds.** The fake refused that delete with 400
  `[2018]` and answered a missing config with `[2007]`. The account deletes it, and answers 404
  `[2006]`. The provider reads only the 404, and a destroy deletes the binding Worker first, so
  nothing changed but the fake. The live test printed each config's id; it prints its name now.
- **A disabled Neon endpoint is reached and refused, not unreachable.** Neon's free plan has no
  IP allow list, and a connection wakes a suspended compute. Neon's API disables an endpoint,
  and Hyperdrive then relays SQLSTATE `28000`, an authorization class. The lane spends no
  attempt on it, because gesta sorts errors by when they happen: anything before the connection
  opens is unreachable, whatever its class. Cloudflare's Neon guide asks for the direct
  connection string; the Postgres guide now says so.
- **`bank-ops` needs a stage that made its own key.** The bank publishes `access_key` only when
  a sealed stage generated it, as the stack references page says. Run 4's plan deployed
  `m16st` unsealed with `.env`'s key. The run sealed the stage and let it generate a key; the
  plan now says how.
- **A moved marker outlives the store it names.** `state migrate` leaves the old store a marker,
  which refuses runs and names the new store, and the keyring. After `state destroy` of the new
  store, the marker names nothing, and a `nuke` against the old store is refused. The leftovers
  check stands in for it.
- **gesta-client built a TLS config for every socket.** Given no connector, tokio-tungstenite's
  `connect_async` builds a rustls config per connection, and reads the platform's root
  certificates for it: 150 roots, 105 ms on macOS. It reads them on the caller's runtime, after
  TCP connects and before the ClientHello. A `#[tokio::test]` runtime has one thread, so 200
  watches opened at once spent about 21 s in those reads while their connections waited
  mid-handshake, and Cloudflare closed most of them. A probe against `m16w` opened 65 of 200 in
  167 s that way: 108 failed with `tls handshake eof`, 19 timed out, 4 were reset and 4 closed
  without `close_notify`. With one config built once, it opened 200 of 200 in 4.4 s. Every
  `wss` watch now shares one config, built at the first; `every_wss_watch_shares_one_tls_config`
  fails with the connector taken away. `wrangler dev` serves `ws`, which never reached the TLS
  branch.
- **Fresh Durable Object figures from the Analytics API disagree.** Within one request, six
  equivalent queries of `durableObjectsPeriodicGroups` (grouped by namespace, date, five minutes
  or hour; at most 1,000 or 10,000 groups) answered from 0 to 18,252 rows written, and a query
  that answered 3,979 answered no groups a minute later. `usage` read 0 for 20 minutes after the
  runs wrote. All six agreed, at 66,620, about 15 minutes after the last write. D1's figure held
  from its first read. A gate read while a day's writes are fresh can read low, so it is read
  before the day's first run, or after an hour with no writes. On day 3 the last write was at
  03:15. Grouped by time, the rows held at 23,359 from 03:42 to 04:09, ten reads in a row, and
  grouped by namespace they moved between 31,434 and 35,755. Both answered 35,755 from 04:12 on.
  So two equal reads prove nothing: a figure is settled once both groupings agree. `usage`
  groups by namespace, and now says the analytics trail by up to an hour.
- **Deleting a stage erases its Durable Object rows from the analytics.** `m16rw` was destroyed at
  04:22 on day 3. Its 35,755 rows were still reported at 04:38, and at 05:23 both groupings
  answered 0, in five reads. Days 1 and 2, whose stages are gone too, also read 0. D1's rows and
  the Workers' requests for all three days remain. So `usage` can read 0 on a day that has used
  much of the limit, and a gate read after a destroy would let a second run past it. `usage`, its
  guide and the plan's gate now say to add those rows by hand. Whether Cloudflare's daily limit
  still counts them was not tested; assume it does. A stage's rows are read before its destroy,
  or never.
- **Memory dropped sockets at a deploy; Cloudflare keeps them.** `Memory::upgrade`, and the
  explorer's rollout step, dropped every socket with 1006, "as a Worker reload drops hibernated
  sockets". That is what `wrangler dev` does. On the account a deploy restarts each object, and
  the new instance takes over its sockets. Memory now keeps them for every object the new build
  hosts, and drops only an orphan's. `state_push` compares a socket's cursor with the point,
  revision included, so a socket that outlives a refold hears the new revision:
  `a_deploy_keeps_sockets_and_each_hears_the_new_revision`. The reconnect after a drop keeps its
  own test, `a_watcher_back_on_a_new_revision_hears_it_whatever_its_version`, which drops the
  socket by hand. The close-code tables no longer give an update as 1001's cause.
- **The watch oracle refolded what it observed.** After each transaction of a watched object,
  memory records the state at its point, the oracle state frames are checked against. It read
  the point, then the state, in a transaction that committed. A read of a view the new build
  must refold refolds it inline, so the oracle refolded the key itself, and filed the new
  revision's state under the old revision's point. The rollout scenario found it at once: the
  total took a delivery on the old build (1.3, correct), then the new build, and the oracle
  recorded `[16,3]` at 1.3 and never recorded 2.3. The oracle now reads the state, then the
  point, and rolls its read back. No watched object had ever run a new build over a stored old
  revision: every socket dropped at an upgrade.
- **The redeploy test waits out its window on the account.** It deposits every 2 s until each
  watch sees a close that is not its maximum age's. None comes on the account, so it ran its
  600 s and made 282 deposits. It now says so when it ends. The objects restarted 41 s in, so
  120 s is enough there.
- **A node that records a pass must report through its outbox.** As first built, an inner node
  whose children were all skipped recorded the pass and answered `empty` in the delivery's reply.
  A lost acknowledgement lost the answer. The redelivered pass found the pass recorded and
  answered `Duplicate`, so the parent waited forever. The conformance suite under faults found it:
  a merged view's `go` pass never finished. Only a leaf that writes nothing answers in its reply
  now; it computes the same answer on every redelivery. The directory's explorers in memory had
  no tree where every child of a node was skipped.

- **A rewrite run could complete without an instance.** Found by review of the pull request, not by a
  run. As first built, a rewrite run skipped empty children as a backfill does. An instance listed at
  a leaf whose `Occupied` was still on its way was missed: the run read `complete` with 0 sources,
  and closing it then lost the instance for good. A backfill's instance joins the run by itself. A
  rewrite's has only the pass. Tests of the fix found two gaps that 0.1.1 has as well. It misses an
  old instance whose listing reaches a leaf after the leaf answered `empty`. It misses one listed
  after its leaf split, if the leaf served the pass before the split: the new child never saw it. All
  three are fixed. The fixes ran in memory and under `wrangler dev`, not on the account.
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

Decisions and deviations:

- **Measured first, then observed.** A run's rows are measured under `dev` and read with `usage`
  after. A day's runs stay at or under 50,000 measured rows, half the limit. Day 1's 66,620 used the
  margin.
- **The schema's cost was cut before any run** (chosen with the user). The spec had ruled out
  changing what the runtime writes. The base suites then measured about 165,000 rows, most of them
  tables no object used. Tables by group were chosen over tables by kind alone and over `WITHOUT
  ROWID` tables.
- **The directory's cost came next** (chosen with the user): skip empty children and wait in a mask,
  over skipping alone and over one outbox row a pass; and replay a skipped pass only for an instance
  first written no later than `max_drift` after the pass began.
- **Smaller runs than planned.** `BANK_BACKFILL_OWNERS=7` gave 23 accounts where the plan had about
  50, and run 5 took 10 accounts with notes, not 25. `moves` ran on run 4's stage, not run 2's.
- **`main` was merged before run 6**, so M8's backfill ran on M19's and M20's code. Runs 1 to 5 ran
  before it.

Known limits:

- What a repeated `transferred` tombstone answers after its commit is still unknown (M17).
- M20's outage reports and `rewrite close`, and M21's published crates, have not run on the real
  account.
- `usage` leaves out stages destroyed since and, it seems, alarms. Whether Cloudflare's daily limit
  counts a destroyed stage's rows was not tested.
- The row log is exact in its totals. It attributes rows to an entry point approximately when calls
  interleave.
- An `Occupied` message dead-lettered at the parent leaves its leaf skipped by later backfill walks.
- Objects at schema 12 refuse older code, as after every bump: no rollback, and no gradual
  deployment across it.
- Backfill at the scale M8 planned, about 2,000 accounts, waits for a paid plan.
