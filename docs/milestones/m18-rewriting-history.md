# M18: Rewriting history

✅ Done 2026-12-17.
Split out of M12 (decided 2026-12-14). Spec: `docs/superpowers/specs/2026-12-16-m18-rewriting-history-design.md`
(approved 2026-12-16).

*Why.* An event is stored forever and copied into inboxes, outboxes, archive segments and D1 rows.
M12 sealed what is stored from then on; what was stored before it, or stored plain by mistake, stayed
plain in every copy. And an aggregate instance could not be deleted.

What shipped:
- **The definition** (`gesta_core::rewrite`). `Rewrite` (`NAME`, `Of`, `Input`, `rewrite(&Stored,
  &input) -> Rewritten`), pure like `decide`. `Stored` gives the stored row (`kind`, `rev`, meta,
  `payload()` as stored) and the event through the upcasters (`event()`). `Rewritten::{Keep,
  Replace(event), Drop}`. A replacement is stored at its kind's current revision; one equal to the
  row leaves it untouched, so a second run changes nothing.
  - A **dropped event** keeps its `seq` and meta: kind `$gesta:dropped` (`DROPPED_KIND`), revision 0,
    payload `null`. Folds, consumers and `WatcherExt::next_events` skip it.
  - A replacement must reach the view keys its event reached, or the rewrite fails at it with
    `RewriteMovesEvent`.
  - `.deletable()` allows the built-in `$delete` (`DELETE_REWRITE`).
  - `ModelBuilder::rewrite::<R>()`. The model refuses two rewrites of one name, one of an aggregate it
    does not host, and a projection of a rewritable or deletable aggregate without a `RewriteOf`
    handler (`.of::<A>().rewrites::<A>()`).
- **The instance.** Schema v8: `gesta_meta.floor` and `.rewrites`, and twelve tables
  (`gesta_rewrites`, `gesta_rewrite_changes`, `gesta_rewrite_reached`, `gesta_garbage`,
  `gesta_segment_sources`, `gesta_rewrite_pending`, `gesta_rewrite_heard`, `gesta_feed_rewrites`,
  `gesta_rewrite_pass`, `gesta_rewritten_at`, and the runs' `gesta_run_input` and
  `gesta_run_failed`).
  - Accepting: `404` for a rewrite the model lacks for the aggregate, or `$delete` of one not
    `.deletable()` (`Model::can_rewrite`, checked by every front before the instance); `400` for bad
    input or a `~` id; `409 RewriteIdReused`; `503 Held`, `Refolding` or `Rewriting`. An instance
    never written is done at once, with no storage created.
  - The hold, `waiting` → `running` → `copies` → `refold` → `done` or `failed`: commands, records,
    prepares and decisions' holds and reads answer `503 Rewriting` (`Retry-After: 5`, deferred
    without counting an attempt); the drain holds back the instance's `Event` and `Project`
    deliveries, and other lanes move; `/pull` answers `503`; reads answer the old state until the
    swap. Archiving plans only rows at or below the cursor.
  - Steps on the alarm: an archived segment (fetch, keys, the next generation's put, then one
    transaction swapping it into `gesta_segments`, queueing the old key as garbage, staging notices);
    a page of up to `segment_rows` local rows; copies (held rows, outbox, dead letters; `Project`
    messages projected again); the refold, keeping `state_rev`; done. A history and copies of one
    page each run inside the request.
  - Generations: `{log}-{first:020}-{last:020}.g{n}.jsonl`, unchanged lines copied byte for byte.
    `Archive::delete`; the `garbage` job removes a row only once the archive confirms.
  - Delete: pages read, not rewritten; the last transaction removes every row and segment (keys
    queued as garbage), receipts and `~timer:` lanes, tombstones `o:{name}`, resets the state, sets
    the floor. The reader answers positions at or below the floor as dropped events.
  - Failure: `422 RewriteFailed { error, changed }`; a handler that panics in a background step ends
    the rewrite failed; copies and the refold still run if anything changed.
  - Rows are pruned with receipts, after the retention window.
- **The copies.** `Message::Rewritten { source, rewrite, ordinal, entries, dropped_through, done }`
  in each view key's lane, to the keys the old versions reached, only for events the route was sent
  (a live or holding route up to its `seq`, a lagging one up to its `through`); split to fit
  `max_message_bytes`.
  - The key patches its inbox, parked, merge and dead-letter rows in one transaction; archived
    entries become pending against the segments the index names (a pre-v8 segment is indexed when
    first read). Its pass rewrites those segments by generation, refolds into `gesta_rewrite_pass`
    while reads keep the old state, swaps, and records `gesta_rewritten_at`. A pass that panics
    gives up and keeps the state it had.
  - A merging key keeps each feed's last ordinal and drops a pull answer from before it.
  - Projections: `RewriteOf<A>::rewrite(old, new, sql)`, staged as `Message::RewriteProject`, fenced
    in D1 by `gesta_rewritten (projection, stream, seq, rewrite)`. A `Project` projected again
    carries the rewrite's id and writes its fence row, so exactly one of the two applies.
  - Tokens gain rewrite marks (`w`), counted in the 512. The point and state cursors gain
    `rewrites` (`{rev}.{version}.{rewrites}`; two parts read as 0).
- **Senders.** `Domain::rewrite_history`; `DomainExt::rewrite::<R>` and `delete::<A>`
  (`SendRewrite`, `.no_wait()`); `Effects::rewrite`/`delete` (`.rewrites::<R>()`, `.deletes::<A>()`,
  in the target's lane, `Running` deferred 5 s without an attempt); `Steps::rewrite`/`delete` with
  `#[reply(rewrite = R)]`, `#[rejected(rewrite = R)]`, `#[reply(delete = A)]`. `Router::rewrites(hook)`
  serves `POST /rewrite/…` and `POST /delete/…`; admin routes take no hook. `Http` sends them.
  Stories: `Story::rewrite`, `Story::delete`, `Then::then_history`. The explorer: `World::rewrite`,
  `delete`, `run_rewrite`; every rewrite step, archive write, read and delete is a background step.
- **Runs.** `{Model}.run:rewrite/{Rewrite}.{run}`, one pass down M8's directory; nodes keep the input
  for late listings, with when they served the pass; the run object keeps only the input's
  fingerprint (`Plan::kept`), and its status shows neither. Each instance rewrites under
  `~run:{Rewrite}.{run}` and reports when it ends. A late poke carries that time (`Control::Pass.served`),
  and an instance with no archived history whose first event came more than `max_drift` (60 s) after
  it reports done without being held: it was written after the run began.
  Status: instances reached, events changed, instances failed, the first 20 failures. `POST` and
  `GET /_gesta/rewrite/{rewrite}?run=`; `Memory::rewrite_run`, `Http::rewrite_run`. CLI: `rewrite
  start|status NAME [--run ID] [--input JSON|@FILE] [--wait]`; a complete run with failures exits 1.
- **Conformance.** 6 scenarios, 41 in all: a field cleared and resent, events dropped and refolded,
  a delete forgetting the own subject, a policy's delete, a saga's rewrite then delete, and a rewrite
  the aggregate lacks answering 404. An HTTP test of the router's rewrite routes.
- **The bank.** Deposits carry a `note`, stored plain in the base build. The `sealed-notes` build
  makes it `Sealed<String>` at revision 2 (upcaster `plain_note_v1`), and `SealNotes` seals the
  stored notes under each account's own subject. Migration 0005 adds `movements.note`; `Movements`
  and `Accounts` declare `RewriteOf<Account>` handlers. `Account` is `.deletable()`, and the Worker's
  hook allows deletes of accounts. `OwnerActivity`'s `REV` is 2 under `sealed-notes`. Stories, two
  searches, and an e2e suite in two phases (`tests/rewrites.rs`).
- **Docs.** New pages: concepts/rewriting-history, how-it-works/rewriting and
  guides/retrofitting-sealing. Updated: aggregates, views, projections, policies, sagas, live views,
  consistency tokens (concept and how it works), history and storage, revisions and upcasters, sealed
  values; the archive, crypto-shredding, object protocol (schema v8) and watching pages; the clients,
  stories, exploring, erasing and upgrading guides; the tutorial's model and revisions; limits and
  status codes; the generated HTTP and CLI references; AGENTS.md (Rewrite, dropped event, delete,
  floor, rewrite run, generation; the doctrine).


Results:
- **Offline.** `cargo fmt --check` and clippy (native; wasm for the five wasm crates; bank-worker with
  `late-consumers` and with `late-consumers,sealed-notes`; `bank-domain` and `bank-e2e` with
  `sealed-notes`) are clean. `cargo test --workspace`: 996 passed, 65 ignored, in 53 min 30 s; the
  bank's `sealed-notes` rewrite stories, 6 passed. The site builds: 93 pages, every internal link
  valid, rustdoc for 11 crates.
  - New suites: `gesta-memory`'s rewrites (94 tests); the bank's rewrite stories (6, and 6 more with
    `sealed-notes`); unit tests in `gesta_core::rewrite`, the archive's generations and the token's
    rewrite marks; client wire tests (4) and CLI tests (3).
  - Crash suites, every step crashed before and after: a rewrite over archived history with copies
    waiting, its view key's segment rewrite and refold included, 51 steps (102 runs); a delete, 51
    steps (102 runs). Each converges to the uncrashed result, with the same archive keys, no
    pending entries and nothing plain in any row.
  - Archive faults, 30% each of failed and lost puts, failed and corrupt gets, failed and lost
    deletes, 8 seeds: every run converges or waits.
  - The explorer:

    | Search | Schedules | Time |
    |---|---|---|
    | commands racing a rewrite of an archived ledger, a view and a projection | 1,397 (9 pruned, 30 walks), up to 95 steps | 57 s release, 158 s debug |
    | a decision racing a rewrite of its participant (both orders reached) | 2,230 (39 pruned), up to 61 steps | 65 s release, 171 s debug |
    | a backfill racing a rewrite | 89 (100 pruned, 60 walks), up to 66 steps | 5.7 s |
    | projection deliveries racing a rewrite, one fault | 281 (46 pruned, 40 walks), up to 20 steps | 6.4 s |
    | a projection backfilling while its source rewrites | 86 (83 pruned, 60 walks), up to 56 steps | 4.7 s |
    | a delete racing a client | 506 (238 pruned), up to 37 steps | 16.6 s debug |
    | a run racing new instances' listings, the new instance's clock 30 s ahead | 341 (400 pruned), up to 36 steps | 19.7 s debug |
    | the bank: a delete racing deposits to the owner's other account | 77 (422 pruned), up to 102 steps | 44.1 s debug |
    | the bank: a `SealNotes` run racing deposits | 151 (563 pruned), up to 150 steps | 70.1 s debug |

  - Mutation checks, every file restored with a fresh modification time. 131 mutations: 127 are
    caught, three survive by design, and one showed dead code.

    | Area | Mutations | Caught by |
    |---|---|---|
    | Accepting and ending (8) | a replacement reaching other view keys; the input kept once done; a resend ignoring its input; no state swap; changes not stored; never inline; a refold with nothing changed; changes kept after the end | 1 to 3 tests each |
    | Sealing replacements (6) | a forgotten own subject given a stored key; replacements not sealed; no keys fetched before an inline rewrite; a forgotten named subject refusing the rewrite; a discarded key's label; stored boxes refused | 1 test each (2 unit tests) |
    | The hold (9) | commands (twice), records, prepares or a primary's hold not refused; the drain holding back nothing, or every lane; the hold never re-arming the drain; the drain re-armed for held lanes | 1 to 8 tests each |
    | Archived segments (10) | archiving past the cursor; the old generation never queued; changed rows not replaced; the swap not recorded; no waiting; advancing without archiving; unchanged segments rewritten; a retried put under a fresh key; a failed put swapped in; the swap before the put | the crash and fault suites, 1 to 3 tests each |
    | Copies at the source (4) | held rows, outbox or dead letters skipped; a full page moving on | 1 to 2 tests each |
    | Failure (5) | a stop without copies or refold; a background panic propagated; a panic not recorded; an oversized replacement not stopping; a handler's error not stopping | 1 test each |
    | Delete (9) | receipts kept; timers kept; the own subject not forgotten (twice: host and conformance); segments not queued; the state not reset; no dropped entries below the floor; copies left; archiving during a delete | 1 to 3 tests each |
    | Pruning (3) | rewrite rows never pruned; rescheduled from receipts alone; an end scheduling no prune | `a_finished_rewrite_is_kept_for_the_retention_window_then_pruned` |
    | Notices and view keys (19) | inbox, parked, merge or dead rows not patched; no done notices; notices never staged; folded at the swap; covered without done; a notice not scheduling the pass; pages into live state; no replan of a pending segment; unindexed segments never pending; the swap settling changed rows; no pending stage; no lazy index; an old inbox generation never garbage; archived entries never pending; a notice never split; a notice to a lagging route that discovered the event | 1 to 4 tests each |
    | Deletes at keys (4) | local copies not dropped; the range never pended; dead letters not dropped; a drop never scheduling the pass | 1 to 2 tests each |
    | Tokens and watchers (6) | reads ignoring rewrite marks; no token at the end; covered marks never pruned; a pass scheduling no prune; the point without `rewrites`; cursors ignoring `rewrites` | 1 to 2 tests each |
    | Projections (8) | a handler batch without its fence row; a batch projected again without fence rows; a fence refusal not read as a duplicate; a handler batch for a dead-lettered `Project`; a handler batch whatever the cursor; a waiting batch not projected again; projected again without the rewrite's mark, or from the old version | 1 to 4 tests each, the backfilling search among them |
    | Senders (7) | `Running` counting an attempt, or delivered at once; a delete of an aggregate not deletable; an unregistered sent rewrite; an undeclared one sent; a saga's outcome keyed by the rewrite alone; `then_history` accepting anything | 1 to 3 tests each |
    | Runs (12) | a delivered rewrite run inline; run ids outside `~`; a late poke without the input; a node keeping no input; failures not reported up; an end settling no poke; a complete run begun again; a run's poke inline; a busy instance's pass counted as an attempt; the late-poke skip never taken, without the drift allowance, or ignoring archived history | 1 to 3 tests each, the racing search among them |
    | A run's input (5) | the run object keeping the input; the status showing its fingerprint; `kept()` keeping the input; a fingerprint ignoring the input; a begin compared with the plan unkept | `a_run_keeps_its_input_only_at_the_directory_nodes`, and the begin-again test for three |
    | The bank (12) | the ledger keeping no note, in either build; a handler not deleting the old row, or not projecting the new one; accounts not deletable; a deposit dropping its note; `SealNotes` keeping every event, or not registered; the upcaster keeping a plain note; a delta's sign flipped, or without its count | 1 to 2 stories each |

    Nine first survived and were caught once a test was strengthened or added: prepares not refused
    (a test now reads before the rewrite); the hold never re-arming the drain (the test checks
    `gesta_jobs`, since memory finds lanes without it); archiving past the cursor; archiving during
    a delete (the test watches the ledger's alarms alone); a fence refusal not read as a duplicate,
    and a handler batch for a dead-lettered `Project` (the tests check dead letters); a busy
    instance's pass counted as an attempt (the test drives the alarms by hand); the notice to a
    lagging route (`a_lagging_projection_hears_of_the_events_discovery_already_applied`); the
    late-poke skip ignoring archived history
    (`an_instance_listed_late_with_archived_history_is_rewritten_however_new_its_local_rows`). One
    showed a `HostError::Kit` arm in `stops()` was dead, and it is gone. Three survive by design: copies of
    another stream (an aggregate's outbox carries only its own events), the swap's generation check
    (a guard that matters only beside another bug) and `dropped_through` on every split notice
    (drops are idempotent).
- **Under `wrangler dev`.**
  - Conformance (41 scenarios), 6 HTTP tests: 6/6 in 54.2 s, and with 30% failed deliveries and 30%
    lost acks 3/3 runs (60.0, 45.9 and 46.6 s). The only dead letters were the fixture's deliberate
    stuck causes, one per run, and the only panics its deliberate ones. These ran before the
    late-poke fix; the bank's runs after it cover the fix over HTTP.
  - The bank under `bank-infra dev`, archive knobs 4 and 5, in two phases over one stage:
    1. The base build: 200 accounts with 8 notes each in 16.6 s, each past the archive threshold.
       The marker was in 1,000 Durable Object files, the D1 file and 1,000 R2 segments.
    2. The `sealed-notes` build over the same state: `SealNotes` run `n1` complete in 7.8 s (201
       instances reached, 1,600 events changed, none failed), then `seal_notes` and the delete, 2/2
       in 23.5 s. Every note reads back as a box that opens to its text: in history, archived
       segments, the view keys and D1.
    3. The other suites: base 7/7 in 2.7 s, payments 6/6 in 30.6 s, sealing 4/4 in 11.9 s, moves 4/4
       in 12.9 s and watch 6/6 in 15.6 s (after the late-poke fix; three failed before it).
  - The scan. A dump of every database's rows (1,893) finds the marker in none and the control, an
    account id, in 11; on the state before the run, the same scan finds the marker in 1,001. No R2
    object holds it. A raw search of the files still finds its bytes, in the 1,000 Durable Object
    files and the D1 file (Findings).
  - With 30% failed deliveries and 30% lost acks, a fresh stage: phase one, 200 accounts in 17.7 s,
    base 7/7, payments 6/6, sealing 4/4, moves 4/4 and watch 6/6. Phase two: `SealNotes` complete in
    11.6 s (300 reached, 1,600 changed, none failed), the delete, base 7/7, sealing 4/4, moves 4/4
    and watch 6/6. Payments failed 1 of 6 at first: an account opened 27 s after the pass took the
    rewrite and refused `Pay` with 503 `Rewriting` (Known limits); run again past the window, 6/6.
    No dead letters, panics or errors. The row scan (4,420 databases): marker 0, control 11; R2 0.
  - Local D1 refuses a duplicate fence row with "UNIQUE constraint failed:
    gesta_rewritten.projection, …", the text `is_rewritten_refusal` matches (the chaos stage holds
    1,606 fence rows). R2's `delete` succeeds for a missing key, as `Archive::delete` assumes.
- **Real account: not run.** M18 was merged before it. Still to run, on a day with Durable Object
  quota to spare (stage `m18`): deploy the base build with archive knobs 4 and 5, 50 accounts with
  notes, then the `sealed-notes` build, the `SealNotes` run and the delete; the other suites past
  the run's window; D1 and R2 scanned through the REST API for the marker; destroy, and nothing with
  the prefix left. It ran on 2026-12-22 with 10 accounts and passed: [M16's record](m16-real-account.md).

Decisions and deviations:
- **Chosen with the user:** one instance per rewrite, plus a run over a type; a delete per instance,
  never in a run; copies fixed in place at every consumer (not rebuilt, not overlaid).
- **The untyped call is `Domain::rewrite_history`**, since `DomainExt::rewrite` shares the name (as
  M13's `decision` and `decide`).
- **A run's instance id is `~run:{Rewrite}.{run}`**, not `~run:{run}`: runs of two rewrites under one
  name must not collide at an instance.
- **A new instance is not always rewritten.** The spec had an instance created after the run started
  rewritten too. Every leaf pokes every instance listed after it served a pass, for every pass it
  ever served, so each new account took the completed run's rewrite and refused its first commands.
  Now an instance written only after the pass, by more than `max_drift`, reports done without it.
- **Delivered rewrites never run inline** (policies, sagas, runs). Inline, a panicking handler
  answered 500 and the delivery retried until dead-lettered; in the background it fails the rewrite.
  A small delivered rewrite answers `Running` once (a 5 s deferral).
- **A background step that panics ends the rewrite failed**, in its own transaction after the
  rollback: a pure handler panics at every retry, and retrying would hold the instance for good.
- **No conformance scenario for a projection's handler**: the fixture has no D1. The memory suites
  and the bank cover it.
- **`OwnerActivity`'s `REV` bumps under `sealed-notes`**: its lines hold whole events, and the
  base build's state no longer decodes.
- **`gesta-client` re-exports** `RewriteResponse`, `RewriteReceipt`, `RunState`, `RunStatus`,
  `Revealed` and `RevealError`.
- **The bank's searches run without a fault by default.** `EXPLORE_FAULTS=1` adds one (the delete
  search: 236 s in release).
- **The plaintext check reads rows, not files.** The spec's scan searched the files for anything a
  rewrite sealed or dropped. SQLite keeps old bytes in unused page space (Findings), so the guide
  copies the stage and dumps each database's rows.

Findings:
- **SQLite keeps the bytes of deleted and replaced rows.** After the run, a raw search found the
  marker in every account's Durable Object file and in D1, while no row held it. SQLite leaves a row's
  old bytes in the page's unused space (`secure_delete` is off), including outbox rows delivered and
  deleted before the run began. A spike showed Durable Objects refuse `PRAGMA secure_delete`
  (reading it, `ON` and `FAST`) with `SQLITE_AUTH`, as they refuse `VACUUM`, and that a deleted row
  stays in the `-wal`. The docs say so, and that a value sealed at ingress never reaches a file.
- **A completed run held every new instance.** On the `sealed-notes` build, base, payments and
  watch each failed one test: a new account's second command, or its welcome bonus, met 503
  `Rewriting`. `an_instance_first_written_after_the_run_reached_its_leaf_is_not_rewritten` failed
  first, and passes with the `served` skip.
- **Memory and the Worker disagreed on a rewrite the aggregate lacks**: 400 from memory's
  `rewrite_history`, 404 over HTTP. Both fronts now ask `Model::can_rewrite`, and
  `a_rewrite_the_aggregate_lacks_is_not_found` checks it on both. Over HTTP the scenario first got
  403: the conformance Worker's hook, which runs before the model, allowed deletes of profiles only.
- **The commit's security review found a run's input kept for good** at the run object and at
  every directory node its pass reached, and returned by the run's status, while an instance blanks
  its own input when its rewrite ends. The run object now keeps a fingerprint in its place
  (`Plan::kept`), enough to refuse other input with 409, and its status shows neither;
  `a_run_keeps_its_input_only_at_the_directory_nodes` failed on the status first. The nodes still
  keep the input, for late listings (Known limits).
- **Two notes never reached the archive.** With 2 notes an account held 4 events, under
  `BANK_ARCHIVE_KEEP` 4 plus `BANK_SEGMENT_ROWS` 5, so no R2 object held a note to rewrite. The
  suite writes 8.

Known limits:
- Policies and sagas are not told, and a saga's state is not rewritten.
- Queue messages already sent, and receipts' replies until their retention ends, are out of reach.
- Durable Object point-in-time recovery and D1 Time Travel can restore old rows for 30 days, and
  the bytes of deleted and replaced rows stay in unused page space until SQLite reuses it.
- A rewrite cannot move an event between view keys, so personal data in a key stays there.
- An instance first written within `max_drift` (60 s) of a run's pass at its leaf is rewritten too,
  and refuses its first commands with a retryable 503 `Rewriting` while it is.
- A run's input stays at every directory node its pass reached, for as long as the node lives, so
  an instance listed late is rewritten with it. A run's input names no person.
