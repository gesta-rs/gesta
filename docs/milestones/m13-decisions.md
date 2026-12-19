# M13: Multi-aggregate decisions (2PC) with atomic visibility

✅ Done 2026-12-15.
Spec: `docs/superpowers/specs/2026-12-14-m13-decisions-design.md` (approved 2026-12-14).

*Why.* A rule over several instances' state ("both accounts are open, and the payer can pay") had
nowhere to live. An aggregate decides alone, and a policy or a saga commits each step on its own, so
a view fed by both sides showed the money in flight between them.

What shipped:
- **`Decision`** (`gesta_core::decision`): `NAME`, `type Command`, `involves(&command, &mut
  Involves)`, `decide(&Reads, &command, &DecisionCx) -> Result<Records, Rejection>` and
  `reply(&Reads, &command)`.
  - `involves` names instances of any hosted aggregate type; naming one twice names it once.
  - `Reads::state::<A>(id)` is `None` only for an instance not involved. One never written reads
    as `initial()` at version 0, so a decision can create it.
  - Registered with `.decision::<D>(|d| d.reads::<A>())`. The builder refuses a decision that
    reads nothing, one that reads a type the model does not host, and two decisions with one name.
  - A decision records events and nothing else: no state, timers or forgets.
- **The protocol** (`gesta_host::decision`), primary-driven. Schema v7 adds
  `gesta_decisions` (the primary's attempts), `gesta_intents` (a participant's prepared
  part) and `gesta_grouped`, plus an attempt counter, a receipt's `parts` and each event's
  `decision`.
  - The primary is the involved instance whose name sorts first. An attempt `tx` is its name and
    a counter, never reused.
  - Steps: read each participant, decide, hold (one transaction at the primary), prepare each
    participant (its version unchanged, under its storage budget), commit at the primary (the
    commit point), deliver each outcome in lane `decide:{participant}`, forget once all are
    acknowledged.
  - A held instance refuses commands and other attempts at once: `Held`, 503, `Retry-After: 1`.
    An attempt that meets one lets go of everything, pauses (10 ms doubling to 250 ms) and tries
    again, up to `decide_attempts` (8), then answers `Contended`. A request that ends after the
    hold answers `Pending`.
  - No clock decides. The primary's `decide` job finishes an attempt `finish_after` (1 s) after
    its hold. A participant whose intent is older than `hold_timeout` (10 s,
    `GESTA_HOLD_TIMEOUT_MS`) asks the primary from its `ask` job. Outcome lanes are never
    dead-lettered.
  - Every event is stamped at the hold, after every clock the reads returned, and carries the
    hold's `at`. `EventMeta::stamp` gives each event of a decision the decision's last stamp, so
    policies, timers, parking and the merge place the decision at one point.
- **Groups.** At the hold, the primary routes every part as each participant will. Each ordered
  view key that two or more of the decision's events reach gets a group, carried beside the
  marks. The key parks the members until all are there and their causes applied, then applies
  them in one transaction, in `(stamp, stream, seq)` order. Groups have no park timeout. A member
  dead-lettered on its way dead-letters the rest at the key. The receipt's token marks every
  member at every key.
- **The merge.** A decision's events at a merging key count as one entry at its last stamp,
  applied once every part's feed has its member buffered or is past it.
- **Senders.**
  - Clients: `Domain::decision(&DecideRequest)` and the typed `DomainExt::decide::<D>(&command,
    command_id)`, a builder (`SendDecision`) awaited for `Sent<C>`.
  - Policies: `Effects::decide::<D>`, declared with `.decides::<D>()`.
  - Sagas: `Steps::decide::<D>`, heard by `#[reply(decision = D)]` and `#[rejected(decision = D)]`.
  - The model's own decisions carry reserved ids and skip client ingress. One waiting on `Held`
    or `Pending` is deferred in its lane without counting an attempt.
- **Platforms.**
  - Memory: `Memory::decide`; `World::decide` and `World::decide_once` in the explorer, whose
    `decide` and `ask` job calls are background steps; `Story::decide` and `Story::decide_as`,
    which journal every part (`Origin::Decision`).
  - Cloudflare: the object routes `/decide`, `/decision/read`, `/prepare` and `/outcome`; the
    alarm runs the `decide` and `ask` jobs; the router serves `POST /decide/{decision}`.
    `gesta-client`'s `Http` and the Worker's `Client` send decisions.
- **Conformance.** `fixture::settle`: a `Settle` decision, a `Settler` policy and an `Escrow` saga.
  4 new scenarios, 30 in all.
- **The bank.** `MoveMoney`, decided by `Move` (reply `Moved`, rejection `SameAccount`), beside
  M8's `Transfers` policy and M10's `Payment` saga. `TransferredOut.moved` marks a move's half, and
  `Transfers` skips it. `OwnerBalance` sums an owner's accounts. Stories (8), a search, and an e2e
  suite through `gesta-client` (4).
- **Docs.** New pages: concepts/decisions, how-it-works/two-phase-commit,
  guides/choosing-a-process and tutorial/decisions. Updated: views, policies, sagas and ordering;
  causal parking, crash safety, consistency tokens and the object protocol (now schema v7); the
  clients, conformance, stories and exploring guides; limits and status codes; the generated
  configuration and HTTP references; the model and personal-data tutorials; AGENTS.md (Decision,
  primary, participant, intent, group).

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates,
  bank-worker with and without `late-consumers`) are clean. `cargo test --workspace`: 796 passed,
  53 ignored, in 25 min 29 s. The site builds: 85 pages, every internal link valid, rustdoc for 11
  crates.
  - New suites: `gesta-memory`'s decisions (24 tests), groups (10) and senders (5); the bank's
    move stories (8); 14 unit tests in `gesta_core::decision`.
  - Crashing before and after every step of a decision over two instances, and over three,
    converges to the uncrashed result.
  - The explorer (debug):

    | Search | Schedules | Time |
    |---|---|---|
    | two decisions sharing an instance, one fault and one crash | 2,439 (49 pruned), up to 29 steps | 44.8 s |
    | three instances racing a command, one fault and one crash | 7,465 (301 pruned), up to 36 steps | 133.4 s |
    | a backfill over decisions | 148 (363 pruned, 30 walks), up to 179 steps | 33.5 s |
    | groups read after every step, one fault | 2,491 (231 pruned), up to 39 steps | 139.5 s |
    | a policy's decision racing a client's | 55 (3 pruned), up to 37 steps | 2.6 s |
    | the bank: two moves among Ann's three accounts | 128 (47 pruned), up to 37 steps | 11.6 s |
    | the same, with one fault (`EXPLORE_FAULTS=1`) | 4,730 (240 pruned), up to 44 steps | 337.3 s |

    Invariants after every step: each intent names an attempt that is held or whose outcome is on
    its way; no read of a key shows part of a decision; Ann's balance equals what she holds.
  - Mutation checks, every file restored with a fresh modification time:

    | Mutation | Caught by |
    |---|---|
    | a prepare not checking the version | `a_participant_whose_version_moved_since_the_read_aborts_the_attempt_and_a_resend_retries` |
    | an outcome lane that dead-letters | `an_outcome_lane_is_retried_for_as_long_as_it_takes_and_never_dead_lettered` |
    | a held instance accepting a command | `a_held_instance_refuses_commands_reads_and_prepares_with_a_retryable_503` |
    | a participant applying its intent without the primary's commit (on an abort) | `crashes_before_and_after_every_step_converge_to_the_uncrashed_result` |
    | a view key applying a member as it arrives | 2 group stories; in the bank, `an_owners_balance_never_shows_part_of_a_move`, and the bank's search in its first schedule (0.09 s) |
    | the merge treating a decision's events as ordinary rows | `a_view_backfilled_over_decisions_applies_each_as_one_entry_under_every_schedule` (its default schedule) |
    | the merge taking an entry before every part's feed is past it | the same search, once the source's part held two events: it first survived, since one event per part never splits a page |
    | an abort after the commit point telling participants "aborted" | `an_abort_after_the_commit_point_changes_nothing` |
    | `/outcome` answering a forgotten attempt as committed | `an_intent_whose_primary_does_not_keep_its_attempt_is_let_go_when_it_asks` |
    | the attempt forgotten at the commit, before every acknowledgement | 6 tests, both decision searches among them |
    | a pending decision's delivery not deferred | the senders search's invariant, once it checked the policy's and the saga's own dead letters: it first survived, checking only the pots |
    | the model's decisions admitted as a client's (`~` ids refused) | all 5 senders tests |
    | a decision's outcome staged under the decision's name, not its command's | both saga outcome tests |
    | a policy's decision id without the event's seq | `a_policys_decision_is_sent_to_the_instance_whose_name_sorts_first` |
    | a token without the participants' marks | `a_read_after_a_decisions_token_waits_at_a_key_only_a_participants_part_reaches`, added after it first survived: the older test read the group's key first, and memory's read settles while it waits |
    | a participant refusing its decided part past `max_commit_bytes` | `a_participants_part_is_recorded_past_the_commit_cap_with_a_warning` |
    | the bank's `Transfers` answering a move's `TransferredOut` | 5 move stories (a second `TransferredIn`) |
    | a story not journaling a decision's parts | all 3 story tests in `decisions.rs` |
- **Under `wrangler dev`.**
  - Conformance (30 scenarios), 4 HTTP tests: 31.9 s at step 6 and 32.4 s after step 7's host
    changes. With 30% failed deliveries and 30% lost acks, 3/3 runs at each (33 to 39 s). The only
    dead letters were the fixture's deliberate stuck causes, one per run.
  - The bank under `bank-infra dev`, calm: base 7/7 in 2.9 s, payments 6/6 in 24.0 s, sealing 4/4 in
    7.2 s and moves 4/4 in 9.2 s. 24 moves among one owner's 4 accounts ran in 295 ms, while 51
    reads of the owner's balance each read the whole sum.
  - Under chaos, three runs of the four suites at the default 20 s patience: two passed whole, the
    third failed twice. A sealing timeline wait took 21.3 s; that test passed 4/4 alone. The move
    test summed the accounts' own states right after the receipts, which a participant that has not
    yet heard its outcome reads short. The test now waits for each account's final balance, and
    concepts/decisions says why.
  - Under chaos with `BANK_PATIENCE_SECS=60` after the fix: 3/3 runs of all four suites. Moves alone,
    3/3: 186 to 947 reads while 24 moves ran (0.4 to 1.7 s), each whole. The Worker's log showed no
    dead letters, panics, overdue parks or oversized parts.
- **Real account** (stage `m13`, sealed under a new state key; the bank generated its access key and
  its vault root):
  1. `deploy`: 7 creates in 24 s, build included. A request without the key gets 401.
  2. The bank's e2e: base 7/7 in 7.1 s, sealing 4/4 in 3.2 s, payments 6/6 in 22.3 s (4 payments in
     the ring, 5 stranded) and moves 4/4 in 7.8 s.
  3. Moves twice more, 3 runs in all: 116, 122 and 91 reads of the owner's balance while 24 moves
     ran (3.0 to 4.6 s), each whole.
  4. `unprotect archive`, then `destroy`: 7 deletes in 24 s. Nothing with the `bank-m13-` prefix
     remains in scripts, D1 databases, queues, R2 buckets or Durable Object namespaces.

Decisions and deviations:
- **Chosen with the user:** a third way to move money beside the transfer and the payment; clients,
  policies and sagas all send decisions; a held instance refuses at once, retryably; a
  primary-driven protocol; a view key waits for the group.
- **The outcome is `Message::Decided { tx, committed }`** in lane `decide:{participant}`, not
  `~decide:`: `~` lanes are local, and the drain never plans them.
- **`gesta_decisions.waiting` counts** the unacknowledged outcomes, instead of listing them:
  outcomes are never dead-lettered, so each is delivered once.
- **Groups live in `gesta_grouped`**, not in a column of `gesta_parked`: the v4 upgrade
  creates `gesta_parked`, so an `ALTER` of it at v7 would fail on objects older than v4.
- **`Group` carries no stamp.** `EventMeta::stamp` gives every event of a decision its last stamp.
  Without it, a policy reacting to a member was stamped before the decision's last part, and a
  participant's next event could sort before its own member in a merge.
- **The hold takes the reads as optional.** A participant held by this very decision, awaiting its
  outcome, no longer hides a stored receipt from a resend; the resend spun to `Contended` before.
- **A participant keeps a receipt only if its command id is free there**, and records a decided
  part past `max_commit_bytes`: it must not refuse what was decided. The Worker logs a warning, and
  memory journals `OversizedParts`.
- **Saga handlers name a decision with `decision = D`**: the macro cannot tell an aggregate's path
  from a decision's. A decision's outcome is keyed by its command's name.
- **`Pending` defers** (`HELD_RETRY`), for clients too.
- **`Domain::decision` is the untyped call** and `DomainExt::decide` the typed one: `decide` in both
  traits was ambiguous, and `Memory` has an inherent `decide`.
- **`HostError::Answered`** passes a participant's own error on with its status (a refold's 503, a
  full object's 507).
- **The reply is `Moved { from: u64, to: u64 }`**: balances are `u64`. The spec had `i64`.
- **`TransferredOut.moved`.** A move records a transfer's events, so the `Transfers` policy would
  credit the payee twice. The flag is left out when `false`, so stored transfers read the same.
- **Searches stay small by default.** The bank's search runs without a fault (11.6 s);
  `EXPLORE_FAULTS=1` adds one (337.3 s). The decision searches in `gesta-memory` fault the same
  steps. The live-groups and senders searches use a one-node directory and no crash.

Findings:
- **Two bugs in `release_parked`** (`gesta-host/src/object/park.rs`), found by the racing
  conformance scenario in memory:
  1. A pass read the parked heads once. Releasing a group unparked its other members, which stayed
     in the pass's list, and one reached later was applied again. The inbox's `UNIQUE(source, seq)`
     rolled the delivery back until it was dead-lettered, and the key waited on its group forever.
     A head no longer parked is now skipped.
     `a_group_completed_out_of_order_behind_another_is_applied_once` applied 7, not 3, before.
  2. The release job's deadline counted rows parked behind a group member, which time never
     releases. Past the park timeout it re-armed in the past and spun: `NotSettling` in memory, an
     alarm loop in a Worker. Only heads that are not members set the deadline now.
     `an_event_parked_behind_a_waiting_group_waits_with_it_past_the_park_timeout` covers it.
- **A member applied by a merge** counts as present at release. Otherwise a live member arriving
  after the merge applied its siblings parked forever.
- **Segment rows leave out a trailing NULL `decision`**, so a pending segment planned before the
  upgrade rebuilds to the same bytes.
- **The oversized-part warning was counted and then dropped**, on both platforms. Checking how the
  Worker logs dead letters, before the chaos run, showed the count taken and never reported. A
  test now records a part past the cap, and the Worker logs it.
- **A participant's own state lags its receipt.** The receipt answers at the primary's commit, and
  a participant records its part when the outcome reaches it, usually one delivery later. The
  bank's e2e read the accounts right after the receipts and, under chaos, once found a sum short.
  An ordered view key never shows part of a decision, and a read after the token waits for every
  part.

Known limits:
- Policies, sagas, `unordered()` views, D1 projections and queues see each part on its own.
- A decision committed while discovery passes its instances, one part found in history and another
  delivered live, can show in parts at a merging key.
- Two keys can be at different points between reads: a view shows a decision whole at each key,
  not across keys.
- A busy instance makes decisions contend: each attempt holds every instance it involves.
- A participant's own state, read right after the receipt, can show it before the decision.
