# M10: Durable timers, sagas, causal parking, and the async `Domain` client

✅ Done 2026-12-13.
Spec: `docs/superpowers/specs/2026-12-13-m10-timers-sagas-design.md` (approved 2026-12-13).

*Why.* A policy reacts to one event and never hears what became of the commands it sent, so a process of
several steps (pay, wait, retry, refund) had nowhere to live. Nothing could wake an object at a time. And each
(source, target) pair is its own lane, so a view fed by two aggregates could show an effect before its cause.

What shipped:
- **Lanes and local steps.** Schema v5 adds `gesta_outbox.lane`. A delivery's lane is its target. A timer's
  is `~timer:{key}`, one lane per timer, and a saga's outcome step's is `~local`. The drain never plans a local
  lane; the alarm runs them, one transaction each, after the drain and before background jobs, retried and
  dead-lettered like a delivery.
- **Timers.** `Steps::schedule(key, when)` and `Steps::cancel(key)` in sagas, `Effects::schedule::<A, C>(key,
  when, id, command)` and `Effects::cancel(key)` in policies, and `Cx::schedule_self(when, command)` in
  `decide` (`When::After(ms)` or `When::At(ms)`). A timer is a local row on
  the object that set it, so cancelling is exact; its id is derived, so a redelivery never schedules twice. A
  policy's timer moves its command into the target's lane when it fires. Settling never jumps to a timer:
  `Memory::advance`, `Story::wait` and `Then::wait` move the clock.
- **Sagas.** `{Model}.saga:{Name}/{key}`, declared with `#[saga(state = S)]` (`#[keys(A)]`, `#[start(A)]`,
  `#[on(A)]`, `#[reply(A)]`, `#[rejected(A)]`, `#[timeout]`) and registered with `.saga::<S>(S::wire)`.
  - Typed state in a `SagaRecord` envelope in `gesta_meta.state`, with checkpoints as a view keeps them.
  - The drain keeps each command's outcome (`Note::Accepted { receipt }`, `Note::Rejected`) and stages it as a
    `~local` row in the same transaction that deletes the delivered row, so each outcome is heard once.
  - Command ids are numbered from the saga's key, never from the clock.
  - `steps.finish()` cancels the timers and schedules `forget`, which drops every table after
    `Saga::retention` (7 days).
- **Marks and causal parking.** A `Mark { target, source, seq, hlc }` names a cause: view key `view:V/k` or
  projection `projection:P` must have applied `(source, seq)` first.
  - A commit's routes to ordered view keys and projections are marks. Deliveries to policies and sagas carry
    the command's inherited marks and the commit's routes; their commands carry them on. Deliveries to a view
    key or projection carry only the marks addressed to it. Deliveries to `unordered()` targets carry none.
  - A view key **parks** an event whose causes it has not applied (`gesta_parked`) and acks it, so the
    source's lane moves on. It releases parked events in `(hlc, source, seq)` order, `merge_rows` per
    transaction (the `release` job).
  - A projection's batch starts with two guards per mark (`gesta_guard`): an uncovered cause fails the batch
    with "waiting", retried every 1 s without counting an attempt.
  - Stuck causes: a dead-lettered delivery is replaced in its lane by `Skipped`. The key dead-letters what is
    parked on it; D1 records the skip in `gesta_skipped`, which fails the waiting guard for good. Skips are
    exact `(source, seq)`.
  - Client marks are untrusted: more than 512 is `TooManyMarks` (400), and an event parked past
    `Limits::park_timeout` (15 min) is applied and warned of (`ParkedTooLong`). A caller's marks that name a
    projection are dropped: a batch has no timeout.
  - Receipt tokens (`ct2.`) also list the projections a command reached (`p`), so a saga that hears the
    command was accepted passes them on. A read never waits for them.
- **`Domain`.** `gesta_host::{Domain, DomainExt}`: `command`, `read`, `read_after`, and the typed `send`
  (a builder: `.correlation()`, `.context()`, `.after(&token)`), `view`, `view_after`, `state` and `saga`.
  Implemented by `Memory`, the Worker's `Client` (its typed methods moved to the trait) and the new native crate
  `gesta-client` (`Http`, on reqwest, with the admin routes). `gesta-after` sets a command's stamp and
  causes.
- **Conformance.** `Driver` became `Harness: Domain`, which adds only test hooks. The fixture gains a `Causal`
  view, a `Move` saga and a poison command; 5 new scenarios, 20 in all. `GESTA_FAULT_TARGETS` (and
  `Memory::set_fault_targets`) aims the chaos faults at lanes whose target starts with a prefix.
- **The explorer** fires timers early (`Step::Fire`), runs local steps, and checks every schedule against a
  happens-before oracle (`Memory::causes`, `inbox_violations`): each ordered view key applies an event after its
  causes, and nothing is left parked.
- **The bank** gains payments: `Pay` (reply `Paying`), `Debit`, `Credit`, `Refund`; the `Payment` saga (retry
  every 6 s, deadline 20 s); and the `Payments` view, a payment's events from both accounts in causal order.
  Stories (7), explorer searches (4), and an e2e suite through `gesta-client` (5).
- **Docs.** New pages: concepts/sagas, concepts/timers, how-it-works/causal-parking, guides/clients,
  tutorial/sagas. Updated: policies, views, projections, ordering, consistency tokens (concept and how it
  works), causal stamps, outbox and delivery, crash safety, conformance, chaos runs, exploring schedules,
  testing with stories, limits, status codes, the API page (`gesta_client` joins the rustdoc build), and the
  generated configuration and HTTP references.

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for `gesta-cloudflare`, `bank-worker`, with and
  without `late-consumers`, and the conformance Worker) are clean. `cargo test --workspace`: 492 passed, 37 ignored (the HTTP suites), in 8 min 37 s. The site
  builds (70 pages, every link valid; rustdoc for 10 crates).
  New suites in `gesta-memory`: timers (14 tests), sagas (11), parking (18). The timer and saga suites crash
  around every background step, `Crash::Before` and `Crash::After`, and converge to the uncrashed result.
- **Explorer.** The bank's searches, in a debug build, five at a time (default bounds: one deviation, one
  delivery fault, no crash):

  | Search | Schedules | Pruned | Steps | Time |
  |---|---|---|---|---|
  | a transfer | 417 | 29 | 14 | 19.1 s |
  | a payment the payer cannot afford | 330 | 0 | 11 | 15.4 s |
  | a payment | 2,226 | 298 | 26 | 126.4 s |
  | a payee never opened | 2,825 | 358 | 39 | 133.2 s |
  | a payee opened late (alone) | 2,811 | 232 | 25 | 136.1 s |

  With `EXPLORE_CRASHES=1` (one crash per schedule), in release:

  | Search | Schedules | Pruned | Steps | Time |
  |---|---|---|---|---|
  | a payment the payer cannot afford (five at a time) | 3,937 | 0 | 12 | 80.7 s |
  | a payment (five at a time) | 55,170 | 5,924 | 27 | 1,466.6 s |
  | a payee opened late (two at a time) | 72,728 | 6,188 | 26 | 2,085.2 s |
  | a payee never opened (two at a time) | 114,491 | 11,690 | 40 | 2,562.3 s |
- **Mutations.** Each broken on purpose, a named test failing, then restored:

  | Mutation | Caught by |
  |---|---|
  | inherited marks dropped at a commit | `a_chain_through_a_policy_…` and `…_saga_…` ("applied Cell/c:1 before its cause Cell/b:1", 4 schedules) |
  | `Skipped` not sent for a dead-lettered delivery | `a_dead_lettered_cause_is_skipped_in_its_lane_and_its_effect_dead_lettered` |
  | an event not parked behind an earlier parked event of its source | `a_parked_event_holds_back_the_later_events_of_its_source` |
  | `cancel` not deleting the timer | `a_cancelled_timer_never_fires` |
  | a saga outcome tied to a fresh receipt | `every_outcome_is_heard_once_under_failed_deliveries_and_lost_acks` |
  | a local step not deleting its row | the saga suite never settles (a hang, not a clean failure) |
  | saga command ids from the clock | `commands_are_numbered_from_the_saga_key` |
  | the D1 guard removed | `a_chain_reaches_a_projection_…` (the database applied a, c, b) |
  | a merging key dropping buffered marks | `a_merging_key_keeps_the_marks_of_what_it_buffers` (the search racing a merge does not reach it) |
  | the park deadline never due | `a_cause_that_never_comes_is_given_up_after_the_park_timeout` |
  | an overdue event never released | the same test (`NotSettling`) |
  | no idempotency guard on a key's dead letters | `a_waiter_dead_lettered_at_the_key_is_dead_lettered_once_however_often_it_comes` (3 dead letters, not 1) |
  | skips as the highest seq per source | `a_skipped_cause_stays_dead_after_a_later_event_of_its_source_applies` |
  | a dead-lettered waiter not recorded as skipped | `what_waits_on_a_dead_lettered_waiter_is_dead_lettered_too` |
  | tokens without projections | `a_chain_through_a_saga_reaches_a_projection_in_causal_order_under_every_schedule` |
  | marks on deliveries to unordered targets | `unordered_targets_apply_as_deliveries_arrive_even_along_a_chain` |
  | a caller's projection marks kept | `a_caller_cannot_make_a_projection_wait` |
  | the alarm armed at the due time, not 1 ms ahead | `many_payments_to_payees_never_opened_are_all_refunded` under `wrangler dev` (a saga stuck at `Refunding`) |

- **Conformance** (20 scenarios), in memory in 9.2 s. Under `wrangler dev` with 4 HTTP tests: 22.0 s, and 35.0 s
  with 30% failed deliveries and 30% lost acks.
- **The bank under `wrangler dev`.**
  - Calm: base e2e 7/7 in 2.3 s; payments 6/6 in 22.0 s. 12 payments in a ring are paid and listed in causal
    order in 1.2 s; 40 payments to payees that never open are all refunded in 20.8 s.
  - Chaos (30% failed deliveries, 30% lost acks): base 7/7 in 2.4 s; payments 6/6 in 25.4 s.
  - Faults aimed at the timelines (`GESTA_FAULT_TARGETS=Bank.view:Payments/`, 50% and 50%): 40 payments
    paid and listed in causal order in 6.6 s; payments 6/6.
  - M8's backfill (210 accounts, archive_keep 4, segment_rows 5): complete at 6.5 s, and at 12.9 s under chaos;
    every late consumer equals a replay of the stored history.
- **Real account** (stage `m10`), stopped by the free plan's daily cap on Durable Object writes. The deploy
  created all five resources, and the Worker answered at once. But the account had spent the day's 100,000 rows
  before the run began: the first command was refused with `503` ("Exceeded allowed rows written in Durable
  Objects free tier"), passed on as retryable. The stage was destroyed, and nothing with the `bank-m10-` prefix
  remains in scripts, D1 databases, queues, R2 buckets or Durable Object namespaces. The payment e2e on the real
  account is still to run, on a day with quota to spare; M9 hit the same cap that day. It has passed since, with
  M12's and M13's runs and in [M16](m16-real-account.md).

Decisions and deviations:
- **A `Payment` saga, not a `Transfer` saga** (chosen with the user). `Transfer` stays the policy example. A
  payment exercises what a policy cannot: hearing a rejection, retrying on a timer (6 s, not a divisor of the
  20 s deadline, so a retry never falls due at the deadline's instant), and refunding at a deadline.
- **Park at the key, not hold at the source** (chosen with the user). The plan's "holds" became parking: a view
  key stores and acks an early event, so the source's lane moves on.
- **The trait in `gesta-host`, the HTTP client in a new crate** (chosen with the user). `Driver` became
  `Harness: Domain`.
- **Timers and outcomes are local steps** (chosen with the user): lanes of the object's own outbox, not a new
  table or a second alarm.
- **Order along chains, not across separate commits.** A mark follows a message chain (command → commit →
  reaction → command). An aggregate keeps no marks between commits, so two commands sent separately to it carry
  no order between their effects. The oracle checks the same; the spec's wording was wider.
- **Tokens list projections** (`p` in `ct2.` tokens; older decoders ignore it). The spec left tokens unchanged.
  Without them, a saga that hears its command was accepted lost the projection marks, and a projection could
  apply an effect before its cause. A read never waits for a projection.
- **Unordered targets carry no marks.** `unordered()` views, projections and `keyed_by_source()` views apply as
  deliveries arrive; marks there would only park.
- **A caller's projection marks are dropped.** Client tokens are not authenticated. A view key gives up on a
  cause that never comes after `Limits::park_timeout` (15 min); a projection's batch has no timeout, so a forged
  mark could stall it forever. Signing tokens would let both trust them: a follow-up.
- **Skips are exact `(source, seq)`**, on both sides. The first version kept the highest skipped seq per source;
  a skipped cause then counted as covered once a later event of its source applied.
- **`SagaRecord` lives in `gesta_meta.state`**, and a merge buffer's marks in `gesta_merge_marks`: no new
  saga table, and no `ALTER` of `gesta_merge`.
- **Handlers name the aggregate** (`#[reply(Wallet)]`), and a command sent without its reply and rejection
  handlers does not compile. `schedule_self` of a command `decide` does not handle answers 500
  (`KitError::UnhandledSelfCommand`).
- **`Faults` stays `Copy`**: `Memory::set_fault_targets` aims faults. The conformance scale suite and the bank's
  existing e2e suites keep `ureq`, as they test the raw HTTP surface; the payment suite uses `gesta-client`.
- **No saga field in the IaC `Manifest`.** A saga is an object of the model's one Durable Object class, so
  nothing new is deployed, and the field would break M9's struct literal in `providers.rs`.
- **`schedule_self` is not a conformance scenario.** The memory suites cover it; on Cloudflare it runs the same
  host code as a policy's timer.
- **The bank's searches use one directory node.** `Payments` is keyed across accounts, so each schedule's first
  backfill run walked the 17-node `Account` directory. The transfer search fell from 36 s to 7.9 s (release).
- **No crashes in the bank's searches by default.** One crash multiplies a payment search's schedules 12 to 40
  times. `EXPLORE_CRASHES=1` adds it; the saga suite crashes around every step either way.
- **The opened-late search starts from a payment waiting to retry.** The default order runs the client first, so
  an `Open` sent with the `Pay` reached the payee before the credit in every schedule within one deviation, and
  no schedule ended refunded. The search's closing check on both outcomes caught it.
- **D1's statement limit per batch is not measured.** Each projection mark adds two guard statements; a token
  carries 512 marks at most.

Findings:
- **workerd drops an alarm that its handler re-arms for its own time.** When the handler runs within the
  millisecond it was scheduled for and sets the alarm to that same time, the object keeps the alarm, the
  scheduler marks it done, and it never fires. A saga's timer staging a command due at once does exactly that.
  200 payments to payees that never open, under chaos: 48 sagas (24%) stuck with an alarm the scheduler had
  dropped. The host now arms at `max(at, now + 1 ms)`: 0 of 760 objects stuck, all 200 refunded. A spike that
  re-armed with the clock already past never lost one.
- **Payment searches prune little.** Firing a timer early depends on every step, so sleep sets rarely apply.
- **SQLite's allocation statistics serialized parallel searches** on a global mutex: the transfer search took
  138.6 s beside four others, against 9.3 s after `gesta-memory` turned `SQLITE_CONFIG_MEMSTATUS` off.
