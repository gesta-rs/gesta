# M10 design: durable timers, sagas, causal parking, and the async `Domain` client

Status: approved 2026-12-13 (section by section, then the written spec). Roadmap entry: `docs/PLAN.md`,
**M10**. This spec refines that entry; where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| The bank's saga and M8's transfers | A new **`Payment`** saga beside them. M8's `Transfer`, `ReceiveTransfer` and `Transfers` stay as they are, with their tests. `Pay` records a request; the saga debits, credits, retries, refunds. |
| What M10's key-side hold is called | **Parking.** A view key *parks* a delivery whose causes it has not applied (`crucible_parked`, `Note::Parked`). M8's kind stays *held at the source* (`crucible_held`). The roadmap's "causal holds" becomes "causal parking". |
| Where `Domain` and the HTTP client live | The trait in **`crucible-host`**, beside the wire types it returns. A new native crate **`crucible-client`** implements it over HTTP. The IaC crates do not use it. |
| How saga outcomes and timers run | **Local steps**: rows in the object's own outbox addressed to itself, run by its alarm one transaction each, retried and dead-lettered like any delivery. |
| Where timers live | All timers are local rows on the object that scheduled them, so cancelling is exact. A policy's timer, when it fires, moves its command into the target's lane. |
| How a saga keeps state | A typed snapshot with checkpoints, as a view keeps one. No event log, no refold, no `REV`. |
| Receipt tokens | Unchanged: a command's own routes. Inherited marks travel on messages, not in tokens, so read-after-write does not grow along chains. |
| Stuck causes | The source replaces a dead-lettered delivery with a `Skipped` message at the same place in the lane. A view key dead-letters what is parked on that cause; for D1, a skip record makes the waiting guard fail for good. |
| Conformance | `Driver` loses send, read and read-after: scenarios take `H: Harness`, where `Harness: Domain` adds only the test hooks. |

## Part 1: lanes, local steps and timers

### Lanes

Schema v5 adds a `lane` column to `crucible_outbox`. The upgrade fills it from `target` and indexes `(lane, id)`.
A lane is still due when its head is due, and still delivered in order.

| Row | `target` | `lane` |
|---|---|---|
| A delivery (as today) | where it goes | the same as `target` |
| A timer | where its message goes (often the object itself) | `~timer:{key}`, one lane per timer |
| A saga's outcome step | the saga itself | `~local` |

Lanes starting with `~` are **local**. Target names never start with `~`. The drain never plans a local lane. The
alarm runs local lanes itself, after the drain and before background jobs.

### Local steps

`Object::run_local(conn, now)` runs the head of the oldest due local lane, in one transaction:

- **A timer addressed to the object itself:** a saga's `Timeout { key }` runs `on_timeout`; an aggregate's command
  (from `cx.schedule_self`) is handled as a delivered command is: its receipt dedupes it.
- **A timer addressed elsewhere** (a policy's): the row is deleted and its message inserted at the end of the
  lane to its target, due now. It joins that lane behind whatever was staged before it fired.
- **An outcome step:** a saga's `on_reply` or `on_rejection` (part 2).

The row is deleted in the same transaction. A step that fails (domain code errors or panics) rolls back. The
platform then calls `Object::local_failed(conn, lane, error, now)` in a transaction of its own: attempts, backoff
and dead letters as for a delivery. A handler that keeps failing ends in a dead letter, never a loop.

`Object::work` lists due local lanes under `background`, by lane name, so the explorer schedules each step.

### The timer API

| Where | Schedule | Cancel |
|---|---|---|
| A policy's `react` | `effects.schedule::<A, C>(key, when, id, command)` | `effects.cancel(key)` |
| A saga's steps | `steps.schedule(key, when)`; fires `on_timeout(key)` | `steps.cancel(key)` |
| An aggregate's `decide` | `cx.schedule_self(when, command)` | (none: `decide` refuses a command that no longer applies) |

- `When::After(ms)` or `When::At(millis)`. The host resolves `After` against its clock at commit, so `react` and
  `decide` stay pure. A time in the past fires at once.
- A policy's timers belong to its key's object; a saga's to its instance. Scheduling a key that has a pending
  timer replaces it.
- A rejected decision schedules nothing: the timer is part of the commit.
- `Cx` gains a handle to collect `schedule_self` calls (`Cx` stays `Copy`; it borrows a `RefCell`).
  `Cx::new(...)` builds one for tests.
- Timer keys are at most 128 bytes, and checked as command ids are.

### Ids and exactly once

- A policy's scheduled command gets its id when it is scheduled, from the same derivation as its sends
  (`reserved_id(["policy", P, key, source, seq, index])`). A redelivered event is a duplicate at the policy, so it
  never schedules twice. A fired command is deduped by its receipt.
- An aggregate's `schedule_self` command id is `reserved_id(["self", command_id, index])`, fixed at commit.
- A saga's commands are numbered (part 2).

### Cancelling

`cancel(key)` deletes the timer's row in the cancelling transaction. Firing is also a transaction on the same
object, so the two serialize: a timer either fires or is cancelled, never both. For a policy's timer, "fired" means
its command was moved into the target's lane; cancelling after that does nothing.

### Time in tests

- `Memory::settle()` runs what is due and waits out backoffs, but never moves time forward to a pending timer.
- `Memory::advance(ms)` and a new `Story::wait(ms)` move time; due timers then fire.
- The explorer may fire the earliest pending timer early, as one deviation (part 5). That models any delivery
  being slower than the timer, so a timeout racing a reply is explored.

## Part 2: sagas

### Object kind

`saga`: `{Model}.saga:{Name}/{key}`. `Model::contains` accepts the model's sagas. A saga is a stateful policy: a
typed snapshot, checkpoints per source as views keep, and an outbox. It keeps no log, so it never refolds; its
state must stay decodable (serde defaults), and the docs say so.

### Declaring one

```rust
pub struct Payment;

#[saga(state = PaymentState)]
impl Payment {
    /// Which saga key an event goes to, as a policy's keys.
    #[keys(Account)]
    fn key(e: &Envelope<AccountEvent>) -> Keys { /* … */ }

    /// Starts the saga at its key. An event for a key with no saga starts one only here.
    #[start(Account)]
    fn requested(e: &Envelope<AccountEvent>, steps: &mut Steps) -> Option<PaymentState> { /* … */ }

    /// Optional: events for a running saga.
    #[on(Account)]
    fn event(s: &mut PaymentState, e: &Envelope<AccountEvent>, steps: &mut Steps) { /* … */ }

    /// One per command type it sends; the type is read from the second parameter.
    #[reply]
    fn debited(s: &mut PaymentState, c: &Debit, r: &Balance, steps: &mut Steps) { /* … */ }
    #[rejected]
    fn debit_refused(s: &mut PaymentState, c: &Debit, r: &Rejection, steps: &mut Steps) { /* … */ }

    #[timeout]
    fn timer(s: &mut PaymentState, key: &str, steps: &mut Steps) { /* … */ }
}

// Model::builder("Bank").saga::<Payment>(Payment::wire)
```

The macro implements traits that can also be written by hand: `Saga` (name, state), `SagaOf<A>` (keys, start,
on), `SagaSends<A, C>` (on_reply, on_rejection), and `on_timeout` on `Saga`. `wire` registers sources and sent
commands with `SagaBuilder` (`.of::<A>()`, `.sends::<A, C>()`).

The builder refuses:
- a saga with no `#[start]`;
- a sent command with neither a reply nor a rejection handler;
- a sent command the target aggregate does not handle (as for policies).

### `Steps`

`send::<A, C>(id, command)`, `schedule(key, when)`, `cancel(key)`, `finish()`. Erased, they reach the host as
JSON, which stages the rows.

### Exactly once

| Step | Made once by |
|---|---|
| An event | the checkpoint, as for views and policies; a redelivery is a duplicate |
| A reply or rejection | its `~local` row, created in the transaction that deletes the delivered command's row |
| A timer | its `~timer:{key}` row |

- **Command ids** are `reserved_id(["saga", Name, key, n])`, where `n` is the saga's send counter in
  `crucible_saga`. Steps run once each, in order, so the same step always sends with the same `n`, and a resend is
  deduped by the target's receipt.
- **Correlation id:** the start event's, kept in `crucible_saga`.

### Outcomes

The drain already hears each command's outcome: the receiver answers `Note::Accepted { receipt }` or
`Note::Rejected`. `LaneReport` gains `outcomes: Vec<(i64, Outcome)>`, and `LaneReport::from_outcomes` fills it.
In `complete_drain`, for a saga, each delivered row whose message was a command:

1. reads the command (name and payload) from the row;
2. deletes the row;
3. inserts `Message::Outcome { command, payload, outcome }` on `~local`, due now.

All three happen in one transaction. A lost acknowledgement means a resend. An accepted command answers its stored
receipt; a rejected one is decided again. The saga handles whichever outcome is acknowledged first, once.

A saga's command that dead-letters is not reported to the saga: its timeout covers that case. The docs warn that
replaying such a dead letter after a compensation needs care.

### Finishing and pruning

- `finish()` cancels the saga's timers and records `finished` in `crucible_saga`.
- Later events and outcomes for it are checkpointed or deleted, and ignored. Its state stays readable
  (`Snapshot.finished`).
- A `prune` job falls due at `finished + retention()`. Retention is at least the retry window plus an hour, so no
  redelivery can arrive after it.
  - If the outbox is empty, the job drops every table, and the object holds nothing.
  - Otherwise it waits one retry window and checks again.
- A read of a pruned saga answers its initial state at version 0, as for any object never written.

### What sagas do not do

Sagas are never backfilled (they act on new events, as policies do), never park, and keep no history.

### Reads

`Domain::saga::<S>(key)`; over HTTP, the admin route `GET /_crucible/read/saga/{Name}/{key}`.

## Part 3: causal parking at the key

### Marks

A mark says that a target must have applied `source` through `seq`:

```rust
// crucible-core (wire)
pub struct Mark { pub target: String, pub source: StreamId, pub seq: u64, pub hlc: u64 }
```

- `target` is `view:{Name}/{key}` (a view key) or `projection:{Name}`.
- **Marks collapse:** only the highest `seq` per (target, source) matters, because each source is applied in order.
- **A message carries at most `MAX_MARKS` (512).** Above that, the oldest by `hlc` are dropped, and the commit's
  result says how many. The platform logs it (Cloudflare: a warning; memory: `JournalEntry::MarksDropped`). The
  guarantee then weakens, and the docs say so.
- Host's token `Mark` is replaced by this one. Tokens keep their encoding (`ct2.`) and convert.

### How marks travel

1. **Commands.** `SendMeta.marks`: what the command inherited. It is not part of the idempotency fingerprint
   (like `hlc`).
2. **At a commit,** each new event's **routes** become marks: one for each ordered view key and ordered projection
   it is delivered to (`seq` and `hlc` of the event).
   - A delivery to a view key carries the inherited marks addressed to that key, minus those for its own stream,
     which per-source order already covers.
   - A delivery to a projection carries the inherited marks addressed to it.
   - A delivery to a policy or saga carries the inherited marks plus the routes of this event and the earlier
     events of the same commit.
3. **Policies** pass a delivery's marks on to the commands they send and schedule.
4. **Sagas** keep a running set in `crucible_saga`. It merges the marks of every event delivered, of every reply's
   receipt token, and of every command sent. Every command a saga sends carries the whole set; a timer's command
   takes the set at scheduling. A saga's steps causally follow all its earlier steps, so the set never shrinks
   (beyond the cap).
5. **An aggregate's `schedule_self`** carries the commit's inherited marks plus its events' routes.
6. **Clients** opt in: `send(…).after(&token)`, or the `crucible-after` header, sets the stamp (as since M6) and
   now the marks too.

Receipt tokens are unchanged: they list the command's own routes. A client chaining several commands merges
tokens (`Token::merge`), as it can today.

### Parking at a view key

A view key receiving `Event { source, event, marks }`:

1. **Duplicate** if its checkpoint for `source` reaches `seq`, or it has that event parked.
2. **Merge keys** (M8's `waiting` and `merging`) buffer the delivery as before. `crucible_merge` now stores its
   marks, and the merge applies through step 3.
3. **Applying** (`apply_events`, the one choke point for live and merged events) parks an event if:
   - the key has parked events from the same source (it stays behind them); or
   - one of its marks is uncovered: the key's checkpoint for the mark's source is below the mark's `seq`.

   A parked event goes into `crucible_parked (source, seq, hlc, event, marks)` and is answered `Note::Parked`. The
   source's lane moves on.
4. **Releasing.** After a transaction applies anything, the key releases parked heads (the lowest `seq` per
   source) whose marks are now covered.
   - Releases go in `(hlc, source, seq)` order and repeat until none is covered.
   - A transaction releases at most `merge_rows`. If more are ready, a `release` job continues.

Consequences:
- A parked event is not checkpointed, so a read after a token waits until it is applied.
- The inbox records events in the order they were applied, so a `REV` refold reproduces it.
- Views declared `keyed_by_source()` never park: no other source shares a key, so no mark is ever addressed to
  them from another stream.
- **`ViewBuilder::unordered()`** opts a view out: commits make no marks for it and its keys never park.

### Projections

`ProjectionBuilder::unordered()` opts a projection out. For an ordered one, each item's marks become guards,
placed before the item's fence in the D1 batch:

```sql
-- the cause was dead-lettered: fail for good
INSERT INTO crucible_guard (waiting, dead) SELECT 0, NULL
 WHERE COALESCE((SELECT seq FROM crucible_projections WHERE projection = ?1 AND stream = ?2), 0) < ?3
   AND COALESCE((SELECT seq FROM crucible_skipped WHERE projection = ?1 AND stream = ?2), 0) >= ?3;
-- the cause is not applied yet: wait
INSERT INTO crucible_guard (waiting, dead) SELECT NULL, 0
 WHERE COALESCE((SELECT seq FROM crucible_projections WHERE projection = ?1 AND stream = ?2), 0) < ?3;
```

- Both columns are `NOT NULL`, so a guard that inserts a row fails the whole batch, as the fence does.
- `crucible_guard.waiting` is a deferral: the lane retries after `base_backoff`, no attempt counted.
- `crucible_guard.dead` is a failure that is not retried: the item is dead-lettered at its source.
- The one-at-a-time fallback in `apply_lane` sorts errors the same way.

### Stuck causes

When a source dead-letters a delivery that other deliveries may wait on:

- **To a view key** (`Message::Event`): in the same transaction, the source inserts
  `Message::Skipped { source, seq, error, projection: None }` at the dead row's `id`, so it is the lane's new head.
  The key:
  - records `crucible_skipped (source, seq)`, the highest per source;
  - dead-letters, into its own `crucible_dead`, every parked event that waits on that source at or below `seq`
    while its checkpoint is still below. The error reads `its cause {source}:{seq} was dead-lettered: {error}`.
    Events that arrive later and wait on such a cause are dead-lettered at once;
  - then releases what is now covered, since events parked only behind a dead-lettered one may be ready.

  A later event from that source that passes the mark releases waiters normally. The checkpoint never moves for
  a skip, so the dead letter can still be replayed.
- **To a projection** (`Message::Project`): the source inserts
  `Message::Skipped { …, projection: Some(name) }` at the dead row's id. On the `d1:` lane it writes
  `crucible_skipped (projection, stream, seq, error)` in D1, and waiting guards then fail for good (above).
- A `Skipped` that is itself dead-lettered is not replaced again.

Nothing is applied out of order silently: an effect is applied after its causes, or dead-lettered with the
reason, and both dead letters can be replayed together.

### Mixed builds

During a rollout, an object on an older build ignores marks (serde drops unknown fields) and applies at once. An
older build refuses the new message kinds (`Outcome`, `Timeout`, `Skipped`) as undecodable, which is retried until
the new build arrives. The docs note that parking starts once every object runs M10.

## Part 4: the `Domain` trait and clients

### The trait

```rust
// crucible-host
#[allow(async_fn_in_trait)]               // futures need not be Send (Workers' are not)
pub trait Domain {
    type Error: DomainError;              // status(), retryable(), defer()
    async fn command(&self, target: &Address, request: &CommandRequest)
        -> Result<CommandResponse, Self::Error>;
    async fn read(&self, target: &Address) -> Result<Snapshot, Self::Error>;
    async fn read_after(&self, target: &Address, token: &Token)
        -> Result<ReadAfter, Self::Error>;
}
```

`DomainExt`, implemented for every `Domain`, adds the typed calls:

| Call | Returns |
|---|---|
| `send::<A, C>(id, &command, command_id)`, a builder: `.correlation(..)`, `.context(..)`, `.after(&token)`, then awaited | `Sent<C>` |
| `view::<V>(key)`, `view_after::<V>(key, &token)` | `Versioned<V::State>` |
| `state::<A>(id)`, `saga::<S>(key)` | `Versioned<…>` |

`Sent<C>` and `Versioned<T>` move from `crucible-cloudflare` to host; cloudflare re-exports them. The command id
is the caller's idempotency key, so it is a required argument: host builds for wasm and has no randomness to invent
one, and an invented one would make a resend a new command.

### Implementations

| Implementation | Crate | Notes |
|---|---|---|
| `Client` | `crucible-cloudflare` | its untyped methods become the trait; its typed ones are replaced by `DomainExt` |
| `Memory` | `crucible-memory` | `read_after` runs deliveries until the key catches up or nothing is left to run |
| `Http` | `crucible-client` (new, native: core + host + reqwest) | `Http::new(url).bearer(key)` |

`Http` uses:
- `POST /cmd/{aggregate}/{id}/{command}`, with `Idempotency-Key` and `crucible-after`;
- `GET /view/{view}/{key}`, with `?after=` for a read after a token;
- `GET /_crucible/read/{agg|saga}/…` for aggregates and sagas (the admin route, which gains `saga`).

The `Router` gets no new public route.

### Conformance

`Driver` loses `send`, `read` and `read_after`. Scenarios take `H: Harness`, where `trait Harness: Domain` adds the
hooks a test needs:
- `settle`, `dead_letters`;
- `backfill`, `backfill_status`, `touch`;
- `patience`, `run_id`.

The memory harness wraps `Memory`; the HTTP harness wraps `crucible_client::Http`, and conformance drops ureq.

New scenarios: a timer fires once and a cancelled one never does; a saga's reply, rejection and timeout; parking
releases in order; a stuck cause dead-letters its waiter.

### Clients elsewhere

- bank-e2e moves to `crucible-client` (tokio tests).
- The IaC CLI keeps its own admin calls (`directory seed`, `backfill`): the IaC crates never depend on the runtime
  crates.

### Targeted faults

`CRUCIBLE_FAULT_TARGETS`: comma-separated prefixes of target names that `CRUCIBLE_FAULT_DELIVER` and
`CRUCIBLE_FAULT_ACK` apply to (default: every target). Memory's `Faults` gains the same filter. It is how the e2e
aims faults only at `Bank.view:Payments/`.

## Part 5: the explorer

- **Local steps** are steps: `Background(object, lane)` for each due local lane; crashes before and after them
  count as crashes.
- **Early timers.** When a timer is pending, firing the earliest one early (time moves to it) is an enabled choice
  that costs one deviation.
- **The happens-before oracle.** Memory records causality from the transactions themselves, never from marks:
  - an event comes after the earlier events of its stream;
  - a policy's or saga's reaction comes after the event it applied;
  - the rows a transaction staged come after what that transaction applied;
  - a commit's events come after the delivered command, timer or local step that caused it;
  - a saga's step comes after its earlier steps.

  `Memory::causes(event)` answers from that graph. A built-in check runs on every schedule: no view key's inbox
  lists an event before one of its causes that was routed to that key.

## Part 6: schema, wire and config

### Schema v5

| Change | Object | Holds |
|---|---|---|
| `crucible_outbox.lane` + index `(lane, id)` | everyone | the lane (part 1) |
| `crucible_parked` + index `(hlc, source, seq)` | view keys | parked events and their marks |
| `crucible_skipped` | view keys | the highest dead-lettered cause per source |
| `crucible_merge.marks` | view keys | marks of buffered events |
| `crucible_saga` | sagas | started, finished, the send counter, the correlation id, the marks |

D1 gains `crucible_guard` and `crucible_skipped`, created by every delivery's setup, as `crucible_projections` is.

### Wire

| Type | Change |
|---|---|
| `SendMeta` | `marks` |
| `Message::Event`, `Message::Project` | `marks` |
| `Message::Timeout { key }` | new, local |
| `Message::Outcome { command, payload, outcome }` | new, local |
| `Message::Skipped { source, seq, error, projection }` | new |
| `Note::Parked` | new |
| `LaneReport.outcomes` | new |
| `Snapshot.finished` | new, sagas |
| `ObjectKind::Saga` | new tag `saga` |

### Config

`CRUCIBLE_FAULT_TARGETS` (part 4), in `Config`'s table and the generated reference. Nothing else is configurable:
the caps are `MAX_MARKS` (512) and the timer key length (128 bytes).

## The bank

M8's transfers stay. The base model gains:

- **Account commands:**
  - `Pay { to, amount }` records `PaymentRequested { payment, to, amount }`; `payment = cx.derive_id("payment")`.
    It is refused when the account is not open or the amount is invalid. Its reply is the payment id.
  - `Debit { payment, amount }` records `Debited`. It is refused when the account is not open, the amount is
    invalid, or funds are short.
  - `Credit { payment, from, amount }` records `Credited`. It is refused when the payee is not open.
  - `Refund { payment, amount }` records `Refunded`. It is always accepted: the money left this account.
- **Saga `Payment`,** keyed by payment id:

  | On | It |
  |---|---|
  | `PaymentRequested` (start) | sends `Debit`; schedules `deadline` (`PAYMENT_TIMEOUT`, 20 s) |
  | `Debit` accepted | sends `Credit` |
  | `Debit` refused | finishes: failed |
  | `Credit` accepted | cancels `deadline`; finishes: paid |
  | `Credit` refused, before the deadline | schedules `retry` (`PAYMENT_RETRY`, 5 s) |
  | `Credit` refused, after the deadline | sends `Refund` |
  | `retry` | sends `Credit` again |
  | `deadline`, waiting to retry | cancels `retry`; sends `Refund` |
  | `deadline`, a credit in flight | records it; that credit's refusal sends `Refund` |
  | `Refund` accepted | finishes: refunded |

- **View `Payments`,** keyed by payment id: the payment's timeline (account, seq, stamp, event). It is ordered, so
  `Credited` never precedes `Debited`.
- `AccountSummary`, the `Accounts` projection and the late consumers (`OwnerActivity`, `AccountTotals`,
  `Movements`) handle the new events.

## Verification

### Offline

`cargo fmt --all --check`; clippy with `-D warnings`, native and wasm; `cargo test --workspace`.

- **Explorer searches** (the done section records schedules and times):
  - the payment saga: success, refused debit, a payee opened before the deadline, a payee never opened, under
    faults, crashes, duplicates and early timers. Checks: money is conserved, each payment ends paid, failed or
    refunded exactly once, nothing is credited or refunded twice;
  - chains of three steps through a policy and a saga, with redeliveries, against the oracle;
  - a stuck cause: its waiter is dead-lettered, never applied out of order.
- **Stories with time travel:** timers fire once; cancelled ones never; a rescheduled key fires once; a rejected
  decision schedules nothing.
- **Crashes** at every new step (`crash_at`): local steps, outcome steps, prune.
- **Mutation checks,** each caught by a named test and recorded:
  - inherited marks dropped at a commit;
  - `Skipped` not sent (a waiter stays parked; the liveness check fails);
  - `cancel` not deleting;
  - an outcome step not created with the delivered row's deletion (a reply handled twice, or never);
  - saga command ids not deterministic;
  - release breaking per-source order;
  - the D1 guard removed;
  - merge keys not parking.
- **Conformance** in memory.

### Under `wrangler dev`

Ports 8797 (the conformance Worker) and 8798 (`bank-infra dev --port 8798`), each with a `--persist-to`
directory of M10's own.

- Conformance over HTTP, calm and with `CRUCIBLE_FAULT_DELIVER:0.3` and `CRUCIBLE_FAULT_ACK:0.3`.
- Bank e2e, base and payments, calm and at 0.3/0.3:
  - a payment succeeds;
  - a debit is refused;
  - a payee opened late is paid;
  - a payee never opened is refunded at the deadline.
- With faults aimed only at `Bank.view:Payments/` (`CRUCIBLE_FAULT_TARGETS`): many concurrent payments, and
  every timeline in causal order.

### The real account

Stage `m10` only.
1. Deploy.
2. Run base e2e and the payment e2e. That is a few dozen commands: about 36 Durable Object rows each, so under
   10,000 rows against the free plan's 100,000 a day. The estimate is rechecked before the run.
3. `destroy`, then list scripts, D1 databases, queues, R2 buckets and Durable Object namespaces through the REST
   API: nothing with the `bank-m10-` prefix remains.

## Docs

In the same commits as the code:

| Kind | Pages |
|---|---|
| New | `concepts/sagas.mdx`; `concepts/timers.mdx`; `how-it-works/causal-parking.mdx` (the guarantee, marks, parking, stuck causes, the cap); `guides/clients.mdx` (the `Domain` trait, `crucible-client`) |
| Updated | `concepts/policies.mdx` (timers, marks), `concepts/views.mdx` (parking, `unordered()`), `concepts/projections.mdx` (guards, `unordered()`), `concepts/ordering.mdx` (causal order live), `how-it-works/causal-stamps.mdx`, `concepts/consistency-tokens.mdx` and `how-it-works/consistency-tokens.mdx` (`after` carries marks), `how-it-works/outbox-and-delivery.mdx` (lanes, local steps), `how-it-works/crash-safety.mdx`, `guides/testing-with-stories.mdx` (`wait`), `guides/exploring-schedules.mdx` (early timers, the oracle), `guides/conformance.mdx` (`Harness`), `guides/chaos-runs.mdx` (`CRUCIBLE_FAULT_TARGETS`), a tutorial step for payments |
| Reference | `reference/limits.mdx` (marks, timer keys); `reference/status-codes.mdx`; configuration and HTTP regenerated (the `saga` read route) |
| Project | the README's status line; PLAN.md's done section; AGENTS.md's glossary (saga, timer, local step, mark, parking) |

## Build order

Each part passes the offline rung before the next starts.

1. Lanes, local steps and timers: schema v5's lane, `run_local`, the three timer APIs, `settle`/`advance`/`wait`,
   explorer steps and early timers.
2. Sagas: the kind, the traits and `#[saga]`, `Steps`, outcomes through `LaneReport`, finish and prune.
3. Marks and parking: wire marks, propagation, parking and release, the D1 guard, `Skipped`, the oracle.
4. `Domain`, `DomainExt`, `crucible-client`, `Harness`, targeted faults, conformance scenarios.
5. The bank (Pay, the saga, `Payments`), Cloudflare (local steps in the alarm, the saga read route, logging dropped
   marks), the `wrangler dev` runs.
6. The real account, docs, the done section.

## Out of scope

- Tooling to replay dead letters (a later operations milestone). M10 only keeps both dead letters.
- A saga `REV` and refolding a saga; sagas that read other sagas' state.
- Parking at policy and saga keys, and for queues (their consumers order and dedupe themselves).
- Commands only sagas and policies may send. In the bank, any client may send `Credit`, as any client may send
  `ReceiveTransfer` today.
- Telling a saga about its dead-lettered commands.

## Deviations from the roadmap entry

- "Causal holds" are **causal parking**, so they are not confused with M8's holds at the source.
- Timers are local rows, not rows in the target's lane, so `cancel` is exact and a timer never blocks a lane.
- Receipt tokens do not carry inherited marks; only messages do.
- The bank's saga is `Payment`, not `Transfer`: M8's transfers stay as they are.
- Conformance's `Driver` becomes `Harness: Domain` rather than disappearing: settling, dead letters and backfill
  remain test hooks.
- A new crate, `crucible-client`, holds the native HTTP client.

## To verify while building

- `DROP TABLE` inside `transactionSync` on Durable Object SQLite (pruning a saga), and that the object then reads as
  never written.
- `ALTER TABLE … ADD COLUMN … NOT NULL DEFAULT ''` and `DROP INDEX` on Durable Object SQLite (the v5 upgrade).
- D1's limits on statements per batch with two guard statements per mark.
- That `INSERT … SELECT NULL … WHERE` fails a D1 batch with a message naming the column, as the fence's does.
- How many marks the bank's payments carry in practice, and their bytes per message.
