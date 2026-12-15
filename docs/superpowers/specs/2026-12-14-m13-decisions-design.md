# M13 design: multi-aggregate decisions

Status: approved 2026-12-14. Roadmap entry: `docs/PLAN.md`, **M13**. This spec refines that
entry; where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| Where the protocol runs | In the primary: the involved instance whose object name sorts first. It holds the decision in its own storage, prepares the others, and commits locally. Recovery is its alarm. Alchemy's `TwoPhase.ts`, on crucible's write-ahead pattern. |
| How a view key shows a decision | Each participant delivers its own part through its own lanes. A view key parks a part until every part routed to it has arrived, then applies them in one transaction. |
| Who sends a decision | Clients (`DomainExt::decide`, `POST /decide/{Decision}`), policies (`Effects::decide`) and sagas (`Steps::decide`, which hear its reply or rejection once). |
| What a held instance answers | 503 `Held`, `Retry-After: 1`, retryable, at once, on every platform. A lane defers without counting an attempt. |
| The bank | A third way to move money, beside M8's `Transfer` policy and M10's `Payment` saga: `MoveMoney`, decided by `Move`. |

Rejected:
- Every step as an outbox message (prepare, prepared, outcome). Each step would already be a delivery,
  but a decision would take several alarm hops, and the client would get a decision id to wait on
  instead of a receipt.
- A coordinator object per decision (`{Model}.decision:{id}`). No participant would be special, but every
  decision would cost another object, more Durable Object writes and another round trip: the primary
  commits its own part locally.
- The primary delivering each view key's whole share of a decision in one message. Nothing would wait at
  the key, but a participant's later events would then race its decision part in another lane, and the
  primary would need every participant's catch-up cursors, which only the participant has.
- Waiting briefly at a held instance before refusing. Fewer 503s under contention, but only on
  Cloudflare: memory and the explorer would refuse at once, and the platforms would differ.
- Replacing M8's `Transfer` with a decision. The bank keeps all three ways to move money, so the docs can
  compare them on one domain.
- Alchemy's `transitions` (rules over a decision's before and after states, proven by `Prove.decision`).
  Symbolic exploration stays deferred; the explorer checks the bank's rule (an owner's balance holds)
  as an invariant.

## Part 1: the API (`crucible-core`)

### The trait

```rust
pub struct Move;

impl Decision for Move {
    const NAME: &'static str = "Move";
    type Command = MoveMoney;

    fn involves(command: &MoveMoney, parts: &mut Involves) {
        parts.of::<Account>(&command.from);
        parts.of::<Account>(&command.to);
    }

    fn decide(
        reads: &Reads<'_>,
        command: &MoveMoney,
        cx: &DecisionCx<'_>,
    ) -> Result<Records, Rejection> {
        let from = reads.state::<Account>(&command.from);
        // …
        let mut records = Records::new();
        records.record::<Account>(&command.from, AccountEvent::TransferredOut { .. });
        records.record::<Account>(&command.to, AccountEvent::TransferredIn { .. });
        Ok(records)
    }

    fn reply(after: &Reads<'_>, command: &MoveMoney) -> Moved { .. }
}
```

- `NAME` names the decision on the wire and in routes. The command's `Reply` and `Rejection` are the
  decision's.
- `involves` names the instances one command involves, of any aggregate types the decision declares.
  Naming an instance twice names it once. More than `Limits::max_participants` (16) is refused with 400
  (`TooManyParticipants`).
- `decide` is pure and synchronous, like an aggregate's. `Reads::state::<A>(id)` is `Option<&A::State>`
  (`None` for an instance not involved), `Reads::version::<A>(id)` its version. An instance that never
  committed reads as `A::initial()` at version 0, so a decision can create one.
- `Records::record::<A>(id, event)` records an event on an involved instance. Recording on one that is
  not involved fails the decision with 500 (`KitError::NotInvolved`), as does involving an aggregate type
  the builder did not declare. An empty `Records` is an accepted no-op.
- `reply` sees each instance's state after its events, folded with its own `evolve`.
- `DecisionCx` carries `now`, `command_id` and `context`. A decision records events and nothing else: no
  `schedule_self`, no `forget_self`. Policies react to its events.
- No macro in M13. Aggregates gained theirs once their traits were stable (M5).

### Registration

```rust
Model::builder("Bank")
    .aggregate::<Account>(Account::handles_all)
    .decision::<Move>(|d| d.reads::<Account>())
```

The builder reports, with every other definition error: an aggregate type in `reads` that the model
does not host, two decisions with one `NAME`, and a decision with no `reads`. The manifest is unchanged:
a decision deploys nothing.

### Sending

- **Clients.** `Domain::decide(decision, request)` (untyped) and `DomainExt::decide::<D>(command)`, a
  builder like `send` (`.correlation()`, `.context()`, `.after(&token)`, an explicit command id).
  Implemented by `Memory`, the Worker's `Client` and `crucible-client`'s `Http`. The router serves
  `POST /decide/{Decision}`, with `Idempotency-Key` required, and answers 200, 422 or 409 as commands do.
- **Policies.** `effects.decide::<D>(command)`, declared with `.decides::<D>()` on the policy's builder.
  Its command id is derived in the reserved `~` namespace, as a policy's sends are.
- **Sagas.** `steps.decide::<D>(command)`, with handlers `#[reply(D)]` and `#[rejected(D)]` naming the
  decision. A saga hears each decision's outcome once, as it hears a command's.

### The receipt

Stored at the primary under the command id, so a resend answers it. `stream`, `version` and `events`
describe the primary's part. A new field, `parts: Vec<Part { stream, version, events }>`, lists every
participant's (`#[serde(default)]`: receipts stored earlier decode with none). The token marks every
part at every view key it reaches.

### Sealed values

A decision's command seals under named subjects at the primary's ingress, after the usual key fetch,
and every part's events carry boxes only. `Sealed::own` is refused with 400 (`Sealed`): a decision has
no one instance to own it. The backstop checks every part's events at the primary, before the hold.

## Part 2: the protocol (`crucible-host`)

### Names

- **Primary**: the involved instance whose object name sorts first (byte order). A resend reaches the
  same primary, because `involves` is pure.
- **Participant**: every other involved instance.
- **Attempt**: one try of a decision, named by `tx`: the primary's object name and a counter kept in its
  `crucible_meta` (schema v7). An id is never reused, so a late message of an old attempt cannot be
  mistaken for a new one.

### Tables (schema v7)

- `crucible_decisions (tx PRIMARY KEY, command_id, decision, plan, state, told, at)` at the primary.
  `state` is `held`, `committed` or `aborted`; `told` lists the participants that acknowledged the
  outcome. While a row is `held`, the primary is held.
- `crucible_intents (tx PRIMARY KEY, primary, version, part, at)` at a participant, at most one row.
  While it exists, the participant is held.
- `crucible_events.decision`, nullable: `{tx, decision, parts: [(stream, first, last)]}` on every event
  a decision recorded (Part 3).
- `crucible_meta.attempts`, the counter behind `tx`.

Objects at v6 upgrade in place on first touch.

### The steps

| Step | Where | What |
|---|---|---|
| 1. Read | the primary, and one call to each participant (`/decision/read`) | Each answers `{state, version, hlc}`, or `Held`. The read never creates storage. If the primary already holds a receipt for the command id, it answers it; if it holds a `held` row for it, it answers 503 `Pending`. |
| 2. Decide | the primary, outside any transaction | `decide`, pure. Every part's events are folded with its aggregate's `evolve`, for `reply` and to fail early on a panicking fold. A rejection stands only if a second read finds every version unchanged; otherwise the attempt starts over. |
| 3. Hold | one transaction at the primary | Checks its own version and its receipt again, runs the backstop over every part, and writes the `held` row with the plan: each part's events, sequence numbers (`version + 1` on), stamps and group marks (Part 3). Stamps are consecutive from `hlc::next(now, max of every clock read, the caller's)`, across parts in primary-first order. Arms the `decide` job. |
| 4. Prepare | one call to each participant (`/prepare`) | The participant checks that its version is the one read and that its storage is under budget, then writes its intent: its part of the plan. Answers `Prepared`, also to a repeat of the same `tx`; `Conflict` (its version moved); or `Held` (it holds another `tx`). Arms its `ask` job at `hold_timeout`. |
| 5. Commit | one transaction at the primary: the commit point | Only from `held`. Persists the primary's part through the ordinary path (`persist`: events, routes, outbox, receipt, directory listing), sets the row `committed`, and enqueues `Message::Outcome { tx, committed: true }` for each participant in lane `~decide:{participant}`. |
| 6. Outcome | the drain, then one transaction at each participant | Committed: the participant records its part through the `record` path, with the planned sequence numbers, stamps and group marks, stores a receipt under the decision's command id, and deletes the intent, in one transaction. Aborted: it deletes the intent. Holding no intent for `tx`: it does nothing. |
| 7. Forget | one transaction at the primary | Each acknowledged outcome is added to `told`. Once every participant is in it, the row is deleted. |

The request that starts an attempt drives it through every step it can, then answers: the receipt, the
rejection, or 503 `Pending` if it ended first (a timeout, an eviction; in the explorer, the step
boundary). The `decide` job finishes what the request left, and a resend answers the receipt once there
is one.

### Abort and contention

- A `Conflict`, `Held` or unreachable participant aborts the attempt: in one transaction, a `held` row
  becomes `aborted` and enqueues `Outcome { committed: false }` for every participant. A row that is
  already `committed` stays so, and its outcomes are delivered: an abort never undoes a commit.
- The request then retries with a new attempt, after a jittered backoff (10 ms doubling to 250 ms), up to
  `Limits::decide_attempts` (8). After the last it answers 503 `Contended`, retryable.
- A participant that is refolding or over its storage budget answers as it would a command (503
  `Refolding`, 507 `StorageFull`). The primary aborts the attempt and answers the same, at once.
- Nothing waits while held, so decisions cannot deadlock: an attempt that meets a held instance lets go
  of everything.

### Holds

A held instance (a `held` row at a primary, an intent at a participant) refuses every command, every
`/decision/read` and every `/prepare` of another `tx` with 503 `Held` (`Retry-After: 1`), retryable. A
lane delivering a command defers without counting an attempt, as for `StorageFull`. Reads of its state
answer its last commit.

### Recovery

No clock decides an outcome. Timeouts only make someone ask.

- The primary's `decide` job finishes any `held` row (steps 4 and 5, or the abort) and is re-armed while
  rows wait to be told. Its outcomes are delivered by the drain.
- Outcome lanes (`~decide:{participant}`) are retried with the outbox's backoff and never dead-lettered:
  a participant without its outcome is held.
- A participant whose intent is older than `hold_timeout` (10 s, `CRUCIBLE_HOLD_TIMEOUT_MS`) asks the
  primary (`/outcome {tx}`). The primary answers `Pending` while the row is `held`, `Committed` or
  `Aborted` once decided, and `Aborted` for a `tx` it no longer holds: it forgets a row only once every
  participant has its outcome, so whoever still asks holds a stray copy (a prepare that arrived after its
  attempt ended). The participant applies the answer as it would the outcome, or re-arms on `Pending`.

### A participant's part

An ordinary commit, once applied. The participant's policies react to it, its view and projection
routes are its own (catch-up cursors, lagging targets and the directory included), and its receipt makes
a resent outcome harmless twice over. A committed part is applied even past `max_commit_bytes`: it was
decided, and the participant must not refuse it. The platform warns of it. The prepare already refused
an instance over its storage budget, and the primary checked each event against `max_value_bytes`.

## Part 3: atomic visibility

### Groups

At the hold, the primary routes every part's events with each aggregate's pure fan-out (the
`AggregateKit::record` the participant will run, with the read state and version). For each ordered view
key that the decision's events reach, it collects them into a group: `Group { tx, members: [(source,
seq)] }`. A key reached by one event gets no group. A participant's share of the groups travels in its
prepare and is stored with its intent; its deliveries of a member to a view key carry that key's group,
beside the marks. The primary's own deliveries carry them the same way.

PLAN.md had the groups computed at the commit point and carried by the outcome. Computed at the hold,
they are the same: nothing they depend on (states, versions, sequence numbers, stamps) can change while
every instance is held. The outcome then carries only its verdict, and the commit point writes less.

### At the key

`place` treats a group member like an event with marks:

- It parks the member in `crucible_parked` (with its `tx`) until every member is present, parked or
  arriving, and every member's own causal marks are covered.
- The member that completes the group releases them all in one transaction, in `(hlc, stream, seq)`
  order. What parked behind a member (later events of its source, M10) is released after it.
- Groups have no park timeout. Only the primary writes them; a client cannot send one.
- A member dead-lettered on its way is replaced in its lane by `Skipped` (M10). The key then
  dead-letters the other members: a view never shows part of a decision, though it may show none of it.

### History and the merge

`crucible_events.decision` keeps every decision event's group in a route-free form: every part's stream
and sequence range. M8's merge reads it from history:

- A decision's events at a merging key count as one entry, at the stamp of its last part.
- When that entry is the smallest, the key applies it once every other part's stream either has its
  member buffered at the head of its feed, or has a feed already past it, or has no feed to this key.
- Discovery and the stream path (projections, `keyed_by_source()` views) are per source and unchanged.

### Tokens and reads

The receipt's token marks every member at every view key, so a read after it waits for the whole group.
No read of one view key shows a strict subset of a decision's events routed to it. Two keys may be at
different points; a read of both after the receipt's token shows both complete.

### What does not get it

Documented, and checked to behave as documented:

- policies and sagas react to each part on its own;
- `unordered()` views apply parts as they arrive, as they ignore marks;
- D1 projections and queues are per-source lanes, so a query can see one part without the other;
- `keyed_by_source()` views see one source per key, so nothing needs grouping.

## Part 4: platforms

### Cloudflare (`crucible-cloudflare`)

- Object routes: `/decide` (a request that drives an attempt), `/decision/read`, `/prepare` and
  `/outcome`. Outcomes arrive through `/deliver` as `Message::Outcome`.
- The driver runs in the primary's fetch handler, between transactions, as key fetches do. Every call to
  another object has the object-to-object timeout; a timeout is unreachable, and aborts the attempt.
- The alarm runs the primary's `decide` job and the participant's `ask` job.
- A policy's or saga's decision is delivered to its primary as `Message::Decide`. The delivery waits for
  the driver; an answer of `Pending` or `Held` defers the lane without counting an attempt, and the
  retry finds the receipt.
- `Client::decide` finds the primary with `involves` and calls it.

### Memory and the explorer (`crucible-memory`)

- In a story, `Memory::decide` runs every step inline.
- In the explorer, the client's step runs read, decide and hold, and each later call (a prepare, the
  commit or abort, an ask) is one step of the object's `decide` or `ask` job. A job step that calls
  another object touches both, for the explorer's independence check. Outcomes are `Deliver` steps.
- `crash_at` reaches every transaction and call. `Faults` fail calls before and after they take effect.
- `Memory::decisions()` and `Memory::intents()` list what is held, for invariants.

### Conformance

The fixture gains a decision over two instances and these scenarios, in memory and over HTTP:

- its parts are applied together at a view key;
- a held instance refuses a command with 503 `Held`;
- a resend answers the stored receipt;
- a rejection writes nothing;
- a policy sends a decision, and a saga hears one's rejection;
- contended decisions on one instance all end accepted or `Contended`, and none is half applied.

## Part 5: the bank

- `MoveMoney { from, to, amount }`, decided by `Move`. It records M8's events, `TransferredOut` on `from`
  and `TransferredIn` on `to`, so existing views, the late consumers and the ledger take it unchanged.
  Rejections: `NotOpen`, `InsufficientFunds { balance, requested }`, `SameAccount`. Reply:
  `Moved { from: i64, to: i64 }`, the two balances after.
- `OwnerBalance`, a new ordered view keyed by the owner prefix of an account id (`{owner}.{n}`): the sum
  of the owner's balances. A move between an owner's accounts leaves it unchanged at every read; M8's
  `Transfer` and M10's `Pay` between them show the money in flight.
- Stories: a move, each rejection, a move to an account never opened (refused, `NotOpen`), a resend,
  and an owner's balance across a move, a transfer and a payment.
- E2e: a `moves` suite through `crucible-client`. Concurrent moves among one owner's accounts, with that
  owner's balance read throughout: every read equals the total. The same with M10's `Pay` shows the
  money in flight at least once, as documented.

## Routes and status codes

| Status | When |
|---|---|
| 400 `TooManyParticipants` | `involves` names more than 16 instances |
| 400 `Sealed` | `Sealed::own` in a decision's command |
| 503 `Held` | a command, read or prepare meets a held instance (`Retry-After: 1`) |
| 503 `Pending` | the decision's attempt is held and not yet decided (`Retry-After: 1`) |
| 503 `Contended` | every attempt met a held or changed instance (`Retry-After: 1`) |

All three 503s are retryable.

## Verification

### Offline

- A `decisions` suite in `crucible-memory`:
  - each step repeated is harmless (read, hold, prepare, commit, outcome, abort, ask);
  - a rejection writes nothing at any instance; a resend answers the receipt; a `Pending` resend;
  - conflicts and contention: an attempt retried after a version moved, 503 `Contended` after the last;
  - a held instance refuses commands, reads and prepares; a lane defers without counting an attempt;
  - an instance never opened, created by a decision;
  - a policy's decision, and a saga hearing a decision's reply and rejection;
  - crashes before and after every step of a decision over 2 and over 3 instances converge to the
    uncrashed result, with nothing duplicated;
  - a request that dies after the hold, and after the commit, is finished by the `decide` job; a
    participant whose outcome is late asks, and applies the answer.
- A `groups` suite:
  - a key parks members until the group is complete and applies them in one transaction;
  - a dead-lettered member dead-letters the rest at the key;
  - a merge view backfilled over decision history applies each group as one entry;
  - a read after a decision's token waits for the whole group.
- The explorer, with 2 and 3 participants, faults and crashes. Invariants after every step:
  - no view key has applied a strict subset of a group routed to it;
  - every intent names a `tx` whose row is `held`, or whose outcome is on its way;
  - the bank's owner balance never changes during moves among the owner's accounts.

  At settle: no intents or `held` rows remain, and each decision is applied at every participant or at
  none.
- Mutation checks, each caught by a named test:
  - a participant applying its intent without the primary's commit;
  - a view key applying a member as soon as it arrives;
  - a prepare not checking the version;
  - an outcome lane that dead-letters;
  - a row forgotten before every participant acknowledges;
  - `/outcome` answering a `tx` it no longer holds as committed;
  - an abort that undoes a commit;
  - a held instance accepting a command;
  - the merge ignoring groups;
  - a token without the participants' marks.

### Under `wrangler dev`

- Conformance over HTTP, calm and with 30% failed deliveries and 30% lost acks.
- The bank under `bank-infra dev`: every e2e suite with `moves`, calm and under chaos, with no dead
  letters.

### Real account (stage `m13`)

Deploy; every e2e suite, `moves` included; destroy; then nothing with the `bank-m13-` prefix remains in
scripts, D1 databases, queues, R2 buckets or Durable Object namespaces. Sized to stay within the free
plan's daily Durable Object writes.

## Docs

- New pages: `concepts/decisions`; `how-it-works/two-phase-commit` (the steps, recovery, groups);
  `guides/choosing-a-process` (a policy, a saga or a decision, on the bank's three ways to move money);
  `tutorial/decisions`.
- Updated: concepts (views, policies, sagas, ordering); how it works (causal parking, crash safety);
  guides (clients, conformance); reference (limits, status codes, the generated configuration and HTTP
  references); AGENTS.md (Decision, primary, participant, intent, group).

## Build order

1. Core: the trait, `Involves`, `Reads`, `Records`, `DecisionCx`, the builder, the kit that runs
   `decide` and routes every part.
2. Host: schema v7, hold, prepare, commit, outcome, abort, forget, the jobs, `Held`.
3. Memory: inline stories, the explorer's steps, crashes and faults; the `decisions` suite.
4. Groups: at the key, in history, in the merge, in tokens; the `groups` suite.
5. Policies and sagas: `Effects::decide`, `Steps::decide`, `Message::Decide`.
6. Cloudflare: the routes, the driver, the jobs, `Client::decide`, `Http::decide`; conformance.
7. The bank, the docs, `wrangler dev`, the real account.

## To verify while building

- That a Durable Object's fetch handler can await calls to other objects for a whole attempt (8 at most)
  within its request limits, and what an eviction mid-attempt leaves (the `decide` job must finish it).
- That the drain's delivery of `Message::Decide` can wait for the driver without delaying its other
  lanes past their budgets.
- The cost in Durable Object rows written per move, for the real account's daily cap.
