# M29 design: portable object host contracts

Status: approved 2026-12-26. [Roadmap](../../PLAN.md).

An account sets a timer and returns a receipt. Stop the host after SQLite commits but before
it can notify a scheduler. Send nothing else to the account. The timer must still fire. Stop
it again after the view applies the event but before the account records the answer. The view
must still apply the event once.

A new host should have to explain how it finds that account again. It should never have to
implement the timer, choose which outbox row to retry or decide when a saga hears the answer.

## Scope

Keep `gesta_host::Object` and synchronous `SqlConn`. Put the execution rules around them in
`gesta_host::driver`. Both Memory and Cloudflare use them, including Memory's explorer. No new
crate. No changes to the model, `Domain`, `Watch`, the public HTTP protocol or deployment.
M30 owns the persistent native process, its database layout, scheduler, HTTP and sockets.
Placement, leases between machines, sharding and failover stay outside the object protocol.

| Owner | Responsibility |
|---|---|
| `gesta-core` | Model, logical addresses, bindings, pure domain functions and stamps |
| `gesta-host` | SQL transitions, transaction outcomes, work selection, call and recovery sequences, retry policy, deadlines and notification decisions |
| Platform | Exclusive access to one database, commit and rollback, durable wake mechanism, clocks, routing, I/O, waiters, sockets and diagnostics |
| `gesta-memory` only | Virtual time, seeded faults, crash injection, scheduling choices, replay and independent oracles |

Today `Object::plan_drain`, `complete_drain`, `work` and `plan_lane` already own the SQL.
The duplication is in `gesta-cloudflare/src/host.rs` (`drain`, `background`, `receive_all`)
and `gesta-memory/src/memory.rs` (`run_alarm`, `background_step`, `deliver_to_object`). Move
the decisions out of those loops. Keep the platform free to await several independent calls
at once or run them one by one.

## One writer, one transaction at a time

Within one model deployment, the canonical object name identifies one database and one live
writer. Serialize reads with writes. A read can upgrade the schema or refold state. Two cold
opens of the same address must converge on that writer before either can use the database.
An eviction discards the cached `Object`. An old instance cannot resume a continuation against
a replacement instance. Drain or cancel its local work before releasing ownership. A remote
call already sent may still take effect.

Resolve named calls through the model and `Object::from_name`. Validate that the target and
storage identity agree. A cold wake or touch by opaque id uses `Object::stored` when the name
is absent. A missing touch creates nothing. Keep vault coordinator and index storage separate:
`rotation::probe` and `visit` can reach a holder whose type the current model no longer declares.
Never infer an address from a physical id or expose an internal call through a client route.

The unit of exclusion is a synchronous transaction. There is also one drain in progress per
object, including its background steps. The drain guard excludes a second planner, not a
command, a delivery or a decision participant. Release database borrows and locks before
waiting for any call, including a call back to the same address. Never queue an inbound
prepare behind the outbound call it must unblock.

### Rust boundary

Proposed signatures, with names local to `driver`. A `Store` handle is already bound to one
object. The adapter supplies the transaction and captures writes. The shared wrapper consumes
the outcome before returning the value to a caller.

```rust
struct Committed<T> {
    value: T,
    wrote: bool,
    armed: Option<Millis>,
}

trait Store {
    fn transaction<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<Committed<T>, HostError>;
}
```

`'static` lets the Durable Object shim move the callback into `Closure::once_into_js`. It does
not extend the lifetime of the connection. Pass owned step inputs or cheap shared handles.
Do not copy a segment or serialize a Memory call to satisfy the signature. A Cloudflare handle
can borrow `Host`; a Memory handle can borrow a slot for just this call. Neither `Send` nor
`Sync` is required. No future, executor, Worker type or rusqlite type crosses this boundary.
Use the same low-level commit machinery without an `Object` for vault maintenance.

1. Begin storage access. Run the callback once. Include the wake obligation below before the
   commit point. An `Ok` containing a domain rejection is still an `Ok`.
2. On `Err`, unwind, failed arm or failed commit, roll back. Call `Object::rolled_back` with
   the error, discard tentative observations and publish nothing. Preserve missing-table
   healing. A panic under `--panic-unwind` still answers 500. An unknown commit outcome is a
   lost answer: discard the instance and recover from storage, never claim it rolled back.
3. Only after success return `Committed`. `wrote` comes from storage, not the request kind or
   `Applied::alarm`. `armed` reports the wake installed by this call, not all outstanding work.
   Run the shared post-commit actions below. A failed push cannot change the transaction result.
   Memory's `Healed` diagnostic still fails the test after commit. Keep warnings, row counts,
   redaction, the journal and oracle snapshots at their original observation points.

Two errors start new work after rollback. `Refolding` schedules `schedule_refold` in a fresh
transaction before returning the refusal. Surface a scheduling failure rather than claiming a
job exists. `RegistrationRequired` on a key-creating operation asks the holder index outside
SQL, then reruns the whole operation with the permission. Recheck receipt, tombstone, current
root and fence. Allow the existing two registrations, then return unavailability. Never retry
arbitrary user code on a storage error. Use a fresh one-shot callback per permitted retry.

## Recoverable wakeups

A commit that leaves scheduled work must leave a way to find the object and its earliest
deadline without another request. The durable fact is the obligation, not a message in a
process queue. At any interruption it is covered by an outstanding wake, a running wake with
a recovery guarantee, or durable discovery on restart. An in-memory drain guard is none of
these. Require eventual progress while the host can run and storage and scheduling succeed.
No promise of exact firing time or progress through permanent failure.

- `Applied::alarm = Some(at)` supplies the protocol deadline from that transaction. `None`
  means leave the wake alone, never cancel it. `Object::next_due` reads the earliest job,
  including housekeeping. `Object::work` is a simulator's list of choices, not that query.
- Combine protocol time with socket expiry, outstanding replay, follower retry and any pending
  handoff by taking the earliest. An auxiliary arm reads `next_due` in the same turn when the
  answer is unknown. A cached earlier arm can avoid a write only while it is known pending.
  Invalidate it on fire, rollback with uncertain state, and eviction. A cold instance restores
  socket deadlines from attachments before replacing an alarm.
- Only a fresh reconciliation under the writer can move a wake later or clear it. A completion
  must not install the minimum it saw before I/O. A cancelled or replaced timer can leave an
  early wake. Read the current row and due time, never execute a payload from the wake itself.
- On fire consume the pending hint. If already draining, latch another pass. Check the latch
  after **all** phases, including watch fetches and follower sends. Under the same exclusion,
  either take another bounded pass or arm now before releasing the guard. Drop the guard on
  every exit. A late duplicate costs a recheck, not two sends of the same plan.
- On drain infrastructure failure, keep the existing five-second recovery delay for the failed
  pass. Preserve earlier independent arms, including ones installed during I/O. Do not spin on
  the failed overdue head. If recovery cannot be armed, fail the invocation to its supervisor.
  Never log a failed rearm and acknowledge the only wake as successful.

### How each host proves it

Cloudflare keeps `setAlarm` inside `transactionSync` with the SQL, as in `src/tx.rs` and spike
S0.2. Clamp the physical alarm to at least `now + 1 ms` because workerd can drop a same-time
rearm. Do not change stored due times. An alarm handler must leave a replacement before it
returns successfully with work outstanding. A thrown handler gets [at most six automatic
retries](https://developers.cloudflare.com/durable-objects/api/alarms/), only for the latest
alarm. Do not rely on them for ordinary retries. Report exhausted platform recovery as a
limit, not as indefinite delivery. Test failure of the replacement separately from a failed
lane. No namespace listing on the hot path.

Memory publishes the slot's alarm with the successful rusqlite transaction as one indivisible
simulator step. Distinguish the registered alarm from the queue that dispatches it. In the
wake tests, lose the queue and volatile instance, retain registrations and redeliver an
interrupted invocation. Never create an alarm just because the test restarted a slot.
`Inner::restart` currently does that, and the explorer can discover work without any alarm.
Neither is evidence for this contract. Keep both for their existing fault and schedule tests.

A future host may register an object durably **before** its first possible commit and rebuild
its queue from registered databases and `next_due` on startup. Empty registrations must be
harmless. Reconcile concurrent commits with the scan or finish it before admitting writes.
A lost enqueue in a running process also needs repair, for example by failing the scheduler
and rebuilding before it resumes. A second database updated only after the object commits
leaves a crash gap. M29 needs no new object table or cross-database transaction.

### Time

Pass epoch milliseconds explicitly. Sample the object's clock for command and receive inputs.
Use scheduling time to select jobs, compute retry deadlines at completion and expire sockets.
Keep Memory's `set_skew` separate from its unskewed scheduling clock. Do not replace the HLC,
change drift rejection or use a causal stamp as an alarm time. Check due times again after an
early wake or backward jump. A forward jump can make many jobs due, not remove page limits.
Use saturating arithmetic within the existing SQLite and JavaScript bounds. Bound a pass by
step counts as well as elapsed time so a frozen or regressing clock cannot make it infinite.
Elapsed budgets and call timeouts are local to a run and never persisted.

## Shared steps, two ways to drive them

Move Memory's private `Continuation` into job-specific state machines in `gesta-host`. Each
transition performs **one** transaction or asks for **one** external effect. A batch of
independent lanes is a bounded set of those effects. A continuation owns only the inputs for
its next step. It is neither serialized nor required for recovery. After a crash consult the
current job, pending row or intent. Never restore a stale future.

For example, the archive driver uses these transitions:

| Step | Success | Failure or interruption |
|---|---|---|
| `plan_archive` transaction | No work, or a pending `SegmentPlan` | Roll back and retry the wake |
| `Archive::put` outside SQL | Carry the segment reference to seal | On error run `archive_failed`. On lost continuation repeat the pending put with the same key and checksum |
| `seal_segment` transaction | Seal and remove the covered rows | On rollback the pending segment still identifies exactly what to repeat |

Use typed variants such as `ArchivePut(SegmentPlan)` and `ArchiveSeal(SegmentRef, Result<(), ArchiveError>)`.
The driver owns how a result becomes the next transaction. The adapter executes the named I/O
and returns its typed result. Move bytes into the write and keep only the reference for seal.
Do not create a serializable instruction language, one untyped reply enum, boxed futures for
every row or a second representation of every `Object` method.

The ordinary runner selects the next transition under `Limits` and the platform's budget.
Memory drives ready effects synchronously; Cloudflare awaits them. The explorer chooses an
enabled lane, local step or continuation and stops at its existing scheduling boundary.
Both paths call the same transition functions. The following are scheduling choices, not
protocol forks:

- Memory runs one plan per alarm. Cloudflare can repeat a productive drain while rows remain,
  something was delivered, nothing entered counted retry and budget remains. Reserve a bounded
  background turn even on a hot outbox. Check the budget between pages. Give each due class a
  first bounded step before spending spare budget on extra pages. Carry unfinished work by
  wake, not recursion. Preserve prerequisites even if an earlier class is waiting on I/O.
- The explorer uses `work` and `plan_lane`. Preserve its job ranking, timer races, client and
  rollout choices, sleep-set dependencies and exact trace replay. Keep per-slot build identity,
  including stale writers. `settle` advances through retries, not future unfired timers or
  distant pruning. Explicit time advance must still dispatch socket deadlines. Do not make a
  quiet watch keep `settle` running until reauthorization.

### Addressed calls and draining

Keep `Domain` for clients. Internal calls are typed by operation and addressed to a logical
object. For example, delivery takes the target name and `DeliverRequest { from, items }` and
returns `Result<DeliverResponse, CallError>`. Pull takes `PullRequest` and returns `PullAnswer`.
Reuse `DecisionCalls`, `Archive`, projection `Database`, `Handlers` and `Followers`. Keep
separate typed operations for verdicts, keys, registration, joins, standings and maintenance.
Cloudflare maps them to stubs, paths, JSON and timeouts. Memory dispatches directly and can
interrupt the same boundary. The shared error carries refusal status, retryability and optional
deferral, overload, transport loss or invalid reply. No platform error string controls policy.

1. Run `plan_drain` in a transaction. It can discover routes. Keep its head ordering, lane,
   row and byte limits, stopped lanes and rewrite holds. Dispatch by `Model::parse_target`
   once in shared code. Queue, SQLite, Postgres, sink and keeper adapters perform their own
   I/O. Keep the existing shared projection fences, schema setup and handler batch logic.
2. Send at most one batch per selected lane. Independent lanes may overlap. Pair replies with
   the original lane in plan order. Do not retry inside the transport on an ambiguous result.
3. At the receiving object try `receive_batch` for eligible batches. After a known rollback,
   fall back to ordered single receives. Stop at the first failure. A delivered decision uses
   its own protocol. Use `ItemOutcome::from_note` and `Object::refusal`, including withheld
   details. A domain rejection can be a delivered answer. A running rewrite defers.
4. Build `LaneReport` for the acknowledged prefix and at most the first failure. Do not accept
   outcomes past the request or past a failure. Unanswered suffixes remain queued. Preserve
   `answered`, `dropped_only`, rewrite count, control answers and saga outcomes.
5. Run `complete_drain` with fresh scheduling time, **even for an empty alarm plan**. It also
   rearms backed-off heads, prunes receipts, releases parked work and retires finished sagas.
   Only completion removes acknowledged rows and stages their answers. Report changes after
   commit. Never apply an old report to a new plan or replay a consumed report.

| Observed result | Source action |
|---|---|
| Crash after target commit, before source completion | No new attempt recorded. Replan from current rows |
| Lost acknowledgement or timeout returned to the source | Retryable transport failure, not a receiver refusal. Apply existing attempt policy |
| Overloaded target or unavailable store | Back off without spending an attempt |
| Explicit deferral | Use the requested delay without spending an attempt |
| Known refusal | Preserve retryability and apply the lane's policy in `complete_drain` |

Keep the distinct rules for narrowing and stopping sinks, SQL breakers, outage reports,
undeclared consumers, recalls, rewrite batches and decision outcomes. Preserve late-error
redaction after a rewrite. Checkpoints, receipts within retention and projection fences make
retries safe where promised. A queue or handler can see the same entry again.

### Recovery order

Use the following order for an ordinary object. Keep the checks for due work and all progress
in the existing `Object` methods. A completion must still match its transaction id, page,
segment generation or current row. Recheck after every await. A failed job uses its own retry
transition, not a synthetic failed delivery.

| After the drain | Shared rule |
|---|---|
| Local lanes | Oldest due first, at most `rows_per_lane` with a minimum of one. Roll back a failed `run_local` before `local_failed` |
| `decide`, `ask` | Resume the held primary plan or ask for a participant's verdict. Preserve rearming before a call, idempotent prepare, primary commit point and eventual outcome delivery |
| Refold, discovery, merge | Resume staged folds and catch-up cursors. Fetch or pull outside SQL. Never advance over a missing segment, a waiting feed or an incomplete group |
| Archive, rewrite, compaction, garbage | Seal a pending segment before rewriting it. Fetch keys outside SQL. Swap generations only after put. Record a panicking rewrite as failed. Hand a page to the keeper before removing it. Delete obsolete keys before collecting their rows |
| Followers and watches | Reconcile sends, archived replay, retries and deadlines before acknowledging the wake |

Keep vault rotation as a separate driver over `rotation::next`, external visits and whole-step
`ack` or `fail`. Keep origin validation, bounded fan-out and an outstanding wake between
acknowledgements. Do not run a domain drain on the coordinator. Memory can advance the same
steps explicitly. The holder index's existing shards are part of vault rotation, not a scheme
for placing domain objects.

## What follows a commit

Every ordinary transaction that wrote wakes local waiters, marks followers changed and runs
a push pass if sockets exist. Include inline refolds, applied deliveries and background work.
Do not recurse through watch planning, follower bookkeeping or maintenance. Keep explicit
passes on socket acceptance, replay and recovery even when no SQL changed. Memory may sample
its oracle on read-only steps without fabricating a change.

- Subscribe to a waiter generation before checking the condition. On notification recheck SQL.
  Bound the wait, unregister on cancellation and preserve token overflow and split-view rules.
- Keep one send in flight per follower. `Followers` selects the latest standing and retry time.
  A delivery waits for its changes to be covered by a send or a scheduled retry before it
  answers. An interruption leaves the caller to repeat, even for a duplicate delivery. A cold
  instance considers every follower due. Keep relay joins, including sockets still opening,
  and reject overtaken standings. No per-change outbox for pushes.
- Check and open the watch, attach the socket, then plan against the current point. After an
  archive fetch recheck the attachment and current segment. Send frames before advancing the
  attachment. Close on send or attachment failure so the client resumes with its own cursor.
  If a commit outlives its push, a surviving socket needs another pass on activation or by its
  registered deadline. A lost socket reconnects. Keep `4001` reauthorization, `1011` failures,
  replay through `live`, and `Reader::keep` deduplication. State can coalesce. Events cannot
  skip a retained position. Do not add watch rows or promise exactly-once frames.

## Cutover and evidence

1. Capture the existing Memory schedules, journal and crash boundaries for representative
   timer, decision, archive, rewrite and watch scenarios. Add a registration-only wake runner
   and failing witnesses for missed arms before moving the loops.
2. Adopt the transaction wrapper, wake arbitration and notification rules on both hosts.
   Migrate receipt, read, admin, delivery and maintenance entry points. Check panic rollback,
   registration races and the separate refold transaction first.
3. Move delivery and completion, then each background family with its explorer continuation.
   Switch both runners per family and delete the superseded branches. Keep one selection rule
   per family. No runtime flag or dual execution against live storage.
4. Update host rustdoc and the site's commit, outbox, crash safety and watch guarantees. Record
   the decisions in the plan and the measurements and limits in the milestone record at close.

Keep existing public APIs, schema version, job and lane names, alarms, stored rows, tokens,
attachments and wire encodings. Test a 0.6.0 database with pending work across upgrade and
rollback, including a held decision, a pending segment, a backed-off head and a hibernated
watch. No migration or drain-to-empty prerequisite. Compare SQL calls, billed rows, alarm
writes and Worker size on the same small bank workload. No new per-event scheduling row,
whole-work scan on the command path or extra transport round trip for an ordinary delivery.

### Fault matrix

Run deterministic before/after cuts through Memory's crash machinery. Add distinct cuts for
commit publication, wake dispatch and acknowledgement, not just more numbered SQL steps.
Assert that each requested cut actually fired. Compare with the uninterrupted run after the
same logical inputs, not with a fixed count of alarms.

| Cut or race | Required observation |
|---|---|
| Panic, SQL error, arm failure, commit failure after callback | Neither new state, receipt, deliveries, frames nor new alarm. Previous wake still runs. A later write uses valid schema caches |
| Commit before queue insertion or notification | Rebuild from registrations alone. No touch, read, `settle`, `work` or forced restart alarm before observing the timer's downstream effect |
| Early, duplicate, cancelled or replaced wake. Wake during the final background await | No early timer or duplicate planner. The earlier of a new job, watch expiry and follower retry survives. A latched pass runs even at budget exhaustion |
| Lost wake acknowledgement, failed rearm, same-millisecond rearm | Redelivery converges. A failed handoff cannot report success. An empty plan still wakes a future retry |
| Concurrent write during delivery, lost target reply, crash before or after completion | Later rows cannot overtake the head. One view application, one saga answer, correct attempt counts and no stale error after erasure |
| External success before progress commit | Repeat archive put, keeper handoff, deletion, prepare or rotation visit. Compare history, keys, intents, fences and outstanding jobs |
| Clock skew, backward jump, overdue backlog and frozen budget clock | Stamp ordering and drift refusal hold. No early fire or unbounded pass. Hot traffic does not starve a due timer or replay |
| Commit before push, send before attachment, eviction during archived replay | No rollback frame. After resume, contiguous retained events, correct live position and state at a committed point, including a rewrite at unchanged version |

Run the existing explorer suites with pruning and replay. Compare reachable faults and races,
including the deliberately divergent view, not just schedule totals. Mutation-check at least
the durable arm, empty completion, final latch check and send-before-attachment ordering.
Record which named test fails for each mutation.

### Exit criteria

- Pass the repository's offline rung, including wasm dependency checks, Postgres, bank variants,
  docs and package rehearsal. `gesta-host` must still build without a runtime, platform SDK,
  deployment crate, tokio, mio or getrandom on wasm.
- Run `gesta-conformance::run_all` through Memory and HTTP under Wrangler, calm and with lost
  acknowledgements and failed deliveries. Include rollback, Postgres and the bank with its
  recorder. Use the same scenarios for observable results. Use adapter tests for precise
  interruption points, never a production crash route. Under workerd schedule an effect and
  observe it at a different address without polling the source. Test a thrown alarm and a
  same-time follow-up. A Memory pass alone cannot prove `transactionSync` or hibernation.
- With separate approval, repeat a small bank run on a disposable Cloudflare stage. Measure it
  locally first, below 50,000 billed writes with room in the day's budget. Check a timer,
  ordered retry and a resumed watch. Read usage before and after, destroy the stage and check
  every scoped inventory. Record what could not be forced on the real account.
- A third adapter can run a command, deliver a lane and recover each job by supplying storage,
  wakeups, time, addressed calls and platform effects. It never inspects `gesta_jobs`, parses a
  lane prefix or reconstructs a recovery loop. Killing a persistent native process is M30's test.
