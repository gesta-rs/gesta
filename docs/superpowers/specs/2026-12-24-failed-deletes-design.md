# Hearing a delete that fails: design

Status: approved and built, 2026-12-24. Builds on `2026-12-24-undeclared-consumers-design.md`.

## The gap

A delete can fail: a projection's rewrite handler panics, or a rollback past a consumer stops it. The
instance then keeps its events, and the delete has to be sent again. Who sent it learns:

| Sender | Before |
|---|---|
| Client, run | the failure, with its reason |
| Saga | nothing: the outcome is dead-lettered at the saga, which waits for good or for its own timer |
| Policy | nothing, and nothing is kept: its outbox row is deleted as delivered |

`#[rejected(delete = A)]` does not compile: "a delete does not fail". A saga's dead letter cannot be
replayed, since only projection lanes have a replay. A probe showed the policy's case: after a rollback
stopped its delete, its outbox and dead letters were empty, and once the consumer was back every copy
was still there.

A rewrite has half the gap. `#[rejected(rewrite = R)]` exists, but a saga without one ignores the failure
in silence, and a policy's failed rewrite vanishes as its delete does.

## Design

### 1. A handler for a failed delete

```rust
#[rejected(delete = Account)]
fn not_deleted(state: &mut State, id: &str, failed: &RewriteFailure, steps: &mut Steps)
```

It has the shape of `#[rejected(rewrite = R)]` without the input, which a delete has none of.
`SagaDeletes<A>` gains `on_delete_failed`. The failure already reaches the saga as an outcome, so no
message, table or `SCHEMA_VERSION` changes. It is heard once, as every outcome is.

A handler may call `steps.delete::<A>(id)` again. A saga numbers what it sends, so that is a new delete.
After a rollback it waits in the outbox, counting no attempt, until the consumer is back. After a panic it
fails again at once, so the docs show the resend on a timer, with a limit.

### 2. A saga that deletes or rewrites must say what a failure does

`#[reply(delete = A)]` without `#[rejected(delete = A)]` is a compile error that names the missing
handler, and the same goes for `rewrite = R`. For commands and decisions a missing handler still does
nothing: a rejection there is the domain's answer. A failed erasure is a fault, and somebody has to act
on it.

This breaks sagas that delete, at compile time, with a fix of one function. It belongs in 0.3.0, which
the `Undeclared` error already makes a breaking release.

Alternatives:

- **Optional, dead-lettered when missing.** Breaks nobody. It leaves a saga stuck behind a dead letter
  that cannot be replayed, and makes deletes the one outcome with a rule of its own.
- **Optional, ignored when missing**, as for commands. Loses the only trace there is today.

### 3. A policy's failed rewrite or delete is dead-lettered at the policy

A policy keeps no state and hears no outcome, so it gets no handler. When its rewrite or delete ends
failed, the transaction that removes the outbox row records a dead letter in its place: the rewrite's
name, the instance, how many events it had passed on or changed, and why it stopped, in one of four
fixed sentences. It shows where dead letters are read, is logged, and fails a story.

- **The input and the error are left out.** Both can quote the very text to erase: a handler's panic, a
  value that does not decode, a view key. A dead letter is kept and logged, and no later erasure reaches
  it. The instance's own record of the rewrite holds the error for the retention window (30 days). Sent
  again from a client or the admin routes, the rewrite answers with it. The first build kept the error
  in the dead letter; the security review of the pull request found the leak.
- **Nothing is sent again.** Someone sends the rewrite again, through a client or a run. Where that must
  be automatic, use a saga.
- **Rejected commands stay as they are**: an answer, not a failure.

Alternative: leave it, and only document it, as now.

## Not in this change

- A typed reason in `RewriteFailure`. A resend on a timer covers both causes, and `error` names them.
  A saga should not keep `error` in its state, for the reason above; the docs say so.
- Replaying a saga's or a policy's dead letters.
- Outcomes dead-lettered before the upgrade. They stay dead letters.

## Verification

- Macro: the new handler, the compile error for each missing one, and each handler named twice.
- `tests/undeclared.rs`: a rollback stops a saga's delete, and the handler hears it once, with the
  reason. The next delete waits for the consumer, then leaves no copy. A handler's bug stops one delete a
  minute, each heard, until it is fixed. A policy's stopped delete leaves one dead letter.
- `tests/rewrites.rs`: a policy's failed rewrite leaves one dead letter, which quotes neither the input
  nor the panic, and what the policy sent next still arrives. A story fails on it. A unit test gives each
  way to stop its fixed sentence.
- Failed deliveries and lost acknowledgements under four seeds, and a crash before and after every step
  of a stopped delete: each failure is told once.
- Conformance: `a_failed_rewrite_is_heard_by_a_saga_and_dead_lettered_at_a_policy`. It uses a rewrite: the
  conformance Worker has no SQL projection whose handler could stop a delete, and a failed delete is
  answered with the same message. It passes in memory and on workerd, calm and with 30 % of deliveries
  failed and 30 % of acknowledgements lost. The three rollback phases pass on workerd with the same
  faults.
- Mutations: 13, each caught by a named test: a failure not heard, heard as done or heard twice; no dead
  letter, one that keeps the input or copies the error, and one kept from the log; each fixed sentence
  not told apart, and a panic's text taken for another; a rejected command dead-lettered too; and a
  handler named twice.
- Docs: `concepts/sagas.mdx`, with a compiled saga that deletes again and gives up after five,
  `concepts/policies.mdx`, `concepts/rewriting-history.mdx`, `how-it-works/outbox-and-delivery.mdx`,
  `guides/testing-with-stories.mdx`, `guides/conformance.mdx`, and rustdoc.
